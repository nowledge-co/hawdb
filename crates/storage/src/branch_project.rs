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

//! Project identity and metadata admission, independent of a data runtime.
//!
//! The selector is immutable after bootstrap. It binds a project UUID and its
//! default `main` UUID, not a mutable catalog revision or checkpoint generation.
//! Its canonical v1 encoding is five ordered, newline-terminated ASCII lines:
//! header, `project_id`, `main_branch_id`, `catalog_format`, and `checksum`.
//! Values use a single tab separator; UUIDs use lowercase hyphenated encoding,
//! catalog format is `2`, and checksum is decimal CRC32C of the first four lines.
//! Unknown, duplicate, reordered, noncanonical, or incomplete fields fail closed.
//!
//! The facade opens a published project through metadata admission and defers
//! main recovery until data access. The lease-owning storage kernel publishes
//! the selector only after validating the durable main closure, private WAL,
//! head, and catalog. Reserving identity alone never makes a project ready.

use crate::branch_catalog::{self, BranchId, BranchRecord, BranchState, CatalogMetadataLease};
use crate::durability;
use crate::file_descriptors::ProjectFileDescriptors;
use crate::file_io::{self as fs, File, SourceDirectory};
use hawdb_core::{HawDBError, Result};
use hawdb_integrity::crc32c;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

pub const PROJECT_HEADER: &str = "HAWDB_BRANCH_PROJECT_V2";
const BOOTSTRAP_HEADER: &str = "HAWDB_BRANCH_BOOTSTRAP_V2";
const LEGACY_HEADER: &[u8] = b"HAWDB_MANIFEST_V1\n";
const MANIFEST_FILE: &str = "manifest.hawdb";
const BRANCH_DIRECTORY: &str = "branches";
const CATALOG_FILE: &str = "catalog.hawdb";
const BOOTSTRAP_FILE: &str = "branch-bootstrap.hawdb";
const MAX_SELECTOR_BYTES: usize = 512;
static CANDIDATE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Stable project/default-branch identities. Catalog and head publication use
/// these exact UUIDs after a lost response or interrupted bootstrap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectSelector {
    project_id: BranchId,
    main_branch_id: BranchId,
}

impl ProjectSelector {
    pub fn new(project_id: BranchId, main_branch_id: BranchId) -> Result<Self> {
        if project_id == main_branch_id {
            return Err(integrity("project and main UUIDs must be distinct"));
        }
        Ok(Self {
            project_id,
            main_branch_id,
        })
    }

    pub fn project_id(self) -> BranchId {
        self.project_id
    }

    pub fn main_branch_id(self) -> BranchId {
        self.main_branch_id
    }

    pub fn encode(self) -> Vec<u8> {
        self.encode_with_header(PROJECT_HEADER)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self> {
        Self::decode_with_header(encoded, PROJECT_HEADER)
    }

    fn encode_with_header(self, header: &str) -> Vec<u8> {
        let body = format!(
            "{header}\nproject_id\t{}\nmain_branch_id\t{}\ncatalog_format\t2\n",
            self.project_id.as_uuid(),
            self.main_branch_id.as_uuid(),
        );
        let checksum = crc32c(body.as_bytes());
        format!("{body}checksum\t{checksum}\n").into_bytes()
    }

    fn decode_with_header(encoded: &[u8], header: &str) -> Result<Self> {
        if encoded.len() > MAX_SELECTOR_BYTES {
            return Err(integrity("project identity exceeds its byte limit"));
        }
        let text =
            std::str::from_utf8(encoded).map_err(|_| integrity("project identity is not UTF-8"))?;
        let mut lines = text.split_terminator('\n');
        if lines.next() != Some(header) {
            return Err(integrity("unknown or incomplete project identity header"));
        }
        let project_id = decode_id(lines.next(), "project_id")?;
        let main_branch_id = decode_id(lines.next(), "main_branch_id")?;
        if lines.next() != Some("catalog_format\t2") {
            return Err(integrity("project identity does not select catalog v2"));
        }
        let checksum = lines
            .next()
            .and_then(|line| line.strip_prefix("checksum\t"))
            .and_then(|value| value.parse::<u32>().ok())
            .ok_or_else(|| integrity("project identity checksum is missing or invalid"))?;
        if lines.next().is_some() {
            return Err(integrity("project identity has trailing fields"));
        }
        let selector = Self::new(project_id, main_branch_id)?;
        // Canonical equality also checks the checksum, final newline, field
        // order, UUID representation, and decimal representation of the CRC.
        let canonical = selector.encode_with_header(header);
        if canonical != encoded {
            return Err(integrity(format!(
                "project identity checksum or canonical encoding differs (recorded {checksum})"
            )));
        }
        Ok(selector)
    }
}

fn decode_id(line: Option<&str>, field: &str) -> Result<BranchId> {
    let value = line
        .and_then(|line| line.split_once('\t'))
        .filter(|(key, _)| *key == field)
        .map(|(_, value)| value)
        .ok_or_else(|| integrity(format!("project identity field {field} is missing")))?;
    BranchId::parse(value).map_err(|error| integrity(error.to_string()))
}

/// An absent selector is distinct from a recognized legacy manifest. Unknown
/// or damaged bytes are errors and must never be treated as either alternative.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectManifest {
    Missing,
    Legacy,
    Branch(ProjectSelector),
}

/// Inspect only a bounded prefix. Legacy recovery must still validate the
/// complete legacy manifest before opening its WAL or performing reclamation.
pub fn inspect_project_manifest(root: &Path) -> Result<ProjectManifest> {
    let encoded = match read_bounded(&root.join(MANIFEST_FILE)) {
        Ok(encoded) => encoded,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(ProjectManifest::Missing);
        }
        Err(error) => return Err(error.into()),
    };
    decode_project_manifest(&encoded)
}

fn decode_project_manifest(encoded: &[u8]) -> Result<ProjectManifest> {
    if encoded.starts_with(LEGACY_HEADER) {
        return Ok(ProjectManifest::Legacy);
    }
    ProjectSelector::decode(encoded).map(ProjectManifest::Branch)
}

/// A validated metadata snapshot with a shared, finite project FD domain.
/// It retains a counted project directory; refresh reads through that same root.
/// It owns no branch writer lock, WAL, recovery cache, or runtime lease.
#[derive(Debug)]
pub struct ProjectMetadata {
    files: ProjectFileDescriptors,
    root: Arc<SourceDirectory>,
    selector: ProjectSelector,
    catalog: branch_catalog::Catalog,
    main_index: usize,
}

/// Retained physical project authority without a cached catalog snapshot.
/// Clones share one counted directory and its original descriptor domain.
/// This does not authorize path-based branch writers or replace their leases.
#[derive(Debug, Clone)]
pub struct CapturedProject {
    files: ProjectFileDescriptors,
    root: Arc<SourceDirectory>,
    selector: ProjectSelector,
}

impl CapturedProject {
    pub fn file_descriptors(&self) -> &ProjectFileDescriptors {
        &self.files
    }

    /// Decode fresh metadata through the retained root, never its old pathname.
    pub fn metadata(&self) -> Result<ProjectMetadata> {
        let metadata = ProjectMetadata::from_captured(self.files.clone(), Arc::clone(&self.root))?;
        if metadata.selector != self.selector {
            return Err(integrity("published project identity changed"));
        }
        Ok(metadata)
    }

    /// Retire bootstrap evidence only after the caller has admitted writable
    /// main data, including format and schema checks. A child authorizes no
    /// retirement. Custody and metadata failures are retained in the report.
    pub fn retire_admitted_legacy_bootstrap_artifacts(
        &self,
        branch: BranchId,
    ) -> Option<crate::legacy_bootstrap::LegacyBootstrapRetirementReport> {
        use crate::legacy_bootstrap::{
            LegacyBootstrapRetirementError, LegacyBootstrapRetirementReport,
        };
        if branch != self.selector.main_branch_id() {
            return None;
        }
        match self
            .require_original_namespace()
            .and_then(|()| self.metadata())
        {
            Ok(metadata) if metadata.main().id == branch => {
                Some(metadata.retire_legacy_bootstrap_artifacts())
            }
            Ok(_) => None,
            Err(error) => Some(LegacyBootstrapRetirementReport::failed(
                LegacyBootstrapRetirementError::from_error(&error),
            )),
        }
    }

    pub(crate) fn locked_catalog(&self) -> Result<branch_catalog::Catalog> {
        self.with_locked_catalog(|_, _, catalog| Ok(catalog))
    }

    /// Reads the ready catalog without creating a missing metadata lock file.
    /// If the lock file already exists, acquires it read-only and waits within
    /// the same bound as [`Self::locked_catalog`].
    pub(crate) fn locked_catalog_read_only(&self) -> Result<branch_catalog::Catalog> {
        let _descriptor_operation = self.files.io_context().internal_operation()?;
        let context = self.files.io_context();
        let branches = self.root.open_directory(&context, BRANCH_DIRECTORY)?;
        let _lease = acquire_catalog_metadata_waiting_read_only(&branches)?;
        if read_captured_selector(&self.root, &context)? != self.selector {
            return Err(integrity("published project identity changed"));
        }
        let catalog =
            branch_catalog::read_catalog_file(branches.open_child(&context, CATALOG_FILE)?)?;
        validate_ready_catalog(self.selector, &catalog)?;
        Ok(catalog)
    }

    pub(crate) fn allocation_identity(&self) -> ProjectSelector {
        self.selector
    }

    pub(crate) fn create_owned_control_candidate(
        &self,
        name: &str,
    ) -> io::Result<crate::file_io::CapturedControlCandidate<'static>> {
        self.root
            .create_owned_control_candidate(&self.files.io_context(), name)
    }

    /// Runs `operation` on the ready catalog under the project's catalog
    /// metadata lock. The lock is held only briefly by other writers, such as
    /// the automatic checkpoint owner publishing a checkpoint, so this waits
    /// for it within a bound instead of refusing at once (#2072); see
    /// [`with_catalog_lock_wait`].
    pub(crate) fn with_locked_catalog<T>(
        &self,
        operation: impl FnOnce(
            &SourceDirectory,
            &crate::file_descriptors::FileOpenContext,
            branch_catalog::Catalog,
        ) -> Result<T>,
    ) -> Result<T> {
        let _descriptor_operation = self.files.io_context().internal_operation()?;
        let context = self.files.io_context();
        let branches = self.root.open_directory(&context, BRANCH_DIRECTORY)?;
        let _lease = acquire_catalog_metadata_waiting(&branches)?;
        if read_captured_selector(&self.root, &context)? != self.selector {
            return Err(integrity("published project identity changed"));
        }
        let catalog =
            branch_catalog::read_catalog_file(branches.open_child(&context, CATALOG_FILE)?)?;
        validate_ready_catalog(self.selector, &catalog)?;
        operation(&self.root, &context, catalog)
    }

    pub(crate) fn capture_branch_directory(&self, branch: BranchId) -> io::Result<SourceDirectory> {
        let context = self.files.io_context();
        let branches = self.root.open_directory(&context, BRANCH_DIRECTORY)?;
        branches.open_directory(&context, &branch.as_uuid().to_string())
    }

    /// Fence legacy pathname entry points against an already replaced root.
    /// This is not a race-free authorization of subsequent pathname operations.
    pub fn require_original_namespace(&self) -> Result<()> {
        if !self.root.matches_namespace(self.files.root())? {
            return Err(integrity("captured project directory was replaced"));
        }
        Ok(())
    }
}

impl ProjectMetadata {
    pub fn open(root: &Path, max_open_files: usize) -> Result<Self> {
        let files = ProjectFileDescriptors::acquire_existing(root, max_open_files)?;
        Self::from_files(files)
    }

    pub fn from_files(files: ProjectFileDescriptors) -> Result<Self> {
        let _descriptor_operation = files.io_context().internal_operation()?;
        let root = Arc::new(SourceDirectory::capture(files.root(), &files.io_context())?);
        #[cfg(test)]
        if let Some(hook) = AFTER_METADATA_CAPTURE.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
        Self::from_captured(files, root)
    }

    fn from_captured(files: ProjectFileDescriptors, root: Arc<SourceDirectory>) -> Result<Self> {
        let _descriptor_operation = files.io_context().internal_operation()?;
        let context = files.io_context();
        let selector = read_captured_selector(&root, &context)?;
        let catalog = {
            let branches = root.open_directory(&context, BRANCH_DIRECTORY)?;
            branch_catalog::read_catalog_file(branches.open_child(&context, CATALOG_FILE)?)?
        };
        let main_index = validate_ready_catalog(selector, &catalog)?;
        Ok(Self {
            files,
            root,
            selector,
            catalog,
            main_index,
        })
    }

    /// Transfer the existing capture without reopening a directory or retaining
    /// the decoded catalog. The returned authority outlives this snapshot.
    pub fn into_capture(self) -> CapturedProject {
        CapturedProject {
            files: self.files,
            root: self.root,
            selector: self.selector,
        }
    }

    pub fn selector(&self) -> ProjectSelector {
        self.selector
    }

    pub fn catalog(&self) -> &branch_catalog::Catalog {
        &self.catalog
    }

    /// Move out the decoded description without cloning the catalog. The
    /// returned catalog retains no native directory or allocation authority.
    pub fn into_catalog(self) -> branch_catalog::Catalog {
        self.catalog
    }

    pub fn main(&self) -> &BranchRecord {
        &self.catalog.branches[self.main_index]
    }

    pub fn file_descriptors(&self) -> &ProjectFileDescriptors {
        &self.files
    }

    /// Unlinks the legacy root-layout generation that the bootstrap adopted
    /// into `main`'s initial sealed root, once this published selector is
    /// durable and writable main data admission has succeeded (#2162, #2227),
    /// through the held project directory. Idempotent and infallible: failures
    /// are recorded in the returned report (#2170). A failed pass is retried
    /// after the next successful writable main admission, and
    /// reclamation keeps the bootstrap root until no such file remains.
    pub fn retire_legacy_bootstrap_artifacts(
        &self,
    ) -> crate::legacy_bootstrap::LegacyBootstrapRetirementReport {
        let context = self.files.io_context();
        let _descriptor_operation = match context.internal_operation() {
            Ok(operation) => operation,
            Err(error) => {
                return crate::legacy_bootstrap::LegacyBootstrapRetirementReport::failed(
                    crate::legacy_bootstrap::LegacyBootstrapRetirementError::from_io(error),
                )
            }
        };
        crate::legacy_bootstrap::retire_legacy_bootstrap_artifacts(
            self.files.root(),
            &self.root,
            &context,
            &self.catalog,
        )
    }

    /// Read a new atomic catalog image through the original captured project.
    /// This shares its directory handle and does not acquire a data-branch lock.
    /// A changed project selector is corruption, not a request to retarget.
    pub fn refresh(&self) -> Result<Self> {
        let refreshed = Self::from_captured(self.files.clone(), Arc::clone(&self.root))?;
        if refreshed.selector != self.selector {
            return Err(integrity("published project identity changed"));
        }
        Ok(refreshed)
    }
}

fn read_captured_selector(
    root: &SourceDirectory,
    context: &crate::file_descriptors::FileOpenContext,
) -> Result<ProjectSelector> {
    let encoded = read_bounded_file(root.open_child(context, MANIFEST_FILE)?)?;
    match decode_project_manifest(&encoded)? {
        ProjectManifest::Branch(selector) => Ok(selector),
        _ => Err(integrity("project selector has not been published")),
    }
}

fn validate_ready_catalog(
    selector: ProjectSelector,
    catalog: &branch_catalog::Catalog,
) -> Result<usize> {
    let main_index = validate_catalog_identity(selector, catalog)?;
    let main = &catalog.branches[main_index];
    if main.state != BranchState::Ready || main.base_root_digest.is_none() {
        return Err(integrity("project selector references an incomplete main"));
    }
    Ok(main_index)
}

#[cfg(test)]
thread_local! {
    static AFTER_METADATA_CAPTURE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Durably choose bootstrap UUIDs before publishing any catalog/head state.
/// An existing intent or development catalog wins over a newly proposed pair;
/// retries therefore cannot accidentally manufacture a second main incarnation.
///
/// The caller retains its legacy directory lease while adopting an existing
/// database. This operation only reserves identity and does not make a project
/// ready, open a data runtime, or publish the top-level selector.
pub fn reserve_bootstrap_identity(
    files: &ProjectFileDescriptors,
    proposed: ProjectSelector,
) -> Result<ProjectSelector> {
    let _descriptor_operation = files.io_context().internal_operation()?;
    fs::create_dir_all(files.root())?;
    let root = SourceDirectory::capture(files.root(), &files.io_context())?;
    reserve_bootstrap_identity_captured(files, &root, proposed)
}

pub(crate) fn reserve_bootstrap_identity_captured(
    files: &ProjectFileDescriptors,
    root: &SourceDirectory,
    proposed: ProjectSelector,
) -> Result<ProjectSelector> {
    let _descriptor_operation = files.io_context().internal_operation()?;
    let context = files.io_context();
    match root.create_directory_new(&context, BRANCH_DIRECTORY) {
        Ok(()) => root.sync(&context)?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    let branches = root.open_directory(&context, BRANCH_DIRECTORY)?;
    let _metadata_lease = CatalogMetadataLease::acquire_captured(&branches)?;
    let manifest = match root
        .open_child(&context, MANIFEST_FILE)
        .and_then(read_bounded_file)
    {
        Ok(bytes) => decode_project_manifest(&bytes)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => ProjectManifest::Missing,
        Err(error) => return Err(error.into()),
    };
    let intent = match root
        .open_child(&context, BOOTSTRAP_FILE)
        .and_then(read_bounded_file)
    {
        Ok(encoded) => Some(ProjectSelector::decode_with_header(
            &encoded,
            BOOTSTRAP_HEADER,
        )?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    if let ProjectManifest::Branch(selector) = manifest {
        if intent.is_some_and(|intent| intent != selector) {
            return Err(integrity("bootstrap intent differs from published project"));
        }
        crate::consumer_allocation::bootstrap(root, &context, selector, false)?;
        return Ok(selector);
    }
    let catalog = match branches
        .open_child(&context, CATALOG_FILE)
        .and_then(branch_catalog::read_catalog_file)
    {
        Ok(catalog) => Some(catalog),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let selector = match (intent, &catalog) {
        (Some(selector), _) => selector,
        (None, Some(catalog)) => {
            let main = catalog
                .branches
                .iter()
                .find(|branch| branch.name.as_str() == "main")
                .ok_or_else(|| integrity("development catalog has no main"))?;
            ProjectSelector::new(catalog.project_id, main.id)?
        }
        (None, None) => proposed,
    };
    if let Some(catalog) = &catalog {
        validate_catalog_identity(selector, catalog)?;
    }
    let selector = crate::consumer_allocation::bootstrap(
        root,
        &context,
        selector,
        intent.is_none() && catalog.is_none(),
    )?;
    if intent.is_none() {
        let name = format!("bootstrap-{}.tmp", hawdb_core::generate_uuidv7()?);
        let mut candidate = root.create_control_candidate(&context, &name)?;
        candidate.write_all(&selector.encode_with_header(BOOTSTRAP_HEADER))?;
        candidate.seal()?;
        candidate.replace_head(&context, BOOTSTRAP_FILE)?;
        #[cfg(test)]
        AFTER_BOOTSTRAP_INTENT.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook()?;
            }
            Ok::<_, HawDBError>(())
        })?;
    }
    Ok(selector)
}

fn validate_catalog_identity(
    selector: ProjectSelector,
    catalog: &branch_catalog::Catalog,
) -> Result<usize> {
    if catalog.project_id != selector.project_id {
        return Err(integrity("catalog project UUID differs from selector"));
    }
    catalog
        .branches
        .iter()
        .position(|branch| {
            branch.id == selector.main_branch_id
                && branch.name.as_str() == "main"
                && branch.parent_id.is_none()
        })
        .ok_or_else(|| integrity("catalog main UUID differs from selector"))
}

pub fn catalog_path(root: &Path) -> PathBuf {
    root.join(BRANCH_DIRECTORY).join(CATALOG_FILE)
}

fn read_bounded(path: &Path) -> io::Result<Vec<u8>> {
    read_bounded_file(File::open(path)?)
}

fn read_bounded_file(file: File) -> io::Result<Vec<u8>> {
    let mut encoded = Vec::with_capacity(MAX_SELECTOR_BYTES);
    file.take((MAX_SELECTOR_BYTES + 1) as u64)
        .read_to_end(&mut encoded)?;
    Ok(encoded)
}

/// Called only by the lease-owning store after validating the durable main.
pub(crate) fn publish_validated_selector(
    files: &ProjectFileDescriptors,
    selector: ProjectSelector,
) -> Result<()> {
    publish_identity_file(&files.root().join(MANIFEST_FILE), selector, PROJECT_HEADER)
}

fn publish_identity_file(path: &Path, selector: ProjectSelector, header: &str) -> Result<()> {
    let name = path
        .file_name()
        .ok_or_else(|| integrity("identity has no filename"))?
        .to_string_lossy();
    let (candidate, mut file) =
        crate::durability::create_candidate_file(&CANDIDATE_SEQUENCE, |sequence| {
            path.with_file_name(format!(
                ".{name}.candidate-{}-{sequence}",
                std::process::id(),
            ))
        })?;
    {
        file.write_all(&selector.encode_with_header(header))?;
        file.sync_all()?;
    }
    drop(file);
    // Retain candidates on failure. A failed directory durability barrier may
    // already have installed the complete intent; reopening resolves identity.
    durability::durable_replace_file_retrying(&candidate, path)?;
    Ok(())
}

fn integrity(message: impl Into<String>) -> HawDBError {
    HawDBError::StorageIntegrity(message.into())
}

/// How long a registry operation waits for the branch catalog metadata lock
/// when its caller set no wait deadline: the same 5 s as a Consumer
/// publication's admission wait (#2072).
pub const CATALOG_METADATA_LOCK_WAIT: std::time::Duration =
    hawdb_core::DEFAULT_MAINTENANCE_ADMISSION_WAIT;

/// The longest pause between two attempts to take the catalog metadata lock.
/// The lock is an OS file lock, which signals no release, so a waiter polls
/// it, backing off from 1 ms up to this interval.
const CATALOG_METADATA_LOCK_POLL_MAX: std::time::Duration = std::time::Duration::from_millis(20);

#[derive(Clone)]
struct CatalogLockWaitScope {
    task: Option<hawdb_core::RuntimeTaskContext>,
    /// Shared across one operation so multiple lock acquisitions consume one
    /// wait budget instead of resetting to a fresh 5 s wait each time (#2105).
    /// Lazily initialized on the first contention when the caller set no
    /// explicit `wait_deadline`, so uncontended work before the lock does not
    /// burn the default wait budget.
    deadline: std::rc::Rc<std::cell::Cell<Option<hawdb_core::time::Instant>>>,
}

thread_local! {
    static CATALOG_LOCK_SCOPE: std::cell::RefCell<Option<CatalogLockWaitScope>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs `operation` with `task` bounding every wait for the branch catalog
/// metadata lock on this thread (#2072, #2105).
///
/// A registry operation that finds the lock held waits for it until the
/// task's wait deadline ([`hawdb_core::RuntimeTaskContext::wait_deadline`]),
/// or [`CATALOG_METADATA_LOCK_WAIT`] from the first contended wait when the
/// caller set none, and then returns the retryable `BranchBusy { resource:
/// "branch catalog metadata", waited }`. Multiple lock acquisitions inside
/// one scope share a single deadline; a nested scope can tighten the deadline
/// but never extend it. A task cancelled or past its deadline while waiting
/// gets its own `RuntimeTaskStopped`. Outside such a scope the default bound
/// applies.
pub fn with_catalog_lock_wait<T>(
    task: Option<&hawdb_core::RuntimeTaskContext>,
    operation: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<CatalogLockWaitScope>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            CATALOG_LOCK_SCOPE.with(|scope| *scope.borrow_mut() = previous);
        }
    }
    let previous = CATALOG_LOCK_SCOPE.with(|cell| {
        let mut guard = cell.borrow_mut();
        let previous = guard.clone();
        let next = match (&previous, task) {
            (Some(outer), None) => outer.clone(),
            (Some(outer), Some(task)) => {
                let deadline = match (outer.deadline.get(), task.wait_deadline()) {
                    (Some(outer_deadline), Some(inner_deadline)) => std::rc::Rc::new(
                        std::cell::Cell::new(Some(outer_deadline.min(inner_deadline))),
                    ),
                    (None, Some(inner_deadline)) => {
                        std::rc::Rc::new(std::cell::Cell::new(Some(inner_deadline)))
                    }
                    (_, None) => std::rc::Rc::clone(&outer.deadline),
                };
                CatalogLockWaitScope {
                    task: Some(task.clone()),
                    deadline,
                }
            }
            (None, task) => CatalogLockWaitScope {
                task: task.cloned(),
                deadline: std::rc::Rc::new(std::cell::Cell::new(
                    task.and_then(hawdb_core::RuntimeTaskContext::wait_deadline),
                )),
            },
        };
        *guard = Some(next);
        previous
    });
    let _restore = Restore(previous);
    operation()
}

/// Takes the catalog metadata lock, waiting for a holder within the bound
/// described by [`with_catalog_lock_wait`]. No other lock is taken here.
fn acquire_catalog_metadata_waiting(branches: &SourceDirectory) -> Result<CatalogMetadataLease> {
    acquire_catalog_metadata_waiting_with(branches, || {
        CatalogMetadataLease::acquire_captured(branches)
    })
}

fn acquire_catalog_metadata_waiting_read_only(
    branches: &SourceDirectory,
) -> Result<Option<CatalogMetadataLease>> {
    acquire_catalog_metadata_waiting_with(branches, || {
        CatalogMetadataLease::acquire_captured_read_only(branches)
    })
}

fn acquire_catalog_metadata_waiting_with<T>(
    _branches: &SourceDirectory,
    mut try_acquire: impl FnMut() -> io::Result<T>,
) -> Result<T> {
    let scope = CATALOG_LOCK_SCOPE.with(|scope| scope.borrow().clone());
    let task = scope.as_ref().and_then(|scope| scope.task.clone());
    let stopped = |task: &Option<hawdb_core::RuntimeTaskContext>| {
        task.as_ref().map_or(Ok(()), |task| {
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)
        })
    };
    stopped(&task)?;
    let mut bound = None;
    let mut pause = std::time::Duration::from_millis(1);
    loop {
        match try_acquire() {
            Ok(lease) => return Ok(lease),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error.into()),
        }
        let now = hawdb_core::time::Instant::now();
        let (started, deadline) = *bound.get_or_insert_with(|| {
            let shared_deadline = scope.as_ref().and_then(|scope| scope.deadline.get());
            let deadline = shared_deadline.unwrap_or_else(|| {
                let deadline = now.checked_add(CATALOG_METADATA_LOCK_WAIT).unwrap_or(now);
                if let Some(scope) = &scope {
                    scope.deadline.set(Some(deadline));
                }
                deadline
            });
            (now, deadline)
        });
        stopped(&task)?;
        let remaining = deadline.saturating_duration_since(now);
        if remaining.is_zero() {
            return Err(HawDBError::branch_busy_after(
                "branch catalog metadata",
                Some(now.saturating_duration_since(started)),
            ));
        }
        std::thread::sleep(pause.min(remaining));
        pause = pause.saturating_mul(2).min(CATALOG_METADATA_LOCK_POLL_MAX);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
type BootstrapIntentHook = Box<dyn FnOnce() -> Result<()>>;

#[cfg(test)]
thread_local! {
    static AFTER_BOOTSTRAP_INTENT: std::cell::RefCell<Option<BootstrapIntentHook>> = const { std::cell::RefCell::new(None) };
}
