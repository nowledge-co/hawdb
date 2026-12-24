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

//! Pure read-only, file-only storage version probe (#2004).
//!
//! Inspects a HawDB directory's on-disk layout and reachable durable manifest
//! revision without creating directories, opening files for writing, acquiring
//! writer or catalog leases, replaying WAL files, or mutating any file on disk.
//! Safe to run while an active writer holds the branch lease on the same path.

use crate::branch_catalog::{self, BranchState};
use crate::branch_head::{self, BranchHeadError};
use crate::branch_project::{self, ProjectManifest, ProjectSelector};
use crate::durable_manifest::{
    probe_manifest_revision, CURRENT_MANIFEST_REVISION, MIN_SUPPORTED_MANIFEST_REVISION,
};
use crate::file_io::{self as fs, File};
use crate::immutable_object::{
    ImmutableObjectError, ImmutableObjectStore, ObjectKind, ObjectReference,
    DEFAULT_MAX_OBJECT_BYTES,
};
use crate::sealed_root::SealedRoot;
use hawdb_core::{HawDBError, Result, Uuid};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

const MANIFEST_FILE: &str = "manifest.hawdb";
const BRANCHES_DIR: &str = "branches";
const BRANCH_HEAD_FILE: &str = "branch.head";
const MAX_DURABLE_MANIFEST_BYTES: u64 = 16 * 1024 * 1024;
const MAX_CONCURRENT_PROBE_ATTEMPTS: usize = 8;

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeAfterRead {
    Catalog { attempt: usize },
    BranchHead { attempt: usize, branch_id: Uuid },
    SealedRoot { attempt: usize, branch_id: Uuid },
    DurableManifest { attempt: usize, branch_id: Uuid },
}

/// Disk layout of a HawDB storage directory observed without mutating files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageLayout {
    /// The path does not exist, or is an uninitialized directory with no `manifest.hawdb`
    /// and no remaining HawDB storage artifacts.
    Missing,
    /// Legacy single-root layout with a durable manifest directly at `<root>/manifest.hawdb`.
    Legacy,
    /// Branch-project layout with a project selector at `<root>/manifest.hawdb`.
    BranchProject,
}

/// Compatibility of an inspected storage revision with the running HawDB binary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageCompatibility {
    /// Already at the current manifest revision written by this binary (or missing/uninitialized).
    Current,
    /// Readable by this binary, but the first checkpoint will perform a one-way upgrade.
    WouldUpgrade { from: u32, to: u32 },
    /// Outside the manifest revisions supported by this binary.
    Unsupported { found: u32, supported: u32 },
}

/// Per-branch storage probe result for a ready branch in a branch-project catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchStorageProbe {
    pub id: Uuid,
    pub name: String,
    pub is_main: bool,
    pub manifest_revision: u32,
    pub compatibility: StorageCompatibility,
}

/// Result of a pure read-only, file-only probe of a HawDB storage directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageProbe {
    pub layout: StorageLayout,
    pub branches: Vec<BranchStorageProbe>,
    /// Highest manifest revision found across reachable branch heads (1 = format 5,
    /// 2 = format 7, 3 = format 8), or `None` when [`StorageLayout::Missing`].
    pub manifest_revision: Option<u32>,
    /// Aggregate compatibility of the directory with this binary.
    pub compatibility: StorageCompatibility,
}

impl StorageProbe {
    /// Returns the probed `main` branch entry when `layout == StorageLayout::BranchProject`.
    pub fn main_branch(&self) -> Option<&BranchStorageProbe> {
        self.branches.iter().find(|branch| branch.is_main)
    }

    /// Returns the probed branch entry with the given catalog name, if present.
    pub fn branch(&self, name: &str) -> Option<&BranchStorageProbe> {
        self.branches.iter().find(|branch| branch.name == name)
    }

    /// Returns the probed branch entry with the given UUID, if present.
    pub fn branch_by_id(&self, id: Uuid) -> Option<&BranchStorageProbe> {
        self.branches.iter().find(|branch| branch.id == id)
    }
}

/// Inspects a HawDB storage directory using read-only file access only.
///
/// Never creates directories, opens files for writing, acquires branch or
/// catalog leases, replays WAL records, or modifies any file on disk. Safe to
/// call while another handle or process holds the writer lease on `path`.
///
/// Only durable manifests reachable from active (`Ready`) branch heads are
/// inspected; unreferenced older or newer objects left in
/// `objects/durable-manifest/` are ignored.
///
/// Because probing acquires no leases or pins, a concurrent checkpoint, branch
/// deletion, or reclamation can advance a branch head or catalog while the
/// probe is reading. When an observed reference disappears or changes, the
/// probe re-reads and identity-checks the catalog and branch head and retries
/// up to a bounded number of attempts. If the still-current reachable object is
/// genuinely missing or corrupt, this returns [`HawDBError::StorageIntegrity`];
/// if continuous concurrent updates prevent a consistent observation without
/// writes or leases, this returns retryable [`HawDBError::BranchBusy`].
pub fn probe_storage(path: impl AsRef<Path>) -> Result<StorageProbe> {
    #[cfg(test)]
    {
        let mut noop = |_| {};
        probe_storage_with_observer(path.as_ref(), &mut noop)
    }
    #[cfg(not(test))]
    {
        probe_storage_impl(path.as_ref())
    }
}

#[cfg(test)]
pub(crate) fn probe_storage_with_observer(
    path: &Path,
    observer: &mut dyn FnMut(ProbeAfterRead),
) -> Result<StorageProbe> {
    probe_storage_impl(path, observer)
}

fn probe_storage_impl(
    root: &Path,
    #[cfg(test)] observer: &mut dyn FnMut(ProbeAfterRead),
) -> Result<StorageProbe> {
    if cfg!(all(target_arch = "wasm32", target_os = "unknown")) {
        return Err(HawDBError::Storage(
            "persistent storage is unavailable in browser WASM".into(),
        ));
    }
    if root.as_os_str().is_empty() {
        return Err(HawDBError::StorageIntegrity(
            "storage path must not be empty".into(),
        ));
    }

    match fs::symlink_metadata(root) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                match fs::metadata(root) {
                    Ok(target) if target.is_dir() => {}
                    Ok(_) => {
                        return Err(HawDBError::StorageIntegrity(format!(
                            "storage path is not a directory: {}",
                            root.display()
                        )));
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        return Err(HawDBError::StorageIntegrity(format!(
                            "storage path is a broken symlink: {}",
                            root.display()
                        )));
                    }
                    Err(error) => return Err(error.into()),
                }
            } else if !meta.is_dir() {
                return Err(HawDBError::StorageIntegrity(format!(
                    "storage path is not a directory: {}",
                    root.display()
                )));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(missing_probe());
        }
        Err(error) => return Err(error.into()),
    }

    let manifest_path = root.join(MANIFEST_FILE);
    match fs::symlink_metadata(&manifest_path) {
        Ok(meta) if meta.file_type().is_file() => {}
        Ok(_) => {
            return Err(HawDBError::StorageIntegrity(format!(
                "storage manifest is not a regular file: {}",
                manifest_path.display()
            )));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return ensure_no_existing_storage_artifacts(root, &manifest_path);
        }
        Err(error) => return Err(error.into()),
    }

    match branch_project::inspect_project_manifest(root)? {
        ProjectManifest::Missing => ensure_no_existing_storage_artifacts(root, &manifest_path),
        ProjectManifest::Legacy => match probe_legacy_root(&manifest_path) {
            Ok(probe) => Ok(probe),
            Err(error) => {
                // If a concurrent legacy-to-branch migration atomically replaced
                // manifest.hawdb with a branch project selector, follow it.
                if let Ok(ProjectManifest::Branch(selector)) =
                    branch_project::inspect_project_manifest(root)
                {
                    return probe_branch_project(
                        root,
                        selector,
                        #[cfg(test)]
                        observer,
                    );
                }
                Err(error)
            }
        },
        ProjectManifest::Branch(selector) => probe_branch_project(
            root,
            selector,
            #[cfg(test)]
            observer,
        ),
    }
}

fn ensure_no_existing_storage_artifacts(root: &Path, manifest_path: &Path) -> Result<StorageProbe> {
    let mut artifacts = Vec::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if is_hawdb_storage_artifact(&name) {
            artifacts.push(name.into_owned());
        }
    }
    if !artifacts.is_empty() {
        artifacts.sort();
        return Err(HawDBError::StorageIntegrity(format!(
            "storage manifest {} is missing while existing storage artifacts remain in {} (found {})",
            manifest_path.display(),
            root.display(),
            artifacts.join(", ")
        )));
    }
    Ok(missing_probe())
}

fn is_hawdb_storage_artifact(name: &str) -> bool {
    name == BRANCHES_DIR
        || name == "branch-bootstrap.hawdb"
        || name == "wal.log"
        || name == "LOCK"
        || name.ends_with(".hawdb")
        || name.ends_with(".hawdb.tmp")
        || name.ends_with(".lock")
        || name.starts_with("wal.")
        || name.starts_with("checkpoint.")
        || name.starts_with(".checkpoint.")
        || name.starts_with("canonical.")
        || name.starts_with("relational.")
        || name.starts_with("property-index.")
        || name.starts_with("source-scan.")
        || name.starts_with(".branch-")
        || name.starts_with("branch-bootstrap.")
        || name.starts_with("legacy-")
        || name.starts_with("hawdb.")
}

fn missing_probe() -> StorageProbe {
    StorageProbe {
        layout: StorageLayout::Missing,
        branches: Vec::new(),
        manifest_revision: None,
        compatibility: StorageCompatibility::Current,
    }
}

fn classify_manifest_revision(revision: u32) -> StorageCompatibility {
    if revision == CURRENT_MANIFEST_REVISION {
        StorageCompatibility::Current
    } else if (MIN_SUPPORTED_MANIFEST_REVISION..CURRENT_MANIFEST_REVISION).contains(&revision) {
        StorageCompatibility::WouldUpgrade {
            from: revision,
            to: CURRENT_MANIFEST_REVISION,
        }
    } else {
        StorageCompatibility::Unsupported {
            found: revision,
            supported: CURRENT_MANIFEST_REVISION,
        }
    }
}

fn aggregate_compatibility(branches: &[BranchStorageProbe]) -> StorageCompatibility {
    let mut unsupported_above: Option<u32> = None;
    let mut unsupported_below: Option<u32> = None;
    let mut oldest_upgrade_from: Option<u32> = None;
    for branch in branches {
        match branch.compatibility {
            StorageCompatibility::Unsupported { found, supported } => {
                if found > supported {
                    unsupported_above =
                        Some(unsupported_above.map_or(found, |best| best.max(found)));
                } else {
                    unsupported_below =
                        Some(unsupported_below.map_or(found, |best| best.min(found)));
                }
            }
            StorageCompatibility::WouldUpgrade { from, .. } => {
                oldest_upgrade_from =
                    Some(oldest_upgrade_from.map_or(from, |oldest| oldest.min(from)));
            }
            StorageCompatibility::Current => {}
        }
    }
    if let Some(found) = unsupported_above.or(unsupported_below) {
        StorageCompatibility::Unsupported {
            found,
            supported: CURRENT_MANIFEST_REVISION,
        }
    } else if let Some(from) = oldest_upgrade_from {
        StorageCompatibility::WouldUpgrade {
            from,
            to: CURRENT_MANIFEST_REVISION,
        }
    } else {
        StorageCompatibility::Current
    }
}

fn probe_legacy_root(manifest_path: &Path) -> Result<StorageProbe> {
    let bytes = read_bounded_regular_file(manifest_path, MAX_DURABLE_MANIFEST_BYTES)?;
    let revision = probe_manifest_bytes(&bytes)?;
    Ok(StorageProbe {
        layout: StorageLayout::Legacy,
        branches: Vec::new(),
        manifest_revision: Some(revision),
        compatibility: classify_manifest_revision(revision),
    })
}

enum BranchAttemptOutcome {
    Consistent(StorageProbe),
    Retry,
}

enum HeadReadOutcome {
    Head(branch_head::BranchHead),
    NotFound,
}

fn probe_branch_project(
    root: &Path,
    selector: ProjectSelector,
    #[cfg(test)] observer: &mut dyn FnMut(ProbeAfterRead),
) -> Result<StorageProbe> {
    for attempt in 0..MAX_CONCURRENT_PROBE_ATTEMPTS {
        let _ = attempt;
        match probe_branch_project_once(
            root,
            selector,
            #[cfg(test)]
            attempt,
            #[cfg(test)]
            observer,
        )? {
            BranchAttemptOutcome::Consistent(probe) => return Ok(probe),
            BranchAttemptOutcome::Retry => continue,
        }
    }
    Err(HawDBError::branch_busy(
        "storage version probe observed concurrent branch or catalog updates; retry",
    ))
}

fn probe_branch_project_once(
    root: &Path,
    selector: ProjectSelector,
    #[cfg(test)] attempt: usize,
    #[cfg(test)] observer: &mut dyn FnMut(ProbeAfterRead),
) -> Result<BranchAttemptOutcome> {
    let catalog = read_and_validate_catalog(root, selector)?;
    #[cfg(test)]
    observer(ProbeAfterRead::Catalog { attempt });

    let objects = ImmutableObjectStore::open_existing(
        root.join(BRANCHES_DIR).join("objects"),
        DEFAULT_MAX_OBJECT_BYTES,
    );
    let expected_project_bytes = selector.project_id().as_uuid().into_bytes();
    let branches_dir = root.join(BRANCHES_DIR);
    let mut branches = Vec::new();
    let mut observed_heads: Vec<(&branch_catalog::BranchRecord, PathBuf, ObjectReference)> =
        Vec::new();

    for record in &catalog.branches {
        if record.state != BranchState::Ready {
            continue;
        }
        let branch_uuid = record.id.as_uuid();
        let head_path = branches_dir
            .join(branch_uuid.to_string())
            .join(BRANCH_HEAD_FILE);
        let head = match read_and_validate_branch_head(&head_path, expected_project_bytes, record)?
        {
            HeadReadOutcome::Head(head) => head,
            HeadReadOutcome::NotFound => {
                if verify_missing_branch_head_is_concurrent(root, selector, record)? {
                    return Ok(BranchAttemptOutcome::Retry);
                }
                return Err(HawDBError::StorageIntegrity(format!(
                    "branch head is missing for branch {} ({branch_uuid})",
                    record.name.as_str()
                )));
            }
        };
        #[cfg(test)]
        observer(ProbeAfterRead::BranchHead {
            attempt,
            branch_id: branch_uuid,
        });

        let sealed_root_bytes = match objects.read(head.sealed_root) {
            Ok(bytes) => bytes,
            Err(error) if is_not_found_immutable_object_error(&error) => {
                if verify_missing_object_is_concurrent(
                    root,
                    selector,
                    expected_project_bytes,
                    record,
                    &head_path,
                    &head,
                )? {
                    return Ok(BranchAttemptOutcome::Retry);
                }
                return Err(map_immutable_object_error(error, "sealed root"));
            }
            Err(error) => return Err(map_immutable_object_error(error, "sealed root")),
        };
        #[cfg(test)]
        observer(ProbeAfterRead::SealedRoot {
            attempt,
            branch_id: branch_uuid,
        });

        let sealed_root = SealedRoot::decode(&sealed_root_bytes).map_err(|error| match error {
            crate::sealed_root::SealedRootError::UnsupportedFormat(format_error) => {
                HawDBError::UnsupportedStorageFormat(format_error)
            }
            other => HawDBError::StorageIntegrity(format!(
                "corrupt sealed root for branch {} ({branch_uuid}): {other}",
                record.name.as_str()
            )),
        })?;
        if sealed_root.durable_manifest.kind != ObjectKind::DurableManifest {
            return Err(HawDBError::StorageIntegrity(format!(
                "sealed root does not reference a durable manifest for branch {} ({branch_uuid})",
                record.name.as_str()
            )));
        }

        let manifest_bytes = match objects.read(sealed_root.durable_manifest) {
            Ok(bytes) => bytes,
            Err(error) if is_not_found_immutable_object_error(&error) => {
                if verify_missing_object_is_concurrent(
                    root,
                    selector,
                    expected_project_bytes,
                    record,
                    &head_path,
                    &head,
                )? {
                    return Ok(BranchAttemptOutcome::Retry);
                }
                return Err(map_immutable_object_error(error, "durable manifest"));
            }
            Err(error) => return Err(map_immutable_object_error(error, "durable manifest")),
        };
        #[cfg(test)]
        observer(ProbeAfterRead::DurableManifest {
            attempt,
            branch_id: branch_uuid,
        });

        let revision = probe_manifest_bytes(&manifest_bytes)?;
        branches.push(BranchStorageProbe {
            id: branch_uuid,
            name: record.name.as_str().to_string(),
            is_main: record.id == selector.main_branch_id(),
            manifest_revision: revision,
            compatibility: classify_manifest_revision(revision),
        });
        observed_heads.push((record, head_path, head.sealed_root));
    }

    if branches.is_empty() {
        return Err(HawDBError::StorageIntegrity(
            "branch project catalog contains no ready branches".into(),
        ));
    }

    // Re-read and identity-check the catalog and each observed branch head so
    // the returned probe represents a consistent observation rather than a
    // half-advanced snapshot taken across concurrent checkpoints or branch DDL.
    let fresh_catalog = read_and_validate_catalog(root, selector)?;
    if fresh_catalog != catalog {
        return Ok(BranchAttemptOutcome::Retry);
    }
    for (record, head_path, observed_sealed_root) in observed_heads {
        match read_and_validate_branch_head(&head_path, expected_project_bytes, record)? {
            HeadReadOutcome::NotFound => {
                if verify_missing_branch_head_is_concurrent(root, selector, record)? {
                    return Ok(BranchAttemptOutcome::Retry);
                }
                return Err(HawDBError::StorageIntegrity(format!(
                    "branch head is missing for branch {} ({})",
                    record.name.as_str(),
                    record.id.as_uuid()
                )));
            }
            HeadReadOutcome::Head(fresh_head) => {
                if fresh_head.sealed_root != observed_sealed_root {
                    return Ok(BranchAttemptOutcome::Retry);
                }
            }
        }
    }

    let manifest_revision = branches.iter().map(|branch| branch.manifest_revision).max();
    let compatibility = aggregate_compatibility(&branches);
    Ok(BranchAttemptOutcome::Consistent(StorageProbe {
        layout: StorageLayout::BranchProject,
        branches,
        manifest_revision,
        compatibility,
    }))
}

fn read_and_validate_catalog(
    root: &Path,
    selector: ProjectSelector,
) -> Result<branch_catalog::Catalog> {
    let catalog_path = branch_project::catalog_path(root);
    match fs::symlink_metadata(&catalog_path) {
        Ok(meta) if meta.file_type().is_file() => {}
        Ok(_) => {
            return Err(HawDBError::StorageIntegrity(format!(
                "branch catalog is not a regular file: {}",
                catalog_path.display()
            )));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(HawDBError::StorageIntegrity(format!(
                "branch catalog is missing: {}",
                catalog_path.display()
            )));
        }
        Err(error) => return Err(error.into()),
    }

    let catalog = branch_catalog::read_catalog(&catalog_path).map_err(|error| {
        if matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
        ) {
            HawDBError::StorageIntegrity(format!("corrupt or invalid branch catalog: {error}"))
        } else {
            HawDBError::from(error)
        }
    })?;

    validate_probed_catalog(selector, &catalog)?;
    Ok(catalog)
}

fn read_and_validate_branch_head(
    head_path: &Path,
    expected_project_bytes: [u8; 16],
    record: &branch_catalog::BranchRecord,
) -> Result<HeadReadOutcome> {
    let branch_uuid = record.id.as_uuid();
    match fs::symlink_metadata(head_path) {
        Ok(meta) if meta.file_type().is_file() => {}
        Ok(_) => {
            return Err(HawDBError::StorageIntegrity(format!(
                "branch head is not a regular file for branch {} ({branch_uuid})",
                record.name.as_str()
            )));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(HeadReadOutcome::NotFound);
        }
        Err(error) => return Err(error.into()),
    }

    let head = match branch_head::read_branch_head(head_path) {
        Ok(head) => head,
        Err(BranchHeadError::Io { ref source, .. }) if source.kind() == io::ErrorKind::NotFound => {
            return Ok(HeadReadOutcome::NotFound);
        }
        Err(error) => {
            return Err(map_branch_head_error(
                error,
                record.name.as_str(),
                branch_uuid,
            ));
        }
    };

    if head.project_id != expected_project_bytes || head.branch_id != branch_uuid.into_bytes() {
        return Err(HawDBError::StorageIntegrity(format!(
            "branch head identity does not match catalog for branch {} ({branch_uuid})",
            record.name.as_str()
        )));
    }
    if head.sealed_root.kind != ObjectKind::SealedRoot {
        return Err(HawDBError::StorageIntegrity(format!(
            "branch head does not reference a sealed root for branch {} ({branch_uuid})",
            record.name.as_str()
        )));
    }
    Ok(HeadReadOutcome::Head(head))
}

fn branch_still_ready_in_catalog(
    catalog: &branch_catalog::Catalog,
    branch_id: branch_catalog::BranchId,
) -> bool {
    catalog
        .branches
        .iter()
        .any(|branch| branch.id == branch_id && branch.state == BranchState::Ready)
}

fn verify_missing_branch_head_is_concurrent(
    root: &Path,
    selector: ProjectSelector,
    record: &branch_catalog::BranchRecord,
) -> Result<bool> {
    let fresh_catalog = read_and_validate_catalog(root, selector)?;
    Ok(!branch_still_ready_in_catalog(&fresh_catalog, record.id))
}

fn verify_missing_object_is_concurrent(
    root: &Path,
    selector: ProjectSelector,
    expected_project_bytes: [u8; 16],
    record: &branch_catalog::BranchRecord,
    head_path: &Path,
    observed_head: &branch_head::BranchHead,
) -> Result<bool> {
    let fresh_catalog = read_and_validate_catalog(root, selector)?;
    if !branch_still_ready_in_catalog(&fresh_catalog, record.id) {
        return Ok(true);
    }
    match read_and_validate_branch_head(head_path, expected_project_bytes, record)? {
        HeadReadOutcome::NotFound => {
            // Re-check the catalog once in case the branch was deleted between
            // reading fresh_catalog and opening head_path.
            let rechecked_catalog = read_and_validate_catalog(root, selector)?;
            Ok(!branch_still_ready_in_catalog(
                &rechecked_catalog,
                record.id,
            ))
        }
        HeadReadOutcome::Head(fresh_head) => {
            // Only an advanced sealed_root permits reclamation of the previously
            // observed sealed_root or its durable_manifest; if fresh_head still
            // points to the same sealed_root, the missing object is still live.
            Ok(fresh_head.sealed_root != observed_head.sealed_root)
        }
    }
}

fn is_not_found_immutable_object_error(error: &ImmutableObjectError) -> bool {
    matches!(
        error,
        ImmutableObjectError::Io { source, .. } if source.kind() == io::ErrorKind::NotFound
    )
}

fn validate_probed_catalog(
    selector: ProjectSelector,
    catalog: &branch_catalog::Catalog,
) -> Result<()> {
    if catalog.project_id != selector.project_id() {
        return Err(HawDBError::StorageIntegrity(
            "catalog project UUID differs from project selector".into(),
        ));
    }
    let main = catalog
        .branches
        .iter()
        .find(|branch| {
            branch.id == selector.main_branch_id()
                && branch.name.as_str() == "main"
                && branch.parent_id.is_none()
        })
        .ok_or_else(|| {
            HawDBError::StorageIntegrity("catalog main UUID differs from project selector".into())
        })?;
    if main.state != BranchState::Ready || main.base_root_digest.is_none() {
        return Err(HawDBError::StorageIntegrity(
            "project selector references an incomplete main branch".into(),
        ));
    }
    Ok(())
}

fn read_bounded_regular_file(path: &Path, max_bytes: u64) -> Result<Vec<u8>> {
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            HawDBError::StorageIntegrity(format!("storage manifest is missing: {}", path.display()))
        } else {
            HawDBError::from(error)
        }
    })?;
    if !metadata.file_type().is_file() {
        return Err(HawDBError::StorageIntegrity(format!(
            "storage manifest is not a regular file: {}",
            path.display()
        )));
    }
    if metadata.len() > max_bytes {
        return Err(HawDBError::StorageIntegrity(format!(
            "storage manifest exceeds byte limit ({} > {max_bytes}): {}",
            metadata.len(),
            path.display()
        )));
    }
    let capacity = usize::try_from(metadata.len()).map_err(|_| {
        HawDBError::StorageIntegrity(format!(
            "storage manifest size is not addressable: {}",
            path.display()
        ))
    })?;
    let mut bytes = Vec::with_capacity(capacity);
    let file = File::open(path)?;
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max_bytes {
        return Err(HawDBError::StorageIntegrity(format!(
            "storage manifest exceeds byte limit: {}",
            path.display()
        )));
    }
    Ok(bytes)
}

fn probe_manifest_bytes(bytes: &[u8]) -> Result<u32> {
    let text = std::str::from_utf8(bytes).map_err(|error| {
        HawDBError::StorageIntegrity(format!("durable manifest is not valid UTF-8: {error}"))
    })?;
    probe_manifest_revision(text)
}

fn map_branch_head_error(error: BranchHeadError, name: &str, id: Uuid) -> HawDBError {
    match error {
        BranchHeadError::UnsupportedFormat(format_error) => {
            HawDBError::UnsupportedStorageFormat(format_error)
        }
        BranchHeadError::Io { ref source, .. } if source.kind() == io::ErrorKind::NotFound => {
            HawDBError::StorageIntegrity(format!(
                "branch head is missing for branch {name} ({id}): {error}"
            ))
        }
        BranchHeadError::Io { .. } => HawDBError::from_storage_error(error),
        other => HawDBError::StorageIntegrity(format!(
            "corrupt branch head for branch {name} ({id}): {other}"
        )),
    }
}

fn map_immutable_object_error(error: ImmutableObjectError, kind_label: &str) -> HawDBError {
    match error {
        ImmutableObjectError::Io { ref source, .. } if source.kind() == io::ErrorKind::NotFound => {
            HawDBError::StorageIntegrity(format!(
                "referenced {kind_label} object is missing: {error}"
            ))
        }
        ImmutableObjectError::ExistingObjectCorrupt { .. }
        | ImmutableObjectError::ReferenceMismatch
        | ImmutableObjectError::InvalidFormatVersion
        | ImmutableObjectError::ObjectTooLarge { .. }
        | ImmutableObjectError::InvalidSealedRoot { .. } => {
            HawDBError::StorageIntegrity(format!("corrupt {kind_label} object: {error}"))
        }
        other => HawDBError::from_storage_error(other),
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod version_tests {
    use super::*;

    #[test]
    fn map_branch_head_error_preserves_unsupported_format() {
        let format_error = hawdb_core::StorageFormatError::UnsupportedVersion {
            format: hawdb_core::BRANCH_HEAD_FORMAT,
            found: 2,
            supported: 1,
        };
        assert_eq!(
            map_branch_head_error(
                BranchHeadError::UnsupportedFormat(format_error.clone()),
                "main",
                Uuid::from_bytes([1; 16])
            ),
            HawDBError::UnsupportedStorageFormat(format_error)
        );
    }
}
