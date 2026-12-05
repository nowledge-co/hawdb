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

//! Retirement of the legacy root-layout generation adopted by the branch
//! bootstrap (#2162).
//!
//! Bootstrap seals the legacy checkpoint into `main`'s initial sealed root;
//! its `checkpoint_bindings` name the consumed artifact files relative to the
//! project root. Once the project selector replaced the legacy manifest, no
//! reader opens those root files: admission mounts the bound objects from
//! `branches/objects`, the legacy decoder refuses the selector, and a damaged
//! selector or catalog never falls back to the legacy layout. They are only a
//! second link to the bootstrap closure, so they are removed after the
//! selector is durable. Reclamation keeps `main`'s bootstrap root, and with it
//! this list of names, until none of them remains.
//!
//! Retirement never fails a database open. Its outcome is recorded in a
//! [`LegacyBootstrapRetirementReport`] (#2170), and a reclamation pass reports
//! how many such files still keep the bootstrap root retained
//! (`BranchReclamationReport::legacy_bootstrap_files_pending`).

use crate::artifact_files::storage_generation_for_file;
use crate::branch_catalog::Catalog;
use crate::file_descriptors::FileOpenContext;
use crate::file_io::{self as fs, SourceDirectory};
use crate::immutable_object::ImmutableObjectStore;
use crate::sealed_root::SealedRoot;
use hawdb_core::{HawDBError, Result};
use std::io;
use std::path::{Component, Path};

/// The last error a legacy bootstrap retirement pass recorded (#2170).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyBootstrapRetirementError {
    /// Stable HawDB error code of the failure, as [`HawDBError::code`]
    /// reports it: for example `storage_permission_denied` for a denied
    /// unlink or `storage_file_in_use` for a Windows sharing or lock
    /// violation.
    pub code: &'static str,
    /// The native OS error code, when the failure carried one (read through
    /// any path label with `hawdb_core::error::native_os_error`).
    pub native_os_error: Option<i32>,
    /// Human-readable diagnostic; not a stable interface.
    pub message: String,
}

impl LegacyBootstrapRetirementError {
    pub(crate) fn from_io(error: io::Error) -> Self {
        let native_os_error = hawdb_core::error::native_os_error(&error);
        let message = error.to_string();
        Self {
            code: HawDBError::from_storage_error(error).code(),
            native_os_error,
            message,
        }
    }

    pub(crate) fn from_error(error: &HawDBError) -> Self {
        let mut native_os_error = None;
        let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
        while let Some(cause) = current {
            if let Some(native) = cause
                .downcast_ref::<io::Error>()
                .and_then(hawdb_core::error::native_os_error)
            {
                native_os_error = Some(native);
                break;
            }
            current = cause.source();
        }
        Self {
            code: error.code(),
            native_os_error,
            message: error.to_string(),
        }
    }
}

/// Outcome of one writable-open pass that unlinks the legacy root-layout
/// files adopted by `main`'s bootstrap (#2162, #2170).
///
/// A failure never fails the open: it is recorded here, the remaining files
/// are retried by the next writable open, and reclamation keeps `main`'s
/// bootstrap root (one full copy of the adopted generation) while any of
/// them remains. `pending_files == 0` with `last_error == None` means nothing
/// is left; a `last_error` with `pending_files == 0` and nothing removed can
/// also mean the pass could not inventory the files at all.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LegacyBootstrapRetirementReport {
    /// Legacy root files unlinked by this pass.
    pub removed_files: u64,
    /// Legacy root files known to remain linked after this pass, including
    /// those whose unlink failed. Each keeps the bootstrap root retained.
    pub pending_files: u64,
    /// Unlink attempts that failed in this pass. The pass keeps trying the
    /// other files after one fails.
    pub failed_files: u64,
    /// The last failure this pass recorded: reading the bootstrap root or
    /// the project root, a directory synchronization, or an unlink.
    pub last_error: Option<LegacyBootstrapRetirementError>,
}

impl LegacyBootstrapRetirementReport {
    pub(crate) fn failed(error: LegacyBootstrapRetirementError) -> Self {
        Self {
            last_error: Some(error),
            ..Self::default()
        }
    }
}

/// Names of the legacy root-layout artifacts of `root` that are still linked
/// at `project_root`. Only single-component, generation-numbered artifact
/// names naming a regular file of the bound object's length qualify; anything
/// else at the project root (selector, bootstrap intent, locks, `branches/`)
/// is never selected.
pub(crate) fn remaining_legacy_artifacts(
    project_root: &Path,
    root: &SealedRoot,
) -> io::Result<Vec<String>> {
    let mut remaining = Vec::new();
    for binding in &root.checkpoint_bindings {
        let relative = Path::new(&binding.relative_path);
        let mut components = relative.components();
        let (Some(Component::Normal(name)), None) = (components.next(), components.next()) else {
            continue;
        };
        let Some(name) = name
            .to_str()
            .filter(|name| storage_generation_for_file(name).is_some())
        else {
            continue;
        };
        match fs::symlink_metadata(project_root.join(name)) {
            Ok(metadata)
                if metadata.file_type().is_file()
                    && metadata.len() == binding.reference.byte_length =>
            {
                remaining.push(name.to_owned());
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(remaining)
}

/// Main's bootstrap sealed root, or `None` once reclamation removed it.
fn bootstrap_root(objects: &ImmutableObjectStore, digest: [u8; 32]) -> Result<Option<SealedRoot>> {
    let Some(reference) =
        objects.sealed_root_by_digest(hawdb_integrity::Sha256Digest::from_bytes(digest))?
    else {
        return Ok(None);
    };
    let bytes = objects
        .read(reference)
        .map_err(HawDBError::from_storage_error)?;
    SealedRoot::decode(&bytes)
        .map(Some)
        .map_err(HawDBError::from_storage_error)
}

/// Removes the legacy root-layout artifacts adopted by the bootstrap of a
/// published branch project and reports the outcome; it never fails.
///
/// Every unlink goes through the held project directory `directory`, never
/// through a pathname. That directory is synchronized first, so the selector
/// that replaced the legacy manifest is durable before any legacy file
/// disappears (if this fails nothing is unlinked), and again afterwards. A
/// failed unlink is counted and the remaining files are still tried. The
/// operation is idempotent: an interrupted or failed pass leaves the
/// remainder for the next writable open, and an already reclaimed bootstrap
/// root means there is nothing left.
pub(crate) fn retire_legacy_bootstrap_artifacts(
    project_root: &Path,
    directory: &SourceDirectory,
    context: &FileOpenContext,
    catalog: &Catalog,
) -> LegacyBootstrapRetirementReport {
    let Some(digest) = catalog
        .branches
        .iter()
        .find(|record| record.parent_id.is_none())
        .and_then(|main| main.base_root_digest)
    else {
        return LegacyBootstrapRetirementReport::default();
    };
    let objects = ImmutableObjectStore::open_existing(
        project_root.join("branches").join("objects"),
        crate::immutable_object::DEFAULT_MAX_OBJECT_BYTES,
    );
    let root = match bootstrap_root(&objects, digest) {
        Ok(Some(root)) => root,
        Ok(None) => return LegacyBootstrapRetirementReport::default(),
        Err(error) => {
            return LegacyBootstrapRetirementReport::failed(
                LegacyBootstrapRetirementError::from_error(&error),
            )
        }
    };
    let remaining = match remaining_legacy_artifacts(project_root, &root) {
        Ok(remaining) => remaining,
        Err(error) => {
            return LegacyBootstrapRetirementReport::failed(
                LegacyBootstrapRetirementError::from_io(error),
            )
        }
    };
    let mut report = LegacyBootstrapRetirementReport {
        pending_files: remaining.len() as u64,
        ..LegacyBootstrapRetirementReport::default()
    };
    if remaining.is_empty() {
        return report;
    }
    if let Err(error) = directory.sync(context) {
        report.last_error = Some(LegacyBootstrapRetirementError::from_io(error));
        return report;
    }
    for name in &remaining {
        match directory.remove_child(context, name) {
            Ok(()) => {
                report.removed_files += 1;
                report.pending_files -= 1;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => report.pending_files -= 1,
            Err(error) => {
                report.failed_files += 1;
                report.last_error = Some(LegacyBootstrapRetirementError::from_io(error));
            }
        }
    }
    if let Err(error) = directory.sync(context) {
        report.last_error = Some(LegacyBootstrapRetirementError::from_io(error));
    }
    report
}

/// Why reclamation keeps or releases `main`'s own bootstrap root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MainBaseRootRetention {
    /// No legacy root file remains (and the project root was synchronized),
    /// or the root is already gone.
    Released,
    /// This many adopted legacy root files are still linked.
    LegacyFiles(u64),
    /// The root is unreadable; the sweep reports its damage.
    Unreadable,
}

/// Whether reclamation may stop retaining `main`'s own bootstrap root
/// (`base_root_digest`) after `main`'s head selected another root (at
/// physical generation 1 admission binds head and base). The root must be
/// readable and none of its legacy root-layout artifacts may remain; the
/// project root is synchronized before the root is given up so a power loss
/// cannot resurrect a legacy file whose name list was reclaimed. A root that
/// is already gone needs no retention, and its absence is not an integrity
/// error: only the catalog still names it.
pub(crate) fn main_base_root_retention(
    project_root: &Path,
    objects: &ImmutableObjectStore,
    base_digest: [u8; 32],
) -> io::Result<MainBaseRootRetention> {
    let root = match bootstrap_root(objects, base_digest) {
        Ok(Some(root)) => root,
        Ok(None) => return Ok(MainBaseRootRetention::Released),
        Err(_) => return Ok(MainBaseRootRetention::Unreadable),
    };
    let remaining = remaining_legacy_artifacts(project_root, &root)?.len() as u64;
    if remaining > 0 {
        return Ok(MainBaseRootRetention::LegacyFiles(remaining));
    }
    crate::durability::sync_directory(project_root)?;
    Ok(MainBaseRootRetention::Released)
}
