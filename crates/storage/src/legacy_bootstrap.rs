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
//! selector is durable and writable main data admission succeeds. Metadata-only
//! opens and format refusals must not retire evidence. Reclamation keeps
//! `main`'s bootstrap root, and with it this list of names, until none remains.

use crate::artifact_files::storage_generation_for_file;
use crate::branch_catalog::Catalog;
use crate::file_io as fs;
use crate::immutable_object::ImmutableObjectStore;
use crate::sealed_root::SealedRoot;
use hawdb_core::{HawDBError, Result};
use std::io;
use std::path::{Component, Path, PathBuf};

/// Legacy root-layout artifacts of `root` that are still linked at
/// `project_root`. Only single-component, generation-numbered artifact names
/// naming a regular file of the bound object's length qualify; anything else
/// at the project root (selector, bootstrap intent, locks, `branches/`) is
/// never selected.
pub(crate) fn remaining_legacy_artifacts(
    project_root: &Path,
    root: &SealedRoot,
) -> io::Result<Vec<PathBuf>> {
    let mut remaining = Vec::new();
    for binding in &root.checkpoint_bindings {
        let relative = Path::new(&binding.relative_path);
        let mut components = relative.components();
        let (Some(Component::Normal(name)), None) = (components.next(), components.next()) else {
            continue;
        };
        if name
            .to_str()
            .and_then(storage_generation_for_file)
            .is_none()
        {
            continue;
        }
        let path = project_root.join(relative);
        match fs::symlink_metadata(&path) {
            Ok(metadata)
                if metadata.file_type().is_file()
                    && metadata.len() == binding.reference.byte_length =>
            {
                remaining.push(path);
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
/// published branch project and returns how many links were removed.
///
/// The project root directory is synchronized first, so the selector that
/// replaced the legacy manifest is durable before any legacy file
/// disappears, and again afterwards. The operation is idempotent: an
/// interrupted or failed pass leaves the remainder for the next writable
/// data admission, and an already reclaimed bootstrap root means there is
/// nothing left. The caller must have admitted main successfully before calling.
pub(crate) fn retire_legacy_bootstrap_artifacts(
    project_root: &Path,
    catalog: &Catalog,
) -> Result<usize> {
    let Some(digest) = catalog
        .branches
        .iter()
        .find(|record| record.parent_id.is_none())
        .and_then(|main| main.base_root_digest)
    else {
        return Ok(0);
    };
    let objects = ImmutableObjectStore::open_existing(
        project_root.join("branches").join("objects"),
        crate::immutable_object::DEFAULT_MAX_OBJECT_BYTES,
    );
    let Some(root) = bootstrap_root(&objects, digest)? else {
        return Ok(0);
    };
    let remaining = remaining_legacy_artifacts(project_root, &root)?;
    if remaining.is_empty() {
        return Ok(0);
    }
    crate::durability::sync_directory(project_root)?;
    let mut removed = 0;
    for path in remaining {
        match fs::remove_file(&path) {
            Ok(()) => removed += 1,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    crate::durability::sync_directory(project_root)?;
    Ok(removed)
}

/// Whether reclamation may stop retaining `main`'s own bootstrap root
/// (`base_root_digest`) after `main`'s head selected another root (at
/// physical generation 1 admission binds head and base). The root must be
/// readable and none of its legacy root-layout artifacts may remain; the
/// project root is synchronized before the root is given up so a power loss
/// cannot resurrect a legacy file whose name list was reclaimed. A root that
/// is already gone needs no retention, and its absence is not an integrity
/// error: only the catalog still names it.
pub(crate) fn main_base_root_released(
    project_root: &Path,
    objects: &ImmutableObjectStore,
    base_digest: [u8; 32],
) -> io::Result<bool> {
    let root = match bootstrap_root(objects, base_digest) {
        Ok(Some(root)) => root,
        Ok(None) => return Ok(true),
        // Retain an unreadable root: the sweep reports its damage.
        Err(_) => return Ok(false),
    };
    if !remaining_legacy_artifacts(project_root, &root)?.is_empty() {
        return Ok(false);
    }
    crate::durability::sync_directory(project_root)?;
    Ok(true)
}
