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

//! The one size limit of the active out-of-core manifest (#2117).
//!
//! The manifest lists every segment and mutation run, so it grows with the
//! segment count. Readers admit at most [`MAX_OUT_OF_CORE_MANIFEST_BYTES`];
//! publication refuses a manifest above the same limit before writing
//! anything, so a published generation always stays readable. Both sides
//! report the typed `SearchProjectionRebuildRequired`, never `Storage`: the
//! files are intact, the projection has outgrown the limit.

use super::{MAX_OUT_OF_CORE_MANIFEST_BYTES, OUT_OF_CORE_MANIFEST_FILE};
use crate::error::{HawDBError, Result};
use hawdb_core::SearchProjectionRebuildReason;
use std::path::Path;

/// The manifest limit of the projection rooted at `root`.
pub(crate) fn limit_bytes(root: Option<&Path>) -> u64 {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(limit) = test_override::limit(root) {
        return limit;
    }
    #[cfg(not(any(test, feature = "test-support")))]
    let _ = root;
    MAX_OUT_OF_CORE_MANIFEST_BYTES
}

/// Refuses publishing an active manifest of `manifest_bytes` under `root`.
/// Called before anything of the generation becomes visible.
pub(crate) fn admit_publication(root: &Path, manifest_bytes: u64) -> Result<()> {
    let limit = limit_bytes(Some(root));
    if manifest_bytes <= limit {
        return Ok(());
    }
    Err(error(
        Some(root),
        manifest_bytes,
        limit,
        format!(
            "publishing would make the active manifest of search projection {} {manifest_bytes} bytes, over the {limit}-byte manifest limit (it lists every segment and mutation run); nothing was published and the current generation stays readable; rebuild the search projection from the graph (a segment compaction that shrinks the manifest below the limit also lets publication continue)",
            root.display()
        ),
    ))
}

/// Refuses reading an active manifest of `manifest_bytes` at `path`. Other
/// files are left to their own read bound.
pub(crate) fn admit_read(path: &Path, manifest_bytes: u64) -> Result<()> {
    if path.file_name() != Some(OUT_OF_CORE_MANIFEST_FILE.as_ref()) {
        return Ok(());
    }
    let root = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    admit_read_at(root, manifest_bytes)
}

/// [`admit_read`] for an already opened active manifest of a known root.
pub(crate) fn admit_read_at(root: Option<&Path>, manifest_bytes: u64) -> Result<()> {
    let limit = limit_bytes(root);
    if manifest_bytes <= limit {
        return Ok(());
    }
    let projection = root.map_or_else(String::new, |root| format!(" {}", root.display()));
    Err(error(
        root,
        manifest_bytes,
        limit,
        format!(
            "the active manifest of search projection{projection} is {manifest_bytes} bytes, over the {limit}-byte manifest limit (it lists every segment and mutation run); its files are intact, not corrupt; rebuild the search projection from the graph"
        ),
    ))
}

fn error(
    root: Option<&Path>,
    manifest_bytes: u64,
    limit_bytes: u64,
    message: String,
) -> HawDBError {
    HawDBError::SearchProjectionRebuildRequired {
        reason: SearchProjectionRebuildReason::ManifestLimitExceeded {
            manifest_bytes,
            limit_bytes,
        },
        projection: root.map(Path::to_path_buf),
        message,
    }
}

/// Lowered limits for test roots. Compiled only for this crate's tests and
/// the `test-support` feature, never into release builds.
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod test_override {
    use crate::error::Result;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    static OVERRIDES: Mutex<Vec<(PathBuf, u64)>> = Mutex::new(Vec::new());
    static OVERRIDE_COUNT: AtomicUsize = AtomicUsize::new(0);

    pub(super) fn limit(root: Option<&Path>) -> Option<u64> {
        if OVERRIDE_COUNT.load(Ordering::Acquire) == 0 {
            return None;
        }
        let root = hawdb_storage::file_io::canonicalize(root?).ok()?;
        OVERRIDES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .rev()
            .find(|(path, _)| *path == root)
            .map(|(_, limit)| *limit)
    }

    /// Lowers the manifest limit of one projection root until dropped, so
    /// tests can reach it with a handful of segments. Test support, not API:
    /// the production limit is fixed.
    #[must_use = "the override ends when the guard drops"]
    pub struct SearchManifestLimitOverride {
        root: PathBuf,
    }

    pub fn override_out_of_core_manifest_limit_for_tests(
        root: &Path,
        limit_bytes: u64,
    ) -> Result<SearchManifestLimitOverride> {
        let root = hawdb_storage::file_io::canonicalize(root)?;
        OVERRIDES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((root.clone(), limit_bytes));
        OVERRIDE_COUNT.fetch_add(1, Ordering::AcqRel);
        Ok(SearchManifestLimitOverride { root })
    }

    impl Drop for SearchManifestLimitOverride {
        fn drop(&mut self) {
            let mut overrides = OVERRIDES
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(position) = overrides.iter().rposition(|(path, _)| *path == self.root) {
                overrides.remove(position);
                OVERRIDE_COUNT.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }
}
