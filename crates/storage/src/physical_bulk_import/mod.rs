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

//! Offline physical bulk generation builder for empty HawDB databases.
//!
//! Constructs generation-1 physical storage artifacts directly without WAL
//! replay, live relational overlays, Graph Delta accumulation, or intermediate
//! checkpoints. The emitted artifacts use the exact on-disk format of a normal
//! generation-1 checkpoint so standard [`crate::store::GraphStore`] /
//! `hawdb::Database` / `hawdb::EmbeddedStore` open and serve the resulting
//! database with zero format changes.
//!
//! Relational and graph physical writers touch completely disjoint files under
//! the staging directory and can run concurrently on separate threads before
//! [`PhysicalBulkImportSealer::seal`] publishes `checkpoint.1.hawdb`,
//! `wal.1.hawdb`, and `manifest.hawdb` last.

mod graph;
mod relational;
mod sealer;

pub use graph::{GraphBulkOutput, GraphBulkWriter};
pub use relational::{
    PresortedTableBulkWriter, RelationalBulkOutput, RelationalBulkWriter, UnorderedTableBulkWriter,
};
pub use sealer::PhysicalBulkImportSealer;

use crate::artifact_files::MANIFEST_FILE;
use crate::derived_repair::DerivedArtifactBuildConfig;
use crate::durability::{durable_replace_file_retrying, replace_file_without_dir_sync};
use crate::durable_manifest::DurableManifest;
use crate::file_io::{self as fs, File, SourceDirectory};
use crate::native_file_identity::NativeIdentity;
use crate::ownership::{DatabaseDirectoryLease, DATABASE_DIRECTORY_LOCK_FILE};
use crate::relational::{
    RelationalIndexShadowConfig, RelationalOverflowConfig, RelationalOverflowPublicationConfig,
    RelationalRowPagePublicationConfig, RelationalState,
};
use hawdb_core::{Catalog, HawDBError, Result, Uuid};
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub(crate) const BULK_IMPORT_GENERATION: u64 = 1;
pub(crate) const BULK_IMPORT_COMMIT_EPOCH: u64 = 1;
pub const DEFAULT_RELATIONAL_SORT_MEMORY_BYTES: usize = 32 * 1024 * 1024;
pub const DEFAULT_GRAPH_UNIQUE_MEMORY_BYTES: usize = 32 * 1024 * 1024;

static STAGING_SEQUENCE: AtomicU64 = AtomicU64::new(1);

/// Configuration for an offline physical bulk import session.
#[derive(Debug, Clone)]
pub struct PhysicalBulkImportOptions {
    /// Bounded working memory for external PK sorting of unordered relational
    /// table streams (defaults to 32 MiB).
    pub relational_sort_memory_bytes: NonZeroUsize,
    /// Bounded working memory for external spill/merge verification of graph
    /// `UNIQUE` constraints on nodes and relationships (defaults to 32 MiB).
    pub graph_unique_memory_bytes: NonZeroUsize,
    /// Overflow threshold and Zstd compression configuration for large
    /// relational `TEXT`/`BYTEA` values.
    pub overflow_config: RelationalOverflowConfig,
    /// Overflow artifact publication limits.
    pub overflow_publication_config: RelationalOverflowPublicationConfig,
    /// Row-page packing and root artifact configuration.
    pub row_page_config: RelationalRowPagePublicationConfig,
    /// Bottom-up relational B-tree index builder configuration.
    pub index_shadow_config: RelationalIndexShadowConfig,
    /// Graph canonical adjacency and persistent property projection settings.
    pub derived_artifact_config: DerivedArtifactBuildConfig,
    /// When `true` (default), verifies every relational foreign key against the
    /// built parent primary/unique indexes before publishing `manifest.hawdb`.
    pub validate_foreign_keys: bool,
    /// Optional source fingerprint persisted in `checkpoint.1.hawdb`.
    pub initial_import_source_fingerprint: Option<String>,
    /// Optional explicit database identity UUID persisted in `checkpoint.1.hawdb`
    /// so a parallel Search out-of-core generation can bind to the exact same
    /// identity before `seal()`. When `None`, a fresh deterministic-free UUID
    /// is generated on session creation.
    pub search_projection_database_identity: Option<Uuid>,
}

impl Default for PhysicalBulkImportOptions {
    fn default() -> Self {
        let index_shadow_config = RelationalIndexShadowConfig {
            max_sort_memory_bytes: NonZeroUsize::new(DEFAULT_RELATIONAL_SORT_MEMORY_BYTES)
                .expect("default sort memory is non-zero"),
            ..RelationalIndexShadowConfig::default()
        };
        Self {
            relational_sort_memory_bytes: NonZeroUsize::new(DEFAULT_RELATIONAL_SORT_MEMORY_BYTES)
                .expect("default sort memory is non-zero"),
            graph_unique_memory_bytes: NonZeroUsize::new(DEFAULT_GRAPH_UNIQUE_MEMORY_BYTES)
                .expect("default graph unique memory is non-zero"),
            overflow_config: RelationalOverflowConfig::default(),
            overflow_publication_config: RelationalOverflowPublicationConfig::default(),
            row_page_config: RelationalRowPagePublicationConfig::default(),
            index_shadow_config,
            derived_artifact_config: DerivedArtifactBuildConfig::default(),
            validate_foreign_keys: true,
            initial_import_source_fingerprint: None,
            search_projection_database_identity: None,
        }
    }
}

/// Per-table streaming summary and order-independent integrity digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalTableImportSummary {
    pub row_count: u64,
    pub page_count: u64,
    pub order_independent_digest: Sha256Digest,
}

/// Graph streaming summary and order-independent integrity digests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalGraphImportSummary {
    pub total_nodes: u64,
    pub total_relationships: u64,
    pub nodes_by_label: BTreeMap<String, u64>,
    pub relationships_by_type: BTreeMap<String, u64>,
    pub node_digest: Sha256Digest,
    pub relationship_digest: Sha256Digest,
}

/// Complete report returned after generation-1 physical publication succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalBulkImportReport {
    pub generation: u64,
    pub commit_epoch: u64,
    pub database_identity: Uuid,
    pub relational_tables: BTreeMap<String, PhysicalTableImportSummary>,
    pub graph: PhysicalGraphImportSummary,
    pub overflow_extent_count: u64,
    pub overflow_extent_bytes: u64,
    pub index_root_count: usize,
}

/// Order-independent, multiset-sensitive 256-bit streaming digest accumulator.
///
/// Sums each entry's 256-bit SHA-256 hash as four wrapping `u64` lanes and
/// folds the final lanes and entry count through SHA-256 so two streams with
/// identical multisets of entries produce identical digests regardless of order
/// while remaining sensitive to duplicate multiplicity. This is a
/// non-adversarial integrity accumulator for accidental corruption or
/// missing/extra-row detection rather than an adversarial collision-resistant
/// multiset hash.
#[derive(Debug, Clone, Copy, Default)]
pub struct OrderIndependentDigest {
    lanes: [u64; 4],
    count: u64,
}

impl OrderIndependentDigest {
    pub fn add_digest(&mut self, entry: Sha256Digest) {
        let bytes = entry.as_bytes();
        for (index, lane) in self.lanes.iter_mut().enumerate() {
            let start = index * 8;
            let word = u64::from_le_bytes(
                bytes[start..start + 8]
                    .try_into()
                    .expect("sha256 has 4 u64 lanes"),
            );
            *lane = lane.wrapping_add(word);
        }
        self.count = self.count.wrapping_add(1);
    }

    pub fn add_bytes(&mut self, payload: &[u8]) {
        let mut hasher = IntegrityHasher::new();
        hasher.update(payload);
        self.add_digest(hasher.finish().sha256);
    }

    pub fn finish(self) -> Sha256Digest {
        let mut hasher = IntegrityHasher::new();
        hasher.update(b"HAWDB_BULK_OIG_V1");
        hasher.update(&self.count.to_le_bytes());
        for lane in self.lanes {
            hasher.update(&lane.to_le_bytes());
        }
        hasher.finish().sha256
    }
}

/// Staging directory ownership guaranteeing atomic publication, native
/// directory-identity custody, shared writer drop-order safety, exclusive
/// directory locking for pre-existing empty targets, and session-scoped abort
/// cleanup that only ever removes verified session-created artifacts and never
/// touches unrelated files or replacement directories.
#[derive(Debug)]
pub(crate) struct PhysicalBulkImportStage {
    target_dir: PathBuf,
    staging_dir: PathBuf,
    rename_on_publish: bool,
    cleanup_armed: AtomicBool,
    captured_staging_dir: Arc<SourceDirectory>,
    captured_parent_dir: Option<(SourceDirectory, String)>,
    created_files: Mutex<BTreeMap<String, NativeIdentity>>,
    session_subdirs: Mutex<BTreeMap<String, Arc<SourceDirectory>>>,
    // Declared last so `PhysicalBulkImportStage::drop` cleans up session-owned
    // artifacts through the captured directory before releasing the lock.
    _lease: Option<DatabaseDirectoryLease>,
}

/// RAII custody for one temporary scratch file created inside a captured
/// session scratch subdirectory (`.bulk-sort-runs` or `.bulk-graph-unique`).
///
/// Every read and unlink goes through the captured `SourceDirectory` handle
/// after verifying both directory and native file identity; replacements are
/// never opened or deleted.
pub(crate) struct ScratchFileCustody {
    stage: Arc<PhysicalBulkImportStage>,
    subdir_name: String,
    dir: Arc<SourceDirectory>,
    file_name: String,
    identity: NativeIdentity,
}

impl ScratchFileCustody {
    /// Opens this scratch file for reading through its captured directory
    /// handle after verifying that neither the staging directory, the scratch
    /// subdirectory, nor the file itself changed native identity.
    pub(crate) fn open_read(&self) -> Result<File> {
        self.stage
            .verify_session_subdir(&self.subdir_name, &self.dir)?;
        let context = self.dir.operation_context();
        let file = self
            .dir
            .open_child(&context, &self.file_name)
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "failed to open bulk scratch file {}/{}: {error}",
                        self.subdir_name, self.file_name
                    ))
                })
            })?;
        let observed = file.with_native(crate::native_file_identity::of_file)?;
        if observed != self.identity {
            return Err(HawDBError::Storage(format!(
                "bulk scratch file {}/{} changed native identity",
                self.subdir_name, self.file_name
            )));
        }
        Ok(file)
    }
}

impl Drop for ScratchFileCustody {
    fn drop(&mut self) {
        if !self
            .stage
            .is_session_subdir_intact(&self.subdir_name, &self.dir)
        {
            return;
        }
        let _ = remove_verified_child(&self.dir, &self.file_name, self.identity);
    }
}

const MAX_STAGING_DIR_ATTEMPTS: usize = 64;

fn directory_is_empty_for_bulk_import(dir: &Path) -> Result<bool> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let is_lock_file = entry.file_name() == OsStr::new(DATABASE_DIRECTORY_LOCK_FILE)
            && entry.file_type()?.is_file();
        if !is_lock_file {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn with_tmp_extension(name: &str) -> String {
    let mut path = PathBuf::from(name);
    path.set_extension("hawdb.tmp");
    path.to_string_lossy().into_owned()
}

/// Unlinks `name` inside the captured directory `dir` ONLY if `name` still
/// resolves (without following symlinks) to a regular file with native
/// identity `expected`.
pub(crate) fn remove_verified_child(
    dir: &SourceDirectory,
    name: &str,
    expected: NativeIdentity,
) -> bool {
    let context = dir.operation_context();
    let Ok(opened) = dir.open_child(&context, name) else {
        return false;
    };
    let matches = matches!(
        opened.with_native(crate::native_file_identity::of_file),
        Ok(id) if id == expected
    );
    // Close handle before unlinking (required on Windows).
    drop(opened);
    if !matches {
        return false;
    }
    dir.remove_child(&context, name).is_ok()
}

/// Verifies that `dir_path` still binds to `dir`, then unlinks `name` ONLY if
/// its native identity matches `expected`.
pub(crate) fn remove_verified_child_at(
    dir: &SourceDirectory,
    dir_path: &Path,
    name: &str,
    expected: NativeIdentity,
) -> bool {
    if !matches!(dir.matches_namespace(dir_path), Ok(true)) {
        return false;
    }
    remove_verified_child(dir, name, expected)
}

impl PhysicalBulkImportStage {
    pub(crate) fn create(target_dir: &Path) -> Result<Arc<Self>> {
        if target_dir.as_os_str().is_empty() {
            return Err(HawDBError::Storage(
                "physical bulk import target directory must not be empty".to_string(),
            ));
        }
        let Some(base_name_os) = target_dir.file_name() else {
            return Err(HawDBError::Storage(format!(
                "physical bulk import target {} must name a directory",
                target_dir.display()
            )));
        };
        match fs::symlink_metadata(target_dir) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() {
                    return Err(HawDBError::Storage(format!(
                        "physical bulk import target {} must not be a symlink",
                        target_dir.display()
                    )));
                }
                if !metadata.is_dir() {
                    return Err(HawDBError::Storage(format!(
                        "physical bulk import target {} exists and is not a directory",
                        target_dir.display()
                    )));
                }
                // Check emptiness before acquiring a lease so a non-empty
                // directory is rejected without creating a lock sidecar.
                if !directory_is_empty_for_bulk_import(target_dir)? {
                    return Err(HawDBError::Storage(format!(
                        "physical bulk import target directory {} is not empty",
                        target_dir.display()
                    )));
                }
                let lease = DatabaseDirectoryLease::acquire(target_dir).map_err(|error| {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Storage(format!(
                            "physical bulk import failed to lock target directory {}: {error}",
                            target_dir.display()
                        ))
                    })
                })?;
                // Re-verify emptiness under the exclusive directory lease to
                // close the TOCTOU window.
                if !directory_is_empty_for_bulk_import(target_dir)? {
                    return Err(HawDBError::Storage(format!(
                        "physical bulk import target directory {} is not empty",
                        target_dir.display()
                    )));
                }
                let captured_staging = Arc::new(
                    lease
                        .captured_directory()
                        .duplicate(&lease.captured_directory().operation_context())?,
                );
                Ok(Arc::new(Self {
                    target_dir: target_dir.to_path_buf(),
                    staging_dir: target_dir.to_path_buf(),
                    rename_on_publish: false,
                    cleanup_armed: AtomicBool::new(true),
                    captured_staging_dir: captured_staging,
                    captured_parent_dir: None,
                    created_files: Mutex::new(BTreeMap::new()),
                    session_subdirs: Mutex::new(BTreeMap::new()),
                    _lease: Some(lease),
                }))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let parent = target_dir
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."));
                fs::create_dir_all(parent)?;
                let captured_parent = SourceDirectory::capture_for_path(parent)?;
                let parent_context = captured_parent.operation_context();
                let base_name = base_name_os.to_string_lossy();
                let pid = std::process::id();
                let mut created_staging = None;
                for _ in 0..MAX_STAGING_DIR_ATTEMPTS {
                    let nanos = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0u128, |elapsed| elapsed.as_nanos());
                    let seq = STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
                    let candidate_name = format!(".{base_name}.bulk-stage.{pid}.{nanos}.{seq}");
                    match captured_parent.create_directory_new(&parent_context, &candidate_name) {
                        Ok(()) => {
                            let captured_staging =
                                captured_parent.open_directory(&parent_context, &candidate_name)?;
                            created_staging = Some((
                                parent.join(&candidate_name),
                                candidate_name,
                                captured_staging,
                            ));
                            break;
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                        Err(error) => return Err(error.into()),
                    }
                }
                let (staging_dir, staging_name, captured_staging) = created_staging.ok_or_else(
                    || {
                        HawDBError::Storage(format!(
                            "physical bulk import could not allocate a unique staging directory under {}",
                            parent.display()
                        ))
                    },
                )?;
                Ok(Arc::new(Self {
                    target_dir: target_dir.to_path_buf(),
                    staging_dir,
                    rename_on_publish: true,
                    cleanup_armed: AtomicBool::new(true),
                    captured_staging_dir: Arc::new(captured_staging),
                    captured_parent_dir: Some((captured_parent, staging_name)),
                    created_files: Mutex::new(BTreeMap::new()),
                    session_subdirs: Mutex::new(BTreeMap::new()),
                    _lease: None,
                }))
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    pub(crate) fn captured_dir_arc(&self) -> Arc<SourceDirectory> {
        Arc::clone(&self.captured_staging_dir)
    }

    pub(crate) fn verify_staging_custody(&self) -> Result<()> {
        if !self
            .captured_staging_dir
            .matches_namespace(&self.staging_dir)?
        {
            return Err(HawDBError::Storage(format!(
                "physical bulk import staging directory {} changed identity",
                self.staging_dir.display()
            )));
        }
        Ok(())
    }

    /// Fails closed if `staging_dir` changed identity or any listed filename
    /// already exists (as a file, symlink, or directory) in the captured
    /// staging directory before our writer creates it.
    pub(crate) fn ensure_absent_in_staging(&self, names: &[&str]) -> Result<()> {
        self.verify_staging_custody()?;
        let context = self.captured_staging_dir.operation_context();
        for &name in names {
            match self.captured_staging_dir.open_child(&context, name) {
                Ok(_) => {
                    return Err(HawDBError::Storage(format!(
                        "physical bulk import target unexpectedly already contains {name}"
                    )));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(HawDBError::or_stop(&error, || {
                        HawDBError::Storage(format!(
                            "physical bulk import failed to verify absence of {name}: {error}"
                        ))
                    }));
                }
            }
        }
        Ok(())
    }

    /// Captures and records the native identities of any files in `names` that
    /// currently exist inside our verified staging directory.
    pub(crate) fn record_existing_stage_files(&self, names: &[&str]) {
        if !matches!(
            self.captured_staging_dir
                .matches_namespace(&self.staging_dir),
            Ok(true)
        ) {
            return;
        }
        let context = self.captured_staging_dir.operation_context();
        let Ok(mut created) = self.created_files.lock() else {
            return;
        };
        for &name in names {
            if let Ok(file) = self.captured_staging_dir.open_child(&context, name)
                && let Ok(identity) = file.with_native(crate::native_file_identity::of_file)
            {
                created.insert(name.to_string(), identity);
            }
        }
    }

    /// Verifies that none of `names` already exist in the staging directory,
    /// runs `op`, and—only if `op` succeeds—records the identities of the
    /// finalized artifacts listed in `names`. Never adopts files after an error.
    pub(crate) fn run_tracked_artifacts<T>(
        &self,
        names: &[&str],
        op: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.ensure_absent_in_staging(names)?;
        let value = op()?;
        self.record_existing_stage_files(names);
        Ok(value)
    }

    /// Publishes an exclusively created session candidate `tmp_name` (pinned to
    /// its original creation identity `expected_id`) to `final_name` inside the
    /// verified staging directory.
    ///
    /// Fails closed before moving anything if the staging directory changed
    /// identity, if `final_name` already exists, or if `tmp_name` no longer
    /// refers to `expected_id`. On success, transfers `expected_id` directly to
    /// `created_files[final_name]` without adopting any post-operation lookup.
    pub(crate) fn publish_verified_candidate(
        &self,
        tmp_name: &str,
        expected_id: NativeIdentity,
        final_name: &str,
        sync_directory_after_replace: bool,
    ) -> Result<()> {
        self.ensure_absent_in_staging(&[final_name])?;
        let context = self.captured_staging_dir.operation_context();
        let source = self
            .captured_staging_dir
            .open_child(&context, tmp_name)
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "bulk artifact candidate {tmp_name} is missing or unreadable before publish: {error}"
                    ))
                })
            })?;
        let observed_id = source.with_native(crate::native_file_identity::of_file)?;
        // Close verification handle before renaming (required on Windows).
        drop(source);
        if observed_id != expected_id {
            return Err(HawDBError::Storage(format!(
                "bulk artifact candidate {tmp_name} changed native identity before publish to {final_name}"
            )));
        }
        let tmp_path = self.staging_dir.join(tmp_name);
        let final_path = self.staging_dir.join(final_name);
        if sync_directory_after_replace {
            durable_replace_file_retrying(&tmp_path, &final_path)?;
        } else {
            replace_file_without_dir_sync(&tmp_path, &final_path)?;
        }
        let mut created = self
            .created_files
            .lock()
            .expect("created_files lock poisoned");
        created.remove(tmp_name);
        created.insert(final_name.to_string(), expected_id);
        Ok(())
    }

    /// Writes `file_name` atomically via an exclusively created temporary file
    /// through the captured staging directory handle, carrying its original
    /// creation identity through verified publication and abort cleanup.
    pub(crate) fn write_atomic_artifact(&self, file_name: &str, bytes: &[u8]) -> Result<()> {
        let tmp_name = with_tmp_extension(file_name);
        self.ensure_absent_in_staging(&[file_name, &tmp_name])?;
        let context = self.captured_staging_dir.operation_context();
        let mut tmp_file = self
            .captured_staging_dir
            .create_child_new(&context, &tmp_name)
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "failed to create bulk artifact candidate {tmp_name}: {error}"
                    ))
                })
            })?;
        let tmp_identity = tmp_file.with_native(crate::native_file_identity::of_file)?;
        self.created_files
            .lock()
            .expect("created_files lock poisoned")
            .insert(tmp_name.clone(), tmp_identity);

        let write_result = (|| -> Result<()> {
            tmp_file.write_all(bytes)?;
            tmp_file.sync_all()?;
            Ok(())
        })();
        drop(tmp_file);
        write_result?;

        self.publish_verified_candidate(&tmp_name, tmp_identity, file_name, true)
    }

    fn verify_session_subdir(&self, name: &str, expected: &SourceDirectory) -> Result<()> {
        self.verify_staging_custody()?;
        let context = self.captured_staging_dir.operation_context();
        let observed = self
            .captured_staging_dir
            .open_directory(&context, name)
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "physical bulk import scratch directory {name} is missing or changed: {error}"
                    ))
                })
            })?;
        if !observed.same_directory(expected) {
            return Err(HawDBError::Storage(format!(
                "physical bulk import scratch directory {name} changed native identity"
            )));
        }
        Ok(())
    }

    fn is_session_subdir_intact(&self, name: &str, expected: &SourceDirectory) -> bool {
        if !matches!(
            self.captured_staging_dir
                .matches_namespace(&self.staging_dir),
            Ok(true)
        ) {
            return false;
        }
        let context = self.captured_staging_dir.operation_context();
        matches!(
            self.captured_staging_dir.open_directory(&context, name),
            Ok(observed) if observed.same_directory(expected)
        )
    }

    /// Exclusively creates or validates a session-owned scratch subdirectory
    /// (such as `.bulk-sort-runs` or `.bulk-graph-unique`) through the captured
    /// native staging directory and returns its captured directory handle.
    fn ensure_session_subdir_handle(&self, name: &str) -> Result<Arc<SourceDirectory>> {
        self.verify_staging_custody()?;
        let mut subdirs = self
            .session_subdirs
            .lock()
            .expect("session_subdirs lock poisoned");
        if let Some(existing) = subdirs.get(name) {
            let existing = Arc::clone(existing);
            drop(subdirs);
            self.verify_session_subdir(name, &existing)?;
            return Ok(existing);
        }
        let context = self.captured_staging_dir.operation_context();
        self.captured_staging_dir
            .create_directory_new(&context, name)
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "failed to create bulk scratch directory {name}: {error}"
                    ))
                })
            })?;
        let handle = Arc::new(
            self.captured_staging_dir
                .open_directory(&context, name)
                .map_err(|error| {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Storage(format!(
                            "failed to open bulk scratch directory {name}: {error}"
                        ))
                    })
                })?,
        );
        subdirs.insert(name.to_string(), Arc::clone(&handle));
        Ok(handle)
    }

    /// Exclusively creates one scratch file inside the verified session-owned
    /// scratch subdirectory `subdir` through its captured `SourceDirectory`
    /// handle and returns the open file alongside RAII native custody.
    pub(crate) fn create_scratch_file(
        self: &Arc<Self>,
        subdir: &str,
        file_name: &str,
    ) -> Result<(File, ScratchFileCustody)> {
        let dir = self.ensure_session_subdir_handle(subdir)?;
        let context = dir.operation_context();
        let file = dir.create_child_new(&context, file_name).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to create bulk scratch file {subdir}/{file_name}: {error}"
                ))
            })
        })?;
        let identity = file.with_native(crate::native_file_identity::of_file)?;
        Ok((
            file,
            ScratchFileCustody {
                stage: Arc::clone(self),
                subdir_name: subdir.to_string(),
                dir,
                file_name: file_name.to_string(),
                identity,
            },
        ))
    }

    /// Removes a previously created session-owned scratch subdirectory if it is
    /// empty and still matches its captured native identity.
    pub(crate) fn remove_session_subdir(&self, name: &str) -> Result<()> {
        let mut subdirs = self
            .session_subdirs
            .lock()
            .expect("session_subdirs lock poisoned");
        let Some(handle) = subdirs.remove(name) else {
            return Ok(());
        };
        drop(subdirs);
        self.verify_staging_custody()?;
        let context = self.captured_staging_dir.operation_context();
        match self
            .captured_staging_dir
            .remove_reclaimed_directory(&context, name, &handle)
        {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to remove bulk scratch directory {name}: {error}"
                ))
            })),
        }
    }

    /// Publishes `manifest.hawdb` and atomically commits the staged directory
    /// after verifying native directory custody and syncing every sibling
    /// artifact entry on disk.
    pub(crate) fn publish_manifest(self: Arc<Self>, manifest: &DurableManifest) -> Result<()> {
        if Arc::strong_count(&self) != 1 {
            return Err(HawDBError::Storage(
                "physical bulk import cannot seal while writer handles are still active"
                    .to_string(),
            ));
        }
        self.ensure_absent_in_staging(&[
            MANIFEST_FILE,
            &with_tmp_extension(MANIFEST_FILE),
            &format!("{MANIFEST_FILE}.tmp"),
        ])?;
        manifest.validate()?;
        // Sync all sibling generation-1 artifacts before writing `manifest.hawdb`.
        crate::durability::sync_directory(&self.staging_dir)?;
        let manifest_path = self.staging_dir.join(MANIFEST_FILE);

        if self.rename_on_publish {
            manifest.write(&manifest_path)?;
            self.record_existing_stage_files(&[MANIFEST_FILE]);
            crate::durability::sync_directory(&self.staging_dir)?;
            if let Err(error) = fs::rename_directory_new(&self.staging_dir, &self.target_dir) {
                if fs::symlink_metadata(&self.staging_dir).is_ok() {
                    return Err(HawDBError::or_stop(&error, || {
                        HawDBError::Storage(format!(
                            "physical bulk import publish '{}' failed ({error}); nothing was published",
                            self.target_dir.display()
                        ))
                    }));
                }
                self.cleanup_armed.store(false, Ordering::Release);
                return Err(HawDBError::PublishOutcomeUnknown {
                    destination: self.target_dir.clone(),
                    message: format!("physical bulk import directory move reported: {error}"),
                });
            }
            self.cleanup_armed.store(false, Ordering::Release);
            let parent = self
                .target_dir
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            crate::durability::sync_directory(parent).map_err(|error| {
                HawDBError::PublishOutcomeUnknown {
                    destination: self.target_dir.clone(),
                    message: format!("physical bulk import parent directory sync failed: {error}"),
                }
            })?;
            Ok(())
        } else {
            // Disarm destructive cleanup BEFORE installing `manifest.hawdb` so
            // any post-rename or directory-sync error never wipes a live DB.
            self.cleanup_armed.store(false, Ordering::Release);
            if let Err(error) = manifest.write(&manifest_path) {
                match fs::symlink_metadata(&manifest_path) {
                    Err(meta_err) if meta_err.kind() == std::io::ErrorKind::NotFound => {
                        self.cleanup_armed.store(true, Ordering::Release);
                        return Err(error);
                    }
                    _ => {
                        return Err(HawDBError::PublishOutcomeUnknown {
                            destination: self.target_dir.clone(),
                            message: format!(
                                "physical bulk import manifest write reported: {error}"
                            ),
                        });
                    }
                }
            }
            crate::durability::sync_directory(&self.staging_dir).map_err(|error| {
                HawDBError::PublishOutcomeUnknown {
                    destination: self.target_dir.clone(),
                    message: format!("physical bulk import target directory sync failed: {error}"),
                }
            })?;
            Ok(())
        }
    }
}

impl Drop for PhysicalBulkImportStage {
    fn drop(&mut self) {
        if !self.cleanup_armed.load(Ordering::Acquire) {
            return;
        }
        // Verify native directory ownership before removing any artifact. If
        // the saved pathname now points to a replacement directory or cannot be
        // verified, retain evidence and never delete through the saved path.
        if !matches!(
            self.captured_staging_dir
                .matches_namespace(&self.staging_dir),
            Ok(true)
        ) {
            return;
        }
        if let Ok(mut created) = self.created_files.lock() {
            for (name, expected_id) in created.iter() {
                let _ = remove_verified_child(&self.captured_staging_dir, name, *expected_id);
            }
            created.clear();
        }
        let context = self.captured_staging_dir.operation_context();
        if let Ok(mut subdirs) = self.session_subdirs.lock() {
            for (subdir_name, handle) in std::mem::take(&mut *subdirs) {
                let _ = self.captured_staging_dir.remove_reclaimed_directory(
                    &context,
                    &subdir_name,
                    &handle,
                );
            }
        }
        if self.rename_on_publish
            && let Some((parent, staging_name)) = self.captured_parent_dir.as_ref()
        {
            let parent_ctx = parent.operation_context();
            let _ = parent.remove_reclaimed_directory(
                &parent_ctx,
                staging_name,
                &self.captured_staging_dir,
            );
        }
    }
}

/// Low-level storage session splitting an empty database import into concurrent
/// relational and graph physical writers plus an atomic sealer.
pub struct PhysicalBulkImportSession {
    stage: Arc<PhysicalBulkImportStage>,
    relational_schemas: RelationalState,
    catalog: Catalog,
    options: PhysicalBulkImportOptions,
    database_identity: Uuid,
    #[cfg(any(test, feature = "test-support"))]
    legacy_flat_row_directory: bool,
}

impl PhysicalBulkImportSession {
    pub fn new(
        target_dir: impl AsRef<Path>,
        relational_schemas: RelationalState,
        catalog: Catalog,
        options: PhysicalBulkImportOptions,
    ) -> Result<Self> {
        let stage = PhysicalBulkImportStage::create(target_dir.as_ref())?;
        let database_identity = options
            .search_projection_database_identity
            .unwrap_or_else(generate_database_identity);
        Ok(Self {
            stage,
            relational_schemas,
            catalog,
            options,
            database_identity,
            #[cfg(any(test, feature = "test-support"))]
            legacy_flat_row_directory: false,
        })
    }

    /// Test-only switch to publish a legacy flat row-page directory instead of
    /// `SKRPGM06` so auto-migration tests can still construct legacy fixtures.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_legacy_flat_row_directory_for_test(mut self) -> Self {
        self.legacy_flat_row_directory = true;
        self
    }

    /// Database identity that will be recorded in `checkpoint.1.hawdb` at seal.
    /// Known up front so a Search out-of-core generation can build in parallel.
    pub fn database_identity(&self) -> Uuid {
        self.database_identity
    }

    /// Target commit epoch that generation-1 artifacts will carry (`1`).
    pub const fn commit_epoch(&self) -> u64 {
        BULK_IMPORT_COMMIT_EPOCH
    }

    /// Splits the session into independent relational and graph physical
    /// writers that write disjoint files and may execute concurrently, plus
    /// the sealer that publishes `checkpoint.1.hawdb`, `wal.1.hawdb`, and
    /// `manifest.hawdb` last.
    pub fn into_writers(
        self,
    ) -> Result<(
        RelationalBulkWriter,
        GraphBulkWriter,
        PhysicalBulkImportSealer,
    )> {
        #[cfg_attr(not(any(test, feature = "test-support")), allow(unused_mut))]
        let mut relational = RelationalBulkWriter::create(
            Arc::clone(&self.stage),
            &self.relational_schemas,
            &self.options,
        )?;
        #[cfg(any(test, feature = "test-support"))]
        if self.legacy_flat_row_directory {
            relational.set_legacy_flat_row_directory(true);
        }
        let graph = GraphBulkWriter::create(
            Arc::clone(&self.stage),
            self.catalog,
            self.options.derived_artifact_config,
            self.options.graph_unique_memory_bytes.get(),
        )?;
        let sealer = PhysicalBulkImportSealer::new(
            self.stage,
            self.database_identity,
            self.options.initial_import_source_fingerprint,
        );
        Ok((relational, graph, sealer))
    }
}

fn generate_database_identity() -> Uuid {
    hawdb_core::generate_uuidv7().unwrap_or_else(|_| {
        use std::time::{SystemTime, UNIX_EPOCH};
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0u128, |duration| duration.as_nanos());
        let seq = STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let mut hasher = IntegrityHasher::new();
        hasher.update(b"HAWDB_BULK_DB_ID_V1");
        hasher.update(&nanos.to_le_bytes());
        hasher.update(&seq.to_le_bytes());
        hasher.update(&pid.to_le_bytes());
        let digest = hasher.finish().sha256;
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&digest.as_bytes()[..16]);
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        Uuid::from_bytes(bytes)
    })
}
