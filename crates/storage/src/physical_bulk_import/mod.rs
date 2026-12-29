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

use crate::append_table::{append_generation_manifest_file, append_segment_file};
use crate::artifact_files::{
    canonical_adjacency_artifact_generation_file, canonical_artifact_generation_file,
    canonical_manifest_generation_file, checkpoint_generation_file,
    property_projection_artifact_generation_file, property_projection_manifest_generation_file,
    property_spill_artifact_generation_file, property_spill_manifest_generation_file,
    wal_generation_file, MANIFEST_FILE,
};
use crate::backup::STABLE_ID_MAPPING_FILE;
use crate::canonical_adjacency::{
    canonical_adjacency_descriptor_page_file, canonical_adjacency_descriptor_root_file,
};
use crate::derived_repair::DerivedArtifactBuildConfig;
use crate::durable_manifest::DurableManifest;
use crate::file_io::{self as fs, SourceDirectory};
use crate::ownership::{DatabaseDirectoryLease, DATABASE_DIRECTORY_LOCK_FILE};
use crate::property_projection::{
    property_projection_descriptor_page_file, property_projection_descriptor_root_file,
};
use crate::property_spill::{
    property_spill_descriptor_page_file, property_spill_descriptor_root_file,
};
use crate::relational::{
    relational_index_shadow_artifact_file, relational_index_shadow_manifest_generation_file,
    relational_overflow_descriptor_file, relational_overflow_extent_file,
    relational_overflow_manifest_generation_file, relational_row_page_artifact_file,
    relational_row_page_manifest_generation_file, relational_row_page_root_descriptor_file,
    relational_row_page_root_key_file, RelationalIndexShadowConfig, RelationalOverflowConfig,
    RelationalOverflowPublicationConfig, RelationalRowPagePublicationConfig, RelationalState,
};
use crate::stable_identity::stable_identity_generation_artifact_path;
use hawdb_core::{Catalog, HawDBError, Result, Uuid};
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use std::collections::BTreeMap;
use std::ffi::OsStr;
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
/// cleanup that never removes unrelated files or replacement directories.
#[derive(Debug)]
pub(crate) struct PhysicalBulkImportStage {
    target_dir: PathBuf,
    staging_dir: PathBuf,
    rename_on_publish: bool,
    cleanup_armed: AtomicBool,
    captured_staging_dir: Option<SourceDirectory>,
    captured_parent_dir: Option<(SourceDirectory, String)>,
    session_subdirs: Mutex<Vec<(String, SourceDirectory)>>,
    // Declared last so `PhysicalBulkImportStage::drop` cleans up session-owned
    // artifacts through the captured directory before releasing the lock.
    lease: Option<DatabaseDirectoryLease>,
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

fn with_tmp_extension(name: &str) -> String {
    let mut path = PathBuf::from(name);
    path.set_extension("hawdb.tmp");
    path.to_string_lossy().into_owned()
}

fn session_owned_artifact_names() -> Vec<String> {
    let generation = BULK_IMPORT_GENERATION;
    let base_files = [
        relational_overflow_extent_file(generation),
        relational_overflow_descriptor_file(generation),
        relational_overflow_manifest_generation_file(generation),
        relational_row_page_artifact_file(generation),
        relational_row_page_root_descriptor_file(generation),
        relational_row_page_root_key_file(generation),
        relational_row_page_manifest_generation_file(generation),
        relational_index_shadow_artifact_file(generation),
        relational_index_shadow_manifest_generation_file(generation),
        append_segment_file(generation),
        append_generation_manifest_file(generation),
        canonical_artifact_generation_file(generation),
        canonical_manifest_generation_file(generation),
        property_spill_artifact_generation_file(generation),
        property_spill_descriptor_page_file(generation),
        property_spill_descriptor_root_file(generation),
        property_spill_manifest_generation_file(generation),
        canonical_adjacency_artifact_generation_file(generation),
        canonical_adjacency_descriptor_page_file(generation),
        canonical_adjacency_descriptor_root_file(generation),
        property_projection_artifact_generation_file(generation),
        property_projection_descriptor_page_file(generation),
        property_projection_descriptor_root_file(generation),
        property_projection_manifest_generation_file(generation),
        checkpoint_generation_file(generation),
        wal_generation_file(generation),
        STABLE_ID_MAPPING_FILE.to_string(),
    ];
    let mut names = Vec::with_capacity(base_files.len() * 2 + 6);
    for file in base_files {
        names.push(with_tmp_extension(&file));
        names.push(format!("{file}.tmp"));
        names.push(file);
    }
    if let Ok(stable_gen_path) =
        stable_identity_generation_artifact_path(Path::new(STABLE_ID_MAPPING_FILE), generation)
        && let Some(stable_gen_name) = stable_gen_path.file_name().and_then(|n| n.to_str())
    {
        names.push(format!("{stable_gen_name}.tmp"));
        names.push(stable_gen_name.to_string());
    }
    names.push(format!("{STABLE_ID_MAPPING_FILE}.selector.tmp"));
    names.push(with_tmp_extension(MANIFEST_FILE));
    names.push(format!("{MANIFEST_FILE}.tmp"));
    names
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
                Ok(Arc::new(Self {
                    target_dir: target_dir.to_path_buf(),
                    staging_dir: target_dir.to_path_buf(),
                    rename_on_publish: false,
                    cleanup_armed: AtomicBool::new(true),
                    captured_staging_dir: None,
                    captured_parent_dir: None,
                    session_subdirs: Mutex::new(Vec::new()),
                    lease: Some(lease),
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
                    captured_staging_dir: Some(captured_staging),
                    captured_parent_dir: Some((captured_parent, staging_name)),
                    session_subdirs: Mutex::new(Vec::new()),
                    lease: None,
                }))
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    fn captured_directory(&self) -> Option<&SourceDirectory> {
        self.lease
            .as_ref()
            .map(DatabaseDirectoryLease::captured_directory)
            .or(self.captured_staging_dir.as_ref())
    }

    /// Exclusively creates or opens a session-owned scratch subdirectory (such
    /// as `.bulk-sort-runs` or `.bulk-graph-unique`) through the captured
    /// native staging directory and records its native identity so abort
    /// cleanup only ever removes our verified empty scratch directory.
    pub(crate) fn ensure_session_subdir(&self, name: &str) -> Result<PathBuf> {
        let captured = self.captured_directory().ok_or_else(|| {
            HawDBError::Storage("physical bulk import stage has no captured directory".to_string())
        })?;
        if !captured.matches_namespace(&self.staging_dir)? {
            return Err(HawDBError::Storage(format!(
                "physical bulk import staging directory {} changed identity before scratch creation",
                self.staging_dir.display()
            )));
        }
        let mut subdirs = self
            .session_subdirs
            .lock()
            .expect("session_subdirs lock poisoned");
        if subdirs.iter().any(|(existing, _)| existing == name) {
            return Ok(self.staging_dir.join(name));
        }
        let context = captured.operation_context();
        captured.create_directory_new(&context, name)?;
        let handle = captured.open_directory(&context, name)?;
        subdirs.push((name.to_string(), handle));
        Ok(self.staging_dir.join(name))
    }

    /// Removes a previously created session-owned scratch subdirectory if it is
    /// empty and still matches its captured native identity.
    pub(crate) fn remove_session_subdir(&self, name: &str) -> Result<()> {
        let captured = self.captured_directory().ok_or_else(|| {
            HawDBError::Storage("physical bulk import stage has no captured directory".to_string())
        })?;
        let mut subdirs = self
            .session_subdirs
            .lock()
            .expect("session_subdirs lock poisoned");
        let Some(pos) = subdirs.iter().position(|(existing, _)| existing == name) else {
            return Ok(());
        };
        let (subdir_name, handle) = subdirs.remove(pos);
        let context = captured.operation_context();
        match captured.remove_reclaimed_directory(&context, &subdir_name, &handle) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to remove bulk scratch directory {subdir_name}: {error}"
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
        let captured = self.captured_directory().ok_or_else(|| {
            HawDBError::Storage("physical bulk import stage has no captured directory".to_string())
        })?;
        if !captured.matches_namespace(&self.staging_dir)? {
            return Err(HawDBError::Storage(format!(
                "physical bulk import directory {} changed identity before publication",
                self.staging_dir.display()
            )));
        }
        manifest.validate()?;
        // Sync all sibling generation-1 artifacts before writing `manifest.hawdb`.
        crate::durability::sync_directory(&self.staging_dir)?;
        let manifest_path = self.staging_dir.join(MANIFEST_FILE);

        if self.rename_on_publish {
            manifest.write(&manifest_path)?;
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
        let Some(captured) = self.captured_directory() else {
            return;
        };
        // Verify native directory ownership before removing any artifact. If
        // the saved pathname now points to a replacement directory or cannot be
        // verified, retain evidence and never delete through the saved path.
        if !matches!(captured.matches_namespace(&self.staging_dir), Ok(true)) {
            return;
        }
        let context = captured.operation_context();
        for name in session_owned_artifact_names() {
            let _ = captured.remove_child(&context, &name);
        }
        if let Ok(mut subdirs) = self.session_subdirs.lock() {
            for (subdir_name, handle) in subdirs.drain(..) {
                let _ = captured.remove_reclaimed_directory(&context, &subdir_name, &handle);
            }
        }
        if self.rename_on_publish
            && let Some((parent, staging_name)) = self.captured_parent_dir.as_ref()
            && let Some(staging_handle) = self.captured_staging_dir.as_ref()
        {
            let parent_ctx = parent.operation_context();
            let _ = parent.remove_reclaimed_directory(&parent_ctx, staging_name, staging_handle);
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
        })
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
        let relational = RelationalBulkWriter::create(
            Arc::clone(&self.stage),
            &self.relational_schemas,
            &self.options,
        )?;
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
