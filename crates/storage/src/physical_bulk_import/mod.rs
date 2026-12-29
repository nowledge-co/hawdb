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
use crate::durable_manifest::DurableManifest;
use crate::file_io as fs;
use crate::ownership::{DatabaseDirectoryLease, DATABASE_DIRECTORY_LOCK_FILE};
use crate::relational::{
    RelationalIndexShadowConfig, RelationalOverflowConfig, RelationalOverflowPublicationConfig,
    RelationalRowPagePublicationConfig, RelationalState,
};
use hawdb_core::{Catalog, HawDBError, Result, Uuid};
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

pub(crate) const BULK_IMPORT_GENERATION: u64 = 1;
pub(crate) const BULK_IMPORT_COMMIT_EPOCH: u64 = 1;
pub const DEFAULT_RELATIONAL_SORT_MEMORY_BYTES: usize = 32 * 1024 * 1024;

static STAGING_SEQUENCE: AtomicU64 = AtomicU64::new(1);

/// Configuration for an offline physical bulk import session.
#[derive(Debug, Clone)]
pub struct PhysicalBulkImportOptions {
    /// Bounded working memory for external PK sorting of unordered relational
    /// table streams (defaults to 32 MiB).
    pub relational_sort_memory_bytes: NonZeroUsize,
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

/// Staging directory ownership guaranteeing atomic publication, shared writer
/// drop-order safety, exclusive directory locking for pre-existing empty
/// targets, and clean fail-closed abort.
#[derive(Debug)]
pub(crate) struct PhysicalBulkImportStage {
    target_dir: PathBuf,
    staging_dir: PathBuf,
    rename_on_publish: bool,
    cleanup_armed: AtomicBool,
    // Declared last so `PhysicalBulkImportStage::drop` cleans up staging files
    // before releasing the exclusive lock on `EmptyExistingDir`.
    _lease: Option<DatabaseDirectoryLease>,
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
                    _lease: Some(lease),
                }))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let parent = target_dir
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."));
                fs::create_dir_all(parent)?;
                let base_name = base_name_os.to_string_lossy();
                let pid = std::process::id();
                let mut staging_dir = None;
                for _ in 0..MAX_STAGING_DIR_ATTEMPTS {
                    let nanos = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0u128, |elapsed| elapsed.as_nanos());
                    let seq = STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
                    let candidate =
                        parent.join(format!(".{base_name}.bulk-stage.{pid}.{nanos}.{seq}"));
                    match fs::create_dir(&candidate) {
                        Ok(()) => {
                            staging_dir = Some(candidate);
                            break;
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                        Err(error) => return Err(error.into()),
                    }
                }
                let staging_dir = staging_dir.ok_or_else(|| {
                    HawDBError::Storage(format!(
                        "physical bulk import could not allocate a unique staging directory under {}",
                        parent.display()
                    ))
                })?;
                Ok(Arc::new(Self {
                    target_dir: target_dir.to_path_buf(),
                    staging_dir,
                    rename_on_publish: true,
                    cleanup_armed: AtomicBool::new(true),
                    _lease: None,
                }))
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    /// Publishes `manifest.hawdb` and atomically commits the staged directory
    /// after ensuring every sibling artifact entry is synced on disk.
    pub(crate) fn publish_manifest(self: Arc<Self>, manifest: &DurableManifest) -> Result<()> {
        if Arc::strong_count(&self) != 1 {
            return Err(HawDBError::Storage(
                "physical bulk import cannot seal while writer handles are still active"
                    .to_string(),
            ));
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
        if self.rename_on_publish {
            let _ = fs::remove_dir_all(&self.staging_dir);
        } else if let Ok(entries) = fs::read_dir(&self.staging_dir) {
            for entry in entries.flatten() {
                if entry.file_name() == OsStr::new(DATABASE_DIRECTORY_LOCK_FILE) {
                    continue;
                }
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };
                let path = entry.path();
                if file_type.is_dir() {
                    let _ = fs::remove_dir_all(path);
                } else {
                    let _ = fs::remove_file(path);
                }
            }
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
