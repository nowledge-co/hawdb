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

use super::{
    ImmutableRelationalRowPage, RelationalRowPageError, RelationalRowPageId,
    RelationalRowPageLimits,
};
use crate::relational::{RelationalOverflowRootBinding, RelationalTableSchema};
use hawdb_integrity::Sha256Digest;
use std::fmt;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::Path;

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
mod bulk;
mod compaction;
mod manifest;
mod publisher;
mod reader;
mod root;

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) use bulk::{BulkTableRootInput, StreamingRowPageBulkWriter};
pub use compaction::RelationalRowPageRewriteConfig;
pub use hawdb_storage_codec::row_page_dir::{
    RowPageDirBlockRef, RowPageDirTableRoot, DEFAULT_ROW_PAGE_DIR_INTERIOR_FANOUT,
    DEFAULT_ROW_PAGE_DIR_LEAF_FANOUT,
};
pub(crate) use publisher::acquire_publication_lock;
pub use publisher::RelationalRowPagePublisher;
pub use reader::RelationalRowPageRootReader;
pub(crate) use reader::ServingCache;
pub use root::dir_migrate::{
    RowPageDirMigrateStep, RowPageDirMigrator, DEFAULT_MIGRATE_LEAVES_PER_STEP, ROW_DIR_MIGRATE_DIR,
};
pub use root::dir_tree::PrebuiltChunkedBase;

pub const RELATIONAL_ROW_PAGE_MANIFEST_FILE: &str = "relational-row-pages.manifest.hawdb";
const RELATIONAL_ROW_PAGE_PUBLICATION_LOCK_FILE: &str = "relational-row-pages.lock";

pub const DEFAULT_RELATIONAL_ROW_PAGE_MANIFEST_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_RELATIONAL_ROW_PAGE_TABLES: usize = 4096;
/// Dirty pages one publication may write. With length-packed v2 pages the
/// encoded dirty-byte budget is the binding bound; this cap bounds descriptor
/// bookkeeping only.
pub const DEFAULT_RELATIONAL_ROW_PAGE_DIRTY_PAGES: usize = 65_536;
pub const DEFAULT_RELATIONAL_ROW_PAGE_DIRTY_BYTES: u64 = 512 * 1024 * 1024;
pub const DEFAULT_RELATIONAL_ROW_PAGE_ROOT_PAGES: u64 = 16 * 1024 * 1024;
pub const DEFAULT_RELATIONAL_ROW_PAGE_ROOT_KEY_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const DEFAULT_RELATIONAL_ROW_PAGE_TABLE_NAME_BYTES: usize = 1024;
/// Default page target of the v2 row-page format (see the row-page spec for
/// the measurement behind it).
pub const DEFAULT_RELATIONAL_ROW_PAGE_TARGET_BYTES: usize = 32 * 1024;

pub fn relational_row_page_artifact_file(generation: u64) -> String {
    format!("relational-row-pages-{generation}.pages.hawdb")
}

pub fn relational_row_page_root_descriptor_file(generation: u64) -> String {
    format!("relational-row-root-{generation}.descriptors.hawdb")
}

pub fn relational_row_page_root_key_file(generation: u64) -> String {
    format!("relational-row-root-{generation}.keys.hawdb")
}

pub fn relational_row_page_dir_blocks_file(generation: u64) -> String {
    format!("relational-row-dir-{generation}.blocks.hawdb")
}

pub fn relational_row_page_manifest_generation_file(generation: u64) -> String {
    format!("relational-row-pages-{generation}.manifest.hawdb")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowPagePublicationConfig {
    pub page_limits: RelationalRowPageLimits,
    pub max_manifest_bytes: NonZeroUsize,
    pub max_tables: NonZeroUsize,
    pub max_table_name_bytes: NonZeroUsize,
    /// Dirty pages one publication may write. Readers validate a manifest's
    /// dirty page count against `max_root_pages`, not this writer limit.
    pub max_dirty_pages: NonZeroUsize,
    /// Encoded dirty-page bytes one publication may write before its fsync.
    ///
    /// The charge is each page's encoded length (#1593), which is exactly the
    /// bytes the v2 page artifact writes for it: pages are packed back to
    /// back without slot padding. The budget bounds written page payload; it
    /// never bounded memory (planned rows share their values).
    pub max_dirty_bytes: NonZeroU64,
    /// The size at which the packer closes a page. A page holds at least one
    /// row; a single row larger than the target makes a page of its own, up
    /// to `page_limits.max_page_bytes`. This is writer policy: readers accept
    /// any page within the codec limits.
    pub target_page_bytes: NonZeroUsize,
    pub max_root_pages: NonZeroU64,
    pub max_root_key_bytes: NonZeroU64,
}

impl Default for RelationalRowPagePublicationConfig {
    fn default() -> Self {
        Self {
            page_limits: RelationalRowPageLimits::default(),
            max_manifest_bytes: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_PAGE_MANIFEST_BYTES)
                .expect("default row-page manifest limit is non-zero"),
            max_tables: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_PAGE_TABLES)
                .expect("default row-page table limit is non-zero"),
            max_table_name_bytes: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_PAGE_TABLE_NAME_BYTES)
                .expect("default row-page table-name limit is non-zero"),
            max_dirty_pages: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_PAGE_DIRTY_PAGES)
                .expect("default row-page dirty-page limit is non-zero"),
            max_dirty_bytes: NonZeroU64::new(DEFAULT_RELATIONAL_ROW_PAGE_DIRTY_BYTES)
                .expect("default row-page dirty-byte limit is non-zero"),
            target_page_bytes: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_PAGE_TARGET_BYTES)
                .expect("default row-page target size is non-zero"),
            max_root_pages: NonZeroU64::new(DEFAULT_RELATIONAL_ROW_PAGE_ROOT_PAGES)
                .expect("default row-page root-page limit is non-zero"),
            max_root_key_bytes: NonZeroU64::new(DEFAULT_RELATIONAL_ROW_PAGE_ROOT_KEY_BYTES)
                .expect("default row-page root-key limit is non-zero"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowPageTableDelta {
    pub last_row_id: i64,
    pub table: String,
    /// Required when the table has no selected base root. Incremental deltas
    /// may omit it because the immutable base manifest already owns the exact
    /// schema bytes.
    pub schema: Option<RelationalTableSchema>,
    pub schema_digest: Sha256Digest,
    pub column_count: NonZeroU32,
    pub next_page_id: NonZeroU64,
    pub dirty_pages: Vec<ImmutableRelationalRowPage>,
    pub deleted_page_ids: Vec<RelationalRowPageId>,
    /// Replaces the base table's schema and every base page (#1593). The
    /// delta then carries the complete table: its schema, all of its rows in
    /// `dirty_pages` and no `deleted_page_ids`. Its page ids continue the
    /// base table's allocator, so no id of a pinned base root is reused.
    pub replaces_base: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowPageArtifactMetadata {
    pub encoded_len: u64,
    pub encoded_crc32c: u32,
    pub encoded_sha256: Sha256Digest,
}

/// The exact length and internal digest of one encoded row page. The digest
/// is the page header's own CRC32C/SHA-256 (format v2), so a read verifies the
/// page once and compares the result with its descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowPageIntegrity {
    pub encoded_len: u32,
    pub page_crc32c: u32,
    pub page_sha256: Sha256Digest,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowPageRootDescriptor {
    pub logical_page_id: RelationalRowPageId,
    pub physical_generation: u64,
    /// Byte offset of the page in its physical generation's page artifact.
    pub physical_offset: u64,
    pub source_commit_epoch: u64,
    pub row_count: u32,
    pub lower_bound: Vec<u8>,
    pub upper_bound: Vec<u8>,
    pub page_integrity: RelationalRowPageIntegrity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowPageTableRoot {
    pub last_row_id: i64,
    pub table: String,
    pub schema: RelationalTableSchema,
    pub schema_digest: Sha256Digest,
    pub column_count: NonZeroU32,
    pub row_count: u64,
    pub next_page_id: NonZeroU64,
    pub first_descriptor: u64,
    pub page_count: u64,
    pub lower_bound: Vec<u8>,
    pub upper_bound: Vec<u8>,
    /// Populated only for `SKRPGM06` chunked-directory manifests when `page_count > 0`.
    pub dir_root: Option<RowPageDirTableRoot>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowPageDirGeneration {
    pub generation: u64,
    pub allocated_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowPagePhysicalGeneration {
    pub generation: u64,
    pub allocated_pages: u64,
    /// Exact page-artifact length of this generation.
    pub allocated_bytes: u64,
    pub live_pages: u64,
    /// Encoded bytes of the pages this root still references.
    pub live_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowPageRootManifest {
    pub format_version: u16,
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub previous_generation: Option<u64>,
    /// Packer target of the publication that wrote this generation.
    pub target_page_bytes: u64,
    /// Largest encoded page the writer admitted.
    pub max_page_bytes: u64,
    pub dirty_page_count: u64,
    pub relocated_page_count: u64,
    pub root_page_count: u64,
    pub page_artifact: RelationalRowPageArtifactMetadata,
    pub root_descriptor_artifact: RelationalRowPageArtifactMetadata,
    pub root_key_artifact: RelationalRowPageArtifactMetadata,
    pub root_set_digest: Sha256Digest,
    pub overflow_root: Option<RelationalOverflowRootBinding>,
    pub tables: Vec<RelationalRowPageTableRoot>,
    /// Sorted occupancy for physical files referenced by this root, excluding
    /// historical files retained only by older readers or checkpoints.
    pub physical_generations: Vec<RelationalRowPagePhysicalGeneration>,
    /// Sorted directory-block files referenced by `SKRPGM06` tables (empty for `SKRPGM02..=05`).
    pub dir_generations: Vec<RelationalRowPageDirGeneration>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalRowPagePublicationPhase {
    CandidateStarted,
    CandidatePagesDurable,
    CandidateRootDurable,
    CandidateManifestDurable,
    BaseRevalidated,
    CanonicalSelectionDeferred,
    LatestManifestPublished,
}

const COMPLETE_PUBLICATION_TRACE: [RelationalRowPagePublicationPhase; 6] = [
    RelationalRowPagePublicationPhase::CandidateStarted,
    RelationalRowPagePublicationPhase::CandidatePagesDurable,
    RelationalRowPagePublicationPhase::CandidateRootDurable,
    RelationalRowPagePublicationPhase::CandidateManifestDurable,
    RelationalRowPagePublicationPhase::BaseRevalidated,
    RelationalRowPagePublicationPhase::LatestManifestPublished,
];

const CANDIDATE_PUBLICATION_TRACE: [RelationalRowPagePublicationPhase; 6] = [
    RelationalRowPagePublicationPhase::CandidateStarted,
    RelationalRowPagePublicationPhase::CandidatePagesDurable,
    RelationalRowPagePublicationPhase::CandidateRootDurable,
    RelationalRowPagePublicationPhase::CandidateManifestDurable,
    RelationalRowPagePublicationPhase::BaseRevalidated,
    RelationalRowPagePublicationPhase::CanonicalSelectionDeferred,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowPageGenerationArtifacts {
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub root_set_digest: Sha256Digest,
    pub manifest_artifact: RelationalRowPageArtifactMetadata,
}

#[derive(Debug, Clone, Copy)]
pub struct RelationalRowPageGenerationRequest<'a> {
    pub directory: &'a Path,
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub base: Option<&'a RelationalRowPageRootReader>,
    pub expected_previous_generation: Option<u64>,
    pub overflow_root: Option<&'a crate::relational::RelationalOverflowRootReader>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalRowPagePublicationReport {
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub dirty_pages_written: u64,
    pub relocated_pages_written: u64,
    pub root_pages: u64,
    pub reused_pages: u64,
    pub page_artifact_bytes: u64,
    pub root_descriptor_bytes: u64,
    pub root_key_bytes: u64,
    pub manifest_bytes: u64,
    pub generation_artifacts: RelationalRowPageGenerationArtifacts,
    pub events: [RelationalRowPagePublicationPhase; 6],
}

#[derive(Debug, Clone)]
pub enum RelationalRowPagePublicationError {
    Admission(String),
    Stopped(hawdb_core::RuntimeCancellationReason),
    PublishOutcomeUnknown(Box<hawdb_core::HawDBError>),
    Corrupt(String),
    Durability(String),
    FileDescriptors(hawdb_core::error::FileDescriptorError),
    UnsupportedFormat(hawdb_core::error::StorageFormatError),
    MissingTable(String),
    StaleGeneration {
        expected_previous: Option<u64>,
        actual_previous: Option<u64>,
    },
}

impl RelationalRowPagePublicationError {
    fn from_admission(error: hawdb_core::HawDBError) -> Self {
        match error {
            hawdb_core::HawDBError::RuntimeTaskStopped(reason) => Self::Stopped(reason),
            error => Self::Admission(error.to_string()),
        }
    }

    fn from_relational(error: crate::relational::RelationalError) -> Self {
        match error {
            crate::relational::RelationalError::Stopped(reason) => Self::Stopped(reason),
            error => Self::Admission(error.to_string()),
        }
    }

    fn from_index_shadow(error: crate::relational::RelationalIndexShadowError) -> Self {
        match error {
            crate::relational::RelationalIndexShadowError::Stopped(reason) => Self::Stopped(reason),
            error => Self::Admission(error.to_string()),
        }
    }
}

impl fmt::Display for RelationalRowPagePublicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Admission(message) => {
                write!(formatter, "relational row-page publication admission failed: {message}")
            }
            Self::Stopped(reason) => {
                write!(formatter, "relational row-page publication stopped: {reason}")
            }
            Self::PublishOutcomeUnknown(error) => fmt::Display::fmt(error, formatter),
            Self::Corrupt(message) => {
                write!(formatter, "corrupt relational row-page publication: {message}")
            }
            Self::FileDescriptors(error) => fmt::Display::fmt(error, formatter),
            Self::UnsupportedFormat(error) => fmt::Display::fmt(error, formatter),
            Self::Durability(message) => {
                write!(formatter, "relational row-page publication durability failed: {message}")
            }
            Self::MissingTable(table) => {
                write!(formatter, "relational row-page root has no table {table}")
            }
            Self::StaleGeneration {
                expected_previous,
                actual_previous,
            } => write!(
                formatter,
                "relational row-page generation changed: expected {expected_previous:?}, found {actual_previous:?}"
            ),
        }
    }
}

impl std::error::Error for RelationalRowPagePublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Stopped(reason) => Some(reason),
            Self::PublishOutcomeUnknown(error) => Some(error.as_ref()),
            Self::FileDescriptors(error) => Some(error),
            Self::UnsupportedFormat(error) => Some(error),
            _ => None,
        }
    }
}

impl From<RelationalRowPageError> for RelationalRowPagePublicationError {
    fn from(error: RelationalRowPageError) -> Self {
        match error {
            RelationalRowPageError::Admission(message) => Self::Admission(message),
            RelationalRowPageError::Stopped(reason) => Self::Stopped(reason),
            RelationalRowPageError::UnsupportedFormat(error) => Self::UnsupportedFormat(error),
            RelationalRowPageError::Corrupt(message) => Self::Corrupt(message),
        }
    }
}

fn durability(
    context: &'static str,
) -> impl FnOnce(std::io::Error) -> RelationalRowPagePublicationError {
    move |error| match hawdb_core::error::file_descriptor_error(&error) {
        Some(error) => RelationalRowPagePublicationError::FileDescriptors(error),
        None => RelationalRowPagePublicationError::Durability(format!("{context}: {error}")),
    }
}

#[cfg(test)]
#[path = "publication/tests.rs"]
mod tests;

impl RelationalRowPageRootManifest {
    pub(crate) fn read_bound_file(
        path: &Path,
        config: RelationalRowPagePublicationConfig,
        expected: RelationalRowPageArtifactMetadata,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        manifest::read_bound_manifest(path, config, expected)
    }
}
