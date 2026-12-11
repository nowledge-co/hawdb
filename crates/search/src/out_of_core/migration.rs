// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Explicit, authorized storage-format migration for out-of-core search projections.
//!
//! Supported formats:
//! - [`SearchOutOfCoreStorageFormat::Compatible`] (`min_reader_version <= 4`, default):
//!   `blocks1` content blocks with inline embeddings, `stream1` hex-TSV metadata,
//!   `HDPOST02` postings, and `HDVSEG02` raw vector sidecars.
//! - [`SearchOutOfCoreStorageFormat::MetadataBlocks`] (`min_reader_version = 5`, Wave C2):
//!   block-framed binary `HDMBLK01` metadata + compact `HDPOST03` bitset/u8 postings.
//! - [`SearchOutOfCoreStorageFormat::CompactDeduplicated`] (`min_reader_version = 6`, Wave C2 + C3):
//!   block-framed binary `HDMBLK01` metadata + compact `HDPOST03` postings +
//!   deduplicated vector storage (`HDCBLK01` with `FLAG_EXTERNAL_EMBEDDINGS` and,
//!   when `HDANN002` is present, ID-only `HDVSEG03`).
//!
//! Upgrading to a higher `min_reader_version` is a one-way format upgrade with
//! respect to older HawDB binaries and therefore requires explicit host
//! authorization (`authorize_one_way_upgrade: true`). The rewrite stages a
//! complete new generation and swaps the selector atomically, so an interrupted
//! or failed migration leaves the original generation intact and readable.

use super::*;
use crate::out_of_core::generation_writer::{
    SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
};
use hawdb_core::RuntimeTaskContext;

/// On-disk storage format profile for newly built or migrated out-of-core
/// search projection segments.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchOutOfCoreStorageFormat {
    /// Legacy compatible format (default): preserves full backward compatibility
    /// with readers at `min_reader_version <= 4`.
    #[default]
    Compatible,
    /// Block-framed binary metadata (`HDMBLK01`) + compact `HDPOST03` postings
    /// (`min_reader_version = 5`).
    MetadataBlocks,
    /// Block-framed binary metadata (`HDMBLK01`), compact `HDPOST03` postings,
    /// and deduplicated vector storage (`HDCBLK01` external embeddings +
    /// ID-only `HDVSEG03` when `HDANN002` is present; `min_reader_version = 6`).
    CompactDeduplicated,
}

impl SearchOutOfCoreStorageFormat {
    pub(super) fn uses_metadata_blocks(self) -> bool {
        matches!(self, Self::MetadataBlocks | Self::CompactDeduplicated)
    }

    pub(super) fn uses_deduplicated_vectors(self) -> bool {
        matches!(self, Self::CompactDeduplicated)
    }

    pub(super) fn metadata_encoding(self) -> metadata_blocks::MetadataEncoding {
        if self.uses_metadata_blocks() {
            metadata_blocks::MetadataEncoding::Blocks1
        } else {
            metadata_blocks::MetadataEncoding::Stream1
        }
    }

    pub(super) fn vector_storage_mode(self) -> VectorStorageMode {
        if self.uses_deduplicated_vectors() {
            VectorStorageMode::Deduplicated
        } else {
            VectorStorageMode::Replicated
        }
    }

    /// Monotonic rank of this storage format profile independent of orthogonal
    /// selector features such as V4 value-summary descriptors (`#1746`).
    pub(in crate::out_of_core) fn format_rank(self) -> u8 {
        match self {
            Self::Compatible => 0,
            Self::MetadataBlocks => 1,
            Self::CompactDeduplicated => 2,
        }
    }

    /// Minimum selector reader version required when segments use this format.
    pub fn min_reader_version(self) -> u16 {
        match self {
            Self::Compatible => manifest_version::CONTENT_BLOCKS_VERSION,
            Self::MetadataBlocks => manifest_version::METADATA_BLOCKS_VERSION,
            Self::CompactDeduplicated => manifest_version::COMPACT_VECTOR_STORAGE_VERSION,
        }
    }
}

/// How raw embeddings are stored across content blocks, vector sidecars, and
/// vector index artifacts within one segment manifest.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum VectorStorageMode {
    /// Legacy layout: raw `f32` embeddings are replicated inside `HDCBLK01`,
    /// `HDVSEG02`, and (when DiskANN is active) `HDANN002`.
    #[default]
    Replicated,
    /// Deduplicated layout: `HDCBLK01` omits duplicate embeddings
    /// (`FLAG_EXTERNAL_EMBEDDINGS`) and `HDVSEG03` stores only the ID head when
    /// `HDANN002` holds the canonical raw `f32` vectors.
    Deduplicated,
}

impl VectorStorageMode {
    pub(super) fn is_replicated(&self) -> bool {
        *self == Self::Replicated
    }

    pub(super) fn is_deduplicated(&self) -> bool {
        *self == Self::Deduplicated
    }
}

/// Configuration for [`SearchOutOfCoreReader::migrate_storage_format`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchStorageMigrationOptions {
    /// Desired on-disk format profile for the rewritten generation.
    pub target_format: SearchOutOfCoreStorageFormat,
    /// Explicit host authorization required whenever the migration raises
    /// `min_reader_version` (one-way upgrade for older reader binaries).
    pub authorize_one_way_upgrade: bool,
    /// Optional build options override; manifest metadata (epochs, embedding
    /// manifest, vector index descriptor, scoring, analyzer lexicon) is
    /// preserved from the opened source generation.
    pub build_options: SearchOutOfCoreGenerationBuildOptions,
}

impl SearchStorageMigrationOptions {
    pub fn new(
        target_format: SearchOutOfCoreStorageFormat,
        authorize_one_way_upgrade: bool,
    ) -> Self {
        Self {
            target_format,
            authorize_one_way_upgrade,
            build_options: SearchOutOfCoreGenerationBuildOptions::default(),
        }
    }
}

/// Outcome and storage-footprint evidence of a completed format migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchStorageMigrationReport {
    pub previous_min_reader_version: u16,
    pub new_min_reader_version: u16,
    pub previous_generation: u64,
    pub new_generation: u64,
    pub previous_disk_bytes: u64,
    pub new_disk_bytes: u64,
    pub document_count: usize,
    pub migrated: bool,
}

#[cfg(any(test, feature = "test-support"))]
type PublishHook = Box<dyn FnOnce() -> Result<()>>;

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static FAIL_BEFORE_PUBLISH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BEFORE_PUBLISH_HOOK: std::cell::RefCell<Option<PublishHook>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    static AFTER_PUBLISH_HOOK: std::cell::RefCell<Option<PublishHook>> = const { std::cell::RefCell::new(None) };
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn inject_migration_fail_before_publish_for_tests(enabled: bool) {
    FAIL_BEFORE_PUBLISH.with(|flag| flag.set(enabled));
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn set_migration_before_publish_hook_for_tests(hook: impl FnOnce() -> Result<()> + 'static) {
    BEFORE_PUBLISH_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(test)]
pub(super) fn inject_fail_before_publish(enabled: bool) {
    inject_migration_fail_before_publish_for_tests(enabled);
}

#[cfg(test)]
pub(super) fn set_before_publish_hook(hook: impl FnOnce() -> Result<()> + 'static) {
    set_migration_before_publish_hook_for_tests(hook);
}

#[cfg(test)]
pub(super) fn set_after_publish_hook(hook: impl FnOnce() -> Result<()> + 'static) {
    AFTER_PUBLISH_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

pub(in crate::out_of_core) fn source_storage_format(
    manifest: &SearchOutOfCoreManifestBody,
) -> SearchOutOfCoreStorageFormat {
    if manifest.min_reader_version >= manifest_version::COMPACT_VECTOR_STORAGE_VERSION
        || manifest
            .segments
            .iter()
            .any(|segment| segment.vector_storage.is_deduplicated())
    {
        SearchOutOfCoreStorageFormat::CompactDeduplicated
    } else if manifest.min_reader_version >= manifest_version::METADATA_BLOCKS_VERSION
        || manifest
            .segments
            .iter()
            .any(|segment| segment.metadata_encoding == metadata_blocks::MetadataEncoding::Blocks1)
    {
        SearchOutOfCoreStorageFormat::MetadataBlocks
    } else {
        SearchOutOfCoreStorageFormat::Compatible
    }
}

fn manifest_artifact_bytes(manifest: &SearchOutOfCoreManifestBody) -> u64 {
    let segments: u64 = manifest
        .segments
        .iter()
        .map(|segment| {
            segment
                .descriptor_len
                .saturating_add(segment.payload_len)
                .saturating_add(segment.metadata_payload_len)
                .saturating_add(segment.vector_payload_len)
                .saturating_add(segment.layout_len)
                .saturating_add(segment.lexical_manifest_len)
                .saturating_add(segment.rabitq_artifact_len.unwrap_or(0))
        })
        .sum();
    let mutations: u64 = manifest.mutation_runs.iter().map(|run| run.len).sum();
    segments.saturating_add(mutations)
}

impl SearchOutOfCoreReader {
    /// Opens an out-of-core search projection after executing an opt-in,
    /// explicitly authorized pre-startup storage format migration under
    /// exclusive publication ownership (`SearchProjectionPublishLease`).
    ///
    /// The exclusive lease is held across format detection, downgrade and
    /// authorization checks, streamed rewrite, atomic publication, and reopened
    /// verification before any serving reader handle is returned:
    ///
    /// - Refuses newer or unsupported selector versions before mutating disk.
    /// - Refuses format-profile downgrades (`v6 -> v5/v4`, `v5 -> v4`) before
    ///   creating any staging directory or mutating disk.
    /// - Returns `migrated: false` (idempotent startup no-op) when every active
    ///   segment already uses `options.target_format` and there are no pending
    ///   mutation runs.
    /// - Refuses one-way upgrades (`target_min_version > previous_min_reader_version`)
    ///   unless `options.authorize_one_way_upgrade` is `true`.
    /// - On interruption or failure before atomic publication, fails startup
    ///   closed, preserves the original generation intact on disk, and returns
    ///   no serving reader handle.
    pub fn open_with_storage_migration(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        analyzer_lexicon: crate::SearchAnalyzerLexicon,
        lexical_source_policy: crate::SearchLexicalSourcePolicy,
        options: &SearchStorageMigrationOptions,
        task_context: RuntimeTaskContext,
    ) -> Result<(Self, SearchStorageMigrationReport)> {
        crate::build_control::checkpoint(&task_context)?;
        let root = path.as_ref();
        let memory = crate::build_memory::BuildMemory::new(&task_context)?;
        let mut lease =
            SearchProjectionPublishLease::acquire_with_context(root, &memory, &task_context)?;
        let reader = Self::open_with_source_policy(
            root,
            config.clone(),
            analyzer_lexicon.clone(),
            lexical_source_policy,
        )?;
        let report =
            reader.migrate_storage_format_under_lease(options, &mut lease, task_context)?;
        if !report.migrated {
            drop(lease);
            return Ok((reader, report));
        }
        drop(reader);
        let verified =
            Self::open_with_source_policy(root, config, analyzer_lexicon, lexical_source_policy)?;
        if verified.manifest.generation != report.new_generation
            || verified.manifest.document_count != report.document_count
            || verified.manifest.min_reader_version != report.new_min_reader_version
        {
            return Err(HawDBError::Storage(format!(
                "reopened migrated search generation {} (docs={}, v{}) disagrees with committed migration {} (docs={}, v{})",
                verified.manifest.generation,
                verified.manifest.document_count,
                verified.manifest.min_reader_version,
                report.new_generation,
                report.document_count,
                report.new_min_reader_version,
            )));
        }
        drop(lease);
        #[cfg(test)]
        if let Some(hook) = AFTER_PUBLISH_HOOK.with(|slot| slot.borrow_mut().take()) {
            hook()?;
        }
        Ok((verified, report))
    }

    fn migrate_storage_format_under_lease(
        &self,
        options: &SearchStorageMigrationOptions,
        lease: &mut SearchProjectionPublishLease,
        task_context: RuntimeTaskContext,
    ) -> Result<SearchStorageMigrationReport> {
        crate::build_control::checkpoint(&task_context)?;
        let previous_min_reader_version = self.manifest.min_reader_version;
        let previous_generation = self.manifest.generation;
        let previous_disk_bytes = manifest_artifact_bytes(&self.manifest);
        let target = options.target_format;
        let target_min_version = target.min_reader_version();
        let source_format = source_storage_format(&self.manifest);

        // Compare storage format profiles independently of orthogonal selector
        // features (such as V4 value-summary descriptors, #1746) so an existing
        // V4 `Compatible` projection is not misclassified as a downgrade. Refuse
        // any format-profile downgrade before creating a stage or mutating disk,
        // even when the source contains pending mutation runs.
        if target.format_rank() < source_format.format_rank() {
            return Err(HawDBError::Execution(format!(
                "cannot downgrade search storage format from {source_format:?} (selector version {previous_min_reader_version}) to {target:?} (version {target_min_version}); migrations support upgrades and same-format compaction only"
            )));
        }

        let already_migrated = self.manifest.mutation_runs.is_empty()
            && self.manifest.segments.iter().all(|segment| {
                segment.metadata_encoding == target.metadata_encoding()
                    && segment.vector_storage == target.vector_storage_mode()
            });
        if already_migrated {
            return Ok(SearchStorageMigrationReport {
                previous_min_reader_version,
                new_min_reader_version: previous_min_reader_version,
                previous_generation,
                new_generation: previous_generation,
                previous_disk_bytes,
                new_disk_bytes: previous_disk_bytes,
                document_count: self.manifest.document_count,
                migrated: false,
            });
        }

        if target_min_version > previous_min_reader_version && !options.authorize_one_way_upgrade {
            return Err(HawDBError::Execution(format!(
                "migrating search storage format from selector version {previous_min_reader_version} to {target_min_version} is a one-way upgrade for older readers and requires authorize_one_way_upgrade=true"
            )));
        }

        let mut build_options = options.build_options.clone();
        build_options.source_graph_commit_epoch = self.manifest.source_graph_commit_epoch;
        build_options.import_source_graph_commit_epoch =
            self.manifest.import_source_graph_commit_epoch;
        build_options.vector_scoring = self.manifest.vector_scoring;
        build_options.analyzer_lexicon = self.analyzer_lexicon.clone();
        if build_options.embedding_manifest.is_none()
            && let (Some(model), Some(dimension)) = (
                self.manifest.embedding_model.clone(),
                self.manifest.embedding_dimension,
            )
        {
            build_options.embedding_manifest = Some(SearchEmbeddingManifest {
                model,
                dimension,
                version: self.manifest.embedding_version.clone(),
            });
        }
        if build_options.vector_index_descriptor.is_none()
            && let Some(binding) = &self.manifest.vector_index_binding
        {
            build_options.vector_index_descriptor = Some(crate::vector_index::decode(binding)?);
        }

        let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
            &self.root,
            build_options,
            task_context.clone(),
        )?
        .with_storage_format(target);
        // Fence both preparation and final selector publication to this
        // reader's pinned generation under the caller-held exclusive lease.
        writer.expect_active_generation(previous_generation);
        // Pin the upgraded storage profile's minimum reader version (`v5` for
        // `MetadataBlocks`, `v6` for `CompactDeduplicated`). For `Compatible`
        // (`<= v4`), `min_reader_version` follows the existing `#1763`/`#1746`
        // feature contract derived from the rewritten segments' descriptors so
        // selectors remain strictly V4-compatible without an unpersistable
        // synthetic floor.
        if target != SearchOutOfCoreStorageFormat::Compatible {
            writer.set_min_reader_version_floor(target.min_reader_version());
        }

        // Fail fast under `writer.memory` before scanning if the active
        // selector already moved past the generation pinned by this reader.
        writer.check_expected_active_generation()?;

        // Stream all visible documents in deterministic ID order through the
        // writer's admitted BuildMemory budget without materializing a corpus-
        // wide ID inventory or uncharged hydration batch.
        crate::out_of_core::generation_writer::stream_all_visible_documents(self, &mut writer)?;
        if writer.document_count() != self.manifest.document_count {
            return Err(HawDBError::Storage(format!(
                "staged migration document count {} disagrees with source {}",
                writer.document_count(),
                self.manifest.document_count
            )));
        }

        let prepared = writer.prepare_publication_with_held_lease(lease)?;

        #[cfg(any(test, feature = "test-support"))]
        if let Some(hook) = BEFORE_PUBLISH_HOOK.with(|slot| slot.borrow_mut().take()) {
            hook()?;
        }

        #[cfg(any(test, feature = "test-support"))]
        if FAIL_BEFORE_PUBLISH.with(|flag| flag.replace(false)) {
            drop(prepared);
            return Err(HawDBError::Storage(
                "injected migration interruption before atomic publication".to_string(),
            ));
        }

        let (report, published_manifest) = prepared.publish_with_held_lease(lease)?;

        if published_manifest.generation != report.generation {
            return Err(HawDBError::Storage(format!(
                "published search generation {} disagrees with reported generation {}",
                published_manifest.generation, report.generation
            )));
        }
        if published_manifest.document_count != self.manifest.document_count {
            return Err(HawDBError::Storage(format!(
                "migrated search generation document count {} disagrees with source {}",
                published_manifest.document_count, self.manifest.document_count
            )));
        }
        let new_disk_bytes = manifest_artifact_bytes(&published_manifest);
        Ok(SearchStorageMigrationReport {
            previous_min_reader_version,
            new_min_reader_version: published_manifest.min_reader_version,
            previous_generation,
            new_generation: published_manifest.generation,
            previous_disk_bytes,
            new_disk_bytes,
            document_count: published_manifest.document_count,
            migrated: true,
        })
    }
}

#[cfg(test)]
mod tests;
