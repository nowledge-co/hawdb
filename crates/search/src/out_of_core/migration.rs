// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Explicit, authorized storage-format migration for out-of-core search projections.
//!
//! Supported formats:
//! - [`SearchOutOfCoreStorageFormat::Compatible`] (`min_reader_version <= 4`):
//!   `blocks1` content blocks with inline embeddings, `stream1` hex-TSV metadata,
//!   `HDPOST02` postings, and `HDVSEG02` raw vector sidecars.
//! - [`SearchOutOfCoreStorageFormat::MetadataBlocks`] (`min_reader_version = 5`, Wave C2):
//!   block-framed binary `HDMBLK01` metadata + compact `HDPOST03` bitset/u8 postings.
//! - [`SearchOutOfCoreStorageFormat::CompactDeduplicated`] (`min_reader_version = 6`, Wave C2 + C3, default for new projections):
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
    /// Legacy compatible format: preserves full backward compatibility
    /// with readers at `min_reader_version <= 4`.
    Compatible,
    /// Block-framed binary metadata (`HDMBLK01`) + compact `HDPOST03` postings
    /// (`min_reader_version = 5`).
    MetadataBlocks,
    /// Block-framed binary metadata (`HDMBLK01`), compact `HDPOST03` postings,
    /// and deduplicated vector storage (`HDCBLK01` external embeddings +
    /// ID-only `HDVSEG03` when `HDANN002` is present; `min_reader_version = 6`, default).
    #[default]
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

/// Precision / quantization mode for out-of-core vector artifacts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchVectorQuantizationMode {
    /// Default exact `f32` storage (compatible with selector v1..v6).
    #[default]
    Float32,
    /// `HDANN003` separated DiskANN adjacency + embedded 4-bit `SKRQBF01`
    /// (mapped prefix) + unmapped `f16` raw vectors read on demand via
    /// `pread` (selector v7; requires `CompactDeduplicated`).
    #[serde(rename = "float16_diskann_rabitq")]
    Float16DiskAnnRaBitQ,
    /// 4-bit `SKRQBF01` only without retained raw `f32`/`f16` vectors
    /// (selector v8; requires `CompactDeduplicated`, irreversible raw drop).
    #[serde(rename = "rabitq_4bit_only")]
    RaBitQ4BitOnly,
}

impl SearchVectorQuantizationMode {
    pub fn is_default(&self) -> bool {
        *self == Self::Float32
    }

    pub fn requires_compact_deduplicated(self) -> bool {
        self != Self::Float32
    }

    pub fn drops_raw_vectors(self) -> bool {
        self == Self::RaBitQ4BitOnly
    }

    pub fn rank(self) -> u8 {
        match self {
            Self::Float32 => 0,
            Self::Float16DiskAnnRaBitQ => 1,
            Self::RaBitQ4BitOnly => 2,
        }
    }

    pub fn min_reader_version(self) -> Option<u16> {
        match self {
            Self::Float32 => None,
            Self::Float16DiskAnnRaBitQ => {
                Some(manifest_version::QUANTIZED_F16_DISKANN_RABITQ_VERSION)
            }
            Self::RaBitQ4BitOnly => Some(manifest_version::QUANTIZED_RABITQ_4BIT_ONLY_VERSION),
        }
    }
}

/// Configuration for pre-ready startup search storage format migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchStorageMigrationOptions {
    /// Desired on-disk format profile for the rewritten generation.
    pub target_format: SearchOutOfCoreStorageFormat,
    /// Explicit host authorization required whenever the migration raises
    /// `min_reader_version` (one-way upgrade for older reader binaries).
    pub authorize_one_way_upgrade: bool,
    /// Desired vector quantization mode for the rewritten generation.
    pub vector_quantization: SearchVectorQuantizationMode,
    /// Explicit host authorization required to transition to
    /// [`SearchVectorQuantizationMode::RaBitQ4BitOnly`], which irreversibly drops
    /// raw `f32`/`f16` vectors.
    pub authorize_lossy_vector_drop: bool,
    /// Optional target lexical analyzer mode for the rewritten generation.
    /// `None` preserves the opened source generation's mode (or selects
    /// `UnicodeFold` when `analyzer_language` is `Some`).
    pub lexical_analyzer_mode: Option<crate::SearchLexicalAnalyzerMode>,
    /// Optional target Snowball language analyzer for the rewritten generation
    /// (requires `UnicodeFold`, selector v12). `None` preserves the opened
    /// source generation's language.
    pub analyzer_language: Option<crate::SearchLanguage>,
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
            vector_quantization: SearchVectorQuantizationMode::default(),
            authorize_lossy_vector_drop: false,
            lexical_analyzer_mode: None,
            analyzer_language: None,
            build_options: SearchOutOfCoreGenerationBuildOptions::default(),
        }
    }

    pub fn with_vector_quantization(mut self, mode: SearchVectorQuantizationMode) -> Self {
        self.vector_quantization = mode;
        self
    }

    pub fn with_authorize_lossy_vector_drop(mut self, authorize: bool) -> Self {
        self.authorize_lossy_vector_drop = authorize;
        self
    }

    pub fn with_lexical_analyzer_mode(mut self, mode: crate::SearchLexicalAnalyzerMode) -> Self {
        self.lexical_analyzer_mode = Some(mode);
        self
    }

    pub fn with_analyzer_language(mut self, language: crate::SearchLanguage) -> Self {
        self.lexical_analyzer_mode = Some(crate::SearchLexicalAnalyzerMode::UnicodeFold);
        self.analyzer_language = Some(language);
        self
    }

    pub fn with_unicode_folding(self, enabled: bool) -> Self {
        self.with_lexical_analyzer_mode(if enabled {
            crate::SearchLexicalAnalyzerMode::UnicodeFold
        } else {
            crate::SearchLexicalAnalyzerMode::Legacy
        })
    }
}

/// Outcome and storage-footprint evidence of a completed format migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchStorageMigrationReport {
    pub previous_min_reader_version: u16,
    pub new_min_reader_version: u16,
    pub previous_generation: u64,
    pub new_generation: u64,
    /// Total length of the artifacts referenced by the previous selector.
    pub previous_disk_bytes: u64,
    /// Total length of the artifacts referenced by the newly selected generation.
    pub new_disk_bytes: u64,
    pub document_count: usize,
    /// Peak working memory (bytes) tracked across the streaming rewrite ledger
    /// and vector index builder (`0` when the startup migration was an
    /// idempotent no-op).
    pub peak_working_memory_bytes: u64,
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

pub(in crate::out_of_core) fn source_vector_quantization(
    manifest: &SearchOutOfCoreManifestBody,
) -> SearchVectorQuantizationMode {
    let mut mode = manifest.vector_quantization;
    for segment in &manifest.segments {
        if segment.vector_quantization.rank() > mode.rank() {
            mode = segment.vector_quantization;
        }
    }
    if manifest.min_reader_version < manifest_version::UNICODE_FOLD_ANALYZER_VERSION {
        if manifest.min_reader_version >= manifest_version::QUANTIZED_RABITQ_4BIT_ONLY_VERSION
            && mode.rank() < SearchVectorQuantizationMode::RaBitQ4BitOnly.rank()
        {
            mode = SearchVectorQuantizationMode::RaBitQ4BitOnly;
        } else if manifest.min_reader_version
            >= manifest_version::QUANTIZED_F16_DISKANN_RABITQ_VERSION
            && mode.rank() < SearchVectorQuantizationMode::Float16DiskAnnRaBitQ.rank()
        {
            mode = SearchVectorQuantizationMode::Float16DiskAnnRaBitQ;
        }
    }
    mode
}

pub(in crate::out_of_core) fn source_storage_format(
    manifest: &SearchOutOfCoreManifestBody,
) -> SearchOutOfCoreStorageFormat {
    let legacy_version_fallback =
        manifest.min_reader_version < manifest_version::UNICODE_FOLD_ANALYZER_VERSION;
    if (legacy_version_fallback
        && manifest.min_reader_version >= manifest_version::COMPACT_VECTOR_STORAGE_VERSION)
        || manifest
            .segments
            .iter()
            .any(|segment| segment.vector_storage.is_deduplicated())
    {
        SearchOutOfCoreStorageFormat::CompactDeduplicated
    } else if (legacy_version_fallback
        && manifest.min_reader_version >= manifest_version::METADATA_BLOCKS_VERSION)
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
                .saturating_add(segment.objects.lexical_payload.byte_length)
                .saturating_add(segment.rabitq_artifact_len.unwrap_or(0))
        })
        .sum();
    let mutations: u64 = manifest.mutation_runs.iter().map(|run| run.len).sum();
    let snapshot = manifest
        .resident_snapshot
        .map_or(0, |snapshot| snapshot.object.byte_length);
    segments.saturating_add(mutations).saturating_add(snapshot)
}

/// Proof of writable exclusive database startup ownership bound to the actual
/// graph/projection pair, retained through preflight, rewrite, atomic
/// publication, and reopened verification.
///
/// Ties the internal `hawdb-search` migration entry point to an active writable
/// [`hawdb_storage::ownership::DatabaseDirectoryLease`] on an initialized HawDB
/// database/branch directory alongside process-local and cross-process search
/// reader/publisher locks and durable `.search_projection.graph_binding`
/// verification.
#[doc(hidden)]
pub struct StartupMigrationOwnership {
    _graph_lease: std::sync::Arc<hawdb_storage::ownership::DatabaseDirectoryLease>,
    binding_identity: String,
}

impl StartupMigrationOwnership {
    /// Constructs a startup migration ownership proof from a live, writable
    /// [`hawdb_storage::ownership::DatabaseDirectoryLease`] on an initialized
    /// HawDB database directory. Read-only leases and non-database directories
    /// are rejected.
    #[doc(hidden)]
    pub fn from_database_lease(
        graph_lease: &std::sync::Arc<hawdb_storage::ownership::DatabaseDirectoryLease>,
    ) -> Result<Self> {
        if !graph_lease.is_writable() {
            return Err(HawDBError::ReadOnly {
                operation: "migrate_search_storage_format",
            });
        }
        let binding_identity = graph_lease.graph_binding_identity()?.ok_or_else(|| {
            HawDBError::Semantic(
                "startup search storage migration requires a lease on an initialized branch-head HawDB database directory with a durable identity; open legacy single-root graphs writable without search migration to initialize durable branch metadata, then explicitly adopt or rebuild the search projection binding"
                    .to_string(),
            )
        })?;
        Ok(Self {
            _graph_lease: std::sync::Arc::clone(graph_lease),
            binding_identity,
        })
    }

    pub(super) fn binding_identity(&self) -> &str {
        &self.binding_identity
    }
}

/// Explicitly adopts an existing legacy external search projection directory
/// (lacking `.search_projection.graph_binding`) under `ownership`, serialized
/// through the projection's publish lease and atomic no-replace publication.
///
/// Returns `Ok(true)` when `.search_projection.graph_binding` was newly
/// created, `Ok(false)` when it was already bound to the same owner, and an
/// error without modifying disk when bound to a different graph database or
/// when another publisher/migration holds the projection lease.
#[doc(hidden)]
pub fn adopt_legacy_graph_binding(
    root: impl AsRef<Path>,
    ownership: &StartupMigrationOwnership,
) -> Result<bool> {
    let root = root.as_ref();
    let _publish_lease = publish_lease::SearchProjectionPublishLease::acquire(root)?;
    match crate::projection_ownership::record_graph_binding_if_absent(
        root,
        ownership.binding_identity(),
    )? {
        crate::projection_ownership::GraphBindingRecordOutcome::Recorded => Ok(true),
        crate::projection_ownership::GraphBindingRecordOutcome::AlreadyBoundToSameOwner => {
            Ok(false)
        }
    }
}

/// Opaque preflighted pre-ready startup search storage migration holding
/// exclusive cross-process reader and publication ownership until
/// [`Self::execute`] commits and verifies or `Drop` releases ownership cleanly.
///
/// Internal to the `hawdb` embedded startup facade; not a public live-service
/// migration handle.
#[doc(hidden)]
pub struct StartupSearchStorageMigration {
    root: std::path::PathBuf,
    config: SearchOutOfCoreConfig,
    target_analyzer_lexicon: crate::SearchAnalyzerLexicon,
    lexical_term_policy: crate::SearchLexicalTermPolicy,
    lexical_source_policy: crate::SearchLexicalSourcePolicy,
    options: SearchStorageMigrationOptions,
    reader: SearchOutOfCoreReader,
    // Drop order: release ExclusiveMigrationGuard before SearchProjectionPublishLease
    // so no other migration can race exclusive-to-shared lock handoff.
    exclusive_guard: super::root_registry::ExclusiveMigrationGuard,
    lease: SearchProjectionPublishLease,
    needs_rewrite: bool,
    previous_min_reader_version: u16,
    previous_generation: u64,
    previous_disk_bytes: u64,
    // Release graph admission after the projection's reader and publication guards.
    _ownership: StartupMigrationOwnership,
}

impl StartupSearchStorageMigration {
    /// Whether executing this preflighted startup migration will rewrite the
    /// search projection or finish as an idempotent no-op.
    #[doc(hidden)]
    pub fn needs_rewrite(&self) -> bool {
        self.needs_rewrite
    }

    /// Executes the preflighted startup migration under the already-held
    /// exclusive cross-process reader and publication ownership, verifies the
    /// reopened projection before releasing exclusive ownership, and transitions
    /// into the returned serving [`SearchOutOfCoreReader`].
    ///
    /// Startup migration runs before readiness: it optimizes memory through
    /// streaming, batching, and lexical spilling without imposing a hard
    /// working-memory or host-governor memory cap that would reject the upgrade,
    /// and reports representative [`SearchStorageMigrationReport::peak_working_memory_bytes`].
    #[doc(hidden)]
    pub fn execute(mut self) -> Result<(SearchOutOfCoreReader, SearchStorageMigrationReport)> {
        self.lease.with_captured_directory(|directory| {
            crate::projection_ownership::require_verified_graph_binding_in_directory(
                directory,
                &self.root,
                self._ownership.binding_identity(),
            )
        })?;
        if !self.needs_rewrite {
            let report = SearchStorageMigrationReport {
                previous_min_reader_version: self.previous_min_reader_version,
                new_min_reader_version: self.previous_min_reader_version,
                previous_generation: self.previous_generation,
                new_generation: self.previous_generation,
                previous_disk_bytes: self.previous_disk_bytes,
                new_disk_bytes: self.previous_disk_bytes,
                document_count: self.reader.manifest.document_count,
                peak_working_memory_bytes: 0,
                migrated: false,
            };
            self.reader._serving_access = Some(std::sync::Arc::new(
                self.exclusive_guard.transition_to_serving_reader()?,
            ));
            drop(self.lease);
            return Ok((self.reader, report));
        }

        let task_context = RuntimeTaskContext::default();
        let report = self.reader.rewrite_storage_format_under_lease(
            &self.options,
            &mut self.lease,
            task_context,
        )?;
        let expected_docs = self.reader.manifest.document_count;
        drop(self.reader);
        let verified = SearchOutOfCoreReader::open_for_exclusive_migration(
            &self.root,
            self.config,
            self.target_analyzer_lexicon.clone(),
            self.lexical_term_policy,
            self.lexical_source_policy,
        )?;
        let mut verified = verified;
        let expected_analyzer = self.target_analyzer_lexicon.lexical_analyzer_mode();
        let expected_language = self.target_analyzer_lexicon.analyzer_language();
        let expected_compound = self.target_analyzer_lexicon.compound_splitting();
        if verified.manifest.generation != report.new_generation
            || verified.manifest.document_count != report.document_count
            || verified.manifest.document_count != expected_docs
            || verified.manifest.min_reader_version != report.new_min_reader_version
            || verified.lexical_analyzer_mode() != expected_analyzer
            || verified.analyzer_language() != expected_language
            || verified.compound_splitting() != expected_compound
        {
            return Err(HawDBError::Storage(format!(
                "reopened migrated search generation {} (docs={}, v{}, analyzer={:?}, lang={:?}, compound={}) disagrees with committed migration {} (docs={}, v{}, analyzer={expected_analyzer:?}, lang={expected_language:?}, compound={expected_compound})",
                verified.manifest.generation,
                verified.manifest.document_count,
                verified.manifest.min_reader_version,
                verified.lexical_analyzer_mode(),
                verified.analyzer_language(),
                verified.compound_splitting(),
                report.new_generation,
                report.document_count,
                report.new_min_reader_version,
            )));
        }
        verified._serving_access = Some(std::sync::Arc::new(
            self.exclusive_guard.transition_to_serving_reader()?,
        ));
        drop(self.lease);
        #[cfg(test)]
        if let Some(hook) = AFTER_PUBLISH_HOOK.with(|slot| slot.borrow_mut().take()) {
            hook()?;
        }
        Ok((verified, report))
    }
}

/// Internal cross-crate preflight entry point for `hawdb`'s `EmbeddedStore`
/// pre-ready startup path. Not exposed on `SearchOutOfCoreReader` or re-exported
/// by `hawdb`.
///
/// Requires a live writable [`StartupMigrationOwnership`] proof tied to the
/// opening database's exclusive directory lease, verifies that the search
/// projection's durable `.search_projection.graph_binding` matches that exact
/// database identity (refusing both unrelated graph leases and unverified
/// legacy external projections before creating any stage or mutating disk),
/// acquires and retains cross-process publication exclusion
/// (`SearchProjectionPublishLease`) and process-local + cross-process exclusive
/// reader exclusion (`ExclusiveMigrationGuard`), and validates selector version
/// compatibility, downgrade refusal, and one-way upgrade authorization before
/// returning an opaque [`StartupSearchStorageMigration`] handle that retains
/// the graph lease through reopened verification.
#[doc(hidden)]
pub fn preflight_startup_storage_migration(
    path: impl AsRef<Path>,
    config: SearchOutOfCoreConfig,
    analyzer_lexicon: crate::SearchAnalyzerLexicon,
    lexical_source_policy: crate::SearchLexicalSourcePolicy,
    options: &SearchStorageMigrationOptions,
    ownership: StartupMigrationOwnership,
) -> Result<StartupSearchStorageMigration> {
    preflight_startup_storage_migration_with_term_policy(
        path,
        config,
        analyzer_lexicon,
        crate::SearchLexicalTermPolicy::default(),
        lexical_source_policy,
        options,
        ownership,
    )
}

#[doc(hidden)]
pub fn preflight_startup_storage_migration_with_term_policy(
    path: impl AsRef<Path>,
    config: SearchOutOfCoreConfig,
    analyzer_lexicon: crate::SearchAnalyzerLexicon,
    lexical_term_policy: crate::SearchLexicalTermPolicy,
    lexical_source_policy: crate::SearchLexicalSourcePolicy,
    options: &SearchStorageMigrationOptions,
    ownership: StartupMigrationOwnership,
) -> Result<StartupSearchStorageMigration> {
    preflight_storage_migration(
        path,
        config,
        analyzer_lexicon,
        lexical_term_policy,
        lexical_source_policy,
        options,
        ownership,
        false,
    )
}

// Runtime deltas alone do not require a format upgrade. Only an explicit
// compaction request should fold them into an otherwise matching generation.
#[allow(clippy::too_many_arguments)]
fn preflight_storage_migration(
    path: impl AsRef<Path>,
    config: SearchOutOfCoreConfig,
    analyzer_lexicon: crate::SearchAnalyzerLexicon,
    lexical_term_policy: crate::SearchLexicalTermPolicy,
    lexical_source_policy: crate::SearchLexicalSourcePolicy,
    options: &SearchStorageMigrationOptions,
    ownership: StartupMigrationOwnership,
    compact_pending_mutations: bool,
) -> Result<StartupSearchStorageMigration> {
    let root = path.as_ref().to_path_buf();
    crate::projection_ownership::require_verified_graph_binding(
        &root,
        ownership.binding_identity(),
    )?;
    let preflight_task = RuntimeTaskContext::default();
    let memory = crate::build_memory::BuildMemory::new(&preflight_task)?;
    // Acquire SearchProjectionPublishLease BEFORE ExclusiveMigrationGuard
    // so that releasing the exclusive access lock and re-acquiring the
    // shared reader lock during `transition_to_serving_reader` stays
    // serialized against any competing migration across processes.
    let lease =
        SearchProjectionPublishLease::acquire_with_context(&root, &memory, &preflight_task)?;
    if lease.has_readers() {
        return Err(HawDBError::ProjectionBusy);
    }
    let exclusive_guard =
        lease.with_captured_directory(super::root_registry::ExclusiveMigrationGuard::acquire)?;
    // Re-check durable graph binding on the captured locked directory inode
    // so a concurrent rename/symlink swap cannot redirect migration (#2386).
    lease.with_captured_directory(|directory| {
        crate::projection_ownership::require_verified_graph_binding_in_directory(
            directory,
            &root,
            ownership.binding_identity(),
        )
    })?;
    let active_bytes = read_bounded_file(
        &root.join(OUT_OF_CORE_MANIFEST_FILE),
        MAX_OUT_OF_CORE_MANIFEST_BYTES,
    )?;
    let active_manifest = SearchOutOfCoreManifestBody::decode(&active_bytes)?;
    let source_analyzer = active_manifest.lexical_analyzer_mode;
    let source_language = active_manifest.analyzer_language;
    let source_compound = active_manifest.compound_splitting;
    let mut source_lexicon = analyzer_lexicon
        .clone()
        .with_lexical_analyzer_mode(source_analyzer)
        .with_optional_analyzer_language(source_language)
        .with_compound_splitting(source_compound);
    source_lexicon.legacy_language = source_language.is_some()
        && active_manifest.min_reader_version == manifest_version::LEGACY_LANGUAGE_ANALYZER_VERSION;
    let requested_analyzer = analyzer_lexicon.lexical_analyzer_mode();
    let requested_language = analyzer_lexicon.analyzer_language();
    let requested_compound = analyzer_lexicon.compound_splitting();
    let target_language = options.analyzer_language.or(source_language);
    let target_compound = source_compound;
    let target_analyzer = options.lexical_analyzer_mode.unwrap_or_else(|| {
        if target_language.is_some() {
            crate::SearchLexicalAnalyzerMode::UnicodeFold
        } else {
            source_analyzer
        }
    });
    if target_language.is_some() && target_analyzer != crate::SearchLexicalAnalyzerMode::UnicodeFold
    {
        return Err(HawDBError::Semantic(format!(
            "analyzer_language {target_language:?} requires lexical_analyzer_mode UnicodeFold (got {target_analyzer:?})"
        )));
    }
    if !requested_analyzer.is_default() && requested_analyzer != target_analyzer {
        return Err(HawDBError::Semantic(format!(
            "configured lexical analyzer mode {requested_analyzer:?} disagrees with migration target {target_analyzer:?}; set SearchStorageMigrationOptions::with_lexical_analyzer_mode({requested_analyzer:?}) to migrate or match the active projection's mode ({source_analyzer:?})"
        )));
    }
    if requested_language.is_some() && requested_language != target_language {
        return Err(HawDBError::Semantic(format!(
            "configured analyzer_language {requested_language:?} disagrees with migration target {target_language:?}; set SearchStorageMigrationOptions::with_analyzer_language to migrate or match the active projection's language ({source_language:?})"
        )));
    }
    if requested_compound != target_compound {
        return Err(HawDBError::Semantic(format!(
            "configured compound_splitting ({requested_compound}) disagrees with active projection's compound_splitting ({source_compound})"
        )));
    }
    if target_compound
        && !target_language.is_some_and(hawdb_core::text_analysis::supports_compound_splitting)
    {
        return Err(HawDBError::Semantic(format!(
            "compound_splitting is not supported for analyzer_language {target_language:?}; rebuild into a new directory without compound_splitting"
        )));
    }
    let target_analyzer_lexicon = analyzer_lexicon
        .with_lexical_analyzer_mode(target_analyzer)
        .with_optional_analyzer_language(target_language)
        .with_compound_splitting(target_compound);
    if target_analyzer.rank() < source_analyzer.rank() {
        return Err(HawDBError::Semantic(format!(
            "cannot downgrade lexical analyzer mode from {source_analyzer:?} to {target_analyzer:?}; migrations support upgrades and same-mode compaction only"
        )));
    }
    let reader = SearchOutOfCoreReader::open_for_exclusive_migration(
        &root,
        config.clone(),
        source_lexicon,
        lexical_term_policy,
        lexical_source_policy,
    )?;
    let previous_min_reader_version = reader.manifest.min_reader_version;
    let previous_generation = reader.manifest.generation;
    let previous_disk_bytes = manifest_artifact_bytes(&reader.manifest);
    let target = options.target_format;
    let target_quantization = options.vector_quantization;
    if target_quantization.requires_compact_deduplicated()
        && target != SearchOutOfCoreStorageFormat::CompactDeduplicated
    {
        return Err(HawDBError::Semantic(format!(
            "vector quantization mode {target_quantization:?} requires SearchOutOfCoreStorageFormat::CompactDeduplicated (got {target:?})"
        )));
    }
    let target_min_version = target
        .min_reader_version()
        .max(target_quantization.min_reader_version().unwrap_or(0))
        .max(target_analyzer.min_reader_version().unwrap_or(0))
        .max(
            target_language
                .map(manifest_version::analyzer_language_min_version)
                .unwrap_or(0),
        )
        .max(if target_compound {
            manifest_version::COMPOUND_SPLITTING_VERSION
        } else {
            0
        });
    let source_format = source_storage_format(&reader.manifest);
    let source_quantization = source_vector_quantization(&reader.manifest);

    // Compare storage format profiles independently of orthogonal selector
    // features (such as V4 value-summary descriptors, #1746) so an existing
    // V4 `Compatible` projection is not misclassified as a downgrade. Refuse
    // any format-profile or quantization downgrade before creating a stage or
    // mutating disk, even when the source contains pending mutation runs.
    if target.format_rank() < source_format.format_rank() {
        return Err(HawDBError::Execution(format!(
            "cannot downgrade search storage format from {source_format:?} (selector version {previous_min_reader_version}) to {target:?} (version {target_min_version}); migrations support upgrades and same-format compaction only"
        )));
    }
    if target_quantization.rank() < source_quantization.rank() {
        return Err(HawDBError::Semantic(format!(
            "cannot downgrade vector quantization mode from {source_quantization:?} (selector version {previous_min_reader_version}) to {target_quantization:?} (version {target_min_version}); upgrades and same-mode compaction only"
        )));
    }
    if target_quantization == SearchVectorQuantizationMode::RaBitQ4BitOnly
        && source_quantization != SearchVectorQuantizationMode::RaBitQ4BitOnly
        && !options.authorize_lossy_vector_drop
    {
        return Err(HawDBError::Semantic(
            "migrating to rabitq_4bit_only irreversibly drops raw vectors and requires authorize_lossy_vector_drop=true"
                .to_string(),
        ));
    }

    // Require the selector's `min_reader_version` to already satisfy an
    // upgraded target profile alongside segment encodings so `already_migrated`
    // can never short-circuit while the selector floor is still at a legacy
    // version (which would skip upgrade authorization and let subsequent
    // ordinary writes inherit the old Compatible profile).
    let version_meets_target = (target == SearchOutOfCoreStorageFormat::Compatible
        && target_quantization == SearchVectorQuantizationMode::Float32
        && target_analyzer == crate::SearchLexicalAnalyzerMode::Legacy
        && target_language.is_none())
        || previous_min_reader_version >= target_min_version;
    let quantization_matches = reader.manifest.vector_quantization == target_quantization
        && reader
            .manifest
            .segments
            .iter()
            .all(|segment| segment.vector_quantization == target_quantization);
    let analyzer_matches = reader.lexical_analyzer_mode() == target_analyzer
        && reader.analyzer_language() == target_language;
    let resident_snapshot_cleaned = target != SearchOutOfCoreStorageFormat::CompactDeduplicated
        || (reader.manifest.resident_snapshot.is_none()
            && reader.manifest.resident_snapshot_absent);
    let already_migrated = version_meets_target
        && quantization_matches
        && analyzer_matches
        && resident_snapshot_cleaned
        && (!compact_pending_mutations || reader.manifest.mutation_runs.is_empty())
        && reader.manifest.segments.iter().all(|segment| {
            segment.metadata_encoding == target.metadata_encoding()
                && segment.vector_storage == target.vector_storage_mode()
        });
    let upgrades_profile = target_min_version > previous_min_reader_version
        || target.format_rank() > source_format.format_rank()
        || target_quantization.rank() > source_quantization.rank()
        || target_analyzer.rank() > source_analyzer.rank()
        || u8::from(target_language.is_some()) > u8::from(source_language.is_some());
    if !already_migrated && upgrades_profile && !options.authorize_one_way_upgrade {
        return Err(HawDBError::Execution(format!(
            "migrating search storage format from ({source_format:?}, {source_quantization:?}, {source_analyzer:?}, {source_language:?}, selector version {previous_min_reader_version}) to ({target:?}, {target_quantization:?}, {target_analyzer:?}, {target_language:?}, selector version {target_min_version}) is a one-way upgrade and requires authorize_one_way_upgrade=true"
        )));
    }

    Ok(StartupSearchStorageMigration {
        root,
        config,
        target_analyzer_lexicon,
        lexical_term_policy,
        lexical_source_policy,
        options: options.clone(),
        reader,
        exclusive_guard,
        lease,
        needs_rewrite: !already_migrated,
        previous_min_reader_version,
        previous_generation,
        previous_disk_bytes,
        _ownership: ownership,
    })
}

impl SearchOutOfCoreReader {
    fn rewrite_storage_format_under_lease(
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
        let target_language = options
            .analyzer_language
            .or_else(|| self.analyzer_language());
        let target_analyzer = options.lexical_analyzer_mode.unwrap_or_else(|| {
            if target_language.is_some() {
                crate::SearchLexicalAnalyzerMode::UnicodeFold
            } else {
                self.lexical_analyzer_mode()
            }
        });

        let mut build_options = options.build_options.clone();
        build_options.source_graph_commit_epoch = self.manifest.source_graph_commit_epoch;
        build_options.import_source_graph_commit_epoch =
            self.manifest.import_source_graph_commit_epoch;
        build_options.vector_scoring = self.manifest.vector_scoring;
        build_options.analyzer_lexicon = self
            .analyzer_lexicon
            .clone()
            .with_lexical_analyzer_mode(target_analyzer)
            .with_optional_analyzer_language(target_language)
            .with_compound_splitting(self.compound_splitting());
        build_options.embedding_manifest = self.embedding_manifest();
        build_options.vector_index_descriptor = self.vector_index_descriptor()?;
        build_options.lexical_max_document_source_bytes =
            self.lexical_source_policy.max_document_source_bytes();
        build_options.lexical_max_document_tokens =
            self.lexical_source_policy.max_document_tokens();
        build_options.vector_quantization = options.vector_quantization;

        let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
            &self.root,
            build_options,
            task_context,
        )?
        .with_storage_format(target);
        writer.set_lexical_term_policy(self.lexical_term_policy());
        let preserve_typed_synopsis =
            self.manifest.segments.iter().any(|segment| {
                segment.descriptor_version == Some(TYPED_SYNOPSIS_DESCRIPTOR_VERSION)
            });
        if preserve_typed_synopsis {
            writer.set_typed_metadata_synopsis(true);
        }
        if target == SearchOutOfCoreStorageFormat::CompactDeduplicated {
            writer.set_drop_resident_snapshot(true);
        }
        let memory_ledger = writer.memory_ledger();
        // Fence both preparation and final selector publication to this
        // reader's pinned generation under the caller-held exclusive lease.
        writer.expect_active_generation(previous_generation);
        // Pin the upgraded storage profile's minimum reader version (`v5` for
        // `MetadataBlocks`, `v6` for `CompactDeduplicated`, `v7` for
        // `Float16DiskAnnRaBitQ`, `v8` for `RaBitQ4BitOnly`, `v9` for
        // `UnicodeFold`, `v10` for V5 typed metadata synopses, `v12` for
        // `analyzer_language` (European), `v13` for `compound_splitting`,
        // `v14` for CJK `analyzer_language`, `v15` for Indic
        // `analyzer_language`). For `Compatible`
        // (`<= v4`, `Float32`), `min_reader_version` follows `#1763`/`#1746`.
        let floor_version = target
            .min_reader_version()
            .max(
                options
                    .vector_quantization
                    .min_reader_version()
                    .unwrap_or(0),
            )
            .max(target_analyzer.min_reader_version().unwrap_or(0))
            .max(if preserve_typed_synopsis {
                manifest_version::TYPED_METADATA_SYNOPSIS_VERSION
            } else {
                0
            })
            .max(
                target_language
                    .map(manifest_version::analyzer_language_min_version)
                    .unwrap_or(0),
            )
            .max(if self.compound_splitting() {
                manifest_version::COMPOUND_SPLITTING_VERSION
            } else {
                0
            });
        if target != SearchOutOfCoreStorageFormat::Compatible
            || options.vector_quantization != SearchVectorQuantizationMode::Float32
            || target_analyzer != crate::SearchLexicalAnalyzerMode::Legacy
            || preserve_typed_synopsis
            || target_language.is_some()
            || self.compound_splitting()
        {
            writer.set_min_reader_version_floor(floor_version);
        }

        // Fail fast under `writer.memory` before scanning if the active
        // selector already moved past the generation pinned by this reader.
        writer.check_expected_active_generation()?;

        // Stream all visible documents in deterministic ID order through the
        // writer's streaming BuildMemory pipeline without materializing a
        // corpus-wide ID inventory or imposing a migration memory cap.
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
        let peak_working_memory_bytes = u64::try_from(
            memory_ledger
                .snapshot()
                .peak_bytes
                .max(report.rabitq_peak_build_working_bytes),
        )
        .unwrap_or(u64::MAX);
        Ok(SearchStorageMigrationReport {
            previous_min_reader_version,
            new_min_reader_version: published_manifest.min_reader_version,
            previous_generation,
            new_generation: published_manifest.generation,
            previous_disk_bytes,
            new_disk_bytes,
            document_count: published_manifest.document_count,
            peak_working_memory_bytes,
            migrated: true,
        })
    }
}

#[cfg(test)]
mod tests;
