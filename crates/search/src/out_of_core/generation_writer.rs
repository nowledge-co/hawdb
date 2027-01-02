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

use crate::build_control::checkpoint;
use crate::build_memory::{
    checked_add, checked_mul, AdmittedDocument, BuildMemory, SET_ENTRY_BYTES, SPOOL_BUFFER_BYTES,
};
use crate::document_encoding::{DocumentEncoding, Header, HeaderSource};
use crate::error::{HawDBError, Result};
use crate::generation_cleanup::{once::PreparedCleanup, SearchProjectionCleanupOptions};
#[cfg(test)]
use crate::lexical_projection::artifact_file as lexical_artifact_file;
use crate::lexical_projection::{
    analyzer_digest as lexical_analyzer_digest, DocumentsDigest, LexicalProjectionConfig,
    LexicalProjectionWriter, DEFAULT_MAX_MANIFEST_BYTES, MANIFEST_FILE as LEXICAL_MANIFEST_FILE,
};
use crate::{
    SearchAnalyzerLexicon, SearchDocument, SearchEmbeddingManifest, SearchLexicalSourcePolicy,
    SearchLexicalTermPolicy, NOWLEDGE_MEMORY_MATERIALIZED_METADATA_PATHS,
    NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS, SEARCH_DOCUMENT_ID_FIELD,
};
use artifacts::SegmentArtifactBuilder;
use hawdb_core::RuntimeTaskContext;
use hawdb_executor::QueryMemoryLease;
use hawdb_storage::file_io::{self as fs, File, OpenOptions};
#[cfg(test)]
use publication::file_len_checksum;
use publication::{preseal_stage, publish_presealed_generation, PresealedStage};
use publication::{publish_generation, ActiveManifestUpdate, PublishGenerationInput};
use rabitq::VectorArtifactBuilder;
use serde::{Deserialize, Serialize};
pub(in crate::out_of_core) use spool::StageDirectory;
pub use spool::{SearchStagingCleanupDetails, SearchStagingCleanupReport};
use spool::{SpoolSource, SPOOL_FRAME_HEADER_BYTES, SPOOL_HEADER};
use std::collections::BTreeSet;
use std::io::{BufWriter, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;

mod artifact_name;
mod artifacts;
mod compaction;
mod consumer;
mod context_memory;
pub(in crate::out_of_core) mod delta;
pub(super) mod discovery;
mod governed;
mod initial;
pub(in crate::out_of_core) mod io;
mod io_phase;
pub(super) mod mutations;
pub(super) mod unordered;
pub use unordered::{
    SearchAdmittedConsumerDocuments, SearchBaselineComparisonLimits,
    SearchBaselineComparisonReport, SearchComparedConsumerDocuments, SearchMatchedBaseline,
    SearchMutationInspectionInput, SearchMutationInspectionStep, SearchMutationSortStep,
    SearchMutationSortStepLimits, SearchMutationSortStepUsage, SearchOutOfCoreBaselineComparison,
    SearchOutOfCoreDeltaComparison, SearchOutOfCoreUnorderedMutationWriter,
    SearchOutOfCoreUnorderedReplacementWriter, SearchUnorderedMutationLimits,
    SearchUnorderedMutationReport,
};
#[cfg(feature = "vector-search")]
mod diskann;
mod prepared;
mod publication;
mod rabitq;
#[cfg(feature = "vector-search")]
mod rabitq_memory;
mod spool;
mod streamed;
pub use mutations::SearchOutOfCoreMutationWriter;
#[cfg(test)]
mod tests;

pub(super) use compaction::segment_counts;
pub(in crate::out_of_core) use compaction::stream_all_visible_documents;
pub use compaction::{
    ScheduledSearchOutOfCoreSegmentCompactionReport, SearchOutOfCoreSegmentCompaction,
    SearchOutOfCoreSegmentCompactionPolicy, SearchOutOfCoreSegmentCompactionReport,
    SearchOutOfCoreSegmentCompactionStopReason, SearchProjectionSegmentCounts,
};
pub use delta::{SearchOutOfCoreGenerationUpdate, SearchOutOfCorePreparedUpdate};
pub use governed::{
    GovernedSearchGenerationUpdate, GovernedSearchGenerationWriter, SearchGenerationAdmission,
};
pub use prepared::{PreparedSearchPublication, SearchOutOfCorePreparedGeneration};
pub(crate) use publication::PublishedCleanupHint;

const STAGE_METADATA_FILE: &str = "search_projection_metadata_payloads.stage.hawdb";
const STAGE_VECTOR_FILE: &str = "search_projection_vector_payloads.stage.hawdb";

pub(super) fn generation_changed(expected: u64, actual: u64) -> HawDBError {
    if actual > expected {
        HawDBError::TransactionConflict {
            read_epoch: expected,
            committed_epoch: actual,
            key: "search projection base changed".into(),
        }
    } else {
        HawDBError::StorageIntegrity(format!(
            "search projection generation regressed: expected {expected}, got {actual}"
        ))
    }
}

/// Explicit admission limits and immutable identity for a streaming out-of-core build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchOutOfCoreGenerationBuildOptions {
    pub max_documents: NonZeroUsize,
    pub max_logical_document_bytes: NonZeroU64,
    pub max_spool_bytes: NonZeroU64,
    pub max_record_bytes: NonZeroU64,
    pub max_delta_operations: NonZeroUsize,
    pub max_delta_working_bytes: NonZeroU64,
    /// Maximum documents in one new input content closure.
    /// Compaction outputs use the separate typed compaction input policy.
    pub max_content_documents: NonZeroUsize,
    /// Target complete descriptor/payload/lexical/vector bytes per new input closure.
    /// Initial and incremental input splits before one final selector publication.
    /// An indivisible one-document owner may exceed this target; segment, record
    /// and whole-publication admission limits remain hard ceilings.
    pub max_content_artifact_bytes: NonZeroU64,
    pub max_segment_uncompressed_bytes: NonZeroU64,
    pub max_segment_compressed_bytes: NonZeroU64,
    pub max_generation_bytes: NonZeroU64,
    pub max_descriptor_working_bytes: NonZeroU64,
    pub max_metadata_fields: NonZeroUsize,
    pub max_metadata_field_bytes: NonZeroU64,
    pub lexical_build_memory_bytes: NonZeroU64,
    pub lexical_max_spill_bytes: NonZeroU64,
    pub lexical_max_spill_runs: NonZeroUsize,
    pub lexical_max_merge_fan_in: NonZeroUsize,
    pub lexical_max_document_source_bytes: NonZeroU64,
    /// Weighted analyzed token events admitted per document, independent of body bytes.
    pub lexical_max_document_tokens: NonZeroUsize,
    pub rabitq_segment_rows: NonZeroUsize,
    /// Shared candidate construction bound, including DiskANN graph builds.
    /// Default 128 MiB. Charged to the build's memory ledger, which is capped
    /// by the task's memory reservation; segment compaction selects only
    /// merges whose DiskANN build fits this bound (#2098).
    pub rabitq_build_memory_bytes: NonZeroUsize,
    pub rabitq_transform_seed: u64,
    /// Default raw-vector graph for unbound projections. `None` explicitly
    /// selects the legacy RaBitQ builder and its options below. A schema-bound
    /// definition always owns its backend and construction settings instead.
    /// Legacy unbound cosine content with zero vectors retains RaBitQ storage;
    /// ordinary queries use exact scoring for those incompatible graph layers.
    pub vector_backend: Option<hawdb_core::VectorIndexBackend>,
    #[cfg(feature = "vector-search")]
    pub rabitq_bit_width: hawdb_vector_projection::RaBitQBitWidth,
    pub vector_quantization: crate::out_of_core::SearchVectorQuantizationMode,
    pub source_graph_commit_epoch: Option<u64>,
    pub import_source_graph_commit_epoch: Option<u64>,
    pub embedding_manifest: Option<SearchEmbeddingManifest>,
    pub vector_index_descriptor: Option<hawdb_core::VectorIndexDescriptor>,
    pub vector_scoring: crate::SearchVectorScoring,
    pub analyzer_lexicon: SearchAnalyzerLexicon,
    pub cleanup_options: SearchProjectionCleanupOptions,
}

/// Default `rabitq_build_memory_bytes`: the vector index build budget. The
/// build navigates a memory-mapped spill of the source vectors, so it charges
/// only graph, scratch and build state (about 241 B per vector at d = 1024 and
/// degree 32): 128 MiB fits 556,902 vectors by memory alone. Compaction
/// selection additionally caps one merge by build work
/// (`MAX_DISKANN_MERGE_VECTORS`). The budget is a cap, charged only as needed,
/// inside the build's memory reservation (`working_memory_bytes`, 256 MiB by
/// default for incremental maintenance) (#2098).
const DEFAULT_RABITQ_BUILD_MEMORY_BYTES: usize = 128 * 1024 * 1024;
/// Default `lexical_build_memory_bytes`.
const DEFAULT_LEXICAL_BUILD_MEMORY_BYTES: usize = 32 * 1024 * 1024;

impl Default for SearchOutOfCoreGenerationBuildOptions {
    fn default() -> Self {
        Self {
            max_documents: NonZeroUsize::new(100_000_000).unwrap(),
            max_logical_document_bytes: NonZeroU64::new(4 * 1024 * 1024 * 1024 * 1024).unwrap(),
            max_spool_bytes: NonZeroU64::new(4 * 1024 * 1024 * 1024 * 1024).unwrap(),
            max_record_bytes: NonZeroU64::new(16 * 1024 * 1024).unwrap(),
            max_delta_operations: NonZeroUsize::new(1_000_000).unwrap(),
            max_delta_working_bytes: NonZeroU64::new(1024 * 1024 * 1024).unwrap(),
            max_content_documents: NonZeroUsize::new(8192).unwrap(),
            max_content_artifact_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            max_segment_uncompressed_bytes: NonZeroU64::new(256 * 1024 * 1024).unwrap(),
            max_segment_compressed_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            max_generation_bytes: NonZeroU64::new(8 * 1024 * 1024 * 1024 * 1024).unwrap(),
            max_descriptor_working_bytes: NonZeroU64::new(256 * 1024 * 1024).unwrap(),
            max_metadata_fields: NonZeroUsize::new(256).unwrap(),
            max_metadata_field_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
            lexical_build_memory_bytes: NonZeroU64::new(DEFAULT_LEXICAL_BUILD_MEMORY_BYTES as u64)
                .unwrap(),
            lexical_max_spill_bytes: NonZeroU64::new(4 * 1024 * 1024 * 1024 * 1024).unwrap(),
            lexical_max_spill_runs: NonZeroUsize::new(4_096).unwrap(),
            lexical_max_merge_fan_in: NonZeroUsize::new(32).unwrap(),
            lexical_max_document_source_bytes: NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            lexical_max_document_tokens: NonZeroUsize::new(1_000_000).unwrap(),
            rabitq_segment_rows: NonZeroUsize::new(1_024).unwrap(),
            rabitq_build_memory_bytes: NonZeroUsize::new(DEFAULT_RABITQ_BUILD_MEMORY_BYTES)
                .unwrap(),
            rabitq_transform_seed: 0x534b_4549_4e56_5134,
            vector_backend: Some(Default::default()),
            #[cfg(feature = "vector-search")]
            rabitq_bit_width: hawdb_vector_projection::RaBitQBitWidth::default(),
            vector_quantization: crate::out_of_core::SearchVectorQuantizationMode::default(),
            source_graph_commit_epoch: None,
            import_source_graph_commit_epoch: None,
            embedding_manifest: None,
            vector_index_descriptor: None,
            vector_scoring: crate::SearchVectorScoring::default(),
            analyzer_lexicon: SearchAnalyzerLexicon::default(),
            cleanup_options: SearchProjectionCleanupOptions::default(),
        }
    }
}

/// Resource and identity evidence emitted by a streaming out-of-core generation build.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchOutOfCoreGenerationBuildReport {
    pub generation: u64,
    pub lexical_generation: u64,
    pub document_count: usize,
    pub vector_document_count: usize,
    pub documents_digest: u64,
    pub logical_document_bytes: u64,
    pub spool_bytes: u64,
    pub peak_record_bytes: u64,
    pub peak_segment_document_count: usize,
    pub peak_segment_encoded_bytes: u64,
    pub descriptor_working_bytes: u64,
    pub descriptor_bytes: u64,
    pub document_payload_bytes: u64,
    pub metadata_payload_bytes: u64,
    pub vector_payload_bytes: u64,
    pub lexical_artifact_bytes: u64,
    pub lexical_manifest_bytes: u64,
    pub rabitq_artifact_bytes: u64,
    /// Digest of the sole new RaBitQ artifact; absent for zero or multiple artifacts.
    pub rabitq_source_digest: Option<u64>,
    pub rabitq_peak_build_working_bytes: usize,
    pub manifest_bytes: u64,
    pub generation_bytes: u64,
    pub published_content_segments: usize,
    pub source_graph_commit_epoch: Option<u64>,
    pub embedding_dimension: Option<usize>,
    pub resident_document_count: usize,
    pub active_manifest_published_last: bool,
    pub cleanup_deleted_files: usize,
    pub cleanup_pending_files: usize,
    pub cleanup_pending_stages: usize,
    pub cleanup_retry_required: bool,
    /// Generation cleanup could not prove the active closure intact and
    /// deleted nothing; superseded generations remain until a retry succeeds.
    pub cleanup_closure_unverified: bool,
}

impl SearchOutOfCoreGenerationBuildReport {
    /// The publication's generation cleanup in the shape shared with
    /// resident checkpoints. Staging directories left for retry count as
    /// pending files.
    pub fn cleanup_outcome(&self) -> crate::SearchProjectionCleanupOutcome {
        crate::SearchProjectionCleanupOutcome {
            deleted_files: self.cleanup_deleted_files,
            pending_files: self
                .cleanup_pending_files
                .saturating_add(self.cleanup_pending_stages),
            closure_unverified: self.cleanup_closure_unverified,
            retry_required: self.cleanup_retry_required,
            verification_rehashed_bytes: 0,
            verification_reused_bytes: 0,
        }
    }
}

#[cfg(feature = "vector-search")]
struct RawQuantizedCompactionState {
    sources: Vec<Option<super::vector_reader::QuantizedFileSource>>,
    spill_path: context_memory::OwnedPath,
    spill_writer: Option<BufWriter<File>>,
}

/// Builds an immutable search generation without retaining the full document corpus.
///
/// Documents must be pushed in strictly increasing UTF-8 ID order. The writer
/// captures each body once and validates immutable spool records with bounded
/// scratch. Artifact production retains at most one segment of document headers
/// and encoded source ranges, and compresses document payloads into private files. The descriptor itself
/// remains bounded by `max_descriptor_working_bytes` because the serving reader
/// must retain that range index.
pub struct SearchOutOfCoreGenerationWriter {
    root: context_memory::OwnedPath,
    spool_path: context_memory::OwnedPath,
    // Close the spool before stage cleanup, including on Windows.
    spool: Option<io_phase::Spool>,
    held_spool: Option<spool::HeldSpool>,
    options: context_memory::Options,
    lexical_term_policy: SearchLexicalTermPolicy,
    max_lexical_manifest_bytes: NonZeroU64,
    last_document_id: Option<String>,
    document_count: usize,
    vector_document_count: usize,
    has_zero_vector: bool,
    logical_document_bytes: u64,
    spool_bytes: u64,
    peak_record_bytes: u64,
    embedding_dimension: Option<usize>,
    documents_digest: DocumentsDigest,
    metadata_fields: BTreeSet<String>,
    metadata_field_bytes: u64,
    expected_active_generation: Option<u64>,
    active_manifest_update: Option<ActiveManifestUpdate>,
    resident_snapshot: Option<super::ResidentSnapshot>,
    resident_snapshot_absent: bool,
    drop_resident_snapshot: bool,
    mutations: Option<delta::mutation::Prepared>,
    #[cfg(feature = "vector-search")]
    incremental_diskann: Option<diskann::IncrementalDiskAnnPlan>,
    #[cfg(feature = "vector-search")]
    raw_quantized_compaction: Option<RawQuantizedCompactionState>,
    poisoned: bool,
    needs_chinese_analyzer: bool,
    task_context: RuntimeTaskContext,
    memory: BuildMemory,
    // Keep charges after the payload fields so data drops before its leases.
    spool_memory: Option<QueryMemoryLease>,
    metadata_memory: QueryMemoryLease,
    last_id_memory: Option<QueryMemoryLease>,
    reserved_generation: Option<discovery::ReservedGeneration>,
    // Private source handles and leases close before deferred cleanup.
    stage: StageDirectory,
}

impl std::fmt::Debug for SearchOutOfCoreGenerationWriter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SearchOutOfCoreGenerationWriter")
            .field("root", &self.root)
            .field("stage", &self.stage.path)
            .field("document_count", &self.document_count)
            .field("logical_document_bytes", &self.logical_document_bytes)
            .field("spool_bytes", &self.spool_bytes)
            .field(
                "expected_active_generation",
                &self.expected_active_generation,
            )
            .field("active_manifest_update", &self.active_manifest_update)
            .field("poisoned", &self.poisoned)
            .finish_non_exhaustive()
    }
}

impl SearchOutOfCoreGenerationWriter {
    /// Configures the on-disk storage format profile for newly built segments
    /// without altering [`SearchOutOfCoreGenerationBuildOptions`]'s public
    /// struct-literal layout.
    pub fn with_storage_format(
        mut self,
        storage_format: super::SearchOutOfCoreStorageFormat,
    ) -> Self {
        self.options.set_storage_format(storage_format);
        self
    }

    /// Opts this generation into persisting V5 segment descriptors carrying
    /// exact `i64` and timestamp-millis typed metadata synopses (manifest
    /// reader version 10). Default `false` emits byte-identical V3/V4 output.
    pub fn with_typed_metadata_synopsis(mut self, enabled: bool) -> Self {
        self.options.set_typed_metadata_synopsis(enabled);
        self
    }

    pub fn with_vector_quantization(
        mut self,
        vector_quantization: super::SearchVectorQuantizationMode,
    ) -> Self {
        self.options.set_vector_quantization(vector_quantization);
        if let Some(floor) = vector_quantization.min_reader_version() {
            let next_floor = self
                .options
                .min_reader_version_floor()
                .unwrap_or(0)
                .max(floor);
            self.options.set_min_reader_version_floor(next_floor);
        }
        self
    }

    pub(in crate::out_of_core) fn expect_active_generation(&mut self, generation: u64) {
        self.expected_active_generation = Some(generation);
    }

    pub(in crate::out_of_core) fn memory_ledger(&self) -> hawdb_executor::QueryMemoryLedger {
        self.memory.ledger.clone()
    }

    pub(in crate::out_of_core) fn document_count(&self) -> usize {
        self.document_count
    }

    pub(in crate::out_of_core) fn set_min_reader_version_floor(&mut self, floor: u16) {
        self.options.set_min_reader_version_floor(floor);
    }

    pub(in crate::out_of_core) fn set_typed_metadata_synopsis(&mut self, enabled: bool) {
        self.options.set_typed_metadata_synopsis(enabled);
    }

    pub(in crate::out_of_core) fn set_drop_resident_snapshot(&mut self, drop: bool) {
        self.drop_resident_snapshot = drop;
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn enable_incremental_diskann(&mut self, plan: diskann::IncrementalDiskAnnPlan) {
        self.incremental_diskann = Some(plan);
    }

    pub(super) fn record_incremental_base_vector(&mut self, old_ordinal: u64) -> Result<()> {
        #[cfg(feature = "vector-search")]
        if let Some(plan) = self.incremental_diskann.as_mut() {
            plan.record_base(old_ordinal)?;
        }
        #[cfg(not(feature = "vector-search"))]
        let _ = old_ordinal;
        Ok(())
    }

    pub(super) fn record_incremental_inserted_vector(&mut self) -> Result<()> {
        #[cfg(feature = "vector-search")]
        if let Some(plan) = self.incremental_diskann.as_mut() {
            plan.record_inserted(&self.memory)?;
        }
        Ok(())
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn enable_raw_quantized_compaction(
        &mut self,
        sources: Vec<Option<super::vector_reader::QuantizedFileSource>>,
    ) -> Result<()> {
        if self.raw_quantized_compaction.is_some() {
            return Ok(());
        }
        let spill_path = context_memory::OwnedPath::join(
            &self.stage.path,
            Path::new("compaction-quantized.bin"),
            &self.memory,
            &self.task_context,
        )?;
        let spill_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&spill_path)?;
        let spill_writer = Some(BufWriter::with_capacity(SPOOL_BUFFER_BYTES, spill_file));
        self.raw_quantized_compaction = Some(RawQuantizedCompactionState {
            sources,
            spill_path,
            spill_writer,
        });
        Ok(())
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn record_raw_quantized_source(
        &mut self,
        local_segment_index: u32,
        vector_ordinal: Option<u64>,
    ) -> Result<()> {
        if let Some(state) = self.raw_quantized_compaction.as_mut() {
            let writer = state.spill_writer.as_mut().ok_or_else(|| {
                HawDBError::Storage("raw quantized compaction spill is already closed".into())
            })?;
            self.stage.reserve_additional_disk(12)?;
            if let Some(ordinal) = vector_ordinal {
                writer.write_all(&local_segment_index.to_le_bytes())?;
                writer.write_all(&ordinal.to_le_bytes())?;
                self.vector_document_count += 1;
            } else {
                writer.write_all(&u32::MAX.to_le_bytes())?;
                writer.write_all(&u64::MAX.to_le_bytes())?;
            }
        }
        Ok(())
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn raw_quantized_sources(
        &self,
    ) -> Option<(
        &std::path::Path,
        &[Option<super::vector_reader::QuantizedFileSource>],
    )> {
        self.raw_quantized_compaction
            .as_ref()
            .map(|state| (state.spill_path.as_ref(), state.sources.as_slice()))
    }

    pub(in crate::out_of_core) fn check_expected_active_generation(&self) -> Result<()> {
        if let Some(expected) = self.expected_active_generation {
            let actual = discovery::active(&self.root, &self.memory, &self.task_context)?;
            match actual {
                Some(active) if active == expected => {}
                Some(active) => return Err(generation_changed(expected, active)),
                None => {
                    return Err(HawDBError::StorageIntegrity(format!(
                        "search projection active generation {expected} is missing"
                    )));
                }
            }
        }
        Ok(())
    }
    #[cfg(all(test, target_os = "linux", feature = "full-text-search"))]
    pub(in crate::out_of_core) fn memory_for_test(&self) -> BuildMemory {
        self.memory.clone()
    }

    /// Retries retained private-stage cleanup without bypassing descriptor limits.
    /// Pass zero attempts to inspect pending ownership. Root aliases resolve to
    /// the same canonical directory; retry work uses fresh descriptor admission.
    /// Governed tickets require `retry_staging_cleanup_with_context` with fresh
    /// caller memory and I/O admission; this ungoverned entrypoint can inspect
    /// their debt but cannot remove it.
    /// Writer creation, including scheduled compaction, also retries up to four
    /// stages with a bounded number of directory batches per attempt.
    pub fn retry_staging_cleanup(
        root: impl AsRef<Path>,
        max_attempts: usize,
    ) -> Result<SearchStagingCleanupReport> {
        spool::retry_staging_cleanup(root.as_ref(), max_attempts)
    }

    /// Retry retained private stages using fresh caller memory and I/O capacity.
    /// Captured tickets keep their original native source and metadata funding;
    /// a governed ticket refuses an ungoverned retry instead of bypassing it.
    /// Refusal before native cleanup preserves the pending disposition.
    /// Stopped tasks return a typed error.
    pub fn retry_staging_cleanup_with_context(
        root: impl AsRef<Path>,
        max_attempts: usize,
        task: &RuntimeTaskContext,
    ) -> Result<SearchStagingCleanupReport> {
        spool::retry_staging_cleanup_with_context(root.as_ref(), max_attempts, task)
    }

    /// Retry or inspect cleanup and distinguish I/O saturation from other
    /// blocked stages. Pass zero attempts to inspect without retrying.
    /// Admission, cancellation and ownership follow [`Self::retry_staging_cleanup_with_context`].
    pub fn retry_staging_cleanup_detailed(
        root: impl AsRef<Path>,
        max_attempts: usize,
        task: &RuntimeTaskContext,
    ) -> Result<SearchStagingCleanupDetails> {
        spool::retry_staging_cleanup_detailed(root.as_ref(), max_attempts, task)
    }

    pub fn create(
        root: impl AsRef<Path>,
        options: SearchOutOfCoreGenerationBuildOptions,
    ) -> Result<Self> {
        Self::create_with_context(root, options, RuntimeTaskContext::default())
    }

    /// Creates a writer governed by one task through input, finish and cleanup.
    ///
    /// Cancellation and deadlines are cooperative. A memory reservation limits
    /// admitted input, retained state and named native workspace for this
    /// operation; absent a reservation, existing component limits still apply.
    /// The caller owns shared host admission: copying a numeric reservation does
    /// not reserve additional process capacity. This is not a process RSS cap.
    ///
    /// Input processing failures poison the writer. Refusal before starting an
    /// input phase leaves input untouched. Dropping an unfinished writer discards
    /// its private stage. Cancellation before publication preserves the active
    /// generation; after successful publication it can defer optional cleanup
    /// but does not undo the commit. Native calls are not internally preempted.
    /// Existing reports become caller-owned when `finish` returns.
    pub fn create_with_context(
        root: impl AsRef<Path>,
        options: SearchOutOfCoreGenerationBuildOptions,
        task_context: RuntimeTaskContext,
    ) -> Result<Self> {
        checkpoint(&task_context)?;
        validate_options(&options)?;
        let memory = BuildMemory::new(&task_context)?;
        let options = context_memory::Options::new(options, &memory, &task_context)?;
        Self::create_with_memory(root, options, task_context, memory)
    }

    /// Creates a writer with an explicit host-selected lexical term bound.
    pub fn create_with_term_policy(
        root: impl AsRef<Path>,
        options: SearchOutOfCoreGenerationBuildOptions,
        lexical_term_policy: SearchLexicalTermPolicy,
    ) -> Result<Self> {
        let mut writer = Self::create(root, options)?;
        writer.set_lexical_term_policy(lexical_term_policy);
        Ok(writer)
    }

    /// Creates a writer with an explicit host-selected lexical source bound.
    pub fn create_with_source_policy(
        root: impl AsRef<Path>,
        mut options: SearchOutOfCoreGenerationBuildOptions,
        lexical_source_policy: SearchLexicalSourcePolicy,
    ) -> Result<Self> {
        options.lexical_max_document_source_bytes =
            lexical_source_policy.max_document_source_bytes();
        options.lexical_max_document_tokens = lexical_source_policy.max_document_tokens();
        Self::create(root, options)
    }

    /// Creates a writer with explicit host-selected lexical source and term bounds.
    pub fn create_with_lexical_policies(
        root: impl AsRef<Path>,
        options: SearchOutOfCoreGenerationBuildOptions,
        lexical_term_policy: SearchLexicalTermPolicy,
        lexical_source_policy: SearchLexicalSourcePolicy,
    ) -> Result<Self> {
        let mut writer = Self::create_with_source_policy(root, options, lexical_source_policy)?;
        writer.set_lexical_term_policy(lexical_term_policy);
        Ok(writer)
    }

    // Delta admission creates the same root before converting input rows.
    fn create_with_memory(
        root: impl AsRef<Path>,
        options: context_memory::Options,
        task_context: RuntimeTaskContext,
        memory: BuildMemory,
    ) -> Result<Self> {
        Self::create_with_staging_root(root, None, options, task_context, memory)
    }

    fn create_with_staging_root(
        root: impl AsRef<Path>,
        staging_root: Option<&Path>,
        options: context_memory::Options,
        task_context: RuntimeTaskContext,
        memory: BuildMemory,
    ) -> Result<Self> {
        let original = task_context;
        let scope = io_phase::Scope::acquire(&original, &memory)?;
        let task_context = scope.task();
        checkpoint(&task_context)?;
        validate_options(&options)?;
        let creation_memory = Self::reserve_creation_memory(&memory)?;
        let root = context_memory::OwnedPath::copy(root.as_ref(), &memory, &task_context)?;
        io::GenerationIo::new(&memory, &task_context)
            .native(&[&root], || fs::create_dir_all(&root))??;
        let io = io::GenerationIo::new(&memory, &task_context);
        let _project = io.native(&[&root], || {
            hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire_component(&root, true)
        })??;
        // Publishing files within this directory does not persist the new
        // directory's name in its parent. Cover its installation before any
        // generation can be acknowledged, including interrupted creations.
        io.native(&[&root], || {
            hawdb_storage::durability::sync_directory_ancestors(&root)
        })??;
        let stage = StageDirectory::create_with_cleanup(
            staging_root.unwrap_or(&root),
            &memory,
            &task_context,
            scope.cleanup_task(),
        )?;
        let mut writer =
            Self::create_in_stage(root, options, task_context, memory, stage, creation_memory)?;
        writer.set_io_task(original);
        Ok(writer)
    }

    fn reserve_creation_memory(
        memory: &BuildMemory,
    ) -> Result<(QueryMemoryLease, QueryMemoryLease)> {
        let metadata_bytes = required_descriptor_field_names().try_fold(0, |bytes, field| {
            checked_add(bytes, checked_add(SET_ENTRY_BYTES, field.len())?)
        })?;
        Ok((
            memory.retained.reserve(metadata_bytes)?,
            memory.spool.reserve(SPOOL_BUFFER_BYTES)?,
        ))
    }

    fn create_in_stage(
        root: context_memory::OwnedPath,
        options: context_memory::Options,
        task_context: RuntimeTaskContext,
        memory: BuildMemory,
        mut stage: StageDirectory,
        creation_memory: (QueryMemoryLease, QueryMemoryLease),
    ) -> Result<Self> {
        checkpoint(&task_context)?;
        validate_options(&options)?;
        let (metadata_memory, spool_memory) = creation_memory;
        let disk_reservation = options
            .max_spool_bytes
            .get()
            .checked_add(options.max_generation_bytes.get())
            .and_then(|bytes| bytes.checked_add(options.lexical_max_spill_bytes.get()))
            .ok_or_else(|| HawDBError::Storage("search stage disk reservation overflow".into()))?;
        stage.reserve_disk(disk_reservation);
        let spool_path = context_memory::OwnedPath::join(
            &stage.path,
            Path::new("documents.spool.hawdb"),
            &memory,
            &task_context,
        )?;
        let spool_file = match stage.scratch_directory() {
            Some(scratch) => {
                let _io = super::scratch_directory::io_scope(&task_context, scratch.governed())?;
                scratch.create(&spool_path)?
            }
            None => {
                io::GenerationIo::new(&memory, &task_context).native(&[&spool_path], || {
                    OpenOptions::new()
                        .create_new(true)
                        .read(true)
                        .write(true)
                        .open(&spool_path)
                })??
            }
        };
        let mut spool = BufWriter::with_capacity(SPOOL_BUFFER_BYTES, spool_file);
        spool.write_all(SPOOL_HEADER)?;
        let metadata_fields = required_descriptor_fields();
        let metadata_field_bytes = metadata_fields.iter().map(|field| field.len() as u64).sum();
        if metadata_fields.len() > options.max_metadata_fields.get()
            || metadata_field_bytes > options.max_metadata_field_bytes.get()
        {
            return Err(HawDBError::Storage(
                "search generation descriptor field admission is smaller than the required field set"
                    .to_string(),
            ));
        }
        let embedding_dimension = options
            .embedding_manifest
            .as_ref()
            .map(|manifest| manifest.dimension)
            .or_else(|| {
                options
                    .vector_index_descriptor
                    .as_ref()
                    .map(|binding| binding.dimension().get() as usize)
            });
        Ok(Self {
            root,
            spool_path,
            spool: Some(io_phase::Spool::new(spool)),
            held_spool: None,
            stage,
            options,
            lexical_term_policy: SearchLexicalTermPolicy::default(),
            max_lexical_manifest_bytes: NonZeroU64::new(DEFAULT_MAX_MANIFEST_BYTES).unwrap(),
            last_document_id: None,
            document_count: 0,
            vector_document_count: 0,
            has_zero_vector: false,
            logical_document_bytes: 0,
            spool_bytes: SPOOL_HEADER.len() as u64,
            peak_record_bytes: 0,
            embedding_dimension,
            documents_digest: DocumentsDigest::default(),
            metadata_fields,
            metadata_field_bytes,
            expected_active_generation: None,
            active_manifest_update: None,
            resident_snapshot: None,
            resident_snapshot_absent: false,
            drop_resident_snapshot: false,
            mutations: None,
            #[cfg(feature = "vector-search")]
            incremental_diskann: None,
            #[cfg(feature = "vector-search")]
            raw_quantized_compaction: None,
            poisoned: false,
            needs_chinese_analyzer: false,
            task_context,
            memory,
            spool_memory: Some(spool_memory),
            metadata_memory,
            last_id_memory: None,
            reserved_generation: None,
        })
    }

    pub fn lexical_term_policy(&self) -> SearchLexicalTermPolicy {
        self.lexical_term_policy
    }

    pub fn lexical_source_policy(&self) -> SearchLexicalSourcePolicy {
        SearchLexicalSourcePolicy::new(self.options.lexical_max_document_source_bytes)
            .expect("validated lexical source policy")
            .with_max_document_tokens(self.options.lexical_max_document_tokens)
    }

    /// Changes the policy used by `finish` to analyze the complete staged corpus.
    ///
    /// `push` only spools documents. Lowering this bound can make `finish` fail;
    /// failure discards the stage without publishing a partial generation.
    /// Exclusive access prevents a policy change during finalization.
    pub fn set_lexical_term_policy(&mut self, policy: SearchLexicalTermPolicy) {
        self.lexical_term_policy = policy;
    }

    /// Changes the source admission used by the final lexical analysis.
    ///
    /// The complete staged corpus is revalidated during `finish`; a lower
    /// policy therefore fails publication atomically rather than truncating a
    /// document that was accepted by `push`.
    pub fn set_lexical_source_policy(&mut self, policy: SearchLexicalSourcePolicy) {
        self.options.set_lexical_source_policy(policy);
    }

    /// Returns the encoded lexical manifest byte budget, initially 256 MiB.
    pub fn max_lexical_manifest_bytes(&self) -> NonZeroU64 {
        self.max_lexical_manifest_bytes
    }

    /// Selects the encoded manifest budget used when finalizing the complete stage.
    ///
    /// This can change before or after `push`. An insufficient final budget
    /// rejects publication and discards the stage. Values above `isize::MAX`
    /// are rejected without changing the previous budget. The budget does not
    /// include decoded dictionary, analyzer, or other process memory.
    pub fn set_max_lexical_manifest_bytes(&mut self, max_bytes: NonZeroU64) -> Result<()> {
        if max_bytes.get() > isize::MAX as u64 {
            return Err(HawDBError::Storage(
                "lexical manifest byte budget exceeds isize::MAX".into(),
            ));
        }
        self.max_lexical_manifest_bytes = max_bytes;
        Ok(())
    }

    pub fn push(&mut self, document: SearchDocument) -> Result<()> {
        if self.poisoned {
            return Err(HawDBError::Storage(
                "search generation writer is poisoned after an earlier input failure".to_string(),
            ));
        }
        let mut phase = self.io_phase()?;
        let result = checkpoint(&phase.task_context)
            .and_then(|()| phase.memory.admit_document(document))
            .and_then(|document| phase.push_inner(document));
        if result.is_err() {
            phase.poisoned = true;
        }
        result
    }

    /// Prepares an update with the reader's lexical term policy and manifest budget.
    /// Configure the reader before calling this method; later reader changes do
    /// not alter the already prepared generation.
    pub fn prepare_delta(
        reader: &super::SearchOutOfCoreReader,
        delta: crate::SearchProjectionDelta,
        options: SearchOutOfCoreGenerationBuildOptions,
    ) -> Result<SearchOutOfCoreGenerationUpdate> {
        Self::prepare_delta_with_context(reader, delta, options, RuntimeTaskContext::default())
    }

    /// Prepares an update governed by the task until finish or drop.
    ///
    /// Uses the same operation contract as [`Self::create_with_context`],
    /// including input conversion, strict append or target-bound mutation
    /// publication, and retained reports.
    /// The reader's term policy, manifest budget and generation identity are
    /// captured during preparation. Later reader changes do not affect the
    /// update, and a newer active generation makes its publication fail.
    /// The reader is not borrowed by the returned update.
    pub fn prepare_delta_with_context(
        reader: &super::SearchOutOfCoreReader,
        delta: crate::SearchProjectionDelta,
        options: SearchOutOfCoreGenerationBuildOptions,
        task: RuntimeTaskContext,
    ) -> Result<SearchOutOfCoreGenerationUpdate> {
        SearchOutOfCoreGenerationUpdate::prepare(reader, delta, options, task)
    }

    /// Compacts one bounded run of adjacent immutable segments at the same level.
    ///
    /// The policy selects at most its configured input-byte budget, and only
    /// a run whose vectors fit the vector index build bound of `options` (see
    /// [`SearchOutOfCoreSegmentCompactionPolicy`]); `None` means no run is
    /// eligible. The staged
    /// replacement is published only if the reader generation remains active;
    /// cancellation or a stale generation leaves the active manifest unchanged.
    pub fn compact_segments(
        reader: &super::SearchOutOfCoreReader,
        policy: SearchOutOfCoreSegmentCompactionPolicy,
        options: SearchOutOfCoreGenerationBuildOptions,
    ) -> Result<Option<SearchOutOfCoreSegmentCompactionReport>> {
        Self::compact_segments_with_context(reader, policy, options, RuntimeTaskContext::default())
    }

    /// Returns the QoS work plan for the next bounded segment compaction
    /// under default build options.
    ///
    /// The plan performs only manifest selection; it does not read or stage
    /// source artifacts. If the manifest has no eligible run within the policy
    /// budget and the vector build bound (see
    /// [`SearchOutOfCoreSegmentCompactionPolicy`]), this returns `None`. Use
    /// [`Self::segment_compaction_work_plan_with_options`] when the
    /// compaction will run with other build options.
    ///
    /// The plan estimates the whole merge: one operation per source
    /// document. The scheduled form admits it in slices no larger than the
    /// scheduler's per-work, class and total limits (#2155), so a host that
    /// admits this plan itself, rather than through
    /// [`Self::compact_scheduled_background_segments`], may see it exceed a
    /// per-work limit that the scheduled form would satisfy.
    pub fn segment_compaction_work_plan(
        reader: &super::SearchOutOfCoreReader,
        policy: SearchOutOfCoreSegmentCompactionPolicy,
        hint: hawdb_qos::BackgroundWorkHint,
    ) -> Result<Option<hawdb_qos::BackgroundWorkPlan>> {
        compaction::segment_background_work_plan(
            reader,
            policy,
            compaction::VectorBuildInputs::default_options(),
            hint,
        )
    }

    /// Returns the QoS work plan for the compaction that `options` would run.
    /// The vector build bound comes from `options` bound to the active
    /// generation, exactly as the compaction itself selects.
    pub fn segment_compaction_work_plan_with_options(
        reader: &super::SearchOutOfCoreReader,
        policy: SearchOutOfCoreSegmentCompactionPolicy,
        options: &SearchOutOfCoreGenerationBuildOptions,
        hint: hawdb_qos::BackgroundWorkHint,
    ) -> Result<Option<hawdb_qos::BackgroundWorkPlan>> {
        compaction::segment_background_work_plan(
            reader,
            policy,
            compaction::VectorBuildInputs::of(options),
            hint,
        )
    }

    /// Compacts segments under the caller's cancellation and resource context.
    pub fn compact_segments_with_context(
        reader: &super::SearchOutOfCoreReader,
        policy: SearchOutOfCoreSegmentCompactionPolicy,
        options: SearchOutOfCoreGenerationBuildOptions,
        task: RuntimeTaskContext,
    ) -> Result<Option<SearchOutOfCoreSegmentCompactionReport>> {
        compaction::compact(reader, policy, options, task, None, None)
    }

    /// Schedules one bounded segment compaction through a host-owned QoS scheduler.
    ///
    /// This method does not create a task or thread. The caller owns execution and
    /// may use the context-taking form to provide cancellation and resource limits.
    ///
    /// The merge is admitted in slices (#2155): each permit covers at most the
    /// smallest of the scheduler's per-work, projection class and total
    /// background limits (the last slice only the documents that remain), and
    /// the merge exchanges it for the next slice's permit as it copies
    /// documents. If the next slice is deferred, the merge retries with a
    /// short backoff (1 ms doubling to 50 ms) for at most 5 seconds per slice.
    /// A cancellation or deadline meanwhile fails it with
    /// `RuntimeTaskStopped`; when the 5 seconds run out it fails with the
    /// scheduler's retryable `RuntimeAdmissionRefused` (code
    /// `background_task_saturated`), drops its stage and releases every
    /// permit, so contention never holds the merge's runtime admission
    /// indefinitely. Either failure halves the input of the next round's
    /// selection, as a deadline stop always has; the failed merge's progress
    /// is not carried over, but each failure halves the next input, so the
    /// redone work totals at most twice the first attempt's, down to the
    /// smallest adjacent pair, which selection always admits.
    ///
    /// `BackgroundWorkHint::tenant_budget_remaining_operations` is checked
    /// against the whole merge's estimated operations (one per source
    /// document), not per slice: a merge larger than the tenant's remaining
    /// budget is `Deferred(TenantBudgetExceeded)`.
    ///
    /// Every round that does not complete a merge (deferred, rejected,
    /// failed, or with no eligible merge because the vector build budget
    /// blocks one) advances
    /// [`ScheduledSearchOutOfCoreSegmentCompactionReport::consecutive_unfinished_rounds`];
    /// read it after a failed round with
    /// [`Self::consecutive_unfinished_compaction_rounds`].
    pub fn compact_scheduled_background_segments(
        reader: &super::SearchOutOfCoreReader,
        scheduler: &hawdb_qos::LocalQosScheduler,
        policy: SearchOutOfCoreSegmentCompactionPolicy,
        hint: hawdb_qos::BackgroundWorkHint,
        options: SearchOutOfCoreGenerationBuildOptions,
    ) -> Result<ScheduledSearchOutOfCoreSegmentCompactionReport> {
        Self::compact_scheduled_background_segments_with_context(
            reader,
            scheduler,
            policy,
            hint,
            options,
            RuntimeTaskContext::default(),
        )
    }

    /// Schedules one bounded segment compaction with caller-owned cancellation and resources.
    ///
    /// The scheduler permit is released for every execution result. A defer or
    /// rejection of the first slice is returned as a structured stop reason
    /// without staging artifacts. A later slice that is rejected, or deferred
    /// for longer than the 5 second per-slice wait bound, fails the merge with
    /// the scheduler's typed `RuntimeAdmissionRefused` (retryable for a
    /// deferral), and a stop while waiting for one fails it with
    /// `RuntimeTaskStopped`; either drops the stage. The tenant budget in
    /// `hint` is checked against the whole merge.
    pub fn compact_scheduled_background_segments_with_context(
        reader: &super::SearchOutOfCoreReader,
        scheduler: &hawdb_qos::LocalQosScheduler,
        policy: SearchOutOfCoreSegmentCompactionPolicy,
        hint: hawdb_qos::BackgroundWorkHint,
        options: SearchOutOfCoreGenerationBuildOptions,
        task: RuntimeTaskContext,
    ) -> Result<ScheduledSearchOutOfCoreSegmentCompactionReport> {
        compaction::scheduled(reader, scheduler, policy, hint, options, task, None)
    }

    /// Consecutive scheduled compaction rounds over `root` that did not
    /// complete a merge, as
    /// [`ScheduledSearchOutOfCoreSegmentCompactionReport::consecutive_unfinished_rounds`]
    /// reports it; zero if the last round completed a merge or found nothing
    /// to merge (no eligible merge and none blocked by the vector build
    /// budget), or none ran in this process. `root` is the path the reader
    /// was opened with. A failed round returns no report, so a host reads the
    /// count here.
    pub fn consecutive_unfinished_compaction_rounds(root: &std::path::Path) -> u64 {
        compaction::consecutive_unfinished_rounds(root)
    }

    /// Stages one bounded segment compaction without publishing it.
    ///
    /// Call this after the host admits the work plan. Dropping the staged value
    /// removes its unpublished artifacts.
    pub fn prepare_segment_compaction(
        reader: &super::SearchOutOfCoreReader,
        policy: SearchOutOfCoreSegmentCompactionPolicy,
        options: SearchOutOfCoreGenerationBuildOptions,
    ) -> Result<Option<SearchOutOfCoreSegmentCompaction>> {
        Self::prepare_segment_compaction_with_context(
            reader,
            policy,
            options,
            RuntimeTaskContext::default(),
        )
    }

    /// Stages one bounded segment compaction under the caller's task context.
    pub fn prepare_segment_compaction_with_context(
        reader: &super::SearchOutOfCoreReader,
        policy: SearchOutOfCoreSegmentCompactionPolicy,
        options: SearchOutOfCoreGenerationBuildOptions,
        task: RuntimeTaskContext,
    ) -> Result<Option<SearchOutOfCoreSegmentCompaction>> {
        compaction::prepare(reader, policy, options, task, None, None)
    }

    /// Builds and publishes one generation. For preparation outside an outer
    /// owner, use `prepare_publication` and activate its owned candidate later.
    pub fn finish(self) -> Result<SearchOutOfCoreGenerationBuildReport> {
        self.prepare_publication()?.publish()
    }

    /// Builds all content in an invisible private stage without retaining the
    /// target publication lease. The returned candidate owns its staged files,
    /// resource leases and cleanup obligation until activation or drop.
    ///
    /// This is a Search lifecycle primitive, not a Graph dependency proof. The
    /// embedded owner must validate source/target dependencies while excluding
    /// relevant mutations before calling the candidate's `publish` operation.
    pub fn prepare_publication(self) -> Result<SearchOutOfCorePreparedGeneration> {
        self.prepare_publication_inner(None)
    }

    /// Prepares a publication while the caller already holds the root's
    /// exclusive [`super::SearchProjectionPublishLease`] (for example during
    /// pre-startup storage format migration).
    pub(in crate::out_of_core) fn prepare_publication_with_held_lease(
        self,
        lease: &super::SearchProjectionPublishLease,
    ) -> Result<SearchOutOfCorePreparedGeneration> {
        self.prepare_publication_inner(Some(lease))
    }

    fn prepare_publication_inner(
        self,
        held_lease: Option<&super::SearchProjectionPublishLease>,
    ) -> Result<SearchOutOfCorePreparedGeneration> {
        self.prepare_publication_with_artifacts(
            |writer, source, generation| {
                if writer.needs_chinese_analyzer {
                    crate::analyzer_workspace::run(
                        &writer.memory,
                        &writer.task_context,
                        |workspace| {
                            writer.build_artifacts_with_workspace(
                                source,
                                generation,
                                Some(workspace),
                            )
                        },
                    )
                } else {
                    writer.build_artifacts(source, generation)
                }
            },
            None,
            false,
            held_lease,
        )
    }

    #[cfg(test)]
    fn finish_with_artifacts(
        self,
        build: impl FnOnce(&Self, &SpoolSource, u64) -> Result<GenerationArtifacts>,
    ) -> Result<SearchOutOfCoreGenerationBuildReport> {
        self.prepare_publication_with_artifacts(build, None, false, None)?
            .publish()
    }

    fn input_source(&self) -> Result<SpoolSource<'_>> {
        let held = self.held_spool.as_ref().ok_or_else(|| {
            HawDBError::Storage("search input requires the original sealed spool".into())
        })?;
        Ok(SpoolSource {
            held: Some(held.clone()),
            path: &self.spool_path,
            document_count: self.document_count,
            max_record_bytes: self.options.max_record_bytes.get(),
            max_metadata_fields: self.options.max_metadata_fields.get(),
            memory: self.memory.clone(),
        })
    }

    fn seal_input_spool(&mut self) -> Result<()> {
        let mut spool = self.spool.take().ok_or_else(|| {
            HawDBError::Storage("search generation spool is already closed".into())
        })?;
        // `input.spool` is a private staging scratch file that is never linked
        // into `root` and is deleted when this publication finishes; flushing
        // userspace buffers is sufficient without forcing scratch blocks to
        // storage before unlinking.
        spool.flush()?;
        let file = spool.into_file();
        self.held_spool = Some(spool::HeldSpool::capture(
            file,
            self.spool_bytes,
            &self.memory,
        )?);
        self.spool_memory.take();
        #[cfg(feature = "vector-search")]
        if let Some(state) = self.raw_quantized_compaction.as_mut()
            && let Some(mut writer) = state.spill_writer.take()
        {
            writer.flush()?;
        }
        Ok(())
    }

    fn prepare_publication_with_artifacts(
        mut self,
        build: impl FnOnce(&Self, &SpoolSource, u64) -> Result<GenerationArtifacts>,
        generation_override: Option<u64>,
        private_partition: bool,
        held_lease: Option<&super::SearchProjectionPublishLease>,
    ) -> Result<SearchOutOfCorePreparedGeneration> {
        let original = self.task_context.clone();
        let scope = io_phase::Scope::acquire(&original, &self.memory)?;
        scope.install(&mut self);
        let mut prepared = self.prepare_publication_in_wave(
            build,
            generation_override,
            private_partition,
            held_lease,
        )?;
        prepared.restore_io_task(original);
        Ok(prepared)
    }

    fn prepare_publication_in_wave(
        mut self,
        build: impl FnOnce(&Self, &SpoolSource, u64) -> Result<GenerationArtifacts>,
        generation_override: Option<u64>,
        private_partition: bool,
        held_lease: Option<&super::SearchProjectionPublishLease>,
    ) -> Result<SearchOutOfCorePreparedGeneration> {
        checkpoint(&self.task_context)?;
        if self.poisoned {
            return Err(HawDBError::Storage(
                "cannot finish a poisoned search generation writer".to_string(),
            ));
        }
        if self
            .options
            .vector_quantization
            .requires_compact_deduplicated()
            && self.options.storage_format()
                != super::SearchOutOfCoreStorageFormat::CompactDeduplicated
        {
            return Err(HawDBError::Semantic(format!(
                "vector quantization mode {:?} requires SearchOutOfCoreStorageFormat::CompactDeduplicated",
                self.options.vector_quantization
            )));
        }
        self.seal_input_spool()?;
        checkpoint(&self.task_context)?;

        // Capture the selector and allocate a monotonic, collision-free stage
        // generation under a brief publication fence (#2379). Concurrent
        // candidates use distinct in-flight generations inside private stages.
        let (base, generation) = {
            let acquired_lease = match held_lease {
                Some(_) => None,
                None => Some(
                    super::SearchProjectionPublishLease::acquire_micro_commit_with_context(
                        &self.root,
                        &self.memory,
                        &self.task_context,
                    )?,
                ),
            };
            let lease_ref = held_lease
                .or(acquired_lease.as_ref())
                .expect("publish lease held or acquired");
            let base = prepared::CapturedBase::capture(&self)?;
            let generation = match generation_override {
                Some(generation) => generation,
                None => {
                    let (allocated, reserved) = discovery::allocate_generation(
                        &self.root,
                        lease_ref.source_identity(),
                        base.active,
                        self.max_lexical_manifest_bytes.get(),
                        self.active_manifest_update.is_some(),
                        &self.memory,
                        &self.task_context,
                    )?;
                    self.reserved_generation = reserved;
                    allocated
                }
            };
            (base, generation)
        };
        if let Some(active_format) = base.storage_format {
            self.options.inherit_upgraded_profile(active_format);
        }
        let compacting = matches!(
            self.active_manifest_update,
            Some(ActiveManifestUpdate::Compact { .. })
        );
        if !private_partition
            && !compacting
            && self.document_count > self.options.max_content_documents.get()
        {
            let report = initial::prepare(&self, generation)?;
            self.held_spool.take();
            return Ok(SearchOutOfCorePreparedGeneration::partitioned(
                self, base, generation, report,
            ));
        }
        let source = self.input_source()?;
        let artifacts = build(&self, &source, generation)?;
        let publishes_content = self.mutations.is_none() || self.document_count != 0;
        if !compacting
            && publishes_content
            && (self.document_count > self.options.max_content_documents.get()
                || (self.document_count > 1
                    && artifacts.content_bytes(&self.task_context)?
                        > self.options.max_content_artifact_bytes.get()))
        {
            if !private_partition && self.document_count > 1 {
                drop(artifacts);
                drop(source);
                let report = initial::prepare(&self, generation)?;
                self.held_spool.take();
                return Ok(SearchOutOfCorePreparedGeneration::partitioned(
                    self, base, generation, report,
                ));
            }
            return Err(HawDBError::Storage(
                "search content exceeds the configured document or artifact limit".into(),
            ));
        }
        drop(source);
        self.held_spool.take();
        Ok(SearchOutOfCorePreparedGeneration::single(
            self,
            base,
            generation,
            private_partition,
            artifacts,
        ))
    }

    fn prepare_presealed(
        &self,
        generation: u64,
        artifacts: &GenerationArtifacts,
    ) -> Result<Option<PresealedStage>> {
        checkpoint(&self.task_context)?;
        let presealed = preseal_stage(
            &self.stage.path,
            generation,
            &artifacts.segment.layout,
            &artifacts.lexical_artifact_name,
            artifacts.rabitq.as_ref(),
            artifacts.segment.document_payload_bytes,
            artifacts.segment.metadata_payload_bytes,
            artifacts.segment.vector_payload_bytes,
            self.mutations.as_ref(),
            self.active_manifest_update.as_ref(),
            &self.memory,
            &self.task_context,
        )?;
        Ok(Some(presealed))
    }

    fn publish_artifacts(
        self,
        generation: u64,
        private_partition: bool,
        artifacts: GenerationArtifacts,
        publication: &super::SearchProjectionPublishLease,
        active_manifest: Option<discovery::ActiveManifest>,
    ) -> Result<SearchOutOfCoreGenerationBuildReport> {
        let (report, _) = self.publish_artifacts_under_lease(
            generation,
            private_partition,
            artifacts,
            None,
            false,
            publication,
            active_manifest,
        )?;
        Ok(report)
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_artifacts_under_lease(
        mut self,
        generation: u64,
        private_partition: bool,
        artifacts: GenerationArtifacts,
        presealed: Option<PresealedStage>,
        defer_cleanup: bool,
        publication: &super::SearchProjectionPublishLease,
        active_manifest: Option<discovery::ActiveManifest>,
    ) -> Result<(
        SearchOutOfCoreGenerationBuildReport,
        Option<DeferredOffLeasePublish>,
    )> {
        let GenerationArtifacts {
            segment: segment_output,
            lexical_artifact_name,
            lexical_artifact_bytes,
            lexical_manifest_bytes,
            rabitq,
        } = artifacts;

        checkpoint(&self.task_context)?;
        let cleanup = if private_partition {
            None
        } else {
            Some(PreparedCleanup::prepare(
                &self.root,
                &self.memory,
                &self.task_context,
            )?)
        };
        let publish_input = PublishGenerationInput {
            root: &self.root,
            stage: &self.stage.path,
            resident_snapshot: self.resident_snapshot,
            resident_snapshot_absent: self.resident_snapshot_absent,
            generation,
            document_count: self.document_count,
            documents_digest: self.documents_digest.finish(),
            active_manifest_update: self.active_manifest_update.as_ref(),
            active_manifest,
            mutations: self.mutations.as_ref(),
            source_graph_commit_epoch: self.options.source_graph_commit_epoch,
            import_source_graph_commit_epoch: self.options.import_source_graph_commit_epoch,
            embedding_manifest: self.options.embedding_manifest.as_ref(),
            vector_index_descriptor: self.options.vector_index_descriptor.as_ref(),
            vector_scoring: self.options.vector_scoring,
            embedding_dimension: self.embedding_dimension,
            layout: &segment_output.layout,
            descriptor_version: segment_output.descriptor_version,
            lexical_artifact_name: &lexical_artifact_name,
            rabitq: rabitq.as_ref(),
            payload_bytes: segment_output.document_payload_bytes,
            metadata_payload_bytes: segment_output.metadata_payload_bytes,
            vector_payload_bytes: segment_output.vector_payload_bytes,
            max_generation_bytes: self.options.max_generation_bytes.get(),
            storage_format: self.options.storage_format(),
            vector_quantization: self.options.vector_quantization,
            lexical_analyzer_mode: self.options.analyzer_lexicon.lexical_analyzer_mode(),
            analyzer_language: self.options.analyzer_lexicon.analyzer_language(),
            compound_splitting: self.options.analyzer_lexicon.compound_splitting(),
            min_reader_version_floor: self.options.min_reader_version_floor(),
        };
        let published = match presealed {
            Some(presealed) => publish_presealed_generation(
                publish_input,
                presealed,
                &self.memory,
                &self.task_context,
            )?,
            None => publish_generation(publish_input, &self.memory, &self.task_context)?,
        };

        let lexical_generation = published.lexical_generation;
        let content_bytes = |bytes| {
            if published.content_published {
                bytes
            } else {
                0
            }
        };

        #[cfg(test)]
        if private_partition {
            crate::generation_cleanup::once::evidence::run(
                crate::generation_cleanup::once::evidence::Point::AfterInitialPartition,
                &self.memory,
            );
        } else {
            crate::generation_cleanup::once::evidence::run(
                crate::generation_cleanup::once::evidence::Point::AfterCommit,
                &self.memory,
            );
        }
        let keep_previous = if self.drop_resident_snapshot {
            !retire_resident_snapshot_after_publish(
                &self.root,
                publication,
                &self.memory,
                &self.task_context,
            )?
        } else {
            true
        };
        let mut report = SearchOutOfCoreGenerationBuildReport {
            generation: published.generation,
            lexical_generation,
            document_count: published.document_count,
            vector_document_count: self.vector_document_count,
            documents_digest: published.documents_digest,
            logical_document_bytes: self.logical_document_bytes,
            spool_bytes: self.spool_bytes,
            peak_record_bytes: self.peak_record_bytes,
            peak_segment_document_count: segment_output.peak_segment_document_count,
            peak_segment_encoded_bytes: segment_output.peak_segment_encoded_bytes,
            descriptor_working_bytes: segment_output.descriptor_working_bytes,
            descriptor_bytes: content_bytes(segment_output.descriptor_bytes),
            document_payload_bytes: content_bytes(segment_output.document_payload_bytes),
            metadata_payload_bytes: content_bytes(segment_output.metadata_payload_bytes),
            vector_payload_bytes: content_bytes(segment_output.vector_payload_bytes),
            lexical_artifact_bytes: content_bytes(lexical_artifact_bytes),
            lexical_manifest_bytes: content_bytes(lexical_manifest_bytes),
            rabitq_artifact_bytes: content_bytes(
                rabitq
                    .as_ref()
                    .map_or(0, |artifact| artifact.artifact_bytes),
            ),
            rabitq_source_digest: rabitq.as_ref().map(|artifact| artifact.source_digest),
            rabitq_peak_build_working_bytes: rabitq
                .as_ref()
                .map_or(0, |artifact| artifact.peak_build_working_bytes),
            manifest_bytes: published.manifest_bytes,
            generation_bytes: published.generation_bytes,
            published_content_segments: usize::from(published.content_published),
            source_graph_commit_epoch: published.source_graph_commit_epoch,
            embedding_dimension: self.embedding_dimension,
            resident_document_count: 0,
            active_manifest_published_last: true,
            cleanup_deleted_files: 0,
            cleanup_pending_files: 0,
            cleanup_pending_stages: 0,
            cleanup_retry_required: false,
            cleanup_closure_unverified: false,
        };
        if defer_cleanup {
            self.mutations.take();
            self.active_manifest_update.take();
            return Ok((
                report,
                Some(DeferredOffLeasePublish {
                    writer: self,
                    cleanup,
                    cleanup_hint: published.cleanup_hint,
                    keep_previous,
                }),
            ));
        }
        let active_permit = self.memory.current_host_admission();
        let cleanup_admission =
            active_permit
                .as_deref()
                .map(|permit| crate::build_memory::read::ReadAdmission {
                    memory: &self.memory,
                    task: &self.task_context,
                    permit: crate::build_memory::read::ReadPermit::Governed(permit),
                });
        let cleanup = cleanup.map(|cleanup| {
            cleanup.run_under_publication_after_publish(
                crate::generation_cleanup::once::PublicationCleanupContext {
                    root: &self.root,
                    options: self.options.cleanup_options,
                    task: &self.task_context,
                    publication,
                    analyzer: &self.options.analyzer_lexicon,
                    admission: cleanup_admission.as_ref(),
                    keep_previous,
                },
                &published.cleanup_hint,
            )
        });

        self.mutations.take();
        self.active_manifest_update.take();
        self.reserved_generation.take();
        let cleanup_pending_stages = usize::from(self.stage.cleanup());
        report.cleanup_deleted_files = cleanup.as_ref().map_or(0, |c| c.deleted_files);
        report.cleanup_pending_files = cleanup.as_ref().map_or(0, |c| c.pending_files);
        report.cleanup_pending_stages = cleanup_pending_stages;
        report.cleanup_retry_required =
            cleanup.as_ref().is_some_and(|c| c.retry_required) || cleanup_pending_stages != 0;
        report.cleanup_closure_unverified = cleanup.as_ref().is_some_and(|c| c.closure_unverified);
        Ok((report, None))
    }

    fn build_artifacts(
        &self,
        source: &SpoolSource,
        generation: u64,
    ) -> Result<GenerationArtifacts> {
        self.build_artifacts_with_workspace(source, generation, None)
    }

    fn build_artifacts_with_workspace(
        &self,
        source: &SpoolSource,
        generation: u64,
        workspace: Option<&crate::analyzer_workspace::Workspace>,
    ) -> Result<GenerationArtifacts> {
        self.build_artifacts_with_scan(source.document_count, generation, workspace, |consume| {
            source.scan_records(&self.task_context, consume)
        })
    }

    fn build_artifacts_with_scan(
        &self,
        document_count: usize,
        generation: u64,
        workspace: Option<&crate::analyzer_workspace::Workspace>,
        scan: impl FnOnce(&mut dyn FnMut(u64, spool::SpoolRecord) -> Result<()>) -> Result<()>,
    ) -> Result<GenerationArtifacts> {
        let mut vectors = VectorArtifactBuilder::new(self, generation)?;
        let storage_format = self.options.storage_format();
        if self
            .options
            .vector_quantization
            .requires_compact_deduplicated()
            && storage_format != super::SearchOutOfCoreStorageFormat::CompactDeduplicated
        {
            return Err(HawDBError::Semantic(format!(
                "vector quantization mode {:?} requires CompactDeduplicated storage format",
                self.options.vector_quantization
            )));
        }
        let id_only_vectors = storage_format.uses_deduplicated_vectors()
            && (vectors.uses_diskann() || self.options.vector_quantization.drops_raw_vectors());
        let mut segments = SegmentArtifactBuilder::new_with_context(
            &self.stage.path,
            generation,
            &self.metadata_fields,
            &self.options,
            self.memory.clone(),
            self.task_context.clone(),
        )?
        .with_storage_format(storage_format)
        .with_typed_metadata_synopsis(self.options.typed_metadata_synopsis())
        .with_id_only_vectors(id_only_vectors)
        .with_embedding_dimension(self.embedding_dimension);
        #[cfg(feature = "vector-search")]
        let mut quantized_reader = match self.raw_quantized_compaction.as_ref() {
            Some(state) => Some(std::io::BufReader::with_capacity(
                SPOOL_BUFFER_BYTES,
                File::open(&state.spill_path)?,
            )),
            None => None,
        };
        let mut completed = None;
        let lexical_config = LexicalProjectionConfig {
            max_manifest_bytes: self.max_lexical_manifest_bytes,
            max_term_bytes: self.lexical_term_policy.max_term_bytes(),
            oversized_term_policy: self.lexical_term_policy.oversized_term_policy(),
            build_memory_bytes: self.options.lexical_build_memory_bytes,
            max_spill_bytes: self.options.lexical_max_spill_bytes,
            max_spill_runs: self.options.lexical_max_spill_runs,
            max_merge_fan_in: self.options.lexical_max_merge_fan_in,
            max_document_source_bytes: self.options.lexical_max_document_source_bytes,
            max_document_tokens: self.options.lexical_max_document_tokens,
            ..LexicalProjectionConfig::default()
        };
        let lexical = LexicalProjectionWriter::new(lexical_config)
            .without_parent_dir_sync()
            .with_context(self.memory.clone(), self.task_context.clone())
            .with_analyzer_workspace(workspace)
            .write_scanned(
                &self.stage.path,
                crate::lexical_projection::LexicalProjectionIdentity {
                    generation,
                    source_graph_commit_epoch: self.options.source_graph_commit_epoch,
                    analyzer_digest: lexical_analyzer_digest(&self.options.analyzer_lexicon),
                    documents_digest: self.documents_digest.finish(),
                },
                |consume| {
                    scan(&mut |ordinal, document| {
                        consume(ordinal, &document)?;
                        #[cfg(feature = "vector-search")]
                        if let Some(reader) = quantized_reader.as_mut() {
                            use std::io::Read as _;
                            let mut entry = [0u8; 12];
                            reader.read_exact(&mut entry)?;
                            let seg_idx = u32::from_le_bytes(entry[..4].try_into().unwrap());
                            let vec_ord = u64::from_le_bytes(entry[4..12].try_into().unwrap());
                            if seg_idx != u32::MAX {
                                let source = self
                                    .raw_quantized_compaction
                                    .as_ref()
                                    .and_then(|state| state.sources.get(seg_idx as usize))
                                    .and_then(Option::as_ref)
                                    .ok_or_else(|| HawDBError::SearchProjectionIntegrity {
                                        detail: format!(
                                            "missing RaBitQ projection for segment {seg_idx}"
                                        ),
                                        artifact: None,
                                    })?;
                                let raw = source
                                    .read_raw_quantized_by_id(vec_ord)
                                    .map_err(|err| {
                                        crate::rabitq_projection::map_projection_error(
                                            err,
                                            "compaction RaBitQ read",
                                        )
                                    })?
                                    .ok_or_else(|| HawDBError::SearchProjectionIntegrity {
                                        detail: format!(
                                            "missing pre-quantized vector ordinal {vec_ord}"
                                        ),
                                        artifact: None,
                                    })?;
                                vectors.push_raw_quantized(Some((
                                    raw.scale,
                                    raw.offset,
                                    raw.original_norm,
                                    raw.codes,
                                )))?;
                                return segments.push_record_with_vector(ordinal, document, true);
                            }
                            vectors.push_raw_quantized(None)?;
                            return segments.push_record_with_vector(ordinal, document, false);
                        }
                        vectors.push_embedding(document.header.embedding.as_deref())?;
                        segments.push_record(ordinal, document)
                    })?;
                    // Drop both writers' buffers before lexical external merge.
                    // All artifacts remain private to the stage until publication.
                    completed = Some((segments.finish(document_count)?, vectors.finish()?));
                    Ok(())
                },
                &self.options.analyzer_lexicon,
            )?;
        drop(lexical);
        let (segment, rabitq) = completed.expect("lexical build completed its input scan");
        let lexical_artifact_name = artifact_name::Name::generated(
            "search_lexical.",
            generation,
            &self.memory,
            &self.task_context,
        )?;
        let io = io::GenerationIo::new(&self.memory, &self.task_context);
        let (lexical_artifact_bytes, _) =
            io.checksum(&io.path(&self.stage.path, lexical_artifact_name.as_ref())?)?;
        let (lexical_manifest_bytes, _) =
            io.checksum(&io.path(&self.stage.path, Path::new(LEXICAL_MANIFEST_FILE))?)?;
        Ok(GenerationArtifacts {
            segment,
            lexical_artifact_name,
            lexical_artifact_bytes,
            lexical_manifest_bytes,
            rabitq,
        })
    }

    fn prepare_record(
        &mut self,
        document: Header<'_>,
        record_bytes: u64,
    ) -> Result<PreparedRecord> {
        checkpoint(&self.task_context)?;
        if document.id.is_empty() {
            return Err(HawDBError::Storage(
                "search generation document id must not be empty".to_string(),
            ));
        }
        if self
            .last_document_id
            .as_ref()
            .is_some_and(|previous| previous.as_str() >= document.id)
        {
            return Err(HawDBError::Storage(format!(
                "search generation document ids must be strictly increasing: previous {:?}, next {:?}",
                self.last_document_id.as_deref().unwrap_or_default(),
                document.id
            )));
        }
        if self.document_count >= self.options.max_documents.get() {
            return Err(HawDBError::Storage(format!(
                "search generation exceeds the admitted {} documents",
                self.options.max_documents
            )));
        }
        if let Some(embedding) = document.embedding {
            crate::vector_index::validate_embedding(
                self.options.vector_index_descriptor.as_ref(),
                embedding,
                || crate::build_control::checkpoint(&self.task_context),
            )?;
        }
        let next_dimension = validate_embedding(
            document,
            self.embedding_dimension,
            self.options.embedding_manifest.as_ref(),
        )?;
        let has_zero_vector = document
            .embedding
            .map(|embedding| {
                for chunk in embedding.chunks(4096) {
                    checkpoint(&self.task_context)?;
                    if chunk.iter().any(|coordinate| *coordinate != 0.0) {
                        return Ok(false);
                    }
                }
                Ok::<_, HawDBError>(true)
            })
            .transpose()?
            .unwrap_or(false);
        if record_bytes > self.options.max_record_bytes.get() {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "search generation document",
                requested: record_bytes,
                used: 0,
                budget: self.options.max_record_bytes.get(),
                budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxRecordBytes,
                message: format!(
                    "search generation document {} requires {record_bytes} encoded bytes, exceeding {}",
                    document.id, self.options.max_record_bytes
                ),
            }
            .into_error());
        }
        let logical_document_bytes = self
            .logical_document_bytes
            .checked_add(record_bytes)
            .ok_or_else(|| {
                HawDBError::Storage("search generation byte count overflow".to_string())
            })?;
        if logical_document_bytes > self.options.max_logical_document_bytes.get() {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "search generation logical documents",
                requested: record_bytes,
                used: self.logical_document_bytes,
                budget: self.options.max_logical_document_bytes.get(),
                budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxLogicalDocumentBytes,
                message: format!(
                    "search generation requires {logical_document_bytes} logical bytes, exceeding {}",
                    self.options.max_logical_document_bytes
                ),
            }
            .into_error());
        }
        let spool_bytes = self
            .spool_bytes
            .checked_add(SPOOL_FRAME_HEADER_BYTES)
            .and_then(|bytes| bytes.checked_add(record_bytes))
            .ok_or_else(|| {
                HawDBError::Storage("search generation spool size overflow".to_string())
            })?;
        if spool_bytes > self.options.max_spool_bytes.get() {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::SpillBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "search generation spool",
                requested: SPOOL_FRAME_HEADER_BYTES.saturating_add(record_bytes),
                used: self.spool_bytes,
                budget: self.options.max_spool_bytes.get(),
                budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxSpoolBytes,
                message: format!(
                    "search generation spool requires {spool_bytes} bytes, exceeding {}",
                    self.options.max_spool_bytes
                ),
            }
            .into_error());
        }
        let mut next_field_count = self.metadata_fields.len();
        let mut next_field_bytes = self.metadata_field_bytes;
        for field in document.metadata.keys() {
            if !self.metadata_fields.contains(field) {
                next_field_count = next_field_count.saturating_add(1);
                next_field_bytes = next_field_bytes.saturating_add(field.len() as u64);
            }
        }
        if next_field_count > self.options.max_metadata_fields.get()
            || next_field_bytes > self.options.max_metadata_field_bytes.get()
        {
            let fields_exceeded = next_field_count > self.options.max_metadata_fields.get();
            let (resource, requested, used, budget, budget_option) = if fields_exceeded {
                (
                    hawdb_core::ResourceBudgetKind::MetadataEntries,
                    next_field_count.saturating_sub(self.metadata_fields.len()) as u64,
                    self.metadata_fields.len() as u64,
                    self.options.max_metadata_fields.get() as u64,
                    hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxMetadataFields,
                )
            } else {
                (
                    hawdb_core::ResourceBudgetKind::MemoryBytes,
                    next_field_bytes.saturating_sub(self.metadata_field_bytes),
                    self.metadata_field_bytes,
                    self.options.max_metadata_field_bytes.get(),
                    hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxMetadataFieldBytes,
                )
            };
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "search generation metadata fields",
                requested,
                used,
                budget,
                budget_option,
                message: format!(
                    "search generation metadata fields require {next_field_count} fields and {next_field_bytes} bytes, exceeding {} fields or {} bytes",
                    self.options.max_metadata_fields, self.options.max_metadata_field_bytes
                ),
            }
            .into_error());
        }

        let last_id_memory = self.memory.retained.reserve(document.id.len())?;
        let added_field_capacity = document
            .metadata
            .keys()
            .filter(|field| !self.metadata_fields.contains(*field))
            .try_fold(0usize, |bytes, field| checked_add(bytes, field.capacity()))?;
        self.metadata_memory.grow(checked_add(
            checked_mul(
                next_field_count - self.metadata_fields.len(),
                SET_ENTRY_BYTES,
            )?,
            added_field_capacity,
        )?)?;
        checkpoint(&self.task_context)?;
        Ok(PreparedRecord {
            next_dimension,
            has_zero_vector,
            logical_document_bytes,
            spool_bytes,
            next_field_bytes,
            last_id_memory,
        })
    }

    fn push_spool_record(&mut self, record: spool::SpoolRecord, needs_chinese: bool) -> Result<()> {
        let record_bytes = record.encoded_bytes;
        let prepared = self.prepare_record(record.header.header(), record_bytes)?;
        let output = self
            .spool
            .as_mut()
            .ok_or_else(|| HawDBError::Storage("search generation spool is closed".into()))?;
        {
            let _wave = crate::out_of_core::scratch_directory::io_scope(
                &self.task_context,
                self.memory.is_host_governed(),
            )?;
            output.write_all(&record_bytes.to_le_bytes())?;
            output.write_all(&record.checksum().to_le_bytes())?;
        }
        // Governed runs retain their original admission. The source wave also
        // covers copying into this output; do not hold a second output wave.
        record.write_to(output, &self.memory, &self.task_context)?;
        record.add_digest(&mut self.documents_digest);
        self.needs_chinese_analyzer |= needs_chinese;
        self.commit_record(record.header.header, record_bytes, prepared);
        Ok(())
    }

    fn push_inner(&mut self, document: AdmittedDocument) -> Result<()> {
        let binary_spool =
            self.options.storage_format() != super::SearchOutOfCoreStorageFormat::Compatible;
        let encoding = if binary_spool {
            None
        } else {
            Some(DocumentEncoding::new_with_context(
                &document,
                Some(&self.task_context),
            )?)
        };
        let record_bytes = match &encoding {
            Some(encoding) => encoding.len() as u64,
            None => crate::document_encoding::streamed::binary_record_len(
                document.header(),
                document.content.len() as u64,
            )?,
        };
        let prepared = self.prepare_record(document.header(), record_bytes)?;
        let spool = self.spool.as_mut().ok_or_else(|| {
            HawDBError::Storage("search generation spool is already closed".to_string())
        })?;
        let mut documents_digest = self.documents_digest;
        match &encoding {
            Some(encoding) => spool::write_frame_with_context(
                spool,
                encoding,
                &mut documents_digest,
                &self.memory,
                &self.task_context,
            )?,
            None => spool::write_binary_frame_with_quantization(
                spool,
                document.header(),
                &document.content,
                self.options.vector_quantization,
                &mut documents_digest,
                &self.memory,
                &self.task_context,
            )?,
        }
        checkpoint(&self.task_context)?;
        self.documents_digest = documents_digest;
        self.needs_chinese_analyzer |=
            crate::analyzer_workspace::document_needs_workspace(&document);
        let SearchDocument {
            id,
            title,
            content: _,
            embedding,
            metadata,
        } = document.document;
        self.commit_record(
            crate::SearchDocumentHeader {
                id,
                title,
                embedding,
                metadata,
            },
            record_bytes,
            prepared,
        );

        Ok(())
    }
    fn commit_record(
        &mut self,
        header: crate::SearchDocumentHeader,
        record_bytes: u64,
        prepared: PreparedRecord,
    ) {
        self.last_document_id = Some(header.id);
        self.document_count += 1;
        self.vector_document_count += usize::from(header.embedding.is_some());
        self.has_zero_vector |= prepared.has_zero_vector;
        self.logical_document_bytes = prepared.logical_document_bytes;
        self.spool_bytes = prepared.spool_bytes;
        self.peak_record_bytes = self.peak_record_bytes.max(record_bytes);
        self.embedding_dimension = prepared.next_dimension;
        self.metadata_fields.extend(header.metadata.into_keys());
        self.metadata_field_bytes = prepared.next_field_bytes;
        self.last_id_memory = Some(prepared.last_id_memory);
    }
}

pub(super) struct DeferredOffLeasePublish {
    writer: SearchOutOfCoreGenerationWriter,
    cleanup: Option<PreparedCleanup>,
    cleanup_hint: PublishedCleanupHint,
    keep_previous: bool,
}

impl DeferredOffLeasePublish {
    pub(super) fn finish(mut self, report: &mut SearchOutOfCoreGenerationBuildReport) {
        let cleanup = self.cleanup.take().map(|cleanup| {
            cleanup.run_off_lease_after_publish(
                &self.writer.root,
                self.writer.options.cleanup_options,
                &self.writer.task_context,
                &self.writer.options.analyzer_lexicon,
                &self.cleanup_hint,
                self.keep_previous,
            )
        });
        self.writer.reserved_generation.take();
        let cleanup_pending_stages = usize::from(self.writer.stage.cleanup());
        report.cleanup_deleted_files = cleanup.as_ref().map_or(0, |c| c.deleted_files);
        report.cleanup_pending_files = cleanup.as_ref().map_or(0, |c| c.pending_files);
        report.cleanup_pending_stages = cleanup_pending_stages;
        report.cleanup_retry_required =
            cleanup.as_ref().is_some_and(|c| c.retry_required) || cleanup_pending_stages != 0;
        report.cleanup_closure_unverified = cleanup.as_ref().is_some_and(|c| c.closure_unverified);
    }
}

pub(super) fn retire_resident_snapshot_after_publish(
    root: &Path,
    publication: &super::SearchProjectionPublishLease,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<bool> {
    if publication.has_readers() {
        return Ok(false);
    }
    if root.join(super::SYNCED_MANIFEST_FILE).exists()
        && hawdb_storage::durability::deferred_pending_for(root)
            .is_none_or(|(pending, _)| pending == 0)
    {
        super::recovery::record_synced_selector(root)?;
    }
    match std::fs::remove_file(root.join(super::PREVIOUS_MANIFEST_FILE)) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if !super::captured_selectors_allow_retiring_resident_aliases(publication) {
        return Ok(false);
    }
    publication.with_eviction_unlink_lock(|| -> Result<()> {
        publication.with_captured_directory(|directory| -> Result<()> {
            let context = directory.operation_context();
            for alias in super::RESIDENT_COMPATIBILITY_ALIASES {
                match directory.remove_child(&context, alias) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            for entry in std::fs::read_dir(root)? {
                let entry = entry?;
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if is_versioned_resident_snapshot_file(&name) {
                    match directory.remove_child(&context, &name) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            Ok(())
        })
    })?;
    io::GenerationIo::new(memory, task).sync_directory(root)?;
    Ok(true)
}

fn is_versioned_resident_snapshot_file(name: &str) -> bool {
    let Some(middle) = name
        .strip_prefix("search_projection.")
        .and_then(|rest| rest.strip_suffix(".hawdb"))
    else {
        return false;
    };
    !middle.is_empty() && middle.bytes().all(|byte| byte.is_ascii_digit())
}

struct PreparedRecord {
    next_dimension: Option<usize>,
    has_zero_vector: bool,
    logical_document_bytes: u64,
    spool_bytes: u64,
    next_field_bytes: u64,
    last_id_memory: QueryMemoryLease,
}

struct GenerationArtifacts {
    segment: artifacts::SegmentArtifactOutput,
    lexical_artifact_name: artifact_name::Name,
    lexical_artifact_bytes: u64,
    lexical_manifest_bytes: u64,
    rabitq: Option<VectorGenerationArtifact>,
}

impl GenerationArtifacts {
    fn content_bytes(&self, task: &RuntimeTaskContext) -> Result<u64> {
        let layout = crate::build_control::json::prepare(
            &self.segment.layout,
            u64::MAX,
            Some(task),
            "search out-of-core layout",
        )?;
        [
            self.segment.descriptor_bytes,
            self.segment.document_payload_bytes,
            self.segment.metadata_payload_bytes,
            self.segment.vector_payload_bytes,
            layout.len() as u64,
            self.lexical_artifact_bytes,
            self.lexical_manifest_bytes,
            self.rabitq
                .as_ref()
                .map_or(0, |artifact| artifact.artifact_bytes),
        ]
        .into_iter()
        .try_fold(0_u64, |total, bytes| total.checked_add(bytes))
        .ok_or_else(|| HawDBError::Storage("search content byte count overflows".into()))
    }
}

#[derive(Debug)]
pub(super) struct VectorGenerationArtifact {
    pub(super) diskann_source_digest: Option<[u8; 32]>,
    pub(super) file_name: artifact_name::Name,
    pub(super) artifact_bytes: u64,
    pub(super) artifact_checksum: u64,
    pub(super) source_digest: u64,
    pub(super) document_count: usize,
    pub(super) payload_checksum: u32,
    pub(super) peak_build_working_bytes: usize,
}

#[cfg(all(test, feature = "vector-search"))]
fn build_rabitq_artifact(
    source: &SpoolSource,
    stage: &Path,
    generation: u64,
    vector_document_count: usize,
    embedding_dimension: Option<usize>,
    embedding_manifest: Option<&SearchEmbeddingManifest>,
    options: &SearchOutOfCoreGenerationBuildOptions,
) -> Result<Option<VectorGenerationArtifact>> {
    if vector_document_count == 0 {
        return Ok(None);
    }
    let dimension = embedding_dimension.ok_or_else(|| {
        HawDBError::Storage(
            "search generation has vector documents without an embedding dimension".to_string(),
        )
    })?;
    let task = RuntimeTaskContext::default();
    let memory = BuildMemory::new(&task)?;
    let file_name = artifact_name::Name::rabitq(generation, &memory, &task)?;
    let path = stage.join(&file_name);
    let identity = hawdb_vector_projection::ProjectionIdentity {
        generation,
        source_epoch: options.source_graph_commit_epoch,
        embedding_model: embedding_manifest.map(|manifest| manifest.model.clone()),
        embedding_version: embedding_manifest.and_then(|manifest| manifest.version.clone()),
    };
    let config = hawdb_vector_projection::ProjectionBuildConfig::new(dimension, identity)
        .with_bit_width(options.rabitq_bit_width)
        .with_segment_rows(options.rabitq_segment_rows.get())
        .with_max_working_bytes(options.rabitq_build_memory_bytes.get())
        .with_transform_seed(options.rabitq_transform_seed);
    let mut writer =
        hawdb_vector_projection::ProjectionWriter::create(&path, config).map_err(rabitq_error)?;
    let mut vector_ordinal = 0u64;
    source.scan(&mut |_, document| {
        let Some(embedding) = document.embedding.as_deref() else {
            return Ok(());
        };
        writer
            .push(vector_ordinal, embedding)
            .map_err(rabitq_error)?;
        vector_ordinal = vector_ordinal
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("search vector ordinal overflow".to_string()))?;
        Ok(())
    })?;
    if vector_ordinal != vector_document_count as u64 {
        return Err(HawDBError::Storage(
            "search RaBitQ build did not consume the expected vector document count".to_string(),
        ));
    }
    let projection = writer.finish().map_err(rabitq_error)?;
    let manifest = projection.manifest();
    let (artifact_bytes, artifact_checksum) = file_len_checksum(&path)?;
    Ok(Some(VectorGenerationArtifact {
        diskann_source_digest: None,
        file_name,
        artifact_bytes,
        artifact_checksum,
        source_digest: manifest.source_digest,
        document_count: manifest.document_count,
        payload_checksum: manifest.payload_checksum,
        peak_build_working_bytes: manifest.peak_build_working_bytes,
    }))
}

#[cfg(all(test, not(feature = "vector-search")))]
fn build_rabitq_artifact(
    _source: &SpoolSource,
    _stage: &Path,
    _generation: u64,
    _vector_document_count: usize,
    _embedding_dimension: Option<usize>,
    _embedding_manifest: Option<&SearchEmbeddingManifest>,
    _options: &SearchOutOfCoreGenerationBuildOptions,
) -> Result<Option<VectorGenerationArtifact>> {
    Ok(None)
}

#[cfg(all(test, feature = "vector-search"))]
fn rabitq_error(error: hawdb_vector_projection::ProjectionError) -> HawDBError {
    crate::rabitq_projection::map_projection_error(error, "search RaBitQ projection")
}

fn validate_options(options: &SearchOutOfCoreGenerationBuildOptions) -> Result<()> {
    options
        .vector_scoring
        .validate(options.vector_index_descriptor.is_some())?;
    if let Some(binding) = &options.vector_index_descriptor {
        crate::compiled_capabilities::effective_runtime_capabilities(Default::default())
            .require(hawdb_core::RuntimeCapability::VectorSearch)?;
        if let hawdb_core::VectorIndexBackend::RaBitQ {
            bit_width,
            segment_rows,
            transform_seed,
        } = binding.backend()
        {
            #[cfg(feature = "vector-search")]
            if bit_width != options.rabitq_bit_width.bits() {
                return Err(HawDBError::Semantic(
                    "vector index bit width differs from its definition".into(),
                ));
            }
            #[cfg(not(feature = "vector-search"))]
            let _ = bit_width;
            if segment_rows as usize != options.rabitq_segment_rows.get()
                || transform_seed != options.rabitq_transform_seed
                || options.embedding_manifest.as_ref().is_some_and(|manifest| {
                    manifest.dimension != binding.dimension().get() as usize
                })
            {
                return Err(HawDBError::Semantic(
                    "vector index build options differ from its definition".into(),
                ));
            }
        }
    }
    SearchLexicalSourcePolicy::new(options.lexical_max_document_source_bytes)?;
    if options.max_record_bytes.get() > options.max_segment_uncompressed_bytes.get() {
        return Err(HawDBError::Storage(
            "search generation max_record_bytes exceeds max_segment_uncompressed_bytes".to_string(),
        ));
    }
    if options.lexical_max_merge_fan_in.get() < 2 {
        return Err(HawDBError::Storage(
            "search generation lexical merge fan-in must be at least two".to_string(),
        ));
    }
    if let Some(manifest) = &options.embedding_manifest
        && (manifest.model.trim().is_empty() || manifest.dimension == 0)
    {
        return Err(HawDBError::Storage(
            "search generation embedding manifest requires a model and non-zero dimension"
                .to_string(),
        ));
    }
    Ok(())
}

fn validate_embedding(
    document: Header<'_>,
    current_dimension: Option<usize>,
    manifest: Option<&SearchEmbeddingManifest>,
) -> Result<Option<usize>> {
    let Some(embedding) = document.embedding else {
        return Ok(current_dimension);
    };
    if embedding.is_empty() || !embedding.iter().all(|value| value.is_finite()) {
        return Err(HawDBError::Storage(format!(
            "search generation document {} has an empty or non-finite embedding",
            document.id
        )));
    }
    if let Some(manifest) = manifest
        && manifest.dimension != embedding.len()
    {
        return Err(HawDBError::Storage(format!(
            "search generation embedding manifest expects dimension {}, document {} has {}",
            manifest.dimension,
            document.id,
            embedding.len()
        )));
    }
    if let Some(dimension) = current_dimension
        && dimension != embedding.len()
    {
        return Err(HawDBError::Storage(format!(
            "search generation embedding dimension mismatch: expected {dimension}, document {} has {}",
            document.id,
            embedding.len()
        )));
    }
    Ok(Some(embedding.len()))
}

fn required_descriptor_field_names() -> impl Iterator<Item = &'static str> {
    std::iter::once(SEARCH_DOCUMENT_ID_FIELD)
        .chain(
            NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS
                .iter()
                .copied(),
        )
        .chain(NOWLEDGE_MEMORY_MATERIALIZED_METADATA_PATHS.iter().copied())
}

fn required_descriptor_fields() -> BTreeSet<String> {
    required_descriptor_field_names()
        .map(str::to_string)
        .collect()
}
