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

use super::lexical_projection::{
    manifest_generation as lexical_manifest_generation, LexicalCorpusStatistics,
    LexicalProjectionConfig, LexicalProjectionReader, DEFAULT_MAX_MANIFEST_BYTES, MANIFEST_FILE,
};
use super::{
    checksum_bytes, decode_search_snapshot_text_bounded, decode_string, encode_metadata,
    encode_search_snapshot_text, encode_string, lexical_analyzer_digest, lexical_documents_digest,
    rrf_child_score, search_empty_reasons, top_ranked_candidates, top_ranked_ids,
    weighted_rrf_score, CompressedVectorSearchMode, SearchAccessControlContext,
    SearchAnalyzerLexicon, SearchCandidateSetReport, SearchDocument, SearchEmbeddingManifest,
    SearchFallbackReasonCode, SearchFieldPruningAccumulator, SearchHit, SearchHitHydration,
    SearchIndex, SearchMode, SearchPageWindow, SearchPredicatePushdownReport,
    SearchProjectionFreshness, SearchQueryOptions, SearchResultSet, SearchRetrieverReport,
    SearchScoredCandidate, SearchSegmentDescriptor, SearchSegmentDescriptorEntry,
    SearchTruncationReasonCode, VectorRelevanceQuery, VectorSearchExecutionOptions,
    FULL_REINDEX_MARKER, METADATA_REPAIR_MARKER, SEARCH_SEGMENT_DESCRIPTOR_FILE,
    SEARCH_SEGMENT_PAYLOAD_FILE,
};
use crate::bounded_file::{read_bound_file, read_bounded_file};
use crate::error::{HawDBError, Result};
use crate::projection_id_page;
use crate::resident_documents::DocumentView;
#[cfg(test)]
use crate::{decode_search_segment_documents_bounded, validate_search_segment_documents};
use crate::{
    RuntimeCapabilities, RuntimeCapability, SearchLexicalSourcePolicy, SearchLexicalTermPolicy,
};
use crate::{SearchProjectionIdBatch, SearchProjectionKind, SearchProjectionPageGeneration};
use hawdb_core::{ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope};
use hawdb_storage::durability::durable_replace_file;
use hawdb_storage::file_io::{self as fs, File, OpenOptions};
use serde::{Deserialize, Serialize};
use std::cmp::{Ordering as CmpOrdering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::io::{Read, Seek, SeekFrom, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
#[cfg(target_os = "linux")]
use std::time::{Duration, SystemTime};

static OUT_OF_CORE_READER_SEQUENCE: AtomicU64 = AtomicU64::new(1);

fn next_out_of_core_reader_id() -> u64 {
    OUT_OF_CORE_READER_SEQUENCE.fetch_add(1, Ordering::Relaxed)
}

mod admitted_root;
mod candidate_set;
mod delta_overlay;
pub use delta_overlay::{OverlayApplyReport, SearchOutOfCoreDeltaOverlay};
mod query_memory;
mod query_output;
pub use query_output::{SearchQueryError, SearchQueryResult, SearchRetainedOutput};
mod query_ranking;
mod resumable_cursor;
pub use resumable_cursor::{
    ResumableVectorBatch, ResumableVectorCandidate, ResumableVectorCursorOptions,
    ResumableVectorCursorStats, ResumableVectorCursorStatus, ResumableVectorFilterResult,
    ResumableVectorScanMode, SearchOutOfCoreResumableVectorCursor,
};
mod score_collector;
mod shared_eligibility;
pub(crate) use shared_eligibility::resident_document_matches_eligibility;
pub use shared_eligibility::{SearchDocumentMetadata, SearchOutOfCoreMetadataLookup};
mod vector_query;
use candidate_set::CandidateSet;
use score_collector::{score_entries_refusal, BoundedScoreCollector};

/// The reader option that bounds query score entries and windows.
#[cfg(test)]
const MAX_SCORE_ENTRIES_OPTION: &str = "SearchOutOfCoreConfig.max_score_entries";

/// Query terms of a hit hydrated without matched terms/spans.
static NO_TERMS: BTreeSet<String> = BTreeSet::new();

/// A search page, hydration-by-id or mutation-target request that would
/// hydrate more documents than the reader admits.
fn hydrated_documents_refusal(
    owner: &str,
    requested: usize,
    budget: usize,
    message: String,
) -> HawDBError {
    ResourceBudgetError {
        resource: ResourceBudgetKind::MetadataEntries,
        scope: ResourceBudgetScope::Operator,
        owner: owner.into(),
        memory_class: None,
        requested: u64::try_from(requested).unwrap_or(u64::MAX),
        used: 0,
        budget: u64::try_from(budget).unwrap_or(u64::MAX),
        budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedDocuments,
        message,
        retryable: false,
    }
    .into()
}

/// Who asked [`SearchOutOfCoreReader::load_document_targets`] for documents.
///
/// The request names the budget owner and decides what an id the published
/// projection does not contain means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DocumentTargetRequest {
    /// Hits produced by this reader's own index. A hit without a visible
    /// document route is index damage.
    SearchHits,
    /// Hits of a text-only query, which never rescore a stored embedding:
    /// their decimal-text vectors are left unparsed (#1917).
    TextHits,
    /// Ids named by the caller of [`SearchOutOfCoreReader::hydrate_documents`].
    /// An id that is absent or deleted is the caller's mistake.
    ById,
    /// Ids named by the caller of [`SearchOutOfCoreReader::lookup_documents`].
    /// An id that is absent or deleted is reported missing, not refused.
    LookupById,
    /// Ids a mutation writer derived against this reader (test-only today).
    /// A missing one means the index disagrees with that writer's source.
    #[cfg(test)]
    MutationTargets,
}

impl DocumentTargetRequest {
    /// Whether the loaded documents carry their stored embeddings.
    fn embeddings(self) -> bool {
        !matches!(self, Self::TextHits)
    }

    /// The operation named in messages; the budget owner is `search {operation}`.
    fn operation(self) -> &'static str {
        match self {
            Self::SearchHits | Self::TextHits => "hydration",
            Self::ById => "hydration by id",
            Self::LookupById => "lookup by id",
            #[cfg(test)]
            Self::MutationTargets => "mutation target resolution",
        }
    }

    /// What an id without a visible document route means: `None` when the
    /// caller asked which ids are present, otherwise the refusal.
    fn unknown_document(self, id: &str) -> Option<HawDBError> {
        match self {
            Self::ById => Some(HawDBError::Semantic(format!(
                "search hydration by id requested document {id}, which the published search projection does not contain"
            ))),
            Self::LookupById => None,
            Self::SearchHits | Self::TextHits => Some(HawDBError::Storage(format!(
                "search document {id} is outside the published document ranges"
            ))),
            #[cfg(test)]
            Self::MutationTargets => Some(HawDBError::Storage(format!(
                "search document {id} is outside the published document ranges"
            ))),
        }
    }
}

pub(crate) struct CandidateQuery<'a> {
    pub(crate) text: &'a str,
    pub(crate) embedding: Option<&'a [f32]>,
    pub(crate) mode: SearchMode,
    pub(crate) options: SearchQueryOptions,
    pub(crate) task: &'a hawdb_core::RuntimeTaskContext,
    pub(crate) permit: &'a hawdb_qos::RuntimePermit,
}

/// A complete native candidate reader retained privately until a separate
/// source-E fence and durable selector can grant serving authority.
#[derive(Clone)]
pub(crate) struct CandidateView(Arc<SharedCandidateView>);

struct SharedCandidateView {
    opened: admitted_root::OpenedRoot,
    // Close the reader and native pins before refunding the shared allocation.
    _memory: hawdb_qos::RuntimeRetainedMemory,
}

impl CandidateView {
    /// Reader memory the descriptors of this generation were admitted with.
    /// A reopen needs at least this much; zero when unaccounted.
    pub(crate) fn admitted_descriptor_bytes(&self) -> u64 {
        self.0.opened.admitted_descriptor_bytes()
    }
}

impl std::fmt::Debug for CandidateView {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CandidateView")
            .field("document_count", &self.document_count())
            .field("source_epoch", &self.source_epoch())
            .field("generation", &self.generation())
            .finish_non_exhaustive()
    }
}

impl CandidateView {
    pub(crate) fn write_vector_successor(
        &self,
        index: &SearchIndex,
        previous: &crate::consumer::ConsumerProjection,
        target: &SearchProjectionPublishLease,
        task: hawdb_core::RuntimeTaskContext,
        generation_bytes: NonZeroU64,
        permit: Arc<hawdb_qos::RuntimePermit>,
    ) -> Result<crate::snapshot_writer::SearchSnapshotWriteReport> {
        if !self.shares_governor_with(&permit) {
            return Err(HawDBError::Execution(
                "vector successor requires its original governor".into(),
            ));
        }
        self.0.opened.write_vector_successor(
            index,
            previous,
            target,
            task,
            generation_bytes,
            permit,
        )
    }

    pub(crate) fn vector_index_query_with_options(
        &self,
        request: crate::VectorIndexQuery<'_>,
        publication_generation: u64,
        permit: &hawdb_qos::RuntimePermit,
        task: &hawdb_core::RuntimeTaskContext,
        release_mapped_pages: bool,
    ) -> SearchQueryResult<crate::VectorIndexRetainedOutput> {
        self.0.opened.vector_index_query_with_options(
            request,
            publication_generation,
            permit,
            task,
            release_mapped_pages,
        )
    }

    pub(crate) fn prepare_consumer_update(
        &self,
        permit: Arc<hawdb_qos::RuntimePermit>,
        options: SearchOutOfCoreGenerationBuildOptions,
        limits: SearchUnorderedMutationLimits,
        task: hawdb_core::RuntimeTaskContext,
    ) -> Result<SearchOutOfCoreUnorderedMutationWriter<'_>> {
        self.0
            .opened
            .prepare_consumer_update(permit, options, limits, task)
    }

    pub(crate) fn shares_governor_with(&self, permit: &hawdb_qos::RuntimePermit) -> bool {
        self.0._memory.shares_governor_with(permit) && self.0.opened.shares_governor_with(permit)
    }

    pub(crate) fn probe_query(
        &self,
        query: CandidateQuery<'_>,
    ) -> SearchQueryResult<SearchRetainedOutput> {
        self.0.opened.probe_query(query)
    }

    pub(crate) fn document_count(&self) -> usize {
        self.0.opened.document_count()
    }

    pub(crate) fn source_epoch(&self) -> Option<u64> {
        self.0.opened.source_epoch()
    }

    pub(crate) fn generation(&self) -> u64 {
        self.0.opened.generation()
    }
}

#[derive(Clone, Copy)]
pub(crate) enum StationaryRoot<'a> {
    Born(&'a hawdb_storage::consumer_allocation::PendingConsumerGeneration),
    Reopened(&'a hawdb_storage::consumer_allocation::ReopenedConsumerGeneration),
}

impl<'a> StationaryRoot<'a> {
    fn generation_name(self) -> &'a str {
        match self {
            Self::Born(root) => root.generation_name(),
            Self::Reopened(root) => root.generation_name(),
        }
    }
    fn directory(
        self,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> Result<&'a hawdb_storage::file_io::SourceDirectory> {
        match self {
            Self::Born(root) => root.born_directory(),
            Self::Reopened(root) => root.directory(task),
        }
    }
}

pub(crate) struct StationaryCandidateOpenContext<'a> {
    pub(crate) stationary: StationaryRoot<'a>,
    pub(crate) publication: &'a mut SearchProjectionPublishLease,
    pub(crate) memory: &'a crate::build_memory::BuildMemory,
    pub(crate) task: &'a hawdb_core::RuntimeTaskContext,
    pub(crate) permit: &'a hawdb_qos::RuntimePermit,
    pub(crate) expected_manifest: hawdb_storage::immutable_object::ObjectReference,
    pub(crate) config: SearchOutOfCoreConfig,
    pub(crate) max_artifact_read_bytes: NonZeroU64,
}

pub(crate) fn open_stationary_candidate(
    context: StationaryCandidateOpenContext<'_>,
) -> Result<CandidateView> {
    let StationaryCandidateOpenContext {
        stationary,
        publication,
        memory,
        task,
        permit,
        expected_manifest,
        config,
        max_artifact_read_bytes,
    } = context;
    let project = publication.with_captured_directory(|directory| {
        hawdb_storage::file_descriptors::ProjectFileDescriptors::from_open_context(
            &directory.operation_context(),
        )
    });
    let admission = crate::build_memory::read::ReadAdmission {
        memory,
        task,
        permit: crate::build_memory::read::ReadPermit::Governed(permit),
    };
    let root = Path::new(stationary.generation_name());
    let opened = admitted_root::open(admitted_root::OpenContext {
        root,
        publication: Some(publication),
        stationary: Some(stationary),
        expected_stationary_manifest: Some(expected_manifest),
        config,
        analyzer_lexicon: SearchAnalyzerLexicon::default(),
        lexical_term_policy: SearchLexicalTermPolicy::default(),
        lexical_source_policy: SearchLexicalSourcePolicy::default(),
        admission: Some(&admission),
        project: Some(&project),
        max_artifact_read_bytes: max_artifact_read_bytes.get(),
        allow_under_exclusive_migration: false,
    })?;
    let shared_bytes = std::mem::size_of::<SharedCandidateView>()
        .checked_add(2 * std::mem::size_of::<usize>())
        .ok_or_else(|| HawDBError::Execution("shared candidate allocation overflows".into()))?;
    let memory = permit
        .reserve_retained_memory(shared_bytes as u64)
        .map_err(HawDBError::from_execution_error)?;
    Ok(CandidateView(Arc::new(SharedCandidateView {
        opened,
        _memory: memory,
    })))
}
pub(crate) mod artifact_key;
mod epoch_advance;
#[cfg(feature = "vector-search")]
mod hidden_vectors;
pub(crate) mod manifest_limit;
pub(crate) mod recovery;
pub use epoch_advance::SearchProjectionEpochAdvanceReport;
mod content_blocks;
pub use content_blocks::SearchContentVerificationReport;
mod generation_writer;
mod hydration;
mod metadata_blocks;
mod metadata_query;
mod migration;
use migration::VectorStorageMode;
#[doc(hidden)]
pub use migration::{
    adopt_legacy_graph_binding, preflight_startup_storage_migration,
    preflight_startup_storage_migration_with_term_policy, StartupMigrationOwnership,
    StartupSearchStorageMigration,
};
#[cfg(feature = "test-support")]
pub use migration::{
    inject_migration_fail_before_publish_for_tests, set_migration_before_publish_hook_for_tests,
};
pub use migration::{
    SearchOutOfCoreStorageFormat, SearchStorageMigrationOptions, SearchStorageMigrationReport,
    SearchVectorQuantizationMode,
};
mod postings;
mod projection_scan;
mod verified_body;
pub use verified_body::{SearchBodyReadOptions, SearchVerifiedBody};
pub(crate) mod mutation_run;
mod publish_lease;
mod reuse;
mod root_registry;
mod text_seed;
#[cfg(feature = "vector-search")]
mod vector_qualification;
#[cfg(feature = "vector-search")]
mod vector_reader;
mod vector_segment;
mod vector_serving;
pub(crate) use generation_writer::PublishedCleanupHint;
pub use generation_writer::{
    GovernedSearchGenerationUpdate, GovernedSearchGenerationWriter, PreparedSearchPublication,
    ScheduledSearchOutOfCoreSegmentCompactionReport, SearchAdmittedConsumerDocuments,
    SearchBaselineComparisonLimits, SearchBaselineComparisonReport,
    SearchComparedConsumerDocuments, SearchGenerationAdmission, SearchMatchedBaseline,
    SearchMutationInspectionInput, SearchMutationInspectionStep, SearchMutationSortStep,
    SearchMutationSortStepLimits, SearchMutationSortStepUsage, SearchOutOfCoreBaselineComparison,
    SearchOutOfCoreDeltaComparison, SearchOutOfCoreGenerationBuildOptions,
    SearchOutOfCoreGenerationBuildReport, SearchOutOfCoreGenerationUpdate,
    SearchOutOfCoreGenerationWriter, SearchOutOfCoreMutationWriter,
    SearchOutOfCorePreparedGeneration, SearchOutOfCorePreparedUpdate,
    SearchOutOfCoreSegmentCompaction, SearchOutOfCoreSegmentCompactionPolicy,
    SearchOutOfCoreSegmentCompactionReport, SearchOutOfCoreSegmentCompactionStopReason,
    SearchOutOfCoreUnorderedMutationWriter, SearchOutOfCoreUnorderedReplacementWriter,
    SearchProjectionSegmentCounts, SearchStagingCleanupReport, SearchUnorderedMutationLimits,
    SearchUnorderedMutationReport,
};
pub(super) use publish_lease::SearchProjectionPublishLease;
pub use text_seed::{SearchTextSeedOutput, SearchTextSeedReport};
#[cfg(feature = "vector-search")]
use vector_serving::vector_projection_error;
use vector_serving::VectorScoreScan;

pub(crate) const OUT_OF_CORE_MANIFEST_FILE: &str = "search_projection.out_of_core.manifest.hawdb";
/// The selector that preceded the active one, kept for open-time fallback.
pub(crate) const PREVIOUS_MANIFEST_FILE: &str = "search_projection.out_of_core.manifest.prev.hawdb";
/// The selector of the last generation a checkpoint made durable, kept while
/// the projection defers its per-publication syncs (#27). Retained like the
/// previous selector and tried after it when the active generation is damaged.
pub(crate) const SYNCED_MANIFEST_FILE: &str = "search_projection.out_of_core.manifest.synced.hawdb";
const OUT_OF_CORE_FORMAT: &str = "HAWDB_SEARCH_OUT_OF_CORE_V4";
/// V4 gives per-segment metadata value postings explicit field semantics for
/// reserved scalar fields (`out_of_core::postings`).
const OUT_OF_CORE_LAYOUT_FORMAT: &str = "HAWDB_SEARCH_OUT_OF_CORE_LAYOUT_V4";
/// V3 introduced plain metadata value postings. It remains readable; filters
/// using V4's reserved-field semantics fall back to the metadata sidecar.
const LEGACY_POSTINGS_OUT_OF_CORE_LAYOUT_FORMAT: &str = "HAWDB_SEARCH_OUT_OF_CORE_LAYOUT_V3";
/// V2 stores raw vectors as binary rows (`out_of_core::vector_segment`) and
/// has no postings. It remains readable; its filters scan the metadata.
const POSTINGLESS_OUT_OF_CORE_LAYOUT_FORMAT: &str = "HAWDB_SEARCH_OUT_OF_CORE_LAYOUT_V2";
/// V1 stored zstd-compressed decimal-text vector sidecars. Readers refuse it.
const SUPERSEDED_OUT_OF_CORE_LAYOUT_FORMATS: &[&str] = &["HAWDB_SEARCH_OUT_OF_CORE_LAYOUT_V1"];
/// The largest active manifest a reader admits and a publication may write
/// (#2117). See [`manifest_limit`].
pub(crate) const MAX_OUT_OF_CORE_MANIFEST_BYTES: u64 = 1024 * 1024;
const MAX_MARKER_BYTES: u64 = 64 * 1024;
const CANDIDATE_FILE_HEADER: &[u8; 8] = b"SKNCAND1";
static CANDIDATE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Default [`SearchOutOfCoreConfig::content_cache_bytes`]: about a thousand
/// 16 KiB content blocks.
pub(crate) const DEFAULT_CONTENT_CACHE_BYTES: u64 = 16 * 1024 * 1024;
/// Hard ceiling for the generation-scoped cross-query lexical posting block
/// cache (#2581), keeping 200M/300M cgroup budgets safe.
pub(crate) const DEFAULT_SHARED_POSTING_CACHE_BYTES: usize = 8 * 1024 * 1024;

pub(super) fn posting_cache_bytes(config: &SearchOutOfCoreConfig) -> usize {
    (config.max_vector_search_working_bytes.get() / 8).min(DEFAULT_SHARED_POSTING_CACHE_BYTES)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchOutOfCoreConfig {
    pub max_compressed_segment_bytes: NonZeroU64,
    pub max_uncompressed_segment_bytes: NonZeroU64,
    pub max_descriptor_bytes: NonZeroU64,
    /// Caller-selected encoded size bound for one mutation-run artifact.
    pub max_mutation_run_bytes: NonZeroU64,
    /// Aggregate mutation-run buffers, decoded ownership and validation indexes.
    /// A refusal is typed `ResourceBudgetExceeded` and names this option.
    /// Content artifacts and one-target hydration/analysis use their own limits.
    pub max_mutation_working_bytes: NonZeroU64,
    /// Total transient memory available for exact old-version reanalysis.
    pub max_reanalysis_working_bytes: NonZeroU64,
    /// External frequency-run bytes admitted during old-version reanalysis.
    pub max_reanalysis_spill_bytes: NonZeroU64,
    /// Bounded resident document header during streaming body operations.
    pub max_document_header_bytes: NonZeroUsize,
    /// Caller-selected encoded lexical manifest limit, including private decoding.
    /// Prepared generation updates inherit this limit and require it to fit `isize`.
    pub max_lexical_manifest_bytes: NonZeroU64,
    pub max_candidate_spill_bytes: NonZeroU64,
    pub max_candidate_block_bytes: NonZeroU64,
    pub max_score_entries: NonZeroUsize,
    /// Scored lexical terms per query; `lexical_query_term_policy` decides
    /// what a longer analyzed query does.
    pub max_lexical_query_terms: NonZeroUsize,
    /// What a query above `max_lexical_query_terms` does: refused by default,
    /// or reduced to its most selective terms and reported as
    /// `text_query_terms_reduced` when the host opts in.
    pub lexical_query_term_policy: crate::LexicalQueryTermPolicy,
    /// Distinct analyzed lexical terms admitted before that selection. It
    /// bounds query normalization and statistics reads; exceeding it fails.
    /// Values below `max_lexical_query_terms` are raised to it.
    pub max_lexical_query_analyzed_terms: NonZeroUsize,
    pub max_vector_candidates: NonZeroUsize,
    /// DiskANN navigation beam for ordinary Search queries that do not set one with
    /// [`VectorSearchExecutionOptions::with_navigation_beam`]. A narrower beam
    /// scores fewer vectors per segment graph at some recall cost (#1614). A
    /// traversal that spreads over a graph small for the beam may finish with a
    /// complete evaluation (#1970).
    /// Defaults to 256. Canonical `vector_index_search` does not inherit this
    /// reader setting and retains its separate single-graph recall budget.
    pub default_navigation_beam: NonZeroUsize,
    pub max_vector_search_working_bytes: NonZeroUsize,
    pub max_vector_search_parallelism: NonZeroUsize,
    pub max_hydrated_documents: NonZeroUsize,
    pub max_hydrated_bytes: NonZeroU64,
    /// Maximum `matched_spans` returned across a query's hydrated hits. Once
    /// reached, further spans are truncated while keeping complete `matched_terms`.
    pub max_matched_spans: NonZeroUsize,
    /// Maximum serialized span bytes admitted across a query's hydrated hits;
    /// exceeding this cap refuses the query with `ResourceBudgetExceeded`.
    pub max_matched_span_bytes: NonZeroU64,
    /// Capacity of the reader's cache of verified, decompressed content blocks
    /// and segment indexes (#1917), shared by every query and refresh of one
    /// reader. Zero disables it. Cached bytes are owned by the cache, not by
    /// a query: a query charges only its transient read and decode buffers.
    pub content_cache_bytes: u64,
    /// Opt-in advisory release (`MADV_DONTNEED` on Unix) of clean resident pages
    /// mapped from immutable read-only vector artifacts (`FileProjection`,
    /// `FileDiskAnn`) after each vector search completes. Default `false`.
    pub release_mapped_pages_after_search: bool,
    pub spill_directory: PathBuf,
}

impl Default for SearchOutOfCoreConfig {
    fn default() -> Self {
        Self {
            max_compressed_segment_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            max_uncompressed_segment_bytes: NonZeroU64::new(256 * 1024 * 1024).unwrap(),
            max_descriptor_bytes: NonZeroU64::new(256 * 1024 * 1024).unwrap(),
            max_mutation_run_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            max_mutation_working_bytes: NonZeroU64::new(128 * 1024 * 1024).unwrap(),
            max_reanalysis_working_bytes: NonZeroU64::new(128 * 1024 * 1024).unwrap(),
            max_reanalysis_spill_bytes: NonZeroU64::new(4 * 1024 * 1024 * 1024).unwrap(),
            max_document_header_bytes: NonZeroUsize::new(1024 * 1024).unwrap(),
            max_lexical_manifest_bytes: NonZeroU64::new(DEFAULT_MAX_MANIFEST_BYTES).unwrap(),
            max_candidate_spill_bytes: NonZeroU64::new(4 * 1024 * 1024 * 1024).unwrap(),
            max_candidate_block_bytes: NonZeroU64::new(16 * 1024 * 1024).unwrap(),
            max_score_entries: NonZeroUsize::new(1_000_000).unwrap(),
            max_lexical_query_terms: NonZeroUsize::new(
                crate::lexical_projection::DEFAULT_MAX_QUERY_TERMS,
            )
            .unwrap(),
            lexical_query_term_policy: crate::LexicalQueryTermPolicy::Exact,
            max_lexical_query_analyzed_terms: NonZeroUsize::new(
                crate::lexical_projection::DEFAULT_MAX_QUERY_ANALYZED_TERMS,
            )
            .unwrap(),
            max_vector_candidates: NonZeroUsize::new(1_024).unwrap(),
            default_navigation_beam: NonZeroUsize::new(crate::DEFAULT_OUT_OF_CORE_NAVIGATION_BEAM)
                .unwrap(),
            max_vector_search_working_bytes: NonZeroUsize::new(64 * 1024 * 1024).unwrap(),
            max_vector_search_parallelism: NonZeroUsize::MIN,
            max_hydrated_documents: NonZeroUsize::new(1024).unwrap(),
            max_hydrated_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            max_matched_spans: NonZeroUsize::new(4096).unwrap(),
            max_matched_span_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            content_cache_bytes: DEFAULT_CONTENT_CACHE_BYTES,
            release_mapped_pages_after_search: false,
            spill_directory: std::env::temp_dir().join("hawdb-search"),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchOutOfCoreMetrics {
    pub segment_range_reads: u64,
    pub segment_bytes_read: u64,
    pub lexical_document_block_reads: u64,
    pub lexical_document_bytes_read: u64,
    pub metadata_segment_bytes_read: u64,
    pub vector_segment_bytes_read: u64,
    pub hydration_segment_bytes_read: u64,
    pub peak_segment_document_bytes: u64,
    pub peak_metadata_segment_bytes: u64,
    pub peak_vector_segment_bytes: u64,
    pub candidate_spill_bytes: u64,
    pub candidate_block_reads: u64,
    pub candidate_bytes_read: u64,
    pub vector_bytes_read: u64,
    pub rabitq_payload_bytes_read: u64,
    /// Bodies processed through bounded staging without owned materialization.
    pub streamed_documents: usize,
    pub streamed_body_bytes: u64,
    pub hydrated_documents: usize,
    pub hydrated_bytes: u64,
    /// Peak bytes charged to the query's working account by
    /// [`SearchOutOfCoreReader::search_with_options_admitted`]; zero for
    /// unaccounted ordinary reads.
    pub query_memory_peak_bytes: u64,
    /// Block-framed content segments (#1917): segment indexes read from disk
    /// and served from the reader's content cache.
    pub content_index_reads: u64,
    pub content_index_cache_hits: u64,
    /// Content blocks read, verified and inflated, and those served verified
    /// from the reader's content cache.
    pub content_blocks_read: u64,
    pub content_block_cache_hits: u64,
    pub content_block_bytes_inflated: u64,
}

/// Batched routes, `(artifact_index, segment)` per requested id in order.
struct DocumentRoutes<'a> {
    routes: Vec<Option<(usize, &'a SearchSegmentDescriptorEntry)>>,
    _memory: Option<hawdb_executor::QueryMemoryLease>,
}

struct SearchDocumentSegmentRoute<'a> {
    artifact_index: usize,
    segment: &'a SearchSegmentDescriptorEntry,
    lexical_document_bytes_read: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchOutOfCoreOutput<H = SearchHit> {
    pub result: SearchResultSet<H>,
    pub metrics: SearchOutOfCoreMetrics,
}

/// A ranked hit bound to this reader's immutable content version.
///
/// No body or matched spans are loaded. Keep the originating reader alive for
/// subsequent version-specific reads; this value alone does not retain a pin.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchOutOfCoreCandidate {
    pub scores: SearchScoredCandidate,
    pub generation: u64,
    pub content_segment_id: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchOutOfCoreHydrationOutput {
    pub documents: Vec<SearchDocument>,
    pub metrics: SearchOutOfCoreMetrics,
}

/// The result of [`SearchOutOfCoreReader::lookup_documents`].
///
/// Every requested id appears exactly once: either as a document in
/// `documents` or in `missing_document_ids`. Both lists follow request order.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchOutOfCoreDocumentLookup {
    /// The requested documents the published projection contains.
    pub documents: Vec<SearchDocument>,
    /// The requested ids the published projection does not contain, including
    /// deleted ones.
    pub missing_document_ids: Vec<String>,
    pub metrics: SearchOutOfCoreMetrics,
}

/// A current document together with the immutable content segment that owns it.
///
/// Mutation preparation uses this identity to rewrite the affected content
/// segment instead of applying a generation-wide tombstone.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SearchOutOfCoreMutationTarget {
    pub(crate) content_segment_id: u64,
    pub(crate) document: SearchDocument,
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SearchOutOfCoreMutationTargetOutput {
    pub(crate) targets: BTreeMap<String, SearchOutOfCoreMutationTarget>,
    pub(crate) metrics: SearchOutOfCoreMetrics,
}

/// Default LRU descriptor pool capacity shared by one ordinary
/// [`SearchOutOfCoreReader`] across refreshes (48 FDs = 12 complete hot
/// segments simultaneously, keeping total process FDs well below macOS's
/// default `ulimit -n = 256` even when many uncompacted segments exist).
pub(super) const DEFAULT_ARTIFACT_FD_POOL_CAPACITY: usize = 48;

#[derive(Debug)]
pub struct SearchOutOfCoreReader {
    reader_id: u64,
    root: PathBuf,
    _project_files: hawdb_storage::file_descriptors::ProjectFileDescriptors,
    config: SearchOutOfCoreConfig,
    analyzer_lexicon: SearchAnalyzerLexicon,
    manifest: SearchOutOfCoreManifestBody,
    segments: Vec<SearchOutOfCoreSegmentReader>,
    visibility: mutation_run::MutationVisibility,
    /// Bitmaps derived from `visibility`; reset whenever it is replaced.
    #[cfg(feature = "vector-search")]
    hidden_vectors: std::sync::OnceLock<hidden_vectors::HiddenVectors>,
    lexical_source_policy: SearchLexicalSourcePolicy,
    lexical_term_policy: SearchLexicalTermPolicy,
    runtime_capabilities: RuntimeCapabilities,
    /// Verified content blocks and indexes, shared across refreshes (#1917).
    content_cache: content_blocks::ContentCache,
    /// Bounded single-slot Zstd decompression context shared across queries (#1918).
    metadata_decoder_pool: metadata_blocks::MetadataDecoderPool,
    /// Bounded single-slot DiskANN traversal scratch shared across queries (#1918).
    #[cfg(feature = "vector-search")]
    diskann_scratch_pool: vector_serving::DiskAnnScratchPool,
    /// Verified lexical dictionary/posting blocks shared across queries on this
    /// immutable reader generation (#2581). Replaced on refresh, freed on Drop.
    posting_cache: crate::lexical_projection::SharedPostingBlockCache,
    /// Bounded LRU pool of open segment and mutation-run descriptors, shared
    /// across refreshes so total search FDs stay capped independently of
    /// segment count.
    fd_pool: hawdb_storage::file_io::ReadOnlyFilePool,
    /// Directory identity captured at open (0 persistent FDs), used to acquire
    /// per-artifact RAII cleanup pins on demand when the LRU pool evicts a file.
    root_identity: Option<hawdb_storage::file_io::SourceDirectoryIdentity>,
    /// Process-local serving reader guard preventing exclusive startup format
    /// migration from running while any serving reader is open on this root.
    _serving_access: Option<Arc<root_registry::ServingReaderGuard>>,
}

/// One immutable group of search artifacts selected by an out-of-core manifest.
///
/// The current manifest selects one group. Keeping the artifact closure separate
/// from reader-wide identity and admission state is the boundary needed for
/// incremental segment publication.
#[derive(Debug, Clone)]
pub(super) struct SearchOutOfCoreSegmentReader(
    crate::build_memory::shared::Shared<SegmentReaderContents>,
);

/// Which payload file of a segment a read came from.
#[derive(Debug, Clone, Copy)]
pub(super) enum SegmentFile {
    Content,
    Metadata,
    Vector,
}

impl SearchOutOfCoreSegmentReader {
    /// Names the artifact on an integrity error raised while reading `file`
    /// (its kind and file name, where the reader had not set them). Any other
    /// error passes through unchanged.
    pub(super) fn locate(&self, file: SegmentFile, error: HawDBError) -> HawDBError {
        let HawDBError::SearchProjectionIntegrity { detail, artifact } = error else {
            return error;
        };
        let (kind, name) = match file {
            SegmentFile::Content => ("segment_payload", &self.payload_file),
            SegmentFile::Metadata => ("segment_metadata_payload", &self.metadata_payload_file),
            SegmentFile::Vector => ("segment_vector_payload", &self.vector_payload_file),
        };
        let mut artifact = artifact.unwrap_or_default();
        if artifact.kind.is_empty() {
            artifact.kind = kind.to_string();
        }
        if artifact.path.is_empty() {
            artifact.path = name.clone();
        }
        HawDBError::SearchProjectionIntegrity {
            detail,
            artifact: Some(artifact),
        }
    }
}

// Share one complete immutable payload. A future retained admission can live
// beside these values and follow every snapshot/reuse clone, rather than being
// detached from independently cloned descriptor/layout/lexical metadata.
#[derive(Debug)]
pub(super) struct SegmentReaderContents {
    content_segment_id: u64,
    descriptor: crate::document_encoding::DecodedDescriptor,
    payload: File,
    payload_length: u64,
    /// File names, so a damaged read can name the artifact it came from.
    payload_file: String,
    metadata_payload_file: String,
    vector_payload_file: String,
    /// Selector-declared framing of `payload` (#1917).
    content_encoding: content_blocks::ContentEncoding,
    /// Selector-declared framing of `metadata_payload` and postings (Wave C2).
    metadata_encoding: metadata_blocks::MetadataEncoding,
    /// Selector-declared vector deduplication mode (Wave C3).
    vector_storage: VectorStorageMode,
    /// Selector-declared vector quantization mode (v7/v8).
    vector_quantization: SearchVectorQuantizationMode,
    /// Embedding dimension recorded on the selector manifest (used when
    /// hydrating deduplicated external vectors from `HDVSEG02` / `HDVSEG03`).
    embedding_dimension: Option<usize>,
    /// The payload's SHA-256 and generation: its content-cache identity.
    payload_sha256: [u8; 32],
    payload_generation: u64,
    metadata_payload: File,
    metadata_payload_length: u64,
    vector_payload: File,
    vector_payload_length: u64,
    layout: SearchOutOfCoreLayoutBody,
    lexical_projection: LexicalProjectionReader,
    #[cfg(feature = "vector-search")]
    rabitq_projection: Option<vector_reader::Projection>,
    _source_pins: [Option<root_registry::ArtifactPin>; 3],
    _layout_memory: Option<crate::build_memory::read::ReaderMemory>,
    _reader_memory: Option<crate::build_memory::read::ReaderMemory>,
}

struct SegmentOpenContext<'a> {
    cleanup_source: Option<&'a captured_cleanup::Source<'a>>,
    capture: Option<&'a root_registry::PendingCapture<'a, 'a>>,
    root: &'a Path,
    config: &'a SearchOutOfCoreConfig,
    analyzer_lexicon: &'a SearchAnalyzerLexicon,
    lexical_source_policy: SearchLexicalSourcePolicy,
    lexical_term_policy: SearchLexicalTermPolicy,
    active_manifest: &'a SearchOutOfCoreManifestBody,
    admission: Option<&'a crate::build_memory::read::ReadAdmission<'a>>,
    fd_pool: Option<(
        &'a hawdb_storage::file_io::ReadOnlyFilePool,
        Option<hawdb_storage::file_io::SourceDirectoryIdentity>,
    )>,
    verify_vector_only: bool,
    max_artifact_read_bytes: u64,
}

impl std::ops::Deref for SearchOutOfCoreSegmentReader {
    type Target = SegmentReaderContents;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(feature = "vector-search")]
pub(in crate::out_of_core) type SegmentVectorProjection = vector_reader::Projection;
#[cfg(not(feature = "vector-search"))]
pub(in crate::out_of_core) type SegmentVectorProjection = ();

#[cfg(feature = "vector-search")]
#[allow(clippy::too_many_arguments)]
pub(in crate::out_of_core) fn open_segment_vector_projection(
    root: &Path,
    capture: Option<&root_registry::PendingCapture<'_, '_>>,
    cleanup_source: Option<&captured_cleanup::Source<'_>>,
    active_manifest: &SearchOutOfCoreManifestBody,
    manifest: &SearchOutOfCoreSegmentManifest,
    max_working_bytes: usize,
    admission: Option<&crate::build_memory::read::ReadAdmission<'_>>,
    max_artifact_read_bytes: u64,
    verify_vector_only: bool,
) -> Result<Option<SegmentVectorProjection>> {
    let captured_vector_file = match (
        capture,
        cleanup_source,
        manifest.rabitq_artifact_file.as_deref(),
    ) {
        (Some(capture), _, Some(name)) => Some(
            capture.open_artifact(
                name,
                manifest
                    .objects
                    .rabitq
                    .expect("validated vector reference")
                    .reference(),
            )?,
        ),
        (_, Some(source), Some(name)) => Some(match admission {
            Some(admission) => source.open_admitted(
                name,
                manifest.objects.rabitq.expect("validated vector reference"),
                admission,
            )?,
            None => source.open(
                name,
                manifest.objects.rabitq.expect("validated vector reference"),
            )?,
        }),
        _ => None,
    };
    let lazy_verify = !verify_vector_only && capture.is_none() && cleanup_source.is_none();
    if verify_vector_only {
        vector_reader::verify_for_cleanup(
            root,
            active_manifest,
            manifest,
            max_working_bytes,
            admission,
            max_artifact_read_bytes,
            captured_vector_file,
        )?;
        Ok(None)
    } else {
        vector_reader::open(
            root,
            active_manifest,
            manifest,
            max_working_bytes,
            admission,
            max_artifact_read_bytes,
            captured_vector_file,
            lazy_verify,
        )
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct PublishedOutOfCoreProjection {
    pub(super) generation: u64,
    pub(super) bytes_written: u64,
}

mod artifact_reference;
mod captured_cleanup;
pub(crate) mod manifest_version;
mod metadata_inspection;
#[cfg(test)]
pub(crate) use captured_cleanup::set_snapshot_decode_limit_for_test;
pub(crate) use captured_cleanup::VerificationWork;
pub use metadata_inspection::{
    SearchMetadataInspection, SearchMetadataInspectionLimits, SearchMetadataInspectionReport,
};
mod scratch_directory;
use artifact_reference::{ArtifactObject, ResidentSnapshot, SegmentObjects};
pub(crate) use scratch_directory::{ScratchDirectory, SpillFile};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchOutOfCoreManifestBody<S = String> {
    format: S,
    /// Selector version of the writer, present only with
    /// `min_reader_version`. Absent means version 1. See
    /// `docs/SEARCH_PROJECTION_MANIFEST_VERSION.md` (#1763).
    #[serde(
        default = "manifest_version::base_version",
        skip_serializing_if = "manifest_version::is_base_version"
    )]
    format_version: u16,
    /// The lowest selector version that understands every field present.
    /// Writers derive it from the fields in `stamp_reader_version`; a reader
    /// with a lower version refuses the selector before decoding its fields.
    #[serde(
        default = "manifest_version::base_version",
        skip_serializing_if = "manifest_version::is_base_version"
    )]
    min_reader_version: u16,
    generation: u64,
    resident_snapshot: Option<ResidentSnapshot>,
    resident_snapshot_absent: bool,
    segments: Vec<SearchOutOfCoreSegmentManifest<S>>,
    #[serde(default)]
    mutation_runs: Vec<SearchOutOfCoreMutationRunManifest<S>>,
    document_count: usize,
    documents_digest: u64,
    source_graph_commit_epoch: Option<u64>,
    /// Source epoch of the last content publication, present only after a
    /// verified metadata-only advance (#1756) moved `source_graph_commit_epoch`
    /// past it. The resident snapshot, lexical manifests and vector artifacts
    /// of the closure keep this stamp; segments keep their own epochs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content_source_graph_commit_epoch: Option<u64>,
    import_source_graph_commit_epoch: Option<u64>,
    embedding_model: Option<S>,
    embedding_version: Option<S>,
    embedding_dimension: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vector_index_binding: Option<S>,
    #[serde(
        default,
        skip_serializing_if = "crate::SearchVectorScoring::is_default"
    )]
    vector_scoring: crate::SearchVectorScoring,
    #[serde(
        default,
        skip_serializing_if = "SearchVectorQuantizationMode::is_default"
    )]
    vector_quantization: SearchVectorQuantizationMode,
    #[serde(
        default,
        skip_serializing_if = "crate::SearchLexicalAnalyzerMode::is_default"
    )]
    lexical_analyzer_mode: crate::SearchLexicalAnalyzerMode,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::cjk_tokenizer::serde_option_search_language"
    )]
    analyzer_language: Option<crate::SearchLanguage>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    compound_splitting: bool,
}

/// One immutable artifact closure selected by an out-of-core manifest.
///
/// Segment-local identity stays with the files it validates. The active
/// manifest owns the logical projection identity and will eventually select
/// multiple entries as an incremental segment set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, bound(deserialize = "S: Deserialize<'de>"))]
struct SearchOutOfCoreSegmentManifest<S = String> {
    segment_id: u64,
    level: u32,
    generation: u64,
    objects: SegmentObjects,
    descriptor_file: S,
    descriptor_len: u64,
    descriptor_checksum: u64,
    payload_file: S,
    payload_len: u64,
    metadata_payload_file: S,
    metadata_payload_len: u64,
    vector_payload_file: S,
    vector_payload_len: u64,
    layout_file: S,
    layout_len: u64,
    layout_checksum: u64,
    lexical_manifest_file: S,
    lexical_manifest_len: u64,
    lexical_manifest_checksum: u64,
    #[serde(default)]
    rabitq_artifact_file: Option<S>,
    // The existing artifact slot and filename grammar carry either backend.
    // This digest selects the graph format; readers also check the definition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    diskann_source_digest: Option<[u8; 32]>,
    #[serde(default)]
    rabitq_artifact_len: Option<u64>,
    #[serde(default)]
    rabitq_artifact_checksum: Option<u64>,
    #[serde(default)]
    rabitq_source_digest: Option<u64>,
    #[serde(default)]
    rabitq_vector_document_count: Option<usize>,
    #[serde(default)]
    rabitq_payload_checksum: Option<u32>,
    #[serde(default)]
    rabitq_peak_build_working_bytes: Option<usize>,
    document_count: usize,
    documents_digest: u64,
    source_graph_commit_epoch: Option<u64>,
    /// `Some(4)` when the descriptor uses the V4 grammar, which can omit a
    /// field's value set (#1746). Absent for V1-V3 descriptors. Its presence
    /// raises the selector's `min_reader_version` to 4.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    descriptor_version: Option<u16>,
    /// How `payload_file` frames its descriptor segments. Absent means
    /// `stream1`; `blocks1` requires selector version 3 (#1917).
    #[serde(
        default,
        skip_serializing_if = "content_blocks::ContentEncoding::is_stream1"
    )]
    content_encoding: content_blocks::ContentEncoding,
    /// How `metadata_payload_file` frames metadata sidecars and postings.
    /// Absent means `stream1`; `blocks1` requires selector version 5.
    #[serde(
        default,
        skip_serializing_if = "metadata_blocks::MetadataEncoding::is_stream1"
    )]
    metadata_encoding: metadata_blocks::MetadataEncoding,
    /// How raw embeddings are stored across content blocks, vector sidecars,
    /// and vector index artifacts. Absent means `replicated`; `deduplicated`
    /// requires selector version 6.
    #[serde(default, skip_serializing_if = "VectorStorageMode::is_replicated")]
    vector_storage: VectorStorageMode,
    /// Precision / quantization mode for this segment's vector artifacts.
    #[serde(
        default,
        skip_serializing_if = "SearchVectorQuantizationMode::is_default"
    )]
    vector_quantization: SearchVectorQuantizationMode,
}

/// The descriptor grammar that can omit a value set (#1746).
pub(crate) const VALUE_SUMMARY_DESCRIPTOR_VERSION: u16 = 4;
pub(crate) const TYPED_SYNOPSIS_DESCRIPTOR_VERSION: u16 = 5;

/// One immutable mutation artifact selected by the active manifest.
///
/// The artifact carries the target-specific retractions that will later drive
/// shared visibility and live corpus statistics. Its identity remains separate
/// from content segments because a delete may publish no replacement content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, bound(deserialize = "S: Deserialize<'de>"))]
struct SearchOutOfCoreMutationRunManifest<S = String> {
    generation: u64,
    object: ArtifactObject,
    file: S,
    len: u64,
    checksum: u64,
    entry_count: usize,
    analyzer_digest: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchOutOfCoreManifestEnvelope {
    body: SearchOutOfCoreManifestBody,
    checksum: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchOutOfCoreLayoutEnvelope {
    body: SearchOutOfCoreLayoutBody,
    checksum: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchOutOfCoreLayoutBody {
    format: String,
    generation: u64,
    document_count: usize,
    segments: Vec<SearchOutOfCoreSegmentLayout>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchOutOfCoreSegmentLayout {
    segment_id: u64,
    vector_ordinal_base: u64,
    metadata: SearchOutOfCoreRange,
    vectors: SearchOutOfCoreRange,
    /// Follows `metadata` in the metadata artifact. Absent in V2 layouts and
    /// for segments whose postings exceed the segment byte limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    postings: Option<SearchOutOfCoreRange>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchOutOfCoreRange {
    offset: u64,
    length: u64,
    checksum: u64,
    entry_count: usize,
}

#[derive(Debug)]
struct SearchMetadataDocument {
    id: String,
    vector_ordinal: Option<u64>,
    metadata: BTreeMap<String, String>,
}

#[derive(Debug)]
struct SearchVectorDocument {
    id: String,
    embedding: Vec<f32>,
}

#[derive(Clone, Copy)]
pub struct SearchOutOfCoreExecutionContext<'a> {
    pub access_control: Option<&'a SearchAccessControlContext>,
    pub compressed_vector_search_mode: CompressedVectorSearchMode,
    pub vector_execution_options: VectorSearchExecutionOptions<'a>,
}

impl Default for SearchOutOfCoreExecutionContext<'_> {
    fn default() -> Self {
        Self::scalar()
    }
}

impl SearchOutOfCoreExecutionContext<'_> {
    fn scalar() -> Self {
        Self {
            access_control: None,
            compressed_vector_search_mode: CompressedVectorSearchMode::Disabled,
            vector_execution_options: VectorSearchExecutionOptions::default(),
        }
    }
}

impl SearchOutOfCoreManifestBody {
    /// Reserve before serde can grow either vector, including invalid inputs
    /// rejected only after decoding. Each record opens a JSON map or sequence.
    /// Include validation's ID sets as well as the largest owned record type.
    fn decode_capacity(bytes: &[u8], task: &hawdb_core::RuntimeTaskContext) -> Result<usize> {
        use crate::build_memory::{checked_add, SET_ENTRY_BYTES};
        let element = std::mem::size_of::<SearchOutOfCoreSegmentManifest>()
            .max(std::mem::size_of::<SearchOutOfCoreMutationRunManifest>());
        checked_add(
            crate::build_control::json::decode_capacity(
                bytes,
                checked_add(element, SET_ENTRY_BYTES)?,
                2,
                task,
            )?,
            3 * 128,
        )
    }

    fn encode(&self) -> Result<Vec<u8>> {
        self.encode_with_min_reader_version_floor(None)
    }

    fn encode_with_min_reader_version_floor(&self, floor: Option<u16>) -> Result<Vec<u8>> {
        let mut manifest = self.clone();
        manifest.stamp_reader_version_with_floor(floor);
        manifest.validate_names()?;
        let body = serde_json::to_vec(&manifest).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to encode search out-of-core manifest: {error}"
                ))
            })
        })?;
        serde_json::to_vec(&SearchOutOfCoreManifestEnvelope {
            body: manifest,
            checksum: checksum_bytes(&body),
        })
        .map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to encode search out-of-core manifest envelope: {error}"
                ))
            })
        })
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_with_context(bytes, None)
    }

    fn decode_with_context(
        bytes: &[u8],
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Self> {
        Self::decode_for_reader_version(bytes, task, manifest_version::READER_VERSION)
    }

    /// Decode as a reader of selector version `supported`. A selector that
    /// requires a newer reader is refused before its fields are decoded.
    fn decode_for_reader_version(
        bytes: &[u8],
        task: Option<&hawdb_core::RuntimeTaskContext>,
        supported: u16,
    ) -> Result<Self> {
        match task {
            Some(task) => {
                manifest_version::check_reader_version_with_context(bytes, supported, Some(task))?
            }
            None => manifest_version::check_reader_version(bytes, supported)?,
        }
        let envelope = match task {
            Some(task) => crate::build_control::json::decode_with_context::<
                SearchOutOfCoreManifestEnvelope,
            >(bytes, task),
            None => serde_json::from_slice::<SearchOutOfCoreManifestEnvelope>(bytes),
        };
        Self::finish_decode(envelope, task)
    }

    fn finish_decode(
        envelope: serde_json::Result<SearchOutOfCoreManifestEnvelope>,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Self> {
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        let envelope = envelope.map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("invalid search out-of-core manifest: {error}"))
            })
        })?;
        if crate::build_control::json::checksum_with_context(&envelope.body, task)?
            != envelope.checksum
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest checksum mismatch".to_string(),
            ));
        }
        envelope.body.validate_names_with_context(task)?;
        Ok(envelope.body)
    }

    /// The lowest selector version that understands every field present.
    /// Each optional field added after version 1 raises it only while the
    /// field is present, so a selector without one stays readable by the
    /// base reader.
    fn required_reader_version(&self) -> u16 {
        if self.analyzer_language == Some(crate::SearchLanguage::Hindi) {
            manifest_version::HINDI_LANGUAGE_ANALYZER_VERSION
        } else if self
            .analyzer_language
            .is_some_and(crate::SearchLanguage::is_indic)
        {
            manifest_version::INDIC_LANGUAGE_ANALYZER_VERSION
        } else if self
            .analyzer_language
            .is_some_and(crate::SearchLanguage::is_cjk)
        {
            manifest_version::CJK_LANGUAGE_ANALYZER_VERSION
        } else if self.compound_splitting {
            manifest_version::COMPOUND_SPLITTING_VERSION
        } else if self.analyzer_language.is_some() {
            manifest_version::LANGUAGE_ANALYZER_VERSION
        } else if self
            .segments
            .iter()
            .any(|segment| segment.descriptor_version == Some(TYPED_SYNOPSIS_DESCRIPTOR_VERSION))
        {
            manifest_version::TYPED_METADATA_SYNOPSIS_VERSION
        } else if self.lexical_analyzer_mode == crate::SearchLexicalAnalyzerMode::UnicodeFold {
            manifest_version::UNICODE_FOLD_ANALYZER_VERSION
        } else if self.vector_quantization == SearchVectorQuantizationMode::RaBitQ4BitOnly
            || self.segments.iter().any(|segment| {
                segment.vector_quantization == SearchVectorQuantizationMode::RaBitQ4BitOnly
            })
        {
            manifest_version::QUANTIZED_RABITQ_4BIT_ONLY_VERSION
        } else if self.vector_quantization == SearchVectorQuantizationMode::Float16DiskAnnRaBitQ
            || self.segments.iter().any(|segment| {
                segment.vector_quantization == SearchVectorQuantizationMode::Float16DiskAnnRaBitQ
            })
        {
            manifest_version::QUANTIZED_F16_DISKANN_RABITQ_VERSION
        } else if self
            .segments
            .iter()
            .any(|segment| segment.vector_storage.is_deduplicated())
        {
            manifest_version::COMPACT_VECTOR_STORAGE_VERSION
        } else if self
            .segments
            .iter()
            .any(|segment| !segment.metadata_encoding.is_stream1())
        {
            manifest_version::METADATA_BLOCKS_VERSION
        } else if self
            .segments
            .iter()
            .any(|segment| segment.descriptor_version.is_some())
        {
            manifest_version::VALUE_SUMMARY_VERSION
        } else if self
            .segments
            .iter()
            .any(|segment| !segment.content_encoding.is_stream1())
        {
            manifest_version::CONTENT_BLOCKS_VERSION
        } else if self.content_source_graph_commit_epoch.is_some() {
            manifest_version::CONTENT_EPOCH_VERSION
        } else {
            manifest_version::BASE_VERSION
        }
    }

    /// Set the version fields from the fields present, optionally preserving a
    /// caller-provided minimum reader version floor so format migrations and
    /// upgraded-profile maintenance never lower the published selector's
    /// required reader version.
    fn stamp_reader_version_with_floor(&mut self, floor: Option<u16>) {
        self.min_reader_version = self
            .required_reader_version()
            .max(floor.unwrap_or(manifest_version::BASE_VERSION));
        self.format_version = if self.min_reader_version == manifest_version::BASE_VERSION {
            manifest_version::BASE_VERSION
        } else {
            manifest_version::READER_VERSION
        };
    }
}

/// Check the producer's declared artifact closure against the Consumer's
/// immutable references. The caller owns admission for `decode_capacity`, the
/// manifest bytes and the artifact list before invoking this validator.
pub(crate) fn validate_consumer_manifest_artifacts(
    bytes: &[u8],
    source_epoch: u64,
    artifacts: &[crate::consumer::generation_metadata::ArtifactReference<'_>],
    task: &hawdb_core::RuntimeTaskContext,
) -> Result<bool> {
    let manifest = SearchOutOfCoreManifestBody::decode_with_context(bytes, Some(task))?;
    if manifest.source_graph_commit_epoch != Some(source_epoch)
        || (manifest.resident_snapshot.is_none() && !manifest.resident_snapshot_absent)
    {
        return Err(HawDBError::StorageIntegrity(
            "consumer candidate manifest lacks the requested source epoch or resident absence proof"
                .into(),
        ));
    }
    let require = |name: &str, object: ArtifactObject| -> Result<()> {
        let index = artifacts
            .binary_search_by(|artifact| artifact.name.cmp(name))
            .map_err(|_| {
                HawDBError::StorageIntegrity(
                    "consumer candidate omits an artifact declared by its Search manifest".into(),
                )
            })?;
        if artifacts[index].reference != object.reference() {
            return Err(HawDBError::StorageIntegrity(
                "consumer candidate artifact reference differs from its Search manifest".into(),
            ));
        }
        Ok(())
    };
    if let Some(snapshot) = manifest.resident_snapshot {
        require(crate::SEARCH_SNAPSHOT_FILE, snapshot.object)?;
    }
    for segment in &manifest.segments {
        crate::build_control::checkpoint(task)?;
        for (name, object) in [
            (segment.descriptor_file.as_str(), segment.objects.descriptor),
            (segment.payload_file.as_str(), segment.objects.payload),
            (
                segment.metadata_payload_file.as_str(),
                segment.objects.metadata,
            ),
            (segment.vector_payload_file.as_str(), segment.objects.vector),
            (segment.layout_file.as_str(), segment.objects.layout),
            (
                segment.lexical_manifest_file.as_str(),
                segment.objects.lexical_manifest,
            ),
        ] {
            require(name, object)?;
        }
        require(
            &crate::lexical_projection::artifact_file(segment.objects.lexical_generation),
            segment.objects.lexical_payload,
        )?;
        if let Some(name) = &segment.rabitq_artifact_file {
            require(
                name,
                segment.objects.rabitq.ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "consumer candidate manifest has an unbound RaBitQ artifact".into(),
                    )
                })?,
            )?;
        }
    }
    for run in &manifest.mutation_runs {
        crate::build_control::checkpoint(task)?;
        require(&run.file, run.object)?;
    }
    for artifact in artifacts {
        crate::build_control::checkpoint(task)?;
        let declared = (artifact.name == crate::SEARCH_SNAPSHOT_FILE
            && manifest.resident_snapshot.is_some())
            || manifest
                .segments
                .iter()
                .any(|segment| segment.object_for(artifact.name).is_some())
            || manifest
                .mutation_runs
                .iter()
                .any(|run| run.file == artifact.name);
        if !declared {
            return Err(HawDBError::StorageIntegrity(
                "consumer candidate contains an artifact absent from its Search manifest".into(),
            ));
        }
    }
    Ok(manifest.resident_snapshot_absent)
}

/// Recover the producer's complete declared closure through its retained root.
pub(crate) struct ConsumerProducerReferences {
    pub manifest: hawdb_storage::immutable_object::ObjectReference,
    pub artifacts: Vec<(String, hawdb_storage::immutable_object::ObjectReference)>,
}

pub(crate) fn consumer_producer_references(
    publication: &SearchProjectionPublishLease,
) -> Result<ConsumerProducerReferences> {
    use hawdb_storage::immutable_object::{ObjectKind, ObjectReference};
    let bytes = crate::bounded_file::read_bounded_open_file(
        publication.open_captured_child(OUT_OF_CORE_MANIFEST_FILE)?,
        OUT_OF_CORE_MANIFEST_FILE,
        MAX_OUT_OF_CORE_MANIFEST_BYTES,
    )?;
    let manifest = SearchOutOfCoreManifestBody::decode(&bytes)?;
    let mut artifacts = BTreeMap::new();
    if let Some(snapshot) = manifest.resident_snapshot {
        artifacts.insert(
            crate::SEARCH_SNAPSHOT_FILE.to_owned(),
            snapshot.object.reference(),
        );
    }
    for segment in &manifest.segments {
        for (name, object) in [
            (&segment.descriptor_file, segment.objects.descriptor),
            (&segment.payload_file, segment.objects.payload),
            (&segment.metadata_payload_file, segment.objects.metadata),
            (&segment.vector_payload_file, segment.objects.vector),
            (&segment.layout_file, segment.objects.layout),
            (
                &segment.lexical_manifest_file,
                segment.objects.lexical_manifest,
            ),
        ] {
            artifacts.insert(name.clone(), object.reference());
        }
        artifacts.insert(
            crate::lexical_projection::artifact_file(segment.objects.lexical_generation),
            segment.objects.lexical_payload.reference(),
        );
        if let Some(name) = &segment.rabitq_artifact_file {
            artifacts.insert(
                name.clone(),
                segment
                    .objects
                    .rabitq
                    .ok_or_else(|| {
                        HawDBError::StorageIntegrity("missing producer vector reference".into())
                    })?
                    .reference(),
            );
        }
    }
    for run in &manifest.mutation_runs {
        artifacts.insert(run.file.clone(), run.object.reference());
    }
    Ok(ConsumerProducerReferences {
        manifest: ObjectReference::for_bytes(ObjectKind::CheckpointArtifact, 1, &bytes),
        artifacts: artifacts.into_iter().collect(),
    })
}

pub(crate) fn consumer_manifest_decode_capacity(
    bytes: &[u8],
    task: &hawdb_core::RuntimeTaskContext,
) -> Result<usize> {
    SearchOutOfCoreManifestBody::decode_capacity(bytes, task)
}

impl<S: AsRef<str>> SearchOutOfCoreManifestBody<S> {
    fn validate_names(&self) -> Result<()> {
        self.validate_names_with_context(None)
    }
    fn validate_names_with_context(
        &self,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<()> {
        task.map_or(Ok(()), crate::build_control::checkpoint)?;

        if self.format.as_ref() != OUT_OF_CORE_FORMAT
            || self.min_reader_version < manifest_version::BASE_VERSION
            || self.min_reader_version > manifest_version::READER_VERSION
            || self.format_version < self.min_reader_version
            || self.generation == 0
            || self.segments.is_empty()
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest header or segment set is invalid".to_string(),
            ));
        }
        if self.resident_snapshot_absent && self.resident_snapshot.is_some() {
            return Err(HawDBError::StorageIntegrity(
                "conflicting resident snapshot ownership states".into(),
            ));
        }
        if self.analyzer_language.is_some()
            && self.lexical_analyzer_mode != crate::SearchLexicalAnalyzerMode::UnicodeFold
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest sets analyzer_language without unicode_fold lexical_analyzer_mode"
                    .to_string(),
            ));
        }
        if self.analyzer_language.is_some()
            && self.min_reader_version < manifest_version::LEGACY_LANGUAGE_ANALYZER_VERSION
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest sets analyzer_language below minimum reader version"
                    .to_string(),
            ));
        }
        if self
            .analyzer_language
            .is_some_and(crate::SearchLanguage::is_cjk)
            && self.min_reader_version < manifest_version::CJK_LANGUAGE_ANALYZER_VERSION
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest sets CJK analyzer_language below minimum reader version"
                    .to_string(),
            ));
        }
        if self
            .analyzer_language
            .is_some_and(crate::SearchLanguage::is_indic)
            && self.min_reader_version < manifest_version::INDIC_LANGUAGE_ANALYZER_VERSION
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest sets Indic analyzer_language below minimum reader version"
                    .to_string(),
            ));
        }
        if self.analyzer_language == Some(crate::SearchLanguage::Hindi)
            && self.min_reader_version < manifest_version::HINDI_LANGUAGE_ANALYZER_VERSION
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest sets Hindi analyzer_language below minimum reader version"
                    .to_string(),
            ));
        }
        if self.compound_splitting && self.analyzer_language.is_none() {
            return Err(HawDBError::Storage(
                "search out-of-core manifest sets compound_splitting without analyzer_language"
                    .to_string(),
            ));
        }
        if self.compound_splitting
            && !self
                .analyzer_language
                .is_some_and(hawdb_core::text_analysis::supports_compound_splitting)
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest sets compound_splitting for a language that does not support compound splitting"
                    .to_string(),
            ));
        }
        if self.compound_splitting
            && self.min_reader_version < manifest_version::COMPOUND_SPLITTING_VERSION
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest sets compound_splitting below minimum reader version"
                    .to_string(),
            ));
        }
        if let Some(content) = self.content_source_graph_commit_epoch
            && !self
                .source_graph_commit_epoch
                .is_some_and(|source| content < source)
        {
            return Err(HawDBError::StorageIntegrity(
                "search out-of-core manifest advances its source epoch backwards".into(),
            ));
        }
        if self
            .resident_snapshot
            .is_some_and(|snapshot| snapshot.metadata_only)
            && self.vector_index_binding.is_none()
        {
            return Err(HawDBError::StorageIntegrity(
                "metadata-only snapshot requires a vector index binding".into(),
            ));
        }
        self.vector_scoring
            .validate(self.vector_index_binding.is_some())?;
        if let Some(encoded) = &self.vector_index_binding {
            let descriptor = crate::vector_index::decode(encoded.as_ref())?;
            if self.embedding_dimension != Some(descriptor.dimension().get() as usize) {
                return Err(HawDBError::StorageIntegrity(
                    "vector index manifest dimension mismatch".into(),
                ));
            }
        }
        let mut ids = BTreeSet::new();
        let mut content_document_count = 0usize;
        for segment in &self.segments {
            task.map_or(Ok(()), crate::build_control::checkpoint)?;
            if !ids.insert(segment.segment_id) {
                return Err(HawDBError::Storage(
                    "search out-of-core manifest has duplicate segment ids".to_string(),
                ));
            }
            content_document_count = content_document_count
                .checked_add(segment.document_count)
                .ok_or_else(|| {
                    HawDBError::Storage(
                        "search out-of-core manifest document count overflows".to_string(),
                    )
                })?;
            segment.validate_names()?;
            if segment.vector_quantization != self.vector_quantization {
                return Err(HawDBError::StorageIntegrity(
                    "search out-of-core segment vector_quantization disagrees with manifest".into(),
                ));
            }
            if segment.vector_quantization.requires_compact_deduplicated()
                && !segment.vector_storage.is_deduplicated()
            {
                return Err(HawDBError::StorageIntegrity(
                    "quantized search vector modes require deduplicated vector storage".into(),
                ));
            }
        }
        let mut mutation_generations = BTreeSet::new();
        for run in &self.mutation_runs {
            task.map_or(Ok(()), crate::build_control::checkpoint)?;
            if run.generation > self.generation || !mutation_generations.insert(run.generation) {
                return Err(HawDBError::Storage(
                    "search out-of-core manifest has an invalid mutation-run generation"
                        .to_string(),
                ));
            }
            run.validate_names()?;
        }
        if self.document_count > content_document_count
            || (self.mutation_runs.is_empty() && content_document_count != self.document_count)
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest document count does not match its artifact closure"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

impl<S: AsRef<str>> SearchOutOfCoreMutationRunManifest<S> {
    fn validate_names(&self) -> Result<()> {
        if self.generation == 0
            || self.len == 0
            || self.entry_count == 0
            || self.object.byte_length != self.len
        {
            return Err(HawDBError::Storage(
                "search out-of-core mutation-run manifest metadata is invalid".to_string(),
            ));
        }
        let name = self.file.as_ref();
        if Path::new(name).file_name().and_then(|value| value.to_str()) != Some(name)
            || name != mutation_run::artifact_file(self.generation)
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest contains an invalid mutation-run artifact name"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

impl<S: AsRef<str>> SearchOutOfCoreSegmentManifest<S> {
    fn validate_names(&self) -> Result<()> {
        self.objects.validate(self)?;
        if self.generation == 0 {
            return Err(HawDBError::Storage(
                "search out-of-core segment generation is invalid".to_string(),
            ));
        }
        for name in [
            self.descriptor_file.as_ref(),
            self.payload_file.as_ref(),
            self.metadata_payload_file.as_ref(),
            self.vector_payload_file.as_ref(),
            self.layout_file.as_ref(),
            self.lexical_manifest_file.as_ref(),
        ] {
            if Path::new(name).file_name().and_then(|value| value.to_str()) != Some(name) {
                return Err(HawDBError::Storage(
                    "search out-of-core manifest contains an invalid artifact name".to_string(),
                ));
            }
        }
        if let Some(name) = self.rabitq_artifact_file.as_ref().map(AsRef::as_ref)
            && Path::new(name).file_name().and_then(|value| value.to_str()) != Some(name)
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest contains an invalid RaBitQ artifact name".to_string(),
            ));
        }
        if self.descriptor_file.as_ref()
            != format!("search_projection_segments.{}.hawdb", self.generation)
            || self.payload_file.as_ref()
                != format!(
                    "search_projection_segment_payloads.{}.hawdb",
                    self.generation
                )
            || self.metadata_payload_file.as_ref()
                != format!(
                    "search_projection_metadata_payloads.{}.hawdb",
                    self.generation
                )
            || self.vector_payload_file.as_ref()
                != format!(
                    "search_projection_vector_payloads.{}.hawdb",
                    self.generation
                )
            || self.layout_file.as_ref()
                != format!(
                    "search_projection_out_of_core_layout.{}.hawdb",
                    self.generation
                )
            || self.lexical_manifest_file.as_ref()
                != format!("search_lexical.manifest.{}.hawdb", self.generation)
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest artifact names do not match its generation"
                    .to_string(),
            ));
        }
        let rabitq_fields = [
            self.rabitq_artifact_file.is_some(),
            self.rabitq_artifact_len.is_some(),
            self.rabitq_artifact_checksum.is_some(),
            self.rabitq_source_digest.is_some(),
            self.rabitq_vector_document_count.is_some(),
            self.rabitq_payload_checksum.is_some(),
            self.rabitq_peak_build_working_bytes.is_some(),
        ];
        if rabitq_fields.iter().any(|present| *present)
            && rabitq_fields.iter().any(|present| !*present)
        {
            return Err(HawDBError::Storage(
                "search out-of-core manifest has an incomplete RaBitQ identity".to_string(),
            ));
        }
        if self.diskann_source_digest.is_some() && self.rabitq_artifact_file.is_none() {
            return Err(HawDBError::StorageIntegrity(
                "DiskANN identity has no candidate artifact".into(),
            ));
        }
        if self.vector_quantization == SearchVectorQuantizationMode::RaBitQ4BitOnly
            && self.diskann_source_digest.is_some()
        {
            return Err(HawDBError::StorageIntegrity(
                "rabitq_4bit_only segment must not retain a DiskANN artifact".into(),
            ));
        }
        if self.vector_quantization == SearchVectorQuantizationMode::Float16DiskAnnRaBitQ
            && self.rabitq_artifact_file.is_some()
            && self.diskann_source_digest.is_none()
        {
            return Err(HawDBError::StorageIntegrity(
                "float16_diskann_rabitq segment with vectors requires a DiskANN artifact".into(),
            ));
        }
        if let Some(name) = self.rabitq_artifact_file.as_ref().map(AsRef::as_ref)
            && name != format!("search_rabitq.{}.hawdb", self.generation)
        {
            return Err(HawDBError::Storage(
                "search out-of-core RaBitQ artifact does not match its generation".to_string(),
            ));
        }
        Ok(())
    }
}

impl SearchOutOfCoreLayoutBody {
    fn encode(&self) -> Result<Vec<u8>> {
        let body = serde_json::to_vec(self).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to encode search out-of-core layout: {error}"
                ))
            })
        })?;
        serde_json::to_vec(&SearchOutOfCoreLayoutEnvelope {
            body: self.clone(),
            checksum: checksum_bytes(&body),
        })
        .map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to encode search out-of-core layout envelope: {error}"
                ))
            })
        })
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_with_context(bytes, None)
    }

    fn decode_with_context(
        bytes: &[u8],
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Self> {
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        let envelope = serde_json::from_slice::<SearchOutOfCoreLayoutEnvelope>(bytes);
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        let envelope = envelope.map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("invalid search out-of-core layout: {error}"))
            })
        })?;
        let checksum = crate::build_control::json::checksum_with_context(&envelope.body, task);
        // CheckedWriter reports cancellation through serde's I/O error. Keep
        // that execution outcome from being classified as corrupt storage.
        task.map_or(Ok(()), crate::build_control::checkpoint)?;
        if checksum? != envelope.checksum {
            return Err(HawDBError::Storage(
                "search out-of-core layout checksum mismatch".into(),
            ));
        }
        Ok(envelope.body)
    }

    fn validate(
        &self,
        manifest: &SearchOutOfCoreSegmentManifest,
        descriptor: &SearchSegmentDescriptor,
        max_compressed_segment_bytes: u64,
    ) -> Result<()> {
        if SUPERSEDED_OUT_OF_CORE_LAYOUT_FORMATS.contains(&self.format.as_str()) {
            return Err(HawDBError::Storage(format!(
                "search out-of-core layout {} uses a superseded vector sidecar format; \
                 rebuild the search projection to publish {OUT_OF_CORE_LAYOUT_FORMAT}",
                self.format
            )));
        }
        let postingless = self.format == POSTINGLESS_OUT_OF_CORE_LAYOUT_FORMAT;
        let legacy_postings = self.format == LEGACY_POSTINGS_OUT_OF_CORE_LAYOUT_FORMAT;
        if (self.format != OUT_OF_CORE_LAYOUT_FORMAT && !legacy_postings && !postingless)
            || (postingless && self.segments.iter().any(|layout| layout.postings.is_some()))
            || self.generation != manifest.generation
            || self.document_count != manifest.document_count
            || self.segments.len() != descriptor.segments.len()
        {
            return Err(HawDBError::Storage(
                "search out-of-core layout header does not match its manifest or descriptor"
                    .to_string(),
            ));
        }
        let mut metadata_end = 0u64;
        let mut vector_end = 0u64;
        let mut vector_ordinal_base = 0u64;
        for (layout, segment) in self.segments.iter().zip(&descriptor.segments) {
            if layout.segment_id != segment.segment_id
                || layout.vector_ordinal_base != vector_ordinal_base
                || layout.metadata.entry_count != segment.document_count
                || layout.vectors.entry_count > segment.document_count
            {
                return Err(HawDBError::Storage(format!(
                    "search out-of-core layout does not match segment {}",
                    segment.segment_id
                )));
            }
            validate_out_of_core_range(
                layout.metadata,
                metadata_end,
                manifest.metadata_payload_len,
                max_compressed_segment_bytes,
                segment.segment_id,
                "metadata",
            )?;
            validate_out_of_core_range(
                layout.vectors,
                vector_end,
                manifest.vector_payload_len,
                max_compressed_segment_bytes,
                segment.segment_id,
                "vector",
            )?;
            metadata_end = layout.metadata.offset + layout.metadata.length;
            if let Some(postings) = layout.postings {
                if postings.entry_count != segment.document_count {
                    return Err(HawDBError::Storage(format!(
                        "search out-of-core layout postings do not match segment {}",
                        segment.segment_id
                    )));
                }
                // Postings are optional: a range over this reader's segment
                // budget is not an error; the reader scans that segment's
                // metadata instead (`visit_postings_segment`).
                validate_out_of_core_range(
                    postings,
                    metadata_end,
                    manifest.metadata_payload_len,
                    u64::MAX,
                    segment.segment_id,
                    "postings",
                )?;
                metadata_end = postings.offset + postings.length;
            }
            vector_end = layout.vectors.offset + layout.vectors.length;
            vector_ordinal_base = vector_ordinal_base
                .checked_add(layout.vectors.entry_count as u64)
                .ok_or_else(|| {
                    HawDBError::Storage("search vector ordinal range overflow".to_string())
                })?;
        }
        if metadata_end != manifest.metadata_payload_len
            || vector_end != manifest.vector_payload_len
        {
            return Err(HawDBError::Storage(
                "search out-of-core sidecar layout does not cover its payload files".to_string(),
            ));
        }
        Ok(())
    }
}

impl SearchOutOfCoreSegmentReader {
    fn validate_pinned_paths(
        &self,
        root: &Path,
        manifest: &SearchOutOfCoreSegmentManifest,
    ) -> Result<()> {
        let lexical_file =
            crate::lexical_projection::artifact_file(self.lexical_projection.generation());
        for (file, expected_len) in [
            (manifest.descriptor_file.as_str(), manifest.descriptor_len),
            (manifest.payload_file.as_str(), manifest.payload_len),
            (
                manifest.metadata_payload_file.as_str(),
                manifest.metadata_payload_len,
            ),
            (
                manifest.vector_payload_file.as_str(),
                manifest.vector_payload_len,
            ),
            (manifest.layout_file.as_str(), manifest.layout_len),
            (
                manifest.lexical_manifest_file.as_str(),
                manifest.lexical_manifest_len,
            ),
            (
                lexical_file.as_str(),
                self.lexical_projection.artifact_len(),
            ),
        ] {
            if fs::metadata(root.join(file))?.len() != expected_len {
                return Err(HawDBError::Storage(
                    "pinned search artifact length changed".into(),
                ));
            }
        }
        if let Some((file, expected_len)) = manifest
            .rabitq_artifact_file
            .as_deref()
            .zip(manifest.rabitq_artifact_len)
            && fs::metadata(root.join(file))?.len() != expected_len
        {
            return Err(HawDBError::Storage(
                "pinned RaBitQ artifact length changed".into(),
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    fn open(
        root: &Path,
        config: &SearchOutOfCoreConfig,
        analyzer_lexicon: &SearchAnalyzerLexicon,
        lexical_source_policy: SearchLexicalSourcePolicy,
        lexical_term_policy: SearchLexicalTermPolicy,
        active_manifest: &SearchOutOfCoreManifestBody,
        manifest: &SearchOutOfCoreSegmentManifest,
    ) -> Result<Self> {
        Self::open_with_read_admission(
            SegmentOpenContext {
                cleanup_source: None,
                capture: None,
                root,
                config,
                analyzer_lexicon,
                lexical_source_policy,
                lexical_term_policy,
                active_manifest,
                admission: None,
                fd_pool: None,
                verify_vector_only: false,
                max_artifact_read_bytes: u64::MAX,
            },
            manifest,
        )
    }

    fn open_with_read_admission(
        context: SegmentOpenContext<'_>,
        manifest: &SearchOutOfCoreSegmentManifest,
    ) -> Result<Self> {
        let SegmentOpenContext {
            cleanup_source,
            capture,
            root,
            config,
            analyzer_lexicon,
            lexical_source_policy,
            lexical_term_policy,
            active_manifest,
            admission,
            fd_pool,
            verify_vector_only,
            max_artifact_read_bytes,
        } = context;
        #[cfg(not(feature = "vector-search"))]
        let _ = verify_vector_only;
        if cleanup_source.is_some()
            && (capture.is_some() || admission.is_some_and(|admission| !admission.is_synchronous()))
        {
            return Err(HawDBError::Execution(
                "incompatible captured cleanup/read admission modes".into(),
            ));
        }
        if admission.is_some_and(|admission| admission.is_synchronous()) && cleanup_source.is_none()
        {
            return Err(HawDBError::Execution(
                "synchronous metadata requires captured publication custody".into(),
            ));
        }
        let reader_memory = admission
            .map(|context| {
                use crate::build_memory::{
                    checked_add as add, checked_mul as mul, reserved::native_path,
                };
                let native = mul(add(native_path::bytes(root)?, 4096)?, 4)?;
                context.retained(add(
                    add(
                        std::mem::size_of::<SegmentReaderContents>(),
                        2 * std::mem::size_of::<usize>(),
                    )?,
                    native,
                )?)
            })
            .transpose()?;
        let source_pins = match capture {
            Some(capture) => capture.pin_segment(manifest)?,
            None => [None, None, None],
        };
        #[cfg(not(feature = "vector-search"))]
        let _ = active_manifest;
        let read_captured = |name: &str, object: ArtifactObject, checksum: u64, maximum: u64| {
            let capture = capture.expect("captured branch owns source custody");
            let admission = admission.expect("captured branch owns read admission");
            admission.require_read_limit(object.byte_length, max_artifact_read_bytes)?;
            let file = capture.open_artifact(name, object.reference())?;
            admission.read_file_range(
                &file,
                object.byte_length,
                maximum,
                crate::build_memory::read::FileRange {
                    offset: 0,
                    length: object.byte_length,
                    checksum,
                },
            )
        };
        let (descriptor, header_version) = if verify_vector_only && let Some(context) = admission {
            let file = if let Some(capture) = capture {
                context.require_read_limit(manifest.descriptor_len, max_artifact_read_bytes)?;
                capture.open_artifact(
                    &manifest.descriptor_file,
                    manifest.objects.descriptor.reference(),
                )?
            } else if let Some(source) = cleanup_source {
                source.open_admitted(
                    &manifest.descriptor_file,
                    manifest.objects.descriptor,
                    context,
                )?
            } else {
                let path = crate::build_memory::path::OwnedPath::join(
                    root,
                    Path::new(&manifest.descriptor_file),
                    context.memory,
                    context.task,
                )?;
                context.open_bound_length(
                    &path,
                    manifest.descriptor_len,
                    max_artifact_read_bytes,
                )?
            };
            let decoded =
                crate::document_encoding::DecodedDescriptor::decode_admitted_file_without_metadata(
                    &file,
                    manifest.descriptor_len,
                    manifest.descriptor_checksum,
                    config.max_descriptor_bytes.get(),
                    context,
                )?;
            drop(file);
            decoded
        } else {
            let descriptor_path = match admission {
                Some(context) => Some(crate::build_memory::path::OwnedPath::join(
                    root,
                    Path::new(&manifest.descriptor_file),
                    context.memory,
                    context.task,
                )?),
                None => None,
            };
            let descriptor_bytes = match admission {
                Some(_) if capture.is_some() => read_captured(
                    &manifest.descriptor_file,
                    manifest.objects.descriptor,
                    manifest.descriptor_checksum,
                    config.max_descriptor_bytes.get(),
                )?,
                Some(context) if cleanup_source.is_some() => {
                    cleanup_source.unwrap().read_admitted(
                        &manifest.descriptor_file,
                        manifest.objects.descriptor,
                        manifest.descriptor_checksum,
                        config.max_descriptor_bytes.get(),
                        context,
                    )?
                }
                Some(context) => {
                    context.require_read_limit(manifest.descriptor_len, max_artifact_read_bytes)?;
                    context.read_bound(
                        descriptor_path.as_ref().expect("admitted path"),
                        manifest.descriptor_len,
                        manifest.descriptor_checksum,
                        config.max_descriptor_bytes.get(),
                    )?
                }

                None if cleanup_source.is_some() => {
                    crate::build_memory::read::ReadBytes::unaccounted(
                        cleanup_source.unwrap().read(
                            &manifest.descriptor_file,
                            manifest.objects.descriptor,
                            manifest.descriptor_checksum,
                            config.max_descriptor_bytes.get(),
                        )?,
                    )
                }
                None => crate::build_memory::read::ReadBytes::unaccounted(read_bound_artifact(
                    &root.join(&manifest.descriptor_file),
                    manifest.descriptor_len,
                    manifest.descriptor_checksum,
                    config.max_descriptor_bytes.get(),
                    "search segment descriptor",
                )?),
            };
            let descriptor_text = std::str::from_utf8(&descriptor_bytes).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!("search segment descriptor is not UTF-8: {error}"))
                })
            })?;
            let header_version = if descriptor_text
                .starts_with(crate::SEARCH_SEGMENT_DESCRIPTOR_V5_HEADER)
                && descriptor_text[crate::SEARCH_SEGMENT_DESCRIPTOR_V5_HEADER.len()..]
                    .starts_with('\n')
            {
                crate::DescriptorHeaderVersion::V5
            } else if descriptor_text.starts_with(crate::SEARCH_SEGMENT_DESCRIPTOR_V4_HEADER)
                && descriptor_text[crate::SEARCH_SEGMENT_DESCRIPTOR_V4_HEADER.len()..]
                    .starts_with('\n')
            {
                crate::DescriptorHeaderVersion::V4
            } else {
                crate::DescriptorHeaderVersion::Legacy
            };
            let descriptor =
                crate::document_encoding::DecodedDescriptor::decode(descriptor_text, admission)?;
            drop(descriptor_bytes);
            drop(descriptor_path);
            (descriptor, header_version)
        };
        match manifest.descriptor_version {
            None if header_version == crate::DescriptorHeaderVersion::Legacy => {}
            Some(VALUE_SUMMARY_DESCRIPTOR_VERSION)
                if header_version == crate::DescriptorHeaderVersion::V4 => {}
            Some(TYPED_SYNOPSIS_DESCRIPTOR_VERSION)
                if header_version == crate::DescriptorHeaderVersion::V5 => {}
            version => {
                return Err(HawDBError::Storage(format!(
                    "search segment descriptor grammar does not match manifest descriptor version {version:?}"
                )))
            }
        }
        if descriptor.document_count != manifest.document_count {
            return Err(HawDBError::Storage(format!(
                "search out-of-core manifest expects {} documents, descriptor has {}",
                manifest.document_count, descriptor.document_count
            )));
        }
        for segment in &descriptor.segments {
            let range = segment.payload_range.ok_or_else(|| {
                HawDBError::Storage(format!(
                    "search segment {} has no physical payload range",
                    segment.segment_id
                ))
            })?;
            if range.length > config.max_compressed_segment_bytes.get() {
                return Err(HawDBError::Storage(format!(
                    "search segment {} requires {} compressed bytes, exceeding {}",
                    segment.segment_id, range.length, config.max_compressed_segment_bytes
                )));
            }
            if range.offset.saturating_add(range.length) > manifest.payload_len {
                return Err(HawDBError::Storage(format!(
                    "search segment {} exceeds the published payload length",
                    segment.segment_id
                )));
            }
        }

        let payload = match admission {
            Some(context) if capture.is_some() => {
                context.require_read_limit(manifest.payload_len, max_artifact_read_bytes)?;
                capture
                    .unwrap()
                    .open_artifact(&manifest.payload_file, manifest.objects.payload.reference())?
            }
            Some(context) if cleanup_source.is_some() => cleanup_source.unwrap().open_admitted(
                &manifest.payload_file,
                manifest.objects.payload,
                context,
            )?,
            Some(context) => {
                let path = crate::build_memory::path::OwnedPath::join(
                    root,
                    Path::new(&manifest.payload_file),
                    context.memory,
                    context.task,
                )?;
                context.open_bound_length(&path, manifest.payload_len, max_artifact_read_bytes)?
            }
            None if cleanup_source.is_some() => cleanup_source
                .unwrap()
                .open(&manifest.payload_file, manifest.objects.payload)?,
            None => open_exact_length_artifact_with_pool(
                &root.join(&manifest.payload_file),
                manifest.payload_len,
                "search out-of-core payload",
                fd_pool,
                artifact_key::ArtifactKey::Content(manifest.generation),
            )?,
        };

        let layout_path = match admission {
            Some(context) => Some(crate::build_memory::path::OwnedPath::join(
                root,
                Path::new(&manifest.layout_file),
                context.memory,
                context.task,
            )?),
            None => None,
        };
        let layout_bytes = match admission {
            Some(_) if capture.is_some() => read_captured(
                &manifest.layout_file,
                manifest.objects.layout,
                manifest.layout_checksum,
                config.max_descriptor_bytes.get(),
            )?,
            Some(context) if cleanup_source.is_some() => cleanup_source.unwrap().read_admitted(
                &manifest.layout_file,
                manifest.objects.layout,
                manifest.layout_checksum,
                config.max_descriptor_bytes.get(),
                context,
            )?,
            Some(context) => {
                context.require_read_limit(manifest.layout_len, max_artifact_read_bytes)?;
                context.read_bound(
                    layout_path.as_ref().expect("admitted layout path"),
                    manifest.layout_len,
                    manifest.layout_checksum,
                    config.max_descriptor_bytes.get(),
                )?
            }

            None if cleanup_source.is_some() => {
                crate::build_memory::read::ReadBytes::unaccounted(cleanup_source.unwrap().read(
                    &manifest.layout_file,
                    manifest.objects.layout,
                    manifest.layout_checksum,
                    config.max_descriptor_bytes.get(),
                )?)
            }
            None => crate::build_memory::read::ReadBytes::unaccounted(read_bound_artifact(
                &root.join(&manifest.layout_file),
                manifest.layout_len,
                manifest.layout_checksum,
                config.max_descriptor_bytes.get(),
                "search out-of-core layout",
            )?),
        };
        let layout_memory = admission
            .map(|context| {
                let bytes = crate::build_control::json::decode_capacity(
                    &layout_bytes,
                    std::mem::size_of::<SearchOutOfCoreSegmentLayout>(),
                    1,
                    context.task,
                )?;
                context.retained(bytes)
            })
            .transpose()?;
        let layout = match admission {
            Some(context) => {
                SearchOutOfCoreLayoutBody::decode_with_context(&layout_bytes, Some(context.task))?
            }
            None => SearchOutOfCoreLayoutBody::decode(&layout_bytes)?,
        };
        drop(layout_bytes);
        drop(layout_path);
        layout.validate(
            manifest,
            &descriptor,
            config.max_compressed_segment_bytes.get(),
        )?;
        let vector_count = manifest
            .rabitq_artifact_file
            .as_ref()
            .map(|_| {
                layout.segments.iter().try_fold(0usize, |count, segment| {
                    if let Some(context) = admission {
                        crate::build_control::checkpoint(context.task)?;
                    }
                    count
                        .checked_add(segment.vectors.entry_count)
                        .ok_or_else(|| {
                            HawDBError::Storage("search vector count exceeds address space".into())
                        })
                })
            })
            .transpose()?;
        if manifest.rabitq_vector_document_count != vector_count {
            return Err(HawDBError::Storage(
                "search out-of-core RaBitQ vector count does not match the sidecar layout"
                    .to_string(),
            ));
        }

        let open_payload = |name: &str, object: ArtifactObject, label: &str| -> Result<File> {
            let len = object.byte_length;
            match admission {
                Some(context) if capture.is_some() => {
                    context.require_read_limit(len, max_artifact_read_bytes)?;
                    capture.unwrap().open_artifact(name, object.reference())
                }
                Some(context) if cleanup_source.is_some() => {
                    cleanup_source.unwrap().open_admitted(name, object, context)
                }
                Some(context) => {
                    let path = crate::build_memory::path::OwnedPath::join(
                        root,
                        Path::new(name),
                        context.memory,
                        context.task,
                    )?;
                    context.open_bound_length(&path, len, max_artifact_read_bytes)
                }
                None if cleanup_source.is_some() => cleanup_source.unwrap().open(name, object),
                None => open_exact_length_artifact_with_pool(
                    &root.join(name),
                    len,
                    label,
                    fd_pool,
                    artifact_key::ArtifactKey::Content(manifest.generation),
                ),
            }
        };
        let metadata_payload = open_payload(
            &manifest.metadata_payload_file,
            manifest.objects.metadata,
            "search out-of-core metadata payload",
        )?;
        let vector_payload = open_payload(
            &manifest.vector_payload_file,
            manifest.objects.vector,
            "search out-of-core vector payload",
        )?;
        let lexical_path = admission
            .map(|context| {
                crate::build_memory::path::OwnedPath::join(
                    root,
                    Path::new(&manifest.lexical_manifest_file),
                    context.memory,
                    context.task,
                )
            })
            .transpose()?;
        let lexical_manifest_bytes = match admission {
            Some(_) if capture.is_some() => read_captured(
                &manifest.lexical_manifest_file,
                manifest.objects.lexical_manifest,
                manifest.lexical_manifest_checksum,
                config.max_lexical_manifest_bytes.get(),
            )?,
            Some(context) if cleanup_source.is_some() => cleanup_source.unwrap().read_admitted(
                &manifest.lexical_manifest_file,
                manifest.objects.lexical_manifest,
                manifest.lexical_manifest_checksum,
                config.max_lexical_manifest_bytes.get(),
                context,
            )?,
            Some(context) => {
                context
                    .require_read_limit(manifest.lexical_manifest_len, max_artifact_read_bytes)?;
                context.read_bound(
                    lexical_path.as_ref().expect("admitted lexical path"),
                    manifest.lexical_manifest_len,
                    manifest.lexical_manifest_checksum,
                    config.max_lexical_manifest_bytes.get(),
                )?
            }

            None if cleanup_source.is_some() => {
                crate::build_memory::read::ReadBytes::unaccounted(cleanup_source.unwrap().read(
                    &manifest.lexical_manifest_file,
                    manifest.objects.lexical_manifest,
                    manifest.lexical_manifest_checksum,
                    config.max_lexical_manifest_bytes.get(),
                )?)
            }
            None => crate::build_memory::read::ReadBytes::unaccounted(read_bound_artifact(
                &root.join(&manifest.lexical_manifest_file),
                manifest.lexical_manifest_len,
                manifest.lexical_manifest_checksum,
                config.max_lexical_manifest_bytes.get(),
                "search lexical manifest",
            )?),
        };
        let lexical_config = LexicalProjectionConfig {
            max_manifest_bytes: config.max_lexical_manifest_bytes,
            max_term_bytes: lexical_term_policy.max_term_bytes(),
            oversized_term_policy: lexical_term_policy.oversized_term_policy(),
            max_document_source_bytes: lexical_source_policy.max_document_source_bytes(),
            max_document_tokens: lexical_source_policy.max_document_tokens(),
            max_spill_bytes: config.max_reanalysis_spill_bytes,
            max_query_score_entries: config.max_score_entries,
            max_query_terms: config.max_lexical_query_terms,
            query_term_policy: config.lexical_query_term_policy,
            max_query_analyzed_terms: config.max_lexical_query_analyzed_terms,
            ..LexicalProjectionConfig::default()
        };
        let lazy_open_verify = !verify_vector_only && capture.is_none() && cleanup_source.is_none();
        let unadmitted_manifest_path = (lazy_open_verify && admission.is_none())
            .then(|| root.join(&manifest.lexical_manifest_file));
        let make_manifest_source = || {
            if !lazy_open_verify {
                return None;
            }
            let manifest_path = match lexical_path.as_ref() {
                Some(path) => path.as_ref(),
                None => unadmitted_manifest_path
                    .as_deref()
                    .expect("unadmitted lexical manifest path"),
            };
            Some(match fd_pool {
                Some((pool, identity)) => {
                    crate::lexical_projection::ManifestDirectorySource::Pooled {
                        path: manifest_path,
                        len: manifest.lexical_manifest_len,
                        fd_pool: pool.clone(),
                        pin_factory: identity.map(|id| {
                            root_registry::OrdinaryReaderPin::eviction_pin_factory(
                                id,
                                artifact_key::ArtifactKey::Lexical(
                                    manifest.objects.lexical_generation,
                                ),
                            )
                        }),
                    }
                }
                None => crate::lexical_projection::ManifestDirectorySource::Path {
                    path: manifest_path,
                    len: manifest.lexical_manifest_len,
                },
            })
        };
        let lexical_projection = match admission {
            Some(context) => LexicalProjectionReader::load_admitted_manifest_bytes(
                crate::lexical_projection::ReaderOpenContext {
                    captured_file: if let Some(source) = cleanup_source {
                        let _name = context.scratch(3 * 128)?;
                        let name = crate::lexical_projection::artifact_file(
                            manifest.objects.lexical_generation,
                        );
                        Some((
                            manifest.objects.lexical_generation,
                            source.open_admitted(
                                &name,
                                manifest.objects.lexical_payload,
                                context,
                            )?,
                        ))
                    } else {
                        capture
                            .map(|capture| -> Result<_> {
                                let _name_memory = context.scratch(3 * 128)?;
                                let name = crate::lexical_projection::artifact_file(
                                    manifest.objects.lexical_generation,
                                );
                                if name.capacity() > 128 {
                                    return Err(HawDBError::Execution(
                                        "lexical name exceeds admission".into(),
                                    ));
                                }
                                Ok((
                                    manifest.objects.lexical_generation,
                                    capture.open_artifact(
                                        &name,
                                        manifest.objects.lexical_payload.reference(),
                                    )?,
                                ))
                            })
                            .transpose()?
                    },
                    captured_object: (cleanup_source.is_some() || capture.is_some())
                        .then_some(manifest.objects.lexical_payload.reference()),
                    root,
                    identity: crate::lexical_projection::ReaderIdentity {
                        source_epoch: manifest.source_graph_commit_epoch,
                        analyzer_digest: crate::lexical_projection::analyzer_digest_with_context(
                            analyzer_lexicon,
                            context.task,
                        )?,
                        documents_digest: manifest.documents_digest,
                    },
                    config: lexical_config,
                    admission: context,
                    max_artifact_read_bytes,
                    lazy_verify: lazy_open_verify,
                    manifest_source: make_manifest_source(),
                },
                &lexical_manifest_bytes,
            )?,
            None if cleanup_source.is_some() => {
                LexicalProjectionReader::load_captured_manifest_bytes_with_object(
                    &lexical_manifest_bytes,
                    manifest.source_graph_commit_epoch,
                    lexical_analyzer_digest(analyzer_lexicon),
                    manifest.documents_digest,
                    lexical_config,
                    cleanup_source.unwrap().open(
                        &crate::lexical_projection::artifact_file(
                            manifest.objects.lexical_generation,
                        ),
                        manifest.objects.lexical_payload,
                    )?,
                    manifest.objects.lexical_generation,
                    Some(manifest.objects.lexical_payload.reference()),
                )?
                .map(|reader| {
                    Arc::into_inner(reader).ok_or_else(|| {
                        HawDBError::Storage("captured lexical reader unexpectedly shared".into())
                    })
                })
                .transpose()?
            }
            None => LexicalProjectionReader::load_manifest_bytes_with_source(
                root,
                &lexical_manifest_bytes,
                manifest.source_graph_commit_epoch,
                lexical_analyzer_digest(analyzer_lexicon),
                manifest.documents_digest,
                lexical_config,
                fd_pool.map(|(pool, identity)| {
                    (
                        pool,
                        identity.map(|id| {
                            root_registry::OrdinaryReaderPin::eviction_pin_factory(
                                id,
                                artifact_key::ArtifactKey::Lexical(
                                    manifest.objects.lexical_generation,
                                ),
                            )
                        }),
                    )
                }),
                lazy_open_verify,
                make_manifest_source(),
            )?
            .map(|reader| {
                Arc::into_inner(reader).ok_or_else(|| {
                    HawDBError::Storage("new lexical segment reader was unexpectedly shared".into())
                })
            })
            .transpose()?,
        }
        .ok_or_else(|| {
            HawDBError::Storage(
                "published search lexical projection does not match the out-of-core manifest"
                    .into(),
            )
        })?;
        if lexical_projection.generation() != manifest.objects.lexical_generation
            || lexical_projection.artifact_len() != manifest.objects.lexical_payload.byte_length
        {
            return Err(HawDBError::StorageIntegrity(
                "lexical data differs from its producer reference".into(),
            ));
        }
        drop(lexical_manifest_bytes);
        drop(lexical_path);

        #[cfg(feature = "vector-search")]
        let rabitq_projection = open_segment_vector_projection(
            root,
            capture,
            cleanup_source,
            active_manifest,
            manifest,
            config.max_vector_search_working_bytes.get(),
            admission,
            max_artifact_read_bytes,
            verify_vector_only,
        )?;
        #[cfg(not(feature = "vector-search"))]
        if let Some(context) = admission {
            if let Some(name) = manifest.rabitq_artifact_file.as_deref() {
                let path = crate::build_memory::path::OwnedPath::join(
                    root,
                    Path::new(name),
                    context.memory,
                    context.task,
                )?;
                let length = manifest
                    .rabitq_artifact_len
                    .expect("validated vector length");
                let checksum = manifest
                    .rabitq_artifact_checksum
                    .expect("validated vector checksum");
                let file = match (capture, cleanup_source) {
                    (Some(capture), _) => context.visit_file_bound(
                        capture.open_artifact(
                            name,
                            manifest
                                .objects
                                .rabitq
                                .expect("validated vector reference")
                                .reference(),
                        )?,
                        length,
                        checksum,
                        max_artifact_read_bytes,
                        |_| Ok(()),
                    )?,
                    (None, Some(source)) => context.visit_file_bound(
                        source.open_admitted(
                            name,
                            manifest.objects.rabitq.expect("validated vector reference"),
                            context,
                        )?,
                        length,
                        checksum,
                        max_artifact_read_bytes,
                        |_| Ok(()),
                    )?,
                    (None, None) => context.visit_bound(
                        &path,
                        length,
                        checksum,
                        max_artifact_read_bytes,
                        |_| Ok(()),
                    )?,
                };
                drop(file);
            }
        } else if let Some(source) = cleanup_source {
            if let Some(name) = manifest.rabitq_artifact_file.as_deref() {
                drop(source.open(
                    name,
                    manifest.objects.rabitq.expect("validated vector reference"),
                )?);
            }
        } else if !lazy_open_verify {
            verify_rabitq_artifact(root, manifest)?;
        }

        #[cfg(not(feature = "vector-search"))]
        if manifest.vector_storage.is_deduplicated() && manifest.diskann_source_digest.is_some() {
            return Err(HawDBError::UnsupportedStorageFormat(
                hawdb_core::StorageFormatError::UnsupportedFeature {
                    format: hawdb_core::SEARCH_PROJECTION_MANIFEST_FORMAT,
                    feature:
                        "deduplicated DiskANN vector storage requires the vector-search feature",
                    tag: u64::from(manifest_version::COMPACT_VECTOR_STORAGE_VERSION),
                },
            ));
        }

        Ok(Self(crate::build_memory::shared::Shared::new(
            SegmentReaderContents {
                _source_pins: source_pins,
                content_segment_id: manifest.segment_id,
                descriptor,
                payload,
                payload_length: manifest.payload_len,
                payload_file: manifest.payload_file.clone(),
                metadata_payload_file: manifest.metadata_payload_file.clone(),
                vector_payload_file: manifest.vector_payload_file.clone(),
                content_encoding: manifest.content_encoding,
                metadata_encoding: manifest.metadata_encoding,
                vector_storage: manifest.vector_storage,
                vector_quantization: manifest.vector_quantization,
                embedding_dimension: active_manifest.embedding_dimension,
                payload_sha256: manifest.objects.payload.sha256(),
                payload_generation: manifest.generation,
                metadata_payload,
                metadata_payload_length: manifest.metadata_payload_len,
                vector_payload,
                vector_payload_length: manifest.vector_payload_len,
                layout,
                lexical_projection,
                #[cfg(feature = "vector-search")]
                rabitq_projection,
                _layout_memory: layout_memory,
                _reader_memory: reader_memory,
            },
        )))
    }

    /// Reads one raw `f32` embedding from the backing `HDANN002` DiskANN mmap
    /// when `HDVSEG03` omits duplicate vector rows.
    pub(super) fn read_external_embedding_by_ordinal(
        &self,
        ordinal: u64,
        task: Option<&crate::RuntimeTaskContext>,
    ) -> Result<Option<Vec<f32>>> {
        self.read_external_embedding_by_ordinal_with(None, ordinal, task)
    }

    pub(in crate::out_of_core) fn read_external_embedding_by_ordinal_with(
        &self,
        external_projection: Option<&SegmentVectorProjection>,
        ordinal: u64,
        task: Option<&crate::RuntimeTaskContext>,
    ) -> Result<Option<Vec<f32>>> {
        #[cfg(feature = "vector-search")]
        {
            if let Some(projection) = external_projection.or(self.rabitq_projection.as_ref()) {
                let mut out = Vec::new();
                if let Some(found) = projection.read_diskann_embedding(ordinal, &mut out, task) {
                    let found = found.map_err(|error| {
                        HawDBError::or_stop(&error, || {
                            HawDBError::Storage(format!(
                                "search DiskANN external vector read failed: {error}"
                            ))
                        })
                    })?;
                    return Ok(found.then_some(out));
                }
            }
        }
        let _ = (external_projection, ordinal, task);
        Ok(None)
    }

    /// Resolves raw `f32` embeddings for the requested `ids` (or all rows when
    /// `ids` is `None`) in `segment` from the canonical vector store
    /// (`HDANN002` mmap when `HDVSEG03` is ID-only, or `HDVSEG02` raw rows).
    pub(super) fn read_external_embeddings_by_ids(
        &self,
        segment: &SearchSegmentDescriptorEntry,
        dimension: Option<usize>,
        ids: Option<&BTreeSet<&str>>,
        task: Option<&crate::RuntimeTaskContext>,
    ) -> Result<BTreeMap<String, Vec<f32>>> {
        self.read_external_embeddings_by_ids_with(segment, dimension, ids, task, None)
    }

    pub(in crate::out_of_core) fn read_external_embeddings_by_ids_with(
        &self,
        segment: &SearchSegmentDescriptorEntry,
        dimension: Option<usize>,
        ids: Option<&BTreeSet<&str>>,
        task: Option<&crate::RuntimeTaskContext>,
        external_projection: Option<&SegmentVectorProjection>,
    ) -> Result<BTreeMap<String, Vec<f32>>> {
        let layout = self
            .layout
            .segments
            .iter()
            .find(|entry| entry.segment_id == segment.segment_id)
            .ok_or_else(|| {
                HawDBError::Storage(format!(
                    "search segment {} layout entry is missing",
                    segment.segment_id
                ))
            })?;
        let range = layout.vectors;
        let expected = vector_segment::Expected {
            segment,
            payload_len: range.length,
            count: range.entry_count,
            vector_ordinal_base: layout.vector_ordinal_base,
            dimension: dimension.or(self.embedding_dimension),
        };
        let mut resolved = BTreeMap::new();
        let mut source = PlainVectorSource {
            file: &self.vector_payload,
            offset: range.offset,
        };
        vector_segment::visit_selected_by_id_with_external(
            &mut source,
            expected,
            |_, id| Ok(ids.is_none_or(|wanted| wanted.contains(id))),
            |ordinal| {
                self.read_external_embedding_by_ordinal_with(external_projection, ordinal, task)
            },
            |document| {
                resolved.insert(document.id.clone(), document.embedding.clone());
                Ok(())
            },
        )?;
        Ok(resolved)
    }

    /// Opens the validated vector-segment ID index for `segment` under
    /// `memory`, allowing one-vector-at-a-time streaming lookup without
    /// buffering a segment-wide embedding map.
    pub(in crate::out_of_core) fn open_external_vector_index(
        &self,
        segment: &SearchSegmentDescriptorEntry,
        dimension: Option<usize>,
        memory: &crate::build_memory::BuildMemory,
        task: &crate::RuntimeTaskContext,
    ) -> Result<(vector_segment::SegmentVectorIndex, u64)> {
        let layout = self
            .layout
            .segments
            .iter()
            .find(|entry| entry.segment_id == segment.segment_id)
            .ok_or_else(|| {
                HawDBError::Storage(format!(
                    "search segment {} layout entry is missing",
                    segment.segment_id
                ))
            })?;
        let range = layout.vectors;
        let expected = vector_segment::Expected {
            segment,
            payload_len: range.length,
            count: range.entry_count,
            vector_ordinal_base: layout.vector_ordinal_base,
            dimension: dimension.or(self.embedding_dimension),
        };
        let index = vector_segment::SegmentVectorIndex::open(
            &self.vector_payload,
            range.offset,
            expected,
            memory,
            task,
        )?;
        Ok((index, range.offset))
    }

    pub(in crate::out_of_core) fn lookup_external_embedding(
        &self,
        index: &vector_segment::SegmentVectorIndex,
        payload_offset: u64,
        id: &str,
        memory: &crate::build_memory::BuildMemory,
        task: &crate::RuntimeTaskContext,
    ) -> Result<Option<(Vec<f32>, hawdb_executor::QueryMemoryLease)>> {
        index.lookup_embedding(
            id,
            &self.vector_payload,
            payload_offset,
            |ordinal| {
                self.read_external_embedding_by_ordinal(ordinal, Some(task))?
                    .ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "missing external embedding at ordinal {ordinal}"
                        ))
                    })
            },
            memory,
        )
    }
}

impl SearchOutOfCoreReader {
    /// Returns the root directory of this out-of-core search projection.
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_config_and_analyzer(
            path,
            SearchOutOfCoreConfig::default(),
            SearchAnalyzerLexicon::default(),
        )
    }

    pub fn open_with_config(path: impl AsRef<Path>, config: SearchOutOfCoreConfig) -> Result<Self> {
        Self::open_with_config_and_analyzer(path, config, SearchAnalyzerLexicon::default())
    }

    pub fn open_with_config_and_analyzer(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        analyzer_lexicon: SearchAnalyzerLexicon,
    ) -> Result<Self> {
        Self::open_with_term_policy(
            path,
            config,
            analyzer_lexicon,
            SearchLexicalTermPolicy::default(),
        )
    }

    /// Opens a generation under host-selected resource and lexical term limits.
    ///
    /// An insufficient term policy fails before returning a usable reader. The
    /// actual dictionary requirements are checked, not a writer-declared cap.
    pub fn open_with_term_policy(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        analyzer_lexicon: SearchAnalyzerLexicon,
        lexical_term_policy: SearchLexicalTermPolicy,
    ) -> Result<Self> {
        Self::open_with_lexical_policies(
            path,
            config,
            analyzer_lexicon,
            lexical_term_policy,
            SearchLexicalSourcePolicy::default(),
        )
    }

    /// Opens with explicit source admission for target reanalysis and later updates.
    pub fn open_with_source_policy(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        analyzer_lexicon: SearchAnalyzerLexicon,
        lexical_source_policy: SearchLexicalSourcePolicy,
    ) -> Result<Self> {
        Self::open_with_lexical_policies(
            path,
            config,
            analyzer_lexicon,
            SearchLexicalTermPolicy::default(),
            lexical_source_policy,
        )
    }

    /// Opens a generation with explicit host-selected lexical policies.
    ///
    /// Source admission governs old-version reanalysis, compaction and subsequent
    /// writes. It is never widened from an artifact declaration.
    pub fn open_with_lexical_policies(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        analyzer_lexicon: SearchAnalyzerLexicon,
        lexical_term_policy: SearchLexicalTermPolicy,
        lexical_source_policy: SearchLexicalSourcePolicy,
    ) -> Result<Self> {
        admitted_root::open(admitted_root::OpenContext {
            root: path.as_ref(),
            publication: None,
            stationary: None,
            expected_stationary_manifest: None,
            config,
            analyzer_lexicon,
            lexical_term_policy,
            lexical_source_policy,
            admission: None,
            project: None,
            max_artifact_read_bytes: u64::MAX,
            allow_under_exclusive_migration: false,
        })?
        .into_ordinary()
    }

    pub(super) fn open_for_exclusive_migration(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        analyzer_lexicon: SearchAnalyzerLexicon,
        lexical_term_policy: SearchLexicalTermPolicy,
        lexical_source_policy: SearchLexicalSourcePolicy,
    ) -> Result<Self> {
        admitted_root::open(admitted_root::OpenContext {
            root: path.as_ref(),
            publication: None,
            stationary: None,
            expected_stationary_manifest: None,
            config,
            analyzer_lexicon,
            lexical_term_policy,
            lexical_source_policy,
            admission: None,
            project: None,
            max_artifact_read_bytes: u64::MAX,
            allow_under_exclusive_migration: true,
        })?
        .into_ordinary()
    }

    pub(super) fn primary_segment(&self) -> &SearchOutOfCoreSegmentReader {
        // Logical-manifest metadata remains shared. Any data-plane operation
        // must iterate the complete artifact set instead of using this helper.
        self.segments
            .first()
            .expect("validated search manifest has at least one segment")
    }

    pub fn lexical_term_policy(&self) -> SearchLexicalTermPolicy {
        self.lexical_term_policy
    }

    pub fn lexical_source_policy(&self) -> SearchLexicalSourcePolicy {
        self.lexical_source_policy
    }

    pub fn vector_quantization(&self) -> SearchVectorQuantizationMode {
        self.manifest.vector_quantization
    }

    pub fn lexical_analyzer_mode(&self) -> crate::SearchLexicalAnalyzerMode {
        self.manifest.lexical_analyzer_mode
    }

    pub fn analyzer_language(&self) -> Option<crate::SearchLanguage> {
        self.manifest.analyzer_language
    }

    pub fn compound_splitting(&self) -> bool {
        self.manifest.compound_splitting
    }

    /// Changes admission for subsequent queries and prepared updates.
    ///
    /// Lowering below the open generation's actual term requirement fails and
    /// leaves the previous policy intact. Exclusive access prevents changes
    /// during a query; already prepared updates keep their own snapshot.
    pub fn set_lexical_term_policy(&mut self, policy: SearchLexicalTermPolicy) -> Result<()> {
        for artifact in &self.segments {
            artifact
                .lexical_projection
                .validate_term_limit(policy.max_term_bytes())?;
        }
        self.lexical_term_policy = policy;
        Ok(())
    }

    /// Changes source admission for later generation updates.
    ///
    /// This does not affect reading an already published generation because
    /// source admission is a host-owned write policy.
    pub fn set_lexical_source_policy(&mut self, policy: SearchLexicalSourcePolicy) {
        self.lexical_source_policy = policy;
    }

    pub fn document_count(&self) -> usize {
        self.manifest.document_count
    }

    pub fn projection_payload_bytes(&self) -> u64 {
        self.manifest.segments.iter().fold(0u64, |total, segment| {
            total
                .saturating_add(segment.descriptor_len)
                .saturating_add(segment.payload_len)
                .saturating_add(segment.metadata_payload_len)
                .saturating_add(segment.vector_payload_len)
                .saturating_add(segment.layout_len)
                .saturating_add(segment.lexical_manifest_len)
                .saturating_add(segment.rabitq_artifact_len.unwrap_or_default())
        })
    }

    /// The live segments of this reader's generation, read from its manifest
    /// (#2140). Read-only: no I/O and no admission.
    pub fn segment_counts(&self) -> SearchProjectionSegmentCounts {
        generation_writer::segment_counts(self)
    }

    #[doc(hidden)]
    pub fn config(&self) -> &SearchOutOfCoreConfig {
        &self.config
    }

    /// Occupancy and hit counters of this reader's content cache (#1917),
    /// or `None` when `content_cache_bytes` is zero.
    pub fn content_cache_snapshot(&self) -> Option<hawdb_storage::cache::SegmentCacheSnapshot> {
        self.content_cache.snapshot()
    }

    /// Number of open OS file descriptors currently cached in this reader's
    /// bounded artifact descriptor pool.
    #[doc(hidden)]
    pub fn pooled_open_file_count(&self) -> usize {
        self.fd_pool.open_handle_count()
    }

    pub fn generation(&self) -> u64 {
        self.manifest.generation
    }

    /// Process-local identity for detecting an out-of-core source replacement
    /// or generation advance between independently acquired ID pages.
    #[doc(hidden)]
    pub fn page_generation(&self) -> SearchProjectionPageGeneration {
        SearchProjectionPageGeneration::OutOfCore {
            reader: self.reader_id,
            generation: self.generation(),
        }
    }

    /// Working-memory admission for one sequential ID-block decode and the
    /// bounded candidate/page control structures. ID bytes receive separate
    /// retained-memory reservations before they are copied.
    #[doc(hidden)]
    pub fn projection_id_page_working_memory_bytes(&self, limit: usize) -> Result<usize> {
        let block = self.segments.iter().try_fold(0usize, |largest, segment| {
            Ok::<_, HawDBError>(
                largest.max(segment.lexical_projection.document_id_page_memory_bytes()?),
            )
        })?;
        let entry_bytes = std::mem::size_of::<String>()
            .checked_add(std::mem::size_of::<hawdb_qos::RuntimeRetainedMemory>())
            .ok_or_else(|| HawDBError::Execution("projection ID page capacity overflow".into()))?;
        let candidates = limit
            .saturating_add(1)
            .checked_mul(entry_bytes + crate::build_memory::SET_ENTRY_BYTES)
            .ok_or_else(|| HawDBError::Execution("projection ID page capacity overflow".into()))?;
        let page_vectors = limit
            .saturating_add(1)
            .checked_mul(entry_bytes)
            .ok_or_else(|| HawDBError::Execution("projection ID page capacity overflow".into()))?;
        block
            .checked_add(candidates)
            .and_then(|bytes| bytes.checked_add(page_vectors))
            .ok_or_else(|| HawDBError::Execution("projection ID page capacity overflow".into()))
    }

    /// Lists a globally ordered page using only per-segment lexical document
    /// mappings. Content, metadata, and vector payload files are not read.
    #[doc(hidden)]
    pub fn list_projection_ids(
        &self,
        kinds: &BTreeSet<SearchProjectionKind>,
        after: Option<&str>,
        limit: usize,
        task: &hawdb_core::RuntimeTaskContext,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchProjectionIdBatch> {
        self.list_projection_ids_with_overlay(None, kinds, after, limit, task, permit)
    }

    #[doc(hidden)]
    pub fn list_projection_ids_with_overlay(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        kinds: &BTreeSet<SearchProjectionKind>,
        after: Option<&str>,
        limit: usize,
        task: &hawdb_core::RuntimeTaskContext,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchProjectionIdBatch> {
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let wanted = limit.saturating_add(1);
        let mut ids = BTreeMap::<String, hawdb_qos::RuntimeRetainedMemory>::new();
        for segment in &self.segments {
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
            segment.lexical_projection.visit_document_ids_with_task(
                kinds,
                after,
                task,
                &mut |id| {
                    if ids.len() == wanted
                        && ids
                            .last_key_value()
                            .is_some_and(|(largest, _)| id > largest)
                    {
                        return Ok(false);
                    }
                    if overlay.is_some_and(|overlay| overlay.is_superseded(id))
                        || !self.visibility.is_visible(segment.content_segment_id, id)
                        || !projection_id_page::requested_kind(id, kinds)
                    {
                        return Ok(true);
                    }
                    if ids.contains_key(id) {
                        return Err(HawDBError::Storage(format!(
                            "search out-of-core segment set has duplicate document {id}"
                        )));
                    }
                    let memory = permit
                        .reserve_retained_memory(u64::try_from(id.len()).unwrap_or(u64::MAX))
                        .map_err(HawDBError::from)?;
                    ids.insert(id.to_string(), memory);
                    if ids.len() > wanted {
                        ids.pop_last();
                    }
                    Ok(true)
                },
            )?;
        }
        if let Some(overlay) = overlay {
            for document in overlay.live_documents_after(kinds, after) {
                task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
                if ids.len() == wanted
                    && ids
                        .last_key_value()
                        .is_some_and(|(largest, _)| document.id.as_str() > largest.as_str())
                {
                    break;
                }
                let memory = permit
                    .reserve_retained_memory(u64::try_from(document.id.len()).unwrap_or(u64::MAX))
                    .map_err(HawDBError::from)?;
                ids.insert(document.id.clone(), memory);
                if ids.len() > wanted {
                    ids.pop_last();
                }
            }
        }
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        Ok(projection_id_page::finish_ids(
            ids.into_iter().collect(),
            limit,
        ))
    }

    /// Attaches a newer durable head, sharing unchanged immutable content handles.
    ///
    /// Retained content paths and lengths are checked before their handles are
    /// reused. Changed heads decode and checksum every mutation run; target
    /// reanalysis is reused only for the same run and exact content references,
    /// with an unchanged global embedding identity. Fresh opens validate the
    /// complete closure. Published artifacts must remain immutable while readers
    /// exist. On failure this reader retains its previously pinned generation.
    pub fn refresh(&mut self) -> Result<SearchOutOfCoreRefreshReport> {
        let (closure, report) = self.prepare_refresh()?;
        if let Some(closure) = closure {
            self.manifest = closure.manifest;
            self.segments = closure.segments;
            self.visibility = closure.visibility;
            #[cfg(feature = "vector-search")]
            {
                self.hidden_vectors = Default::default();
            }
            self.posting_cache = crate::lexical_projection::SharedPostingBlockCache::new(
                posting_cache_bytes(&self.config),
            );
        }
        Ok(report)
    }

    /// Publishes a refreshed reader without changing existing snapshot owners.
    /// Unchanged content retains its native artifact pins and shared allocations;
    /// no reader or document corpus is cloned on snapshot acquisition.
    pub fn refresh_shared(reader: &mut Arc<Self>) -> Result<SearchOutOfCoreRefreshReport> {
        let (closure, report) = reader.prepare_refresh()?;
        if let Some(closure) = closure {
            let next = Self {
                reader_id: reader.reader_id,
                root: reader.root.clone(),
                _project_files: reader._project_files.clone(),
                config: reader.config.clone(),
                analyzer_lexicon: reader.analyzer_lexicon.clone(),
                manifest: closure.manifest,
                segments: closure.segments,
                visibility: closure.visibility,
                #[cfg(feature = "vector-search")]
                hidden_vectors: Default::default(),
                lexical_source_policy: reader.lexical_source_policy,
                lexical_term_policy: reader.lexical_term_policy,
                runtime_capabilities: reader.runtime_capabilities,
                content_cache: reader.content_cache.clone(),
                metadata_decoder_pool: reader.metadata_decoder_pool.clone(),
                #[cfg(feature = "vector-search")]
                diskann_scratch_pool: reader.diskann_scratch_pool.clone(),
                posting_cache: crate::lexical_projection::SharedPostingBlockCache::new(
                    posting_cache_bytes(&reader.config),
                ),
                fd_pool: reader.fd_pool.clone(),
                root_identity: reader.root_identity,
                _serving_access: reader._serving_access.clone(),
            };
            *reader = Arc::new(next);
        }
        Ok(report)
    }

    fn prepare_refresh(
        &self,
    ) -> Result<(Option<LoadedArtifactClosure>, SearchOutOfCoreRefreshReport)> {
        let bytes = read_bounded_file(
            &self.root.join(OUT_OF_CORE_MANIFEST_FILE),
            MAX_OUT_OF_CORE_MANIFEST_BYTES,
        )?;
        let manifest = SearchOutOfCoreManifestBody::decode(&bytes)?;
        if manifest == self.manifest {
            for (segment, reference) in self.segments.iter().zip(&manifest.segments) {
                segment.validate_pinned_paths(&self.root, reference)?;
            }
            for run in &manifest.mutation_runs {
                if fs::metadata(self.root.join(&run.file))?.len() != run.len {
                    return Err(HawDBError::Storage(
                        "pinned mutation-run artifact length changed".into(),
                    ));
                }
            }
            return Ok((
                None,
                SearchOutOfCoreRefreshReport {
                    generation: manifest.generation,
                    generation_changed: false,
                    validated_retractions: 0,
                    reused_retractions: self.visibility.retractions().count(),
                    opened_content_segments: 0,
                    reused_content_segments: self.segments.len(),
                },
            ));
        }
        if manifest.generation <= self.manifest.generation {
            return Err(HawDBError::Storage(
                "search durable head regressed or changed an existing generation".into(),
            ));
        }
        let closure = load_artifact_closure_for_manifest(
            &self.root,
            &self.config,
            &self.analyzer_lexicon,
            self.lexical_term_policy,
            self.lexical_source_policy,
            manifest,
            Some(reuse::View::from_reader(self)),
            Some((&self.fd_pool, self.root_identity)),
        )?;
        let report = closure.refresh;
        Ok((Some(closure), report))
    }

    #[cfg(all(test, feature = "full-text-search"))]
    pub(crate) fn artifact_count(&self) -> usize {
        self.manifest.segments.len()
    }

    pub fn source_graph_commit_epoch(&self) -> Option<u64> {
        self.manifest.source_graph_commit_epoch
    }

    pub(super) fn can_append_after(
        &self,
        first_document_id: &str,
        memory: &crate::build_memory::BuildMemory,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> Result<bool> {
        let mut generations = Vec::new();
        let mut generation_memory = memory.retained.reserve(0)?;
        crate::build_memory::reserve_capacity(
            &mut generations,
            self.manifest.segments.len(),
            &mut generation_memory,
        )?;
        for segment in &self.manifest.segments {
            crate::build_control::checkpoint(task)?;
            generations.push(segment.generation);
        }
        generations.sort_unstable();
        if generations.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(HawDBError::Storage(
                "search generation contains duplicate document content artifacts".into(),
            ));
        }
        let mut previous_last_document_id = None;
        let mut ordered = true;
        for artifact in &self.segments {
            crate::build_control::checkpoint(task)?;
            let descriptor_first = artifact.descriptor.segments.first();
            let descriptor_last = artifact.descriptor.segments.last();
            let lexical_bounds = artifact.lexical_projection.document_id_bounds();
            match (descriptor_first, descriptor_last, lexical_bounds) {
                (None, None, None) => continue,
                (Some(first), Some(last), Some((lexical_first, lexical_last)))
                    if first.first_document_id == lexical_first
                        && last.last_document_id == lexical_last => {}
                _ => {
                    return Err(HawDBError::Storage(
                        "search generation update requires descriptor and lexical document ranges to agree"
                            .to_string(),
                    ));
                }
            }
            for segment in &artifact.descriptor.segments {
                if previous_last_document_id
                    .is_some_and(|previous| previous >= segment.first_document_id.as_str())
                {
                    ordered = false;
                }
                previous_last_document_id = Some(segment.last_document_id.as_str());
            }
        }
        Ok(
            ordered
                && previous_last_document_id.is_none_or(|previous| previous < first_document_id),
        )
    }

    pub fn import_source_graph_commit_epoch(&self) -> Option<u64> {
        self.manifest.import_source_graph_commit_epoch
    }

    pub fn embedding_manifest(&self) -> Option<SearchEmbeddingManifest> {
        self.manifest
            .embedding_model
            .as_ref()
            .zip(self.manifest.embedding_dimension)
            .map(|(model, dimension)| SearchEmbeddingManifest {
                model: model.clone(),
                version: self.manifest.embedding_version.clone(),
                dimension,
            })
    }

    /// Scoring policy sealed into this immutable projection.
    pub fn vector_scoring(&self) -> crate::SearchVectorScoring {
        self.manifest.vector_scoring
    }

    /// Decode the field binding sealed into this immutable projection.
    pub fn vector_index_descriptor(&self) -> Result<Option<hawdb_core::VectorIndexDescriptor>> {
        self.manifest
            .vector_index_binding
            .as_deref()
            .map(crate::vector_index::decode)
            .transpose()
    }

    pub fn analyzer_lexicon(&self) -> &SearchAnalyzerLexicon {
        &self.analyzer_lexicon
    }

    /// Runs one generation cleanup pass over this reader's projection root
    /// with explicit limits, under the root's publication exclusion.
    ///
    /// Publications already run a pass with their configured limits; this
    /// call lets a host retry one that reported `retry_required`, for example
    /// with a larger `max_verification_bytes` after a restart, when no file of
    /// the active closure has been verified by this process yet. If another
    /// owner is publishing, the pass is deferred and nothing is deleted. The
    /// active closure is verified before anything is deleted.
    pub fn retry_projection_cleanup(
        &self,
        options: crate::SearchProjectionCleanupOptions,
    ) -> crate::SearchProjectionCleanupReport {
        let mut state = crate::generation_cleanup::SearchProjectionCleanupState::default();
        match SearchProjectionPublishLease::acquire_for_cleanup(&self.root) {
            Ok(publication) => state.run_under_publication(
                &self.root,
                options,
                &publication,
                &self.analyzer_lexicon,
                None,
            ),
            Err(_) => state.defer_for_publication(options),
        }
    }

    pub fn production_qualification_identity(
        &self,
    ) -> super::SearchProjectionQualificationIdentity {
        super::SearchProjectionQualificationIdentity {
            projection_generation: self.manifest.generation,
            source_graph_commit_epoch: self.manifest.source_graph_commit_epoch,
            document_count: self.manifest.document_count,
            documents_digest: self.manifest.documents_digest,
            analyzer_digest: lexical_analyzer_digest(&self.analyzer_lexicon),
            embedding_model: self.manifest.embedding_model.clone(),
            embedding_version: self.manifest.embedding_version.clone(),
            embedding_dimension: self.manifest.embedding_dimension,
        }
    }

    pub fn vector_projection_qualification_identity(
        &self,
    ) -> Option<super::VectorProjectionQualificationIdentity> {
        #[cfg(feature = "vector-search")]
        {
            if self.has_diskann_projection() {
                return self.diskann_qualification().map(|(identity, _)| identity);
            }
            let projection = self.primary_segment().rabitq_projection.as_ref()?;
            let manifest = projection.manifest();
            Some(super::VectorProjectionQualificationIdentity {
                projection_generation: manifest.identity.generation,
                source_graph_commit_epoch: manifest.identity.source_epoch,
                document_count: manifest.document_count,
                source_digest: manifest.source_digest,
                payload_bytes: manifest.payload_bytes,
                payload_checksum: manifest.payload_checksum,
                format_version: manifest.format_version,
                algorithm: manifest.algorithm.to_owned(),
                bit_width: manifest.bit_width,
                dimension: manifest.dimension,
                transform_seed: manifest.transform_seed,
                embedding_model: manifest.identity.embedding_model.clone(),
                embedding_version: manifest.identity.embedding_version.clone(),
                file_backed: true,
            })
        }
        #[cfg(not(feature = "vector-search"))]
        {
            None
        }
    }

    pub fn vector_projection_resource_evidence(
        &self,
    ) -> Option<super::VectorProjectionResourceEvidence> {
        #[cfg(feature = "vector-search")]
        {
            if self.has_diskann_projection() {
                return self.diskann_qualification().map(|(_, resources)| resources);
            }
            let projection = self.primary_segment().rabitq_projection.as_ref()?;
            let manifest = projection.manifest();
            let raw_vector_bytes = (manifest.document_count as u64)
                .saturating_mul(manifest.dimension as u64)
                .saturating_mul(std::mem::size_of::<f32>() as u64);
            Some(super::VectorProjectionResourceEvidence {
                segment_count: manifest.segment_count,
                requested_segment_rows: manifest.requested_segment_rows,
                admitted_segment_rows: manifest.admitted_segment_rows,
                configured_build_working_bytes: manifest.configured_build_working_bytes,
                peak_build_working_bytes: manifest.peak_build_working_bytes,
                raw_vector_bytes,
                projection_payload_bytes: manifest.payload_bytes,
                build_write_amplification_per_million: manifest
                    .payload_bytes
                    .saturating_mul(1_000_000)
                    .checked_div(raw_vector_bytes.max(1))
                    .unwrap_or(u64::MAX),
            })
        }
        #[cfg(not(feature = "vector-search"))]
        {
            None
        }
    }

    pub fn resident_document_count(&self) -> usize {
        0
    }

    pub fn set_runtime_capabilities(&mut self, capabilities: RuntimeCapabilities) {
        self.runtime_capabilities =
            crate::compiled_capabilities::effective_runtime_capabilities(capabilities);
    }

    pub fn runtime_capabilities(&self) -> RuntimeCapabilities {
        self.runtime_capabilities
    }

    /// Durably records that this projection needs a full reindex, under the
    /// same `.reindex_needed` marker the resident projection uses. Repeating a
    /// reason is a no-op; a different reason is appended. Only a full rebuild,
    /// which publishes a new projection directory, clears it.
    pub fn mark_full_reindex_needed(&self, reason: &str) -> Result<()> {
        self.write_control_marker(FULL_REINDEX_MARKER, reason, true)
    }

    /// Durably records that this projection's metadata needs repair. The
    /// marker holds the latest reason, as on the resident projection.
    pub fn mark_metadata_repair_needed(&self, reason: &str) -> Result<()> {
        self.write_control_marker(METADATA_REPAIR_MARKER, reason, false)
    }

    fn write_control_marker(&self, name: &str, reason: &str, append: bool) -> Result<()> {
        let path = self.root.join(name);
        let existing = read_marker_lines_bounded(&path, MAX_MARKER_BYTES)?;
        let lines = if append {
            if existing.iter().any(|line| line == reason) {
                return Ok(());
            }
            let mut lines = existing;
            lines.push(reason.to_string());
            lines
        } else {
            if existing == [reason] {
                return Ok(());
            }
            vec![reason.to_string()]
        };
        let content = lines.join("\n");
        if content.len() as u64 > MAX_MARKER_BYTES {
            return Err(HawDBError::Semantic(format!(
                "search marker {name} would exceed {MAX_MARKER_BYTES} bytes"
            )));
        }
        let temporary = self.root.join(format!("{name}.tmp"));
        {
            let mut file = File::create(&temporary)?;
            std::io::Write::write_all(&mut file, content.as_bytes())?;
            // Control markers (.reindex_needed / .metadata_repair_needed) must
            // be durable immediately even under a DeferredSyncScope (#2720).
            file.sync_all_forced()?;
        }
        hawdb_storage::durability::durable_replace_file_now(&temporary, &path)?;
        Ok(())
    }

    #[doc(hidden)]
    pub fn effective_document_count(&self, overlay: Option<&SearchOutOfCoreDeltaOverlay>) -> usize {
        let Some(overlay) = overlay else {
            return self.manifest.document_count;
        };
        self.manifest
            .document_count
            .saturating_sub(overlay.superseded_disk_count())
            .saturating_add(overlay.live_count())
    }

    #[doc(hidden)]
    pub fn publish_delta_for_shutdown(
        &self,
        delta: crate::SearchProjectionDelta,
        options: SearchOutOfCoreGenerationBuildOptions,
    ) -> Result<()> {
        generation_writer::delta::SearchOutOfCoreGenerationUpdate::prepare(
            self,
            delta,
            options,
            hawdb_core::RuntimeTaskContext::default(),
        )?
        .prepare_publication()?
        .publish()?;
        Ok(())
    }

    pub fn projection_freshness(&self) -> SearchProjectionFreshness {
        self.projection_freshness_with_overlay(None)
    }

    #[doc(hidden)]
    pub fn projection_freshness_with_overlay(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
    ) -> SearchProjectionFreshness {
        let read_marker = |name| {
            read_marker_lines_bounded(&self.root.join(name), MAX_MARKER_BYTES)
                .unwrap_or_else(|error| vec![format!("failed to read marker {name}: {error}")])
        };
        let full_reindex_reasons = read_marker(FULL_REINDEX_MARKER);
        let metadata_repair_reasons = read_marker(METADATA_REPAIR_MARKER);
        let mut freshness =
            self.freshness_with_markers(full_reindex_reasons, metadata_repair_reasons);
        if let Some(overlay) = overlay.filter(|overlay| !overlay.is_empty()) {
            freshness.document_count = self.effective_document_count(Some(overlay));
            freshness.has_uncheckpointed_changes = true;
            if let Some(epoch) = overlay.source_graph_commit_epoch() {
                freshness.source_graph_commit_epoch = Some(epoch);
            }
            if freshness.embedding_dimension.is_none() {
                freshness.embedding_dimension = overlay.embedding_dimension();
            }
        }
        freshness
    }

    fn freshness_with_markers(
        &self,
        full_reindex_reasons: Vec<String>,
        metadata_repair_reasons: Vec<String>,
    ) -> SearchProjectionFreshness {
        SearchProjectionFreshness {
            document_count: self.manifest.document_count,
            import_source_graph_commit_epoch: self.manifest.import_source_graph_commit_epoch,
            source_graph_commit_epoch: self.manifest.source_graph_commit_epoch,
            durable_source_graph_commit_epoch: self.manifest.source_graph_commit_epoch,
            has_uncheckpointed_changes: false,
            full_reindex_needed: !full_reindex_reasons.is_empty(),
            full_reindex_reasons,
            metadata_repair_needed: !metadata_repair_reasons.is_empty(),
            metadata_repair_reasons,
            embedding_model: self.manifest.embedding_model.clone(),
            embedding_version: self.manifest.embedding_version.clone(),
            embedding_dimension: self.manifest.embedding_dimension,
        }
    }

    pub fn search_with_options(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_with_options_internal(
            query_text,
            query_embedding,
            mode,
            options,
            SearchOutOfCoreExecutionContext {
                compressed_vector_search_mode: self.default_compressed_vector_search_mode(),
                ..SearchOutOfCoreExecutionContext::scalar()
            },
        )
    }

    /// Scores every eligible raw vector, bypassing approximate graph traversal.
    pub fn search_with_options_exact(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_with_options_internal(
            query_text,
            query_embedding,
            mode,
            options,
            SearchOutOfCoreExecutionContext {
                vector_execution_options: VectorSearchExecutionOptions::default()
                    .with_exact_search(),
                ..SearchOutOfCoreExecutionContext::scalar()
            },
        )
    }

    pub fn search_with_options_compressed_vector_projection_mode(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        compressed_vector_search_mode: CompressedVectorSearchMode,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_with_options_internal(
            query_text,
            query_embedding,
            mode,
            options,
            SearchOutOfCoreExecutionContext {
                access_control: None,
                compressed_vector_search_mode,
                vector_execution_options: VectorSearchExecutionOptions::default(),
            },
        )
    }

    pub fn search_with_options_compressed_vector_projection_context(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        compressed_vector_search_mode: CompressedVectorSearchMode,
        task_context: &crate::RuntimeTaskContext,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_with_options_internal(
            query_text,
            query_embedding,
            mode,
            options,
            SearchOutOfCoreExecutionContext {
                access_control: None,
                compressed_vector_search_mode,
                vector_execution_options: VectorSearchExecutionOptions::bounded(
                    NonZeroUsize::new(
                        self.config
                            .max_vector_search_parallelism
                            .get()
                            .min(task_context.admitted_parallelism().get()),
                    )
                    .expect("out-of-core vector parallelism is non-zero"),
                    self.config.max_vector_search_working_bytes.get(),
                    Some(task_context),
                ),
            },
        )
    }

    pub fn search_with_options_compressed_vector_projection_execution_options(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        compressed_vector_search_mode: CompressedVectorSearchMode,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_with_options_internal(
            query_text,
            query_embedding,
            mode,
            options,
            SearchOutOfCoreExecutionContext {
                access_control: None,
                compressed_vector_search_mode,
                vector_execution_options,
            },
        )
    }

    /// Serves like
    /// [`Self::search_with_options_compressed_vector_projection_execution_options`]
    /// under the caller's runtime admission. Every allocation that scales with
    /// the eligible set (candidate filters, score maps, rankings, fused
    /// candidates, segment buffers and hit hydration) is charged to one
    /// working account of `min(max_working_bytes, task memory reservation)`
    /// bytes. A query that does not fit, including a hybrid query without a
    /// rank window over a large eligible set, is refused with a typed
    /// memory-budget error rather than served above its admission.
    ///
    /// `vector_execution_options.task_context` is required and must be the
    /// context bound to `permit`. Returned hits are not charged: the caller
    /// owns the result payload budget.
    pub fn search_with_options_admitted(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: SearchOutOfCoreExecutionContext<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_with_options_overlay_admitted(
            None,
            query_text,
            query_embedding,
            mode,
            options,
            execution,
            permit,
        )
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn search_with_options_overlay_admitted(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: SearchOutOfCoreExecutionContext<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchOutOfCoreOutput> {
        let task = execution
            .vector_execution_options
            .task_context
            .ok_or_else(|| {
                HawDBError::Execution(
                    "admitted out-of-core search requires the permit's task context".into(),
                )
            })?;
        let working =
            query_memory::Working::new(execution.vector_execution_options.max_working_bytes, task)?;
        let io = crate::build_memory::read::QueryIoScope::acquire(task)?;
        let mut output = self.search_hits_with_overlay(
            overlay,
            query_text,
            query_embedding,
            mode,
            options,
            query_memory::Execution {
                base: execution,
                query: Some(working.context(task, permit, &io)),
                immutable_freshness: false,
                scratch: None,
                output: None,
                typed_predicates: None,
                shared_eligibility: None,
            },
            SearchHitHydration::Documents,
        )?;
        output.metrics.query_memory_peak_bytes = working.peak_bytes();
        Ok(output)
    }

    /// Searches out-of-core segments with additive typed predicates.
    pub fn search_with_typed_options(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: crate::TypedSearchQueryOptions,
    ) -> Result<SearchOutOfCoreOutput> {
        Ok(self
            .search_with_typed_options_detailed(query_text, query_embedding, mode, options)?
            .into_output())
    }

    /// Searches out-of-core segments with additive typed predicates and returns diagnostics.
    pub fn search_with_typed_options_detailed(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: crate::TypedSearchQueryOptions,
    ) -> Result<crate::TypedSearchOutOfCoreOutput> {
        let compressed = self.default_compressed_vector_search_mode();
        self.search_with_typed_options_execution_options(
            None,
            query_text,
            query_embedding,
            mode,
            options,
            compressed,
            VectorSearchExecutionOptions::default(),
        )
    }

    /// Searches out-of-core segments with typed predicates under caller execution options.
    #[allow(clippy::too_many_arguments)]
    pub fn search_with_typed_options_execution_options(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: crate::TypedSearchQueryOptions,
        compressed_vector_search_mode: CompressedVectorSearchMode,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<crate::TypedSearchOutOfCoreOutput> {
        let (options, typed_predicates) = options.into_parts();
        self.search_with_materializer_typed(
            overlay,
            query_text,
            query_embedding,
            mode,
            options,
            query_memory::Execution {
                base: SearchOutOfCoreExecutionContext {
                    access_control: None,
                    compressed_vector_search_mode,
                    vector_execution_options,
                },
                query: None,
                immutable_freshness: false,
                scratch: None,
                output: None,
                typed_predicates: Some(&typed_predicates),
                shared_eligibility: None,
            },
            |candidates, context, metrics| {
                self.hydrate_hits(candidates, context, SearchHitHydration::Documents, metrics)
            },
        )
    }

    /// Searches out-of-core segments reusing a pinned [`crate::candidate_evidence::SharedSearchEligibility`]
    /// set under caller execution options (#2964).
    pub fn search_with_shared_eligibility_execution_options(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        request: &crate::candidate_evidence::SearchCandidateRequest,
        options: SearchQueryOptions,
        shared: &crate::candidate_evidence::SharedSearchEligibility,
        execution: SearchOutOfCoreExecutionContext<'_>,
    ) -> Result<crate::TypedSearchOutOfCoreOutput> {
        self.search_with_materializer_typed(
            overlay,
            &request.query_text,
            request.query_embedding.as_deref(),
            request.mode,
            options,
            query_memory::Execution {
                base: execution,
                query: None,
                immutable_freshness: false,
                scratch: None,
                output: None,
                typed_predicates: Some(&shared.fence.typed_predicates),
                shared_eligibility: Some(shared),
            },
            |candidates, context, metrics| {
                self.hydrate_hits(candidates, context, SearchHitHydration::Documents, metrics)
            },
        )
    }

    /// Searches out-of-core segments reusing a pinned [`crate::candidate_evidence::SharedSearchEligibility`]
    /// set under caller runtime admission (#2964).
    pub fn search_with_shared_eligibility_admitted(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        request: &crate::candidate_evidence::SearchCandidateRequest,
        options: SearchQueryOptions,
        shared: &crate::candidate_evidence::SharedSearchEligibility,
        execution: SearchOutOfCoreExecutionContext<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<crate::TypedSearchOutOfCoreOutput> {
        let task = execution
            .vector_execution_options
            .task_context
            .ok_or_else(|| {
                HawDBError::Execution(
                    "admitted out-of-core search requires the permit's task context".into(),
                )
            })?;
        let working =
            query_memory::Working::new(execution.vector_execution_options.max_working_bytes, task)?;
        let io = crate::build_memory::read::QueryIoScope::acquire(task)?;
        let (mut output, typed_report, hybrid_plan_decision) = self
            .search_with_materializer_and_typed_report(
                overlay,
                &request.query_text,
                request.query_embedding.as_deref(),
                request.mode,
                options,
                query_memory::Execution {
                    base: execution,
                    query: Some(working.context(task, permit, &io)),
                    immutable_freshness: false,
                    scratch: None,
                    output: None,
                    typed_predicates: Some(&shared.fence.typed_predicates),
                    shared_eligibility: Some(shared),
                },
                |candidates, context, metrics| {
                    self.hydrate_hits(candidates, context, SearchHitHydration::Documents, metrics)
                },
            )?;
        output.metrics.query_memory_peak_bytes = working.peak_bytes();
        Ok(crate::TypedSearchOutOfCoreOutput::new(output, typed_report)
            .with_hybrid_vector_plan_decision(hybrid_plan_decision))
    }

    /// Searches out-of-core segments with typed predicates under caller runtime admission.
    #[allow(clippy::too_many_arguments)]
    pub fn search_with_typed_options_admitted(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: crate::TypedSearchQueryOptions,
        execution: SearchOutOfCoreExecutionContext<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<crate::TypedSearchOutOfCoreOutput> {
        let task = execution
            .vector_execution_options
            .task_context
            .ok_or_else(|| {
                HawDBError::Execution(
                    "admitted out-of-core search requires the permit's task context".into(),
                )
            })?;
        let working =
            query_memory::Working::new(execution.vector_execution_options.max_working_bytes, task)?;
        let io = crate::build_memory::read::QueryIoScope::acquire(task)?;
        let (options, typed_predicates) = options.into_parts();
        let (mut output, typed_report, hybrid_plan_decision) = self
            .search_with_materializer_and_typed_report(
                overlay,
                query_text,
                query_embedding,
                mode,
                options,
                query_memory::Execution {
                    base: execution,
                    query: Some(working.context(task, permit, &io)),
                    immutable_freshness: false,
                    scratch: None,
                    output: None,
                    typed_predicates: Some(&typed_predicates),
                    shared_eligibility: None,
                },
                |candidates, context, metrics| {
                    self.hydrate_hits(candidates, context, SearchHitHydration::Documents, metrics)
                },
            )?;
        output.metrics.query_memory_peak_bytes = working.peak_bytes();
        Ok(crate::TypedSearchOutOfCoreOutput::new(output, typed_report)
            .with_hybrid_vector_plan_decision(hybrid_plan_decision))
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn search_with_options_compressed_overlay_execution_options(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        compressed_vector_search_mode: CompressedVectorSearchMode,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_hits_with_overlay(
            overlay,
            query_text,
            query_embedding,
            mode,
            options,
            SearchOutOfCoreExecutionContext {
                access_control: None,
                compressed_vector_search_mode,
                vector_execution_options,
            },
            SearchHitHydration::Documents,
        )
    }

    /// The largest eligible-set size an exact vector-only read under
    /// `working_bytes` of admitted working memory is guaranteed to serve, for
    /// eligible document IDs of at most `max_document_id_bytes` bytes.
    ///
    /// It is the smaller of the scan's duplicate-ID cap,
    /// `min(max_score_entries, working_bytes / 128) / 2` (262,144 at 64 MiB,
    /// as before #1722), and what the query account admits: one charged
    /// duplicate-ID entry per eligible document after this reader's fixed
    /// working set (one zstd decoder at the pinned level-3 window, the vector
    /// read run and segment head, cached candidate blocks, the candidate block
    /// directory, range validation and query metadata). It does not depend on
    /// the embedding dimension. A read of more eligible documents may be
    /// refused with a typed `ResourceBudgetExceeded` error; it is never
    /// truncated. The page's hit hydration is bounded separately by
    /// `max_hydrated_bytes` and must also fit the admission.
    pub fn exact_vector_search_capacity(
        &self,
        working_bytes: usize,
        max_document_id_bytes: usize,
    ) -> usize {
        // One level-3 zstd decoder (<= 2.75 MiB), a 256 KiB vector run, 64 KiB
        // range validation, the 8 KiB vector prefix and query metadata.
        const FIXED_BYTES: usize = 4 << 20;
        let uniqueness = vector_serving::admitted_score_entries(
            self.config.max_score_entries.get(),
            working_bytes,
        ) / 2;
        let id = max_document_id_bytes;
        let mut fixed = FIXED_BYTES
            .saturating_add(crate::build_memory::ID_SET_ROOT_BYTES)
            .saturating_add(
                self.manifest
                    .embedding_dimension
                    .unwrap_or_default()
                    .saturating_mul(2 * size_of::<f32>()),
            );
        let mut max_segment_documents = 0usize;
        for segment in self
            .segments
            .iter()
            .flat_map(|artifact| &artifact.descriptor.segments)
        {
            // The candidate block directory entry and its copied ID bounds.
            fixed = fixed
                .saturating_add(128)
                .saturating_add(segment.first_document_id.len())
                .saturating_add(segment.last_document_id.len());
            max_segment_documents = max_segment_documents.max(segment.document_count);
        }
        // One cached candidate block (raw bytes, read buffer and entries) and
        // one vector segment head (ordinals and IDs).
        fixed = fixed.saturating_add(
            max_segment_documents.saturating_mul(
                (2 * (id.saturating_add(12)))
                    .saturating_add(2 * size_of::<String>())
                    .saturating_add(id.saturating_add(4)),
            ),
        );
        let per_document = crate::build_memory::ID_SET_ENTRY_BYTES.saturating_add(id);
        uniqueness.min(working_bytes.saturating_sub(fixed) / per_document)
    }

    pub fn search_with_options_access_control(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        access_control: SearchAccessControlContext,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_with_options_internal(
            query_text,
            query_embedding,
            mode,
            options,
            SearchOutOfCoreExecutionContext {
                access_control: Some(&access_control),
                compressed_vector_search_mode: self.default_compressed_vector_search_mode(),
                vector_execution_options: VectorSearchExecutionOptions::default(),
            },
        )
    }

    /// Hydrates the named documents in request order.
    ///
    /// The request is all-or-nothing. Duplicate ids and an id the published
    /// projection does not contain (including a deleted one) are
    /// `HawDBError::Semantic`; more ids than
    /// `SearchOutOfCoreConfig.max_hydrated_documents` is
    /// `ResourceBudgetExceeded` with owner `search hydration by id`.
    pub fn hydrate_documents(
        &self,
        document_ids: &[String],
    ) -> Result<SearchOutOfCoreHydrationOutput> {
        self.hydrate_documents_with_overlay(None, document_ids)
    }

    #[doc(hidden)]
    pub fn hydrate_documents_with_overlay(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        document_ids: &[String],
    ) -> Result<SearchOutOfCoreHydrationOutput> {
        let requested = document_ids.iter().cloned().collect::<BTreeSet<_>>();
        // A repeated id is a malformed request, not storage damage.
        if requested.len() != document_ids.len() {
            return Err(HawDBError::Semantic(
                "search hydration document ids must be unique".to_string(),
            ));
        }
        if document_ids.len() > self.config.max_hydrated_documents.get() {
            return Err(hydrated_documents_refusal(
                "search hydration by id",
                document_ids.len(),
                self.config.max_hydrated_documents.get(),
                format!(
                    "search hydration by id requires {} documents, exceeding {}",
                    document_ids.len(),
                    self.config.max_hydrated_documents
                ),
            ));
        }
        let mut disk_requested = BTreeSet::new();
        for id in &requested {
            if let Some(entry) = overlay.and_then(|overlay| overlay.document(id)) {
                if entry.is_none() {
                    return Err(DocumentTargetRequest::ById
                        .unknown_document(id)
                        .expect("ById always produces an error"));
                }
            } else {
                disk_requested.insert(id.clone());
            }
        }
        let mut metrics = SearchOutOfCoreMetrics::default();
        let mut hydrated = if disk_requested.is_empty() {
            BTreeMap::new()
        } else {
            self.load_document_targets(&disk_requested, &mut metrics, DocumentTargetRequest::ById)?
        };
        let documents = document_ids
            .iter()
            .map(|id| {
                if let Some(doc) = overlay.and_then(|overlay| overlay.live_document(id)) {
                    return Ok(doc.clone());
                }
                hydrated
                    .remove(id)
                    .map(|target| target.document)
                    .ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "search document {id} was not found during bounded hydration"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        metrics.hydrated_documents = documents.len();
        Ok(SearchOutOfCoreHydrationOutput { documents, metrics })
    }

    /// Hydrates the named documents the published projection contains and
    /// reports the rest as missing, both in request order.
    ///
    /// Unlike [`Self::hydrate_documents`], an id the projection does not
    /// contain is not an error: an id that was never published and one hidden
    /// by deletion visibility are both reported in `missing_document_ids`.
    /// Duplicate ids are `HawDBError::Semantic`, and more ids than
    /// `SearchOutOfCoreConfig.max_hydrated_documents` is
    /// `ResourceBudgetExceeded` with owner `search lookup by id`. Absence is
    /// decided by the published document routes alone; an id they list whose
    /// document cannot be read or verified is still `HawDBError::Storage`.
    pub fn lookup_documents(
        &self,
        document_ids: &[String],
    ) -> Result<SearchOutOfCoreDocumentLookup> {
        self.lookup_documents_with_overlay(None, document_ids)
    }

    #[doc(hidden)]
    pub fn lookup_documents_with_overlay(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        document_ids: &[String],
    ) -> Result<SearchOutOfCoreDocumentLookup> {
        let requested = document_ids.iter().cloned().collect::<BTreeSet<_>>();
        // A repeated id is a malformed request, as in hydration by id.
        if requested.len() != document_ids.len() {
            return Err(HawDBError::Semantic(
                "search lookup document ids must be unique".to_string(),
            ));
        }
        if document_ids.len() > self.config.max_hydrated_documents.get() {
            return Err(hydrated_documents_refusal(
                "search lookup by id",
                document_ids.len(),
                self.config.max_hydrated_documents.get(),
                format!(
                    "search lookup by id requires {} documents, exceeding {}",
                    document_ids.len(),
                    self.config.max_hydrated_documents
                ),
            ));
        }
        let mut disk_requested = BTreeSet::new();
        for id in &requested {
            if overlay.and_then(|overlay| overlay.document(id)).is_none() {
                disk_requested.insert(id.clone());
            }
        }
        let mut metrics = SearchOutOfCoreMetrics::default();
        let mut found = if disk_requested.is_empty() {
            BTreeMap::new()
        } else {
            self.load_document_targets(
                &disk_requested,
                &mut metrics,
                DocumentTargetRequest::LookupById,
            )?
        };
        let mut documents = Vec::with_capacity(found.len());
        let mut missing_document_ids = Vec::new();
        for id in document_ids {
            if let Some(entry) = overlay.and_then(|overlay| overlay.document(id)) {
                match entry {
                    Some(doc) => documents.push(doc.clone()),
                    None => missing_document_ids.push(id.clone()),
                }
                continue;
            }
            match found.remove(id) {
                Some(target) => documents.push(target.document),
                None => missing_document_ids.push(id.clone()),
            }
        }
        metrics.hydrated_documents = documents.len();
        Ok(SearchOutOfCoreDocumentLookup {
            documents,
            missing_document_ids,
            metrics,
        })
    }

    /// Resolves the current content segment for each requested document.
    ///
    /// The input is a `BTreeSet` so mutation preparation receives a unique,
    /// deterministic document-id order. Resolution performs the same bounded
    /// physical hydration as serving, while retaining the manifest segment
    /// identity required for a segment-local replacement or delete.
    ///
    /// No production caller resolves mutation targets yet: segment-local
    /// delta writes route through [`Self::resolve_mutation_segment`]. Public
    /// hydration by id shares the loader under its own budget owner.
    #[cfg(test)]
    pub(crate) fn resolve_mutation_targets(
        &self,
        document_ids: &BTreeSet<String>,
    ) -> Result<SearchOutOfCoreMutationTargetOutput> {
        let mut metrics = SearchOutOfCoreMetrics::default();
        let targets = self.load_document_targets(
            document_ids,
            &mut metrics,
            DocumentTargetRequest::MutationTargets,
        )?;
        metrics.hydrated_documents = targets.len();
        Ok(SearchOutOfCoreMutationTargetOutput { targets, metrics })
    }

    /// Resolves the content segment that currently owns one document.
    ///
    /// This reads the lexical document-id index but does not hydrate the
    /// document payload. A caller that rebuilds the selected segment therefore
    /// pays for the segment stream exactly once.
    pub(crate) fn resolve_mutation_segment(&self, document_id: &str) -> Result<Option<u64>> {
        let Some(route) = self.segment_for_document(document_id)? else {
            return Ok(None);
        };
        let artifact = self.segments.get(route.artifact_index).ok_or_else(|| {
            HawDBError::Storage(format!(
                "search mutation target references unknown layer {}",
                route.artifact_index
            ))
        })?;
        Ok(Some(artifact.content_segment_id))
    }

    #[cfg(test)]
    fn visit_documents_in_order(
        &self,
        consumer: &mut dyn FnMut(SearchDocument) -> Result<()>,
    ) -> Result<SearchOutOfCoreMetrics> {
        let mut metrics = SearchOutOfCoreMetrics::default();
        for artifact in &self.segments {
            for segment in &artifact.descriptor.segments {
                for document in self.read_hydration_segment(artifact, segment, &mut metrics)? {
                    consumer(document)?;
                }
            }
        }
        Ok(metrics)
    }

    /// Scores and filters through the same path as full hits, without body hydration.
    pub fn search_candidates_with_options(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
    ) -> Result<SearchOutOfCoreOutput<SearchOutOfCoreCandidate>> {
        self.search_candidates_with_context(
            query_text,
            query_embedding,
            mode,
            options,
            Default::default(),
        )
    }

    /// Selects candidate output with the same ACL and vector execution controls.
    pub fn search_candidates_with_context(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: SearchOutOfCoreExecutionContext<'_>,
    ) -> Result<SearchOutOfCoreOutput<SearchOutOfCoreCandidate>> {
        self.search_with_materializer(
            None,
            query_text,
            query_embedding,
            mode,
            options,
            execution,
            |candidates, _context, metrics| {
                candidates
                    .iter()
                    .map(|candidate| {
                        let route = self.segment_for_document(&candidate.id)?.ok_or_else(|| {
                            HawDBError::Storage(
                                "ranked candidate has no visible content version".into(),
                            )
                        })?;
                        metrics.lexical_document_bytes_read = metrics
                            .lexical_document_bytes_read
                            .saturating_add(route.lexical_document_bytes_read);
                        metrics.lexical_document_block_reads =
                            metrics.lexical_document_block_reads.saturating_add(1);
                        Ok(SearchOutOfCoreCandidate {
                            scores: candidate.clone(),
                            generation: self.manifest.generation,
                            content_segment_id: self.segments[route.artifact_index]
                                .content_segment_id,
                        })
                    })
                    .collect()
            },
        )
    }

    /// Ranks exactly like the other search entry points, then materializes
    /// hits at the requested level. Use [`SearchHitHydration::ScoresOnly`]
    /// when only identifiers and scores are consumed.
    pub fn search_with_hydration(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: SearchOutOfCoreExecutionContext<'_>,
        hydration: SearchHitHydration,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_hits_with_overlay(
            None,
            query_text,
            query_embedding,
            mode,
            options,
            execution,
            hydration,
        )
    }

    fn search_with_options_internal<'execution>(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: impl Into<query_memory::Execution<'execution>>,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_hits_with_overlay(
            None,
            query_text,
            query_embedding,
            mode,
            options,
            execution,
            SearchHitHydration::Documents,
        )
    }

    #[cfg(test)]
    fn search_hits<'execution>(
        &self,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: impl Into<query_memory::Execution<'execution>>,
        hydration: SearchHitHydration,
    ) -> Result<SearchOutOfCoreOutput> {
        self.search_hits_with_overlay(
            None,
            query_text,
            query_embedding,
            mode,
            options,
            execution,
            hydration,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn search_hits_with_overlay<'execution>(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: impl Into<query_memory::Execution<'execution>>,
        hydration: SearchHitHydration,
    ) -> Result<SearchOutOfCoreOutput> {
        if options.limit > self.config.max_hydrated_documents.get() {
            return Err(hydrated_documents_refusal(
                "search hit hydration",
                options.limit,
                self.config.max_hydrated_documents.get(),
                format!(
                    "search hydration requested {} documents, exceeding {}",
                    options.limit, self.config.max_hydrated_documents
                ),
            ));
        }
        self.search_with_materializer(
            overlay,
            query_text,
            query_embedding,
            mode,
            options,
            execution,
            |candidates, context, metrics| {
                self.hydrate_hits(candidates, context, hydration, metrics)
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn search_with_materializer<'execution, H>(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: impl Into<query_memory::Execution<'execution>>,
        materialize: impl FnOnce(
            &[SearchScoredCandidate],
            HitHydrationContext<'_>,
            &mut SearchOutOfCoreMetrics,
        ) -> Result<Vec<H>>,
    ) -> Result<SearchOutOfCoreOutput<H>> {
        let (output, _, _) = self.search_with_materializer_and_typed_report(
            overlay,
            query_text,
            query_embedding,
            mode,
            options,
            execution,
            materialize,
        )?;
        Ok(output)
    }

    #[allow(clippy::too_many_arguments)]
    fn search_with_materializer_typed<'execution>(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: impl Into<query_memory::Execution<'execution>>,
        materialize: impl FnOnce(
            &[SearchScoredCandidate],
            HitHydrationContext<'_>,
            &mut SearchOutOfCoreMetrics,
        ) -> Result<Vec<SearchHit>>,
    ) -> Result<crate::TypedSearchOutOfCoreOutput> {
        let (output, typed_report, hybrid_plan_decision) = self
            .search_with_materializer_and_typed_report(
                overlay,
                query_text,
                query_embedding,
                mode,
                options,
                execution,
                materialize,
            )?;
        Ok(crate::TypedSearchOutOfCoreOutput::new(output, typed_report)
            .with_hybrid_vector_plan_decision(hybrid_plan_decision))
    }

    #[allow(clippy::too_many_arguments)]
    fn search_with_materializer_and_typed_report<'execution, H>(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        query_text: &str,
        query_embedding: Option<&[f32]>,
        mode: SearchMode,
        options: SearchQueryOptions,
        execution: impl Into<query_memory::Execution<'execution>>,
        materialize: impl FnOnce(
            &[SearchScoredCandidate],
            HitHydrationContext<'_>,
            &mut SearchOutOfCoreMetrics,
        ) -> Result<Vec<H>>,
    ) -> Result<(
        SearchOutOfCoreOutput<H>,
        crate::TypedSearchPredicateReport,
        Option<crate::HybridVectorPlanDecision>,
    )> {
        let query_memory::Execution {
            base: execution,
            query,
            immutable_freshness,
            scratch,
            output,
            typed_predicates,
            shared_eligibility,
        } = execution.into();
        let empty_typed = hawdb_optimizer_predicate::TypedSearchPredicateSet::empty();
        let typed_predicates = typed_predicates.unwrap_or(&empty_typed);
        let output_memory = query_output::Memory(output);
        // Native results require working admission. An ordinary admitted read
        // charges working memory while its caller owns the result budget.
        if output.is_some() && query.is_none() {
            return Err(HawDBError::Execution(
                "native query requires paired working and result admission".into(),
            ));
        }
        let SearchOutOfCoreExecutionContext {
            access_control,
            compressed_vector_search_mode,
            mut vector_execution_options,
        } = execution;
        // A per-query beam wins; otherwise the reader's configured default.
        vector_execution_options
            .navigation_beam
            .get_or_insert(self.config.default_navigation_beam);
        let task_context = vector_execution_options.task_context;
        if let Some(task_context) = task_context {
            task_context
                .checkpoint()
                .map_err(HawDBError::RuntimeTaskStopped)?;
        }
        if access_control.is_some() {
            self.runtime_capabilities
                .require(RuntimeCapability::AccessControl)?;
        }
        self.require_search_capabilities(mode)?;
        let page_score_limit = options
            .offset
            .checked_add(options.limit)
            .ok_or_else(|| HawDBError::Semantic("search offset and limit overflow".to_string()))?;
        let max_score_entries = self.config.max_score_entries.get();
        if page_score_limit > max_score_entries {
            return Err(score_entries_refusal(
                "search page window",
                page_score_limit,
                0,
                max_score_entries,
                hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxScoreEntries,
                format!(
                    "search page window requires {page_score_limit} score entries, exceeding {max_score_entries}"
                ),
            ));
        }
        if let Some(window) = options
            .rank_window
            .filter(|window| *window > max_score_entries)
        {
            return Err(score_entries_refusal(
                "search rank window",
                window,
                0,
                max_score_entries,
                hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxScoreEntries,
                format!(
                    "search rank window exceeds the admitted {max_score_entries} score entries"
                ),
            ));
        }

        let metadata_filters = match access_control {
            Some(access_control) => access_control.effective_query_filters(&options)?,
            None => output_memory.map(&options.metadata_filters)?,
        };
        let policy_epoch = access_control
            .map(|access_control| access_control.policy_epoch)
            .or(options.policy_epoch);
        let overlay = overlay.filter(|overlay| !overlay.is_empty());
        let total_document_count = self.effective_document_count(overlay);
        let effective_embedding_dimension = self
            .manifest
            .embedding_dimension
            .or_else(|| overlay.and_then(SearchOutOfCoreDeltaOverlay::embedding_dimension));
        let effective_source_epoch = overlay
            .and_then(SearchOutOfCoreDeltaOverlay::source_graph_commit_epoch)
            .or(self.manifest.source_graph_commit_epoch);
        let mut normalized_terms = self.query_terms(query_text, query)?;
        let term_selection = (mode != SearchMode::Vector)
            .then(|| {
                self.select_query_terms_with_overlay(&mut normalized_terms.values, query, overlay)
            })
            .transpose()?
            .filter(|selection| selection.reduced());
        let query_terms = &normalized_terms.values;
        let mut predicate_pushdown = query_memory::Predicates::new(&metadata_filters, query)?;
        let mut typed_report = crate::TypedSearchPredicateReport::for_predicates(typed_predicates);
        predicate_pushdown.report.parse_error =
            output_memory.optional(predicate_pushdown.report.parse_error.as_deref())?;
        let mut metrics = SearchOutOfCoreMetrics::default();
        let (candidate_set, allowed_overlay_ids, filtered_document_count) = if let Some(shared) =
            shared_eligibility
        {
            self.validate_shared_eligibility_fence(
                shared,
                overlay,
                policy_epoch,
                &metadata_filters,
                typed_predicates,
            )?;
            shared.record_reuse();
            predicate_pushdown.report.segment_count = self
                .segments
                .iter()
                .map(|segment| segment.descriptor.segments.len())
                .sum();
            predicate_pushdown
                .report
                .segment_pruning_candidate_document_count = self.manifest.document_count;
            predicate_pushdown.report.persisted_segment_descriptor_used = true;
            match &shared.backing {
                crate::candidate_evidence::SharedEligibilityBacking::All(count) => {
                    (CandidateSet::All(*count), None, *count)
                }
                crate::candidate_evidence::SharedEligibilityBacking::OutOfCore {
                    blocks,
                    overlay_ids,
                    base_cardinality,
                    total_cardinality,
                } => (
                    CandidateSet::Shared {
                        blocks: blocks.as_slice(),
                        cardinality: *base_cardinality,
                    },
                    Some(overlay_ids.as_slice()),
                    *total_cardinality,
                ),
                crate::candidate_evidence::SharedEligibilityBacking::Resident { .. } => {
                    return Err(HawDBError::Execution(
                            "shared search eligibility was prepared on a resident projection and cannot be used on an out-of-core projection".into(),
                        ));
                }
            }
        } else {
            let candidate_set = self.build_candidate_set_typed(
                candidate_set::CandidateFilter {
                    predicates: &predicate_pushdown.predicates,
                    typed_predicates: Some(typed_predicates),
                    eligible: None,
                    overlay,
                },
                &mut predicate_pushdown.report,
                &mut typed_report,
                &mut metrics,
                query,
                scratch,
                output_memory,
            )?;
            let filtered = match &candidate_set {
                CandidateSet::All(count) => *count,
                CandidateSet::Spilled(_) | CandidateSet::Shared { .. } => candidate_set
                    .cardinality()
                    .saturating_add(overlay.map_or(0, |overlay| {
                        overlay.matching_predicates_count(
                            &predicate_pushdown.predicates,
                            typed_predicates,
                            &mut typed_report.malformed_typed_metadata_count,
                        )
                    })),
            };
            (candidate_set, None, filtered)
        };
        if !typed_predicates.is_empty() || typed_predicates.is_unsatisfiable() {
            let typed_count = typed_predicates.predicates().len();
            predicate_pushdown.report.input_predicate_count = predicate_pushdown
                .report
                .input_predicate_count
                .saturating_add(typed_count);
            predicate_pushdown.report.pushed_predicate_count = predicate_pushdown
                .report
                .pushed_predicate_count
                .saturating_add(typed_count);
            predicate_pushdown.report.unsatisfiable |= typed_predicates.is_unsatisfiable();
        }
        let candidate_report = SearchCandidateSetReport {
            id_space: output_memory.text("search_projection_document_id")?,
            representation: output_memory.text(candidate_set.representation())?,
            cardinality: filtered_document_count,
            exact: true,
            snapshot_source_graph_commit_epoch: effective_source_epoch,
            policy_epoch,
            filtered_out_count: total_document_count.saturating_sub(filtered_document_count),
            metadata_filters: output_memory.map(&options.metadata_filters)?,
            metadata_predicate_pushdown: predicate_pushdown.report,
        };

        let text_available = !query_terms.is_empty();
        let (mut text_fallback_reason_codes, mut text_fallback_reasons) =
            if !text_available && mode != SearchMode::Vector {
                (
                    output_memory.codes(&[SearchFallbackReasonCode::TextQueryEmpty])?,
                    output_memory.one_text("query text produced no searchable terms")?,
                )
            } else {
                (Vec::new(), Vec::new())
            };
        if let Some(selection) = term_selection {
            output_memory.push(
                &mut text_fallback_reason_codes,
                SearchFallbackReasonCode::TextQueryTermsReduced,
            )?;
            let reason = output_memory.format(format_args!("{selection}"))?;
            output_memory.push(&mut text_fallback_reasons, reason)?;
        }

        let mut vector_fallback_reason_codes = Vec::new();
        let mut vector_fallback_reasons = Vec::new();
        let vector_available = match (query_embedding, effective_embedding_dimension) {
            (Some(vector), Some(dimension)) if vector.len() == dimension => true,
            (Some(vector), Some(dimension)) => {
                output_memory.push(
                    &mut vector_fallback_reason_codes,
                    SearchFallbackReasonCode::VectorDimensionMismatch,
                )?;
                let reason = output_memory.format(format_args!(
                    "query embedding dimension {} does not match index dimension {dimension}",
                    vector.len()
                ))?;
                output_memory.push(&mut vector_fallback_reasons, reason)?;
                false
            }
            (Some(_), None) => {
                output_memory.push(
                    &mut vector_fallback_reason_codes,
                    SearchFallbackReasonCode::VectorIndexEmpty,
                )?;
                let reason = output_memory.text("index has no vector rows")?;
                output_memory.push(&mut vector_fallback_reasons, reason)?;
                false
            }
            (None, _) => {
                if mode != SearchMode::Text {
                    output_memory.push(
                        &mut vector_fallback_reason_codes,
                        SearchFallbackReasonCode::QueryEmbeddingMissing,
                    )?;
                    let reason = output_memory.text("query embedding not provided")?;
                    output_memory.push(&mut vector_fallback_reasons, reason)?;
                }
                false
            }
        };

        let retained_text_limit = match mode {
            SearchMode::Text => Some(page_score_limit),
            SearchMode::Hybrid => options.rank_window,
            SearchMode::Vector => Some(0),
        };
        let text = if text_available && mode != SearchMode::Vector {
            Some(self.query_text_scores_with_overlay(
                query_terms,
                retained_text_limit,
                mode == SearchMode::Hybrid,
                &candidate_set,
                &predicate_pushdown.predicates,
                typed_predicates,
                overlay,
                allowed_overlay_ids,
                &mut metrics,
                query,
            )?)
        } else {
            None
        };
        let empty_scores = BTreeMap::new();
        let (
            text_scores,
            text_matching_count,
            lexical_postings_visited,
            lexical_bytes_read,
            lexical_blocks_skipped,
        ) = match &text {
            Some(scores) => (
                &scores.values,
                scores.matching_count,
                scores.postings_visited,
                scores.bytes_read,
                scores.blocks_skipped,
            ),
            None => (&empty_scores, 0, 0, 0, 0),
        };

        let retained_vector_limit = match mode {
            SearchMode::Vector => Some(page_score_limit),
            SearchMode::Hybrid => options.rank_window,
            SearchMode::Text => Some(0),
        };
        let vector_scan = if vector_available && mode != SearchMode::Text {
            self.scan_vector_scores(
                query_embedding.expect("vector availability requires an embedding"),
                &candidate_set,
                retained_vector_limit,
                vector_serving::ScanOptions {
                    compressed: compressed_vector_search_mode,
                    execution: vector_execution_options,
                    #[cfg(feature = "vector-search")]
                    candidate_window: options.rank_window,
                    query,
                    overlay,
                    allowed_overlay_ids,
                    predicates: &predicate_pushdown.predicates,
                    typed_predicates,
                },
                &mut metrics,
            )?
        } else {
            VectorScoreScan::default()
        };
        let vector_fallback_reason_codes = output_memory.combine(
            &vector_fallback_reason_codes,
            &vector_scan.fallback_reason_codes,
        )?;
        let vector_fallback_reasons = output_memory
            .combine_strings(&vector_fallback_reasons, &vector_scan.fallback_reasons)?;
        let vector_scores = &vector_scan.scores;

        let vector_ranks = query_ranking::Ranks::new(vector_scores, query)?;
        let text_ranks = query_ranking::Ranks::new(text_scores, query)?;
        let vector_window_ranks = vector_ranks.window(options.rank_window, query)?;
        let text_window_ranks = text_ranks.window(options.rank_window, query)?;
        let fallback_reason_codes =
            output_memory.combine(&vector_fallback_reason_codes, &text_fallback_reason_codes)?;
        let fallback_reasons =
            output_memory.combine_strings(&vector_fallback_reasons, &text_fallback_reasons)?;

        let mut retrievers = output_memory.vec(2)?;
        retrievers.push(SearchRetrieverReport {
            name: output_memory.text("vector")?,
            backend: output_memory.text(&vector_scan.backend)?,
            backend_selection_reason: None,
            estimated_raw_vector_bytes: effective_embedding_dimension.map(|dimension| {
                (dimension as u64)
                    .saturating_mul(std::mem::size_of::<f32>() as u64)
                    .saturating_mul(filtered_document_count as u64)
            }),
            filter_selectivity_per_million: None,
            available: vector_available && mode != SearchMode::Text,
            input_candidate_set: output_memory.candidate(&candidate_report)?,
            candidate_score_source: output_memory.text(
                if vector_available && mode != SearchMode::Text {
                    vector_scan.candidate_score_source.as_str()
                } else {
                    "none"
                },
            )?,
            final_score_source: output_memory.text(
                if vector_available && mode != SearchMode::Text {
                    "raw_vector"
                } else {
                    "none"
                },
            )?,
            generated_candidate_count: vector_scan.generated_candidate_count,
            candidate_scan_rounds: vector_scan
                .candidate_scan_rounds
                .max(vector_scan.segment_scan_count),
            descriptor_pruned_count: candidate_report
                .metadata_predicate_pushdown
                .segment_pruned_document_count,
            scalar_filtered_count: candidate_report.filtered_out_count.saturating_sub(
                candidate_report
                    .metadata_predicate_pushdown
                    .segment_pruned_document_count,
            ),
            residual_filtered_count: 0,
            reranked_candidate_count: vector_scan.reranked_candidate_count,
            raw_vector_bytes_read: metrics.vector_bytes_read,
            candidate_scan_kernel: output_memory
                .optional(vector_scan.candidate_scan_kernel.as_deref())?,
            candidate_scan_worker_count: vector_scan.candidate_scan_worker_count,
            candidate_scan_segment_count: vector_scan.candidate_scan_segment_count,
            candidate_scan_scanned_segment_count: vector_scan.candidate_scan_scanned_segment_count,
            candidate_scan_scored_document_count: vector_scan.candidate_scan_scored_document_count,
            candidate_scan_filtered_document_count: vector_scan
                .candidate_scan_filtered_document_count,
            candidate_scan_scanned_block_count: vector_scan.candidate_scan_scanned_block_count,
            candidate_scan_skipped_block_count: vector_scan.candidate_scan_skipped_block_count,
            candidate_scan_adaptive_exact_scan_count: vector_scan
                .candidate_scan_adaptive_exact_scan_count,
            candidate_scan_payload_bytes_read: vector_scan.candidate_scan_payload_bytes_read,
            candidate_scan_admitted_working_bytes: vector_scan
                .candidate_scan_admitted_working_bytes,
            posting_bytes_read: 0,
            candidate_postings_visited: 0,
            candidate_blocks_skipped: 0,
            segmented_lexical_projection_used: false,
            index_covered_document_count: vector_scan.vector_document_count,
            index_candidate_document_count: vector_scan.vector_document_count,
            index_coverage_complete: true,
            candidate_count: vector_scan.matching_count,
            candidate_set: output_memory.retriever_set(
                vector_window_ranks.len(),
                self.manifest.source_graph_commit_epoch,
                policy_epoch,
            )?,
            fallback_reason_codes: output_memory.codes(&vector_fallback_reason_codes)?,
            fallback_reasons: output_memory.strings(&vector_fallback_reasons)?,
            candidate_top_ids: Vec::new(),
            top_hit_ids: output_memory.top_ids(&vector_window_ranks, options.limit)?,
            top_candidates: output_memory.top_candidates(
                &vector_window_ranks,
                vector_scores,
                options.limit,
            )?,
        });
        retrievers.push(SearchRetrieverReport {
            name: output_memory.text("text")?,
            backend: output_memory.text("segmented_bm25_text")?,
            backend_selection_reason: None,
            estimated_raw_vector_bytes: None,
            filter_selectivity_per_million: None,
            available: text_available && mode != SearchMode::Vector,
            input_candidate_set: output_memory.candidate(&candidate_report)?,
            candidate_score_source: output_memory.text(
                if text_available && mode != SearchMode::Vector {
                    "segmented_bm25"
                } else {
                    "none"
                },
            )?,
            final_score_source: output_memory.text(
                if text_available && mode != SearchMode::Vector {
                    "segmented_bm25"
                } else {
                    "none"
                },
            )?,
            generated_candidate_count: text_matching_count,
            candidate_scan_rounds: 0,
            descriptor_pruned_count: candidate_report
                .metadata_predicate_pushdown
                .segment_pruned_document_count,
            scalar_filtered_count: candidate_report.filtered_out_count.saturating_sub(
                candidate_report
                    .metadata_predicate_pushdown
                    .segment_pruned_document_count,
            ),
            residual_filtered_count: 0,
            reranked_candidate_count: 0,
            raw_vector_bytes_read: 0,
            candidate_scan_kernel: None,
            candidate_scan_worker_count: 0,
            candidate_scan_segment_count: 0,
            candidate_scan_scanned_segment_count: 0,
            candidate_scan_scored_document_count: 0,
            candidate_scan_filtered_document_count: 0,
            candidate_scan_scanned_block_count: 0,
            candidate_scan_skipped_block_count: 0,
            candidate_scan_adaptive_exact_scan_count: 0,
            candidate_scan_payload_bytes_read: 0,
            candidate_scan_admitted_working_bytes: 0,
            posting_bytes_read: lexical_bytes_read,
            candidate_postings_visited: lexical_postings_visited,
            candidate_blocks_skipped: lexical_blocks_skipped,
            segmented_lexical_projection_used: true,
            index_covered_document_count: 0,
            index_candidate_document_count: 0,
            index_coverage_complete: true,
            candidate_count: text_matching_count,
            candidate_set: output_memory.retriever_set(
                text_window_ranks.len(),
                self.manifest.source_graph_commit_epoch,
                policy_epoch,
            )?,
            fallback_reason_codes: text_fallback_reason_codes,
            fallback_reasons: text_fallback_reasons,
            candidate_top_ids: Vec::new(),
            top_hit_ids: output_memory.top_ids(&text_window_ranks, options.limit)?,
            top_candidates: output_memory.top_candidates(
                &text_window_ranks,
                text_scores,
                options.limit,
            )?,
        });

        for retriever in &mut retrievers {
            if retriever.name == "vector" {
                for candidate in &mut retriever.top_candidates {
                    candidate.score = self.vector_scoring().exposed(candidate.score);
                }
            }
        }
        let mut scored_candidates = query_ranking::Candidates::new(
            query_ranking::Inputs {
                vector_scores,
                text_scores,
                vector_ranks: &vector_ranks,
                text_ranks: &text_ranks,
                vector_window: &vector_window_ranks,
                text_window: &text_window_ranks,
                mode,
                weights: options.fusion_weights,
            },
            query,
        )?;
        let total_hits = match mode {
            SearchMode::Text => text_matching_count,
            SearchMode::Vector => vector_scan.matching_count,
            SearchMode::Hybrid => scored_candidates.values.len(),
        };
        let page_end = options.offset.saturating_add(options.limit);
        let truncated = total_hits > page_end;
        scored_candidates.page(options.offset, options.limit)?;
        for candidate in &mut scored_candidates.values {
            candidate.vector_score = self.vector_scoring().exposed(candidate.vector_score);
            if mode == SearchMode::Vector {
                candidate.score = candidate.vector_score;
            }
        }
        let page_candidates = &scored_candidates.values;
        let mut projection_freshness = if immutable_freshness {
            // Born construction checked the actual native directory. Saved
            // paths and later unrelated marker files cannot redirect this view.
            output_memory.immutable_freshness(self)?
        } else if output.is_some() {
            output_memory.freshness(&self.projection_freshness_with_overlay(overlay))?
        } else {
            self.projection_freshness_with_overlay(overlay)
        };
        if immutable_freshness && let Some(overlay) = overlay {
            projection_freshness.document_count = total_document_count;
            projection_freshness.has_uncheckpointed_changes = true;
            if let Some(epoch) = overlay.source_graph_commit_epoch() {
                projection_freshness.source_graph_commit_epoch = Some(epoch);
            }
            if projection_freshness.embedding_dimension.is_none() {
                projection_freshness.embedding_dimension = overlay.embedding_dimension();
            }
        }
        let hydration = HitHydrationContext {
            overlay,
            query_terms,
            query_embedding,
            mode,
            fallback_reason_codes: &fallback_reason_codes,
            fallback_reasons: &fallback_reasons,
            projection_freshness: &projection_freshness,
            query,
            output_memory,
        };
        let hits = materialize(page_candidates, hydration, &mut metrics)?;

        let truncation_reasons = if truncated && options.offset > 0 {
            let reason = output_memory.format(format_args!(
                "offset {} limit {} returned from {total_hits} matching hits",
                options.offset, options.limit
            ))?;
            output_memory.one_owned(reason)?
        } else if truncated {
            let reason = output_memory.format(format_args!(
                "limit {} returned from {total_hits} matching hits",
                options.limit
            ))?;
            output_memory.one_owned(reason)?
        } else {
            Vec::new()
        };
        let truncation_reason_codes = if truncated {
            output_memory.codes(&[SearchTruncationReasonCode::LimitExceeded])?
        } else {
            Vec::new()
        };
        let empty_state = query_output::report::Empty {
            empty: hits.is_empty(),
            documents: total_document_count,
            filtered: filtered_document_count,
            total: total_hits,
            page: SearchPageWindow {
                offset: options.offset,
                limit: options.limit,
            },
        };
        let empty_reasons =
            output_memory.empty_reasons(empty_state, &truncation_reasons, &fallback_reasons)?;
        let empty_reason_codes = output_memory.empty_codes(empty_state)?;
        if let Some(query) = query {
            query.checkpoint()?;
        }
        let hybrid_plan_decision = vector_scan.hybrid_plan_decision;
        Ok((
            SearchOutOfCoreOutput {
                result: SearchResultSet {
                    hits,
                    total_hits,
                    limit: options.limit,
                    offset: options.offset,
                    truncated,
                    truncation_reason_codes,
                    truncation_reasons,
                    empty_reason_codes,
                    empty_reasons,
                    fallback_reason_codes,
                    fallback_reasons,
                    retrievers,
                    candidate_set: candidate_report,
                    rank_window: options.rank_window,
                    fusion_weights: options.fusion_weights,
                    document_count: total_document_count,
                    filtered_document_count,
                    projection_freshness,
                },
                metrics,
            },
            typed_report,
            hybrid_plan_decision,
        ))
    }

    fn hydrate_hits(
        &self,
        candidates: &[SearchScoredCandidate],
        context: HitHydrationContext<'_>,
        level: SearchHitHydration,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<Vec<SearchHit>> {
        if candidates.len() > self.config.max_hydrated_documents.get() {
            return Err(hydrated_documents_refusal(
                "search hit hydration",
                candidates.len(),
                self.config.max_hydrated_documents.get(),
                format!(
                    "search hydration requires {} documents, exceeding {}",
                    candidates.len(),
                    self.config.max_hydrated_documents
                ),
            ));
        }
        if level == SearchHitHydration::ScoresOnly {
            return self.score_only_hits(candidates, &context);
        }
        // Reported vector scores must equal the ranking scores' metric.
        let metric = self.vector_metric()?;
        // Matched spans are the only hit fields that need the stored body.
        let matches = level == SearchHitHydration::Documents && !context.query_terms.is_empty();
        // Vector-only candidates and hybrid candidates already ranked/scored by
        // the vector retriever already hold their exact exposed `vector_score`.
        // Only hybrid hits with no vector score yet need stored embeddings to
        // fill in their reported vector score.
        let candidate_needs_embedding = |candidate: &SearchScoredCandidate| {
            context.mode != SearchMode::Text
                && candidate.vector_rank.is_none()
                && candidate.vector_score == 0.0
        };
        let needs_any_embedding = candidates.iter().any(candidate_needs_embedding);
        let disk_candidates = match context.overlay {
            Some(overlay) => select_disk_candidates(candidates, |id| overlay.is_superseded(id)),
            None => std::borrow::Cow::Borrowed(candidates),
        };
        let mut hydrated = if disk_candidates.is_empty() {
            HydratedHits::Empty
        } else if !matches {
            HydratedHits::Sidecars(hydration::sidecar::load(
                self,
                &disk_candidates,
                metrics,
                context.query,
                context.mode,
            )?)
        } else {
            HydratedHits::Documents(hydration::query::Loaded::new(
                self,
                &disk_candidates,
                metrics,
                context.query,
                needs_any_embedding,
            )?)
        };
        let raw_vector_dropped = self.manifest.vector_quantization.drops_raw_vectors();
        let query_scorer = if needs_any_embedding {
            context
                .query_embedding
                .map(|query| {
                    VectorRelevanceQuery::with_work(query, metric, || {
                        context.query.map_or(Ok(()), |query| query.checkpoint())
                    })
                })
                .transpose()?
                .map(|scorer| scorer.with_scoring(self.vector_scoring()))
        } else {
            None
        };
        let mut hits = context.output_memory.vec(candidates.len())?;
        let mut matched_span_count = 0usize;
        let mut matched_span_bytes = 0u64;
        for candidate in candidates {
            let owned_doc;
            let owned_embedding;
            let (
                embedding,
                doc_for_matches,
                owned_id,
                owned_kind,
                owned_external_id,
                owned_source_id,
                kind_opt,
                external_id_opt,
                source_id_opt,
            ) = if let Some(doc) = context
                .overlay
                .and_then(|overlay| overlay.live_document(&candidate.id))
            {
                (
                    doc.embedding.as_deref(),
                    Some(doc),
                    None,
                    None,
                    None,
                    None,
                    doc.metadata.get("kind").map(String::as_str),
                    doc.metadata.get("external_id").map(String::as_str),
                    doc.metadata.get("source_id").map(String::as_str),
                )
            } else {
                let disk_hit = hydrated.remove(&candidate.id).ok_or_else(|| {
                    HawDBError::Storage(format!(
                        "search candidate {} was not found during late hydration",
                        candidate.id
                    ))
                })?;
                match disk_hit {
                    HydratedHit::Document(doc) => {
                        owned_doc = doc;
                        (
                            owned_doc.embedding.as_deref(),
                            Some(&*owned_doc),
                            None,
                            None,
                            None,
                            None,
                            owned_doc.metadata.get("kind").map(String::as_str),
                            owned_doc.metadata.get("external_id").map(String::as_str),
                            owned_doc.metadata.get("source_id").map(String::as_str),
                        )
                    }
                    HydratedHit::Sidecar(hit) => {
                        debug_assert_eq!(hit.id, candidate.id);
                        owned_embedding = hit.embedding;
                        (
                            owned_embedding.as_deref(),
                            None,
                            Some(hit.id),
                            hit.kind,
                            hit.external_id,
                            hit.source_id,
                            None,
                            None,
                            None,
                        )
                    }
                }
            };
            let vector_score = if context.mode == SearchMode::Text {
                0.0
            } else if !candidate_needs_embedding(candidate) {
                candidate.vector_score
            } else if let Some(embedding) = embedding {
                let raw_score = context
                    .query_embedding
                    .filter(|query| !embedding.is_empty() && query.len() == embedding.len())
                    .and_then(|_| query_scorer.as_ref()?.score(embedding))
                    .filter(|score| *score > 0.0)
                    .unwrap_or(0.0);
                self.vector_scoring().exposed(raw_score)
            } else if raw_vector_dropped {
                #[cfg(feature = "vector-search")]
                let exposed = context
                    .query_embedding
                    .and_then(|query| {
                        self.score_quantized_candidate_by_id(
                            &candidate.id,
                            query,
                            metric,
                            context.query.map(|q| q.task),
                        )
                        .transpose()
                    })
                    .transpose()?
                    .unwrap_or(0.0);
                #[cfg(not(feature = "vector-search"))]
                let exposed = 0.0;
                exposed
            } else {
                0.0
            };
            let (matched_terms, matched_spans) = if let Some(document) = doc_for_matches {
                let matched = context.output_memory.matches_with_term_limit(
                    if matches {
                        context.query_terms
                    } else {
                        &NO_TERMS
                    },
                    document,
                    &self.analyzer_lexicon,
                    query_output::matches::Limits {
                        count: self
                            .config
                            .max_matched_spans
                            .get()
                            .saturating_sub(matched_span_count),
                        bytes: self.config.max_matched_span_bytes.get(),
                        used: matched_span_bytes,
                    },
                    self.lexical_term_policy.skip_term_bytes_above(),
                )?;
                (matched.terms, matched.spans)
            } else {
                debug_assert!(!matches);
                (Vec::new(), Vec::new())
            };
            matched_span_count = matched_span_count.saturating_add(matched_spans.len());
            matched_span_bytes = matched_span_bytes.saturating_add(
                matched_spans
                    .iter()
                    .map(matched_span_bytes_for)
                    .sum::<u64>(),
            );
            hits.push(SearchHit {
                id: match owned_id {
                    Some(id) => context.output_memory.owned_text(id)?,
                    None => context.output_memory.text(&candidate.id)?,
                },
                score: candidate.score,
                vector_score,
                text_score: candidate.text_score,
                rrf_score: candidate.rrf_score,
                vector_rrf_score: candidate.vector_rrf_score,
                text_rrf_score: candidate.text_rrf_score,
                vector_rank: candidate.vector_rank,
                text_rank: candidate.text_rank,
                kind: if owned_kind.is_some() {
                    context.output_memory.owned_optional(owned_kind)?
                } else {
                    context.output_memory.optional(kind_opt)?
                },
                external_id: if owned_external_id.is_some() {
                    context.output_memory.owned_optional(owned_external_id)?
                } else {
                    context.output_memory.optional(external_id_opt)?
                },
                source_id: if owned_source_id.is_some() {
                    context.output_memory.owned_optional(owned_source_id)?
                } else {
                    context.output_memory.optional(source_id_opt)?
                },
                matched_terms,
                matched_spans,
                fallback_reason_codes: context
                    .output_memory
                    .codes(context.fallback_reason_codes)?,
                fallback_reasons: context.output_memory.strings(context.fallback_reasons)?,
                projection_freshness: context
                    .output_memory
                    .freshness(context.projection_freshness)?,
            });
        }
        metrics.hydrated_documents = hits.len();
        Ok(hits)
    }

    #[cfg(feature = "vector-search")]
    fn score_quantized_candidate_by_id(
        &self,
        id: &str,
        query_embedding: &[f32],
        metric: hawdb_core::VectorDistance,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Option<f64>> {
        let default_task = hawdb_core::RuntimeTaskContext::default();
        let active_task = task.unwrap_or(&default_task);
        let memory = crate::build_memory::BuildMemory::new(active_task)?;
        for artifact in &self.segments {
            if !self.visibility.is_visible(artifact.content_segment_id, id) {
                continue;
            }
            let Some(segment) = descriptor_segment_for_document(&artifact.descriptor.segments, id)
            else {
                continue;
            };
            let Some(projection) = artifact.rabitq_projection.as_ref() else {
                return Ok(None);
            };
            let (vec_index, _) = artifact.open_external_vector_index(
                segment,
                self.manifest.embedding_dimension,
                &memory,
                active_task,
            )?;
            let Some(ordinal) = vec_index.lookup_ordinal(id)? else {
                return Ok(None);
            };
            let Some(raw_proj_score) = projection
                .score_quantized_id(query_embedding, ordinal)
                .map_err(|err| {
                    crate::rabitq_projection::map_projection_error(err, "hybrid RaBitQ score")
                })?
            else {
                return Ok(None);
            };
            let Some(ranking_score) = vector_serving::quantized_projection_score(
                self.vector_scoring(),
                metric,
                raw_proj_score,
                vector_serving::RerankScore::Relevance,
            ) else {
                return Ok(None);
            };
            return Ok(Some(self.vector_scoring().exposed(ranking_score)));
        }
        Ok(None)
    }

    fn score_only_hits(
        &self,
        candidates: &[SearchScoredCandidate],
        context: &HitHydrationContext<'_>,
    ) -> Result<Vec<SearchHit>> {
        let mut hits = context.output_memory.vec(candidates.len())?;
        for candidate in candidates {
            if let Some(query) = context.query {
                query.checkpoint()?;
            }
            hits.push(SearchHit {
                id: context.output_memory.text(&candidate.id)?,
                score: candidate.score,
                vector_score: candidate.vector_score,
                text_score: candidate.text_score,
                rrf_score: candidate.rrf_score,
                vector_rrf_score: candidate.vector_rrf_score,
                text_rrf_score: candidate.text_rrf_score,
                vector_rank: candidate.vector_rank,
                text_rank: candidate.text_rank,
                kind: None,
                external_id: None,
                source_id: None,
                matched_terms: Vec::new(),
                matched_spans: Vec::new(),
                fallback_reason_codes: context
                    .output_memory
                    .codes(context.fallback_reason_codes)?,
                fallback_reasons: context.output_memory.strings(context.fallback_reasons)?,
                projection_freshness: context
                    .output_memory
                    .freshness(context.projection_freshness)?,
            });
        }
        Ok(hits)
    }

    fn load_documents(
        &self,
        document_ids: &BTreeSet<String>,
        metrics: &mut SearchOutOfCoreMetrics,
        embeddings: bool,
    ) -> Result<BTreeMap<String, SearchDocument>> {
        Ok(self
            .load_document_targets(
                document_ids,
                metrics,
                if embeddings {
                    DocumentTargetRequest::SearchHits
                } else {
                    DocumentTargetRequest::TextHits
                },
            )?
            .into_iter()
            .map(|(id, target)| (id, target.document))
            .collect())
    }

    fn load_document_targets(
        &self,
        document_ids: &BTreeSet<String>,
        metrics: &mut SearchOutOfCoreMetrics,
        request: DocumentTargetRequest,
    ) -> Result<BTreeMap<String, SearchOutOfCoreMutationTarget>> {
        let operation = request.operation();
        if document_ids.len() > self.config.max_hydrated_documents.get() {
            return Err(hydrated_documents_refusal(
                &format!("search {operation}"),
                document_ids.len(),
                self.config.max_hydrated_documents.get(),
                format!(
                    "search {operation} requires {} documents, exceeding {}",
                    document_ids.len(),
                    self.config.max_hydrated_documents
                ),
            ));
        }
        let mut segment_documents = BTreeMap::<(usize, u64), BTreeSet<String>>::new();
        // Every id with a visible route must load, whoever asked for it.
        let mut routed_documents = 0usize;
        let ids = document_ids.iter().map(String::as_str).collect::<Vec<_>>();
        let routes = self.segments_for_documents_with_context(&ids, None, metrics)?;
        for (id, route) in document_ids.iter().zip(&routes.routes) {
            let Some((artifact_index, segment)) = route else {
                match request.unknown_document(id) {
                    Some(error) => return Err(error),
                    None => continue,
                }
            };
            routed_documents += 1;
            segment_documents
                .entry((*artifact_index, segment.segment_id))
                .or_default()
                .insert(id.clone());
        }
        drop(routes);
        let mut targets = BTreeMap::<String, SearchOutOfCoreMutationTarget>::new();
        let mut hydrated_bytes = 0u64;
        for ((layer, segment_id), ids) in segment_documents {
            let artifact = self.segments.get(layer).ok_or_else(|| {
                HawDBError::Storage(format!(
                    "search {operation} references unknown layer {layer}"
                ))
            })?;
            let segment = self
                .segments
                .get(layer)
                .expect("layer was checked above")
                .descriptor
                .segments
                .get(segment_id as usize)
                .filter(|segment| segment.segment_id == segment_id)
                .ok_or_else(|| {
                    HawDBError::Storage(format!(
                        "search {operation} references unknown segment {segment_id}"
                    ))
                })?;
            let (documents, bytes) = artifact.read_selected_hydration_segment(
                &self.config,
                segment,
                hydration::Wanted {
                    ids: &ids,
                    embeddings: request.embeddings(),
                },
                hydrated_bytes,
                metrics,
                &self.content_cache,
            )?;
            // One count, the selection's, carries the budget across segments
            // and into the metric; it equals the selected documents' size.
            debug_assert_eq!(
                documents.iter().map(search_document_bytes).sum::<u64>(),
                bytes
            );
            hydrated_bytes = hydrated_bytes.checked_add(bytes).ok_or_else(|| {
                HawDBError::Storage(format!("search {operation} byte count overflow"))
            })?;
            // Selected decoding already enforces this cap; retain the
            // aggregate check as a consistency guard for that accounting.
            if hydrated_bytes > self.config.max_hydrated_bytes.get() {
                return Err(HawDBError::Storage(format!(
                    "search {operation} requires {hydrated_bytes} bytes, exceeding {}",
                    self.config.max_hydrated_bytes
                )));
            }
            for document in documents {
                let id = document.id.clone();
                if targets
                    .insert(
                        id.clone(),
                        SearchOutOfCoreMutationTarget {
                            content_segment_id: artifact.content_segment_id,
                            document,
                        },
                    )
                    .is_some()
                {
                    return Err(HawDBError::Storage(format!(
                        "search {operation} found duplicate document {id}"
                    )));
                }
            }
        }
        if targets.len() != routed_documents {
            return Err(HawDBError::Storage(format!(
                "search {operation} found {} of {routed_documents} routed documents",
                targets.len(),
            )));
        }
        metrics.hydrated_bytes = hydrated_bytes;
        Ok(targets)
    }

    /// Routes `ids` (ascending and distinct) exactly like
    /// [`Self::segment_for_document_with_context`] routes each one, but
    /// probes each artifact's lexical document blocks with one ascending
    /// prober, so a block holding several ids is read and verified once
    /// instead of once per id (#1917). One block is held at a time. Block
    /// reads and bytes are added to `metrics`.
    fn segments_for_documents_with_context(
        &self,
        ids: &[&str],
        context: Option<crate::lexical_projection::QueryContext<'_>>,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<DocumentRoutes<'_>> {
        debug_assert!(ids.is_sorted_by(|left, right| left < right));
        let checkpoint = || context.map_or(Ok(()), |context| context.checkpoint());
        checkpoint()?;
        let route_bytes = size_of::<Option<(usize, &SearchSegmentDescriptorEntry)>>();
        let _memory = context
            .map(|context| {
                context
                    .memory
                    .reserve(ids.len().saturating_mul(route_bytes))
            })
            .transpose()?;
        let mut routes = vec![None; ids.len()];
        for (artifact_index, artifact) in self.segments.iter().enumerate() {
            checkpoint()?;
            let mut prober = artifact.lexical_projection.document_id_prober(context);
            for (id, route) in ids.iter().zip(routes.iter_mut()) {
                checkpoint()?;
                if !self.visibility.is_visible(artifact.content_segment_id, id) {
                    continue;
                }
                let Some(segment) =
                    descriptor_segment_for_document(&artifact.descriptor.segments, id)
                else {
                    continue;
                };
                let probe = prober.probe(id)?;
                if probe.bytes_read > 0 {
                    metrics.lexical_document_block_reads =
                        metrics.lexical_document_block_reads.saturating_add(1);
                    metrics.lexical_document_bytes_read = metrics
                        .lexical_document_bytes_read
                        .saturating_add(probe.bytes_read);
                }
                if !probe.present {
                    continue;
                }
                if route.replace((artifact_index, segment)).is_some() {
                    return Err(HawDBError::Storage(format!(
                        "search out-of-core segment set has duplicate document {id}"
                    )));
                }
            }
        }
        checkpoint()?;
        Ok(DocumentRoutes { routes, _memory })
    }

    fn segment_for_document(&self, id: &str) -> Result<Option<SearchDocumentSegmentRoute<'_>>> {
        self.segment_for_document_with_context(id, None)
    }

    fn segment_for_document_with_context(
        &self,
        id: &str,
        context: Option<crate::lexical_projection::QueryContext<'_>>,
    ) -> Result<Option<SearchDocumentSegmentRoute<'_>>> {
        let mut probers = Vec::new();
        self.segment_for_document_with_probers(id, context, &mut probers)
    }

    fn segment_for_document_with_probers<'a, 'b>(
        &'a self,
        id: &str,
        context: Option<crate::lexical_projection::QueryContext<'b>>,
        probers: &mut [Option<crate::lexical_projection::DocumentIdProber<'b>>],
    ) -> Result<Option<SearchDocumentSegmentRoute<'a>>>
    where
        'a: 'b,
    {
        if let Some(context) = context {
            context.checkpoint()?;
        }
        let mut route = None;
        let mut lexical_document_bytes_read = 0u64;
        for (artifact_index, artifact) in self.segments.iter().enumerate() {
            if let Some(context) = context {
                context.checkpoint()?;
            }
            if !self.visibility.is_visible(artifact.content_segment_id, id) {
                continue;
            }
            let Some(segment) = descriptor_segment_for_document(&artifact.descriptor.segments, id)
            else {
                continue;
            };
            let probe = if let Some(slot) = probers.get_mut(artifact_index) {
                let prober = slot
                    .get_or_insert_with(|| artifact.lexical_projection.document_id_prober(context));
                prober.probe(id)?
            } else {
                match context {
                    Some(context) => artifact
                        .lexical_projection
                        .probe_document_id_with_query(id, context)?,
                    None => artifact.lexical_projection.probe_document_id(id)?,
                }
            };
            lexical_document_bytes_read =
                lexical_document_bytes_read.saturating_add(probe.bytes_read);
            if !probe.present {
                continue;
            }
            if route.replace((artifact_index, segment)).is_some() {
                return Err(HawDBError::Storage(format!(
                    "search out-of-core segment set has duplicate document {id}"
                )));
            }
        }
        if let Some(context) = context {
            context.checkpoint()?;
        }
        Ok(
            route.map(|(artifact_index, segment)| SearchDocumentSegmentRoute {
                artifact_index,
                segment,
                lexical_document_bytes_read,
            }),
        )
    }

    fn require_search_capabilities(&self, mode: SearchMode) -> Result<()> {
        match mode {
            SearchMode::Hybrid => {
                self.runtime_capabilities
                    .require(RuntimeCapability::VectorSearch)?;
                self.runtime_capabilities
                    .require(RuntimeCapability::FullTextSearch)
            }
            SearchMode::Vector => self
                .runtime_capabilities
                .require(RuntimeCapability::VectorSearch),
            SearchMode::Text => self
                .runtime_capabilities
                .require(RuntimeCapability::FullTextSearch),
        }
    }

    #[cfg(test)]
    fn read_hydration_segment(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<Vec<SearchDocument>> {
        let range = segment.payload_range.ok_or_else(|| {
            HawDBError::Storage(format!(
                "search segment {} has no payload range",
                segment.segment_id
            ))
        })?;
        let documents = hydration::read_validated(
            hydration::RangeReader {
                file: &artifact.payload,
                offset: range.offset,
                remaining: range.length,
            },
            range.length,
            range.checksum,
            self.config.max_uncompressed_segment_bytes.get(),
            None,
            |text| {
                let mut documents = Vec::new();
                for line in std::io::BufRead::lines(text) {
                    let line = line?;
                    if line.starts_with("doc\t") {
                        documents.push(crate::decode_search_document_line(&line)?);
                    }
                }
                Ok(documents)
            },
        )
        .map_err(|error| match error {
            HawDBError::Storage(message) => HawDBError::Storage(format!(
                "search segment {} hydration {message}",
                segment.segment_id
            )),
            error => error,
        })?;
        metrics.segment_range_reads = metrics.segment_range_reads.saturating_add(1);
        metrics.segment_bytes_read = metrics.segment_bytes_read.saturating_add(range.length);
        metrics.hydration_segment_bytes_read = metrics
            .hydration_segment_bytes_read
            .saturating_add(range.length);
        validate_search_segment_documents(segment, &documents)?;
        metrics.peak_segment_document_bytes = metrics
            .peak_segment_document_bytes
            .max(documents.iter().map(search_document_bytes).sum());
        Ok(documents)
    }

    fn read_metadata_segment(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<Vec<SearchMetadataDocument>> {
        self.read_metadata_segment_keys(artifact, segment, metrics, None)
    }

    /// [`Self::read_metadata_segment`] decoding only the metadata `keys`, or
    /// every key when `None`.
    fn read_metadata_segment_keys(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
        metrics: &mut SearchOutOfCoreMetrics,
        keys: Option<&crate::MetadataKeys>,
    ) -> Result<Vec<SearchMetadataDocument>> {
        self.read_metadata_segment_with(
            artifact,
            segment,
            metrics,
            decode_search_snapshot_text_bounded,
            keys,
        )
    }

    fn read_metadata_segment_admitted(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
        metrics: &mut SearchOutOfCoreMetrics,
        memory: &hawdb_executor::QueryMemoryAccount,
        task: &crate::RuntimeTaskContext,
    ) -> Result<Vec<SearchMetadataDocument>> {
        self.read_metadata_segment_with(
            artifact,
            segment,
            metrics,
            |payload, limit| {
                crate::decode_search_snapshot_text_admitted(payload, limit, memory, task)
            },
            None,
        )
    }

    fn read_metadata_segment_with(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
        metrics: &mut SearchOutOfCoreMetrics,
        decode: impl FnOnce(&[u8], u64) -> Result<String>,
        keys: Option<&crate::MetadataKeys>,
    ) -> Result<Vec<SearchMetadataDocument>> {
        self.read_metadata_segment_unlocated(artifact, segment, metrics, decode, keys)
            .map_err(|error| artifact.locate(SegmentFile::Metadata, error))
    }

    fn read_metadata_segment_unlocated(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
        metrics: &mut SearchOutOfCoreMetrics,
        decode: impl FnOnce(&[u8], u64) -> Result<String>,
        keys: Option<&crate::MetadataKeys>,
    ) -> Result<Vec<SearchMetadataDocument>> {
        let layout = Self::artifact_layout_range(artifact, segment.segment_id)?;
        if artifact.metadata_encoding == metadata_blocks::MetadataEncoding::Blocks1 {
            return metadata_blocks::read_all_documents(
                metadata_blocks::SegmentRef {
                    artifact,
                    segment,
                    layout,
                    max_uncompressed_bytes: self.config.max_uncompressed_segment_bytes.get(),
                },
                keys,
                metrics,
                None,
                None,
            );
        }
        let range = layout.metadata;
        let payload = read_out_of_core_payload_range(
            &artifact.metadata_payload,
            range,
            segment.segment_id,
            "metadata",
            metrics,
        )?;
        metrics.metadata_segment_bytes_read = metrics
            .metadata_segment_bytes_read
            .saturating_add(range.length);
        let text = decode(&payload, self.config.max_uncompressed_segment_bytes.get())?;
        metrics.peak_metadata_segment_bytes =
            metrics.peak_metadata_segment_bytes.max(text.len() as u64);
        let documents = decode_metadata_segment(&text, segment, range.entry_count, keys)?;
        let layout = Self::artifact_layout_range(artifact, segment.segment_id)?;
        let ordinals = documents
            .iter()
            .filter_map(|document| document.vector_ordinal)
            .collect::<Vec<_>>();
        if ordinals.len() != layout.vectors.entry_count
            || ordinals.iter().enumerate().any(|(offset, ordinal)| {
                *ordinal != layout.vector_ordinal_base.saturating_add(offset as u64)
            })
        {
            return Err(HawDBError::Storage(format!(
                "search segment {} metadata vector ordinals do not match its layout",
                segment.segment_id
            )));
        }
        Ok(documents)
    }

    #[cfg(any(test, feature = "vector-search"))]
    fn read_vector_segment(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<Vec<SearchVectorDocument>> {
        self.read_vector_segment_selected(artifact, segment, metrics, usize::MAX, |_| true)
    }

    #[cfg(any(test, feature = "vector-search"))]
    fn read_vector_segment_selected(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
        metrics: &mut SearchOutOfCoreMetrics,
        selected_capacity: usize,
        selected: impl FnMut(u64) -> bool,
    ) -> Result<Vec<SearchVectorDocument>> {
        let entry_count = Self::artifact_layout_range(artifact, segment.segment_id)?
            .vectors
            .entry_count;
        let mut documents = Vec::with_capacity(entry_count.min(selected_capacity));
        self.visit_vector_segment(artifact, segment, metrics, None, selected, |document| {
            documents.push(SearchVectorDocument {
                id: document.id.clone(),
                embedding: document.embedding.clone(),
            });
            Ok(())
        })?;
        Ok(documents)
    }

    fn artifact_layout_range(
        artifact: &SearchOutOfCoreSegmentReader,
        segment_id: u64,
    ) -> Result<&SearchOutOfCoreSegmentLayout> {
        artifact
            .layout
            .segments
            .get(segment_id as usize)
            .filter(|layout| layout.segment_id == segment_id)
            .ok_or_else(|| {
                HawDBError::Storage(format!(
                    "search out-of-core layout has no segment {segment_id}"
                ))
            })
    }
}

fn verify_rabitq_artifact(root: &Path, manifest: &SearchOutOfCoreSegmentManifest) -> Result<()> {
    let Some(file_name) = manifest.rabitq_artifact_file.as_deref() else {
        return Ok(());
    };
    let expected_len = manifest
        .rabitq_artifact_len
        .expect("validated RaBitQ identity has a length");
    let expected_checksum = manifest
        .rabitq_artifact_checksum
        .expect("validated RaBitQ identity has a checksum");
    let (actual_len, actual_checksum) = file_len_checksum_streaming(&root.join(file_name))?;
    if actual_len != expected_len || actual_checksum != expected_checksum {
        return Err(HawDBError::Storage(
            "search out-of-core RaBitQ artifact does not match its manifest".to_string(),
        ));
    }
    Ok(())
}

#[cfg(feature = "vector-search")]
fn open_rabitq_projection(
    root: &Path,
    active_manifest: &SearchOutOfCoreManifestBody,
    manifest: &SearchOutOfCoreSegmentManifest,
    max_working_bytes: usize,
    captured_file: Option<File>,
    lazy_verify: bool,
) -> Result<Option<hawdb_vector_projection::FileProjection>> {
    if captured_file.is_none() && !lazy_verify {
        verify_rabitq_artifact(root, manifest)?;
    }
    let Some(file_name) = manifest.rabitq_artifact_file.as_deref() else {
        return Ok(None);
    };
    let peak_build_working_bytes = manifest
        .rabitq_peak_build_working_bytes
        .expect("validated RaBitQ identity has a build memory bound");
    if peak_build_working_bytes > max_working_bytes {
        return Err(HawDBError::Storage(format!(
            "search RaBitQ artifact requires {peak_build_working_bytes} build bytes, exceeding the serving admission {max_working_bytes}"
        )));
    }
    let projection = match captured_file {
        Some(mut file) => {
            let (length, checksum) = file_len_checksum_held(&mut file)?;
            if Some(length) != manifest.rabitq_artifact_len
                || Some(checksum) != manifest.rabitq_artifact_checksum
            {
                return Err(HawDBError::StorageIntegrity(
                    "captured vector CRC mismatch".into(),
                ));
            }
            hawdb_vector_projection::FileProjection::open_file(file, &root.join(file_name))
        }
        None if lazy_verify => {
            let path = root.join(file_name);
            let file = File::open(&path)?;
            if Some(file.metadata()?.len()) != manifest.rabitq_artifact_len {
                return Err(HawDBError::Storage(
                    "search out-of-core RaBitQ artifact length does not match its manifest"
                        .to_string(),
                ));
            }
            hawdb_vector_projection::FileProjection::open_lazy_file(file, &path).map_err(|error| {
                match error {
                    hawdb_vector_projection::ProjectionError::CorruptArtifact(_) => {
                        hawdb_vector_projection::ProjectionError::CorruptArtifact(format!(
                            "search out-of-core RaBitQ artifact does not match its manifest: {error}"
                        ))
                    }
                    other => other,
                }
            })
        }
        None => hawdb_vector_projection::FileProjection::open(root.join(file_name)),
    }
    .map_err(vector_projection_error)?;
    active_manifest
        .vector_scoring
        .validate(active_manifest.vector_index_binding.is_some())?;
    let artifact_manifest = projection.manifest();
    if let Some(encoded) = &active_manifest.vector_index_binding {
        let definition = crate::vector_index::decode(encoded)?;
        crate::vector_index::validate_projection(&definition, artifact_manifest)?;
    } else if artifact_manifest.metric != active_manifest.vector_scoring.metric(None).into() {
        return Err(HawDBError::StorageIntegrity(
            "RaBitQ artifact metric differs from its projection".into(),
        ));
    }
    let expected_identity = hawdb_vector_projection::ProjectionIdentity {
        generation: manifest.generation,
        source_epoch: manifest.source_graph_commit_epoch,
        embedding_model: active_manifest.embedding_model.clone(),
        embedding_version: active_manifest.embedding_version.clone(),
    };
    if artifact_manifest.identity != expected_identity
        || Some(artifact_manifest.dimension) != active_manifest.embedding_dimension
        || Some(artifact_manifest.document_count) != manifest.rabitq_vector_document_count
        || Some(artifact_manifest.source_digest) != manifest.rabitq_source_digest
        || Some(artifact_manifest.payload_checksum) != manifest.rabitq_payload_checksum
    {
        return Err(HawDBError::Storage(
            "search out-of-core RaBitQ identity does not match its generation".to_string(),
        ));
    }
    Ok(Some(projection))
}

fn file_len_checksum_streaming(path: &Path) -> Result<(u64, u64)> {
    let mut file = File::open(path)?;
    file_len_checksum_held(&mut file)
}

fn file_len_checksum_held(file: &mut File) -> Result<(u64, u64)> {
    file.seek(SeekFrom::Start(0))?;
    let expected_len = file.metadata()?.len();
    let mut hasher = hawdb_integrity::Crc32cHasher::new();
    let mut actual_len = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        actual_len = actual_len.saturating_add(read as u64);
    }
    if actual_len != expected_len {
        return Err(HawDBError::Storage(
            "held search artifact changed while checksumming".into(),
        ));
    }
    file.seek(SeekFrom::Start(0))?;
    Ok((actual_len, hasher.finish()))
}

// Cleanup needs the validated artifact closure even when its format is not
// ready for serving. This helper cannot construct a public query reader.
struct LoadedArtifactClosure {
    manifest: SearchOutOfCoreManifestBody,
    segments: Vec<SearchOutOfCoreSegmentReader>,
    visibility: mutation_run::MutationVisibility,
    refresh: SearchOutOfCoreRefreshReport,
    collections_memory: Option<crate::build_memory::read::ReaderMemory>,
    /// Funds the hidden-vector bitmaps a query may build later.
    hidden_memory: Option<crate::build_memory::read::ReaderMemory>,
}

struct ClosureLoadContext<'a, 'execution> {
    validation_source: Option<&'a captured_cleanup::Source<'a>>,
    cleanup_source: Option<&'a captured_cleanup::Source<'a>>,
    capture: Option<&'a root_registry::PendingCapture<'a, 'execution>>,
    root: &'a Path,
    config: &'a SearchOutOfCoreConfig,
    analyzer_lexicon: &'a SearchAnalyzerLexicon,
    lexical_term_policy: SearchLexicalTermPolicy,
    lexical_source_policy: SearchLexicalSourcePolicy,
    previous: Option<reuse::View<'a>>,
    admission: Option<&'a crate::build_memory::read::ReadAdmission<'execution>>,
    fd_pool: Option<(
        &'a hawdb_storage::file_io::ReadOnlyFilePool,
        Option<hawdb_storage::file_io::SourceDirectoryIdentity>,
    )>,
    max_artifact_read_bytes: u64,
}

/// Target-validation work performed while attaching a durable search head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchOutOfCoreRefreshReport {
    pub generation: u64,
    pub generation_changed: bool,
    pub validated_retractions: usize,
    pub reused_retractions: usize,
    pub opened_content_segments: usize,
    pub reused_content_segments: usize,
}

#[allow(clippy::too_many_arguments)]
fn load_artifact_closure_for_manifest(
    root: &Path,
    config: &SearchOutOfCoreConfig,
    analyzer_lexicon: &SearchAnalyzerLexicon,
    lexical_term_policy: SearchLexicalTermPolicy,
    lexical_source_policy: SearchLexicalSourcePolicy,
    manifest: SearchOutOfCoreManifestBody,
    previous: Option<reuse::View<'_>>,
    fd_pool: Option<(
        &hawdb_storage::file_io::ReadOnlyFilePool,
        Option<hawdb_storage::file_io::SourceDirectoryIdentity>,
    )>,
) -> Result<LoadedArtifactClosure> {
    load_artifact_closure_with_context(
        ClosureLoadContext {
            cleanup_source: None,
            validation_source: None,
            capture: None,
            root,
            config,
            analyzer_lexicon,
            lexical_term_policy,
            lexical_source_policy,
            previous,
            admission: None,
            fd_pool,
            max_artifact_read_bytes: u64::MAX,
        },
        manifest,
    )
}

fn validate_closure_context(context: &ClosureLoadContext<'_, '_>) -> Result<()> {
    if let (Some(source), Some(capture)) = (context.validation_source, context.capture) {
        source.validate_capture(capture)?;
    }
    if context.cleanup_source.is_some()
        && (context.capture.is_some()
            || context.previous.is_some()
            || context
                .admission
                .is_some_and(|admission| !admission.is_synchronous()))
    {
        return Err(HawDBError::Execution(
            "captured cleanup cannot use path-based reader reuse".into(),
        ));
    }
    if context
        .admission
        .is_some_and(|admission| admission.is_synchronous())
        && context.cleanup_source.is_none()
    {
        return Err(HawDBError::Execution(
            "synchronous closure requires captured publication custody".into(),
        ));
    }
    closure_checkpoint(context.admission)?;
    if context.admission.is_some() && context.previous.is_some() {
        return Err(HawDBError::Execution(
            "governed reuse requires source-root custody".into(),
        ));
    }
    Ok(())
}

fn closure_checkpoint(
    admission: Option<&crate::build_memory::read::ReadAdmission<'_>>,
) -> Result<()> {
    admission.map_or(Ok(()), |admission| {
        crate::build_control::checkpoint(admission.task)
    })
}

fn open_closure_segment(
    context: &ClosureLoadContext<'_, '_>,
    manifest: &SearchOutOfCoreManifestBody,
    segment: &SearchOutOfCoreSegmentManifest,
) -> Result<SearchOutOfCoreSegmentReader> {
    let verify_vector_only =
        context.validation_source.is_some() || context.cleanup_source.is_some();
    match context.admission {
        Some(_) => SearchOutOfCoreSegmentReader::open_with_read_admission(
            SegmentOpenContext {
                cleanup_source: context.cleanup_source,
                capture: context.capture,
                root: context.root,
                config: context.config,
                analyzer_lexicon: context.analyzer_lexicon,
                lexical_source_policy: context.lexical_source_policy,
                lexical_term_policy: context.lexical_term_policy,
                active_manifest: manifest,
                admission: context.admission,
                fd_pool: None,
                verify_vector_only,
                max_artifact_read_bytes: context.max_artifact_read_bytes,
            },
            segment,
        ),
        None => SearchOutOfCoreSegmentReader::open_with_read_admission(
            SegmentOpenContext {
                cleanup_source: context.cleanup_source,
                capture: None,
                root: context.root,
                config: context.config,
                analyzer_lexicon: context.analyzer_lexicon,
                lexical_source_policy: context.lexical_source_policy,
                lexical_term_policy: context.lexical_term_policy,
                active_manifest: manifest,
                admission: None,
                fd_pool: context
                    .cleanup_source
                    .is_none()
                    .then_some(context.fd_pool)
                    .flatten(),
                verify_vector_only,
                max_artifact_read_bytes: context.max_artifact_read_bytes,
            },
            segment,
        ),
    }
}

fn open_closure_mutation_run(
    context: &ClosureLoadContext<'_, '_>,
    run: &SearchOutOfCoreMutationRunManifest,
    analyzer_digest: u64,
    mutation_budget: &mut mutation_run::MutationRunBudget,
) -> Result<mutation_run::SearchMutationRun> {
    match (context.admission, context.capture) {
        (Some(_), Some(capture)) => mutation_run::SearchMutationRun::open_for_capture(
            context.root,
            run,
            context.config.max_mutation_run_bytes.get(),
            analyzer_digest,
            mutation_budget,
            capture,
            context.max_artifact_read_bytes,
        ),
        (Some(admission), None) if context.cleanup_source.is_some() => {
            mutation_run::SearchMutationRun::open_for_cleanup(
                context.root,
                run,
                mutation_budget,
                context.cleanup_source.unwrap(),
                admission,
                (
                    context.config.max_mutation_run_bytes.get(),
                    context.max_artifact_read_bytes,
                ),
                analyzer_digest,
            )
        }
        (Some(_), None) => mutation_run::SearchMutationRun::open_with_read_admission(
            context.root,
            run,
            context.config.max_mutation_run_bytes.get(),
            analyzer_digest,
            mutation_budget,
            context.admission,
            context.max_artifact_read_bytes,
        ),
        (None, _) if context.cleanup_source.is_some() => {
            if run.len > context.config.max_mutation_run_bytes.get() {
                return Err(HawDBError::Execution(
                    "captured cleanup mutation exceeds read ceiling".into(),
                ));
            }
            mutation_run::SearchMutationRun::open_ordinary_file(
                context
                    .cleanup_source
                    .unwrap()
                    .open(&run.file, run.object)?,
                run,
                context.config.max_mutation_run_bytes.get(),
                analyzer_digest,
                mutation_budget,
            )
        }
        (None, _) => mutation_run::SearchMutationRun::open_pooled(
            context.root,
            run,
            context.config.max_mutation_run_bytes.get(),
            analyzer_digest,
            mutation_budget,
            context.fd_pool.map(|(pool, identity)| {
                (
                    pool,
                    identity.map(|id| {
                        root_registry::OrdinaryReaderPin::eviction_pin_factory(
                            id,
                            artifact_key::ArtifactKey::MutationRun(run.generation),
                        )
                    }),
                )
            }),
        ),
    }
}

fn validate_closure_mutation_metadata(
    context: &ClosureLoadContext<'_, '_>,
    manifest: &SearchOutOfCoreManifestBody,
    mutation_runs: &[mutation_run::SearchMutationRun],
) -> Result<Option<hawdb_executor::QueryMemoryLease>> {
    let validation_memory = context
        .admission
        .map(|admission| {
            use crate::build_memory::{
                btree_entry_bytes, btree_root_bytes, checked_add, checked_mul,
            };
            let entries = manifest
                .mutation_runs
                .iter()
                .try_fold(0usize, |count, run| {
                    closure_checkpoint(context.admission)?;
                    checked_add(count, run.entry_count)
                })?;
            let segments_bytes = checked_add(
                btree_root_bytes(std::mem::size_of::<u64>(), 0),
                checked_mul(
                    manifest.segments.len(),
                    btree_entry_bytes(std::mem::size_of::<u64>(), 0),
                )?,
            )?;
            let entries_bytes = checked_add(
                btree_root_bytes(std::mem::size_of::<(u64, &str)>(), 0),
                checked_mul(
                    entries,
                    btree_entry_bytes(std::mem::size_of::<(u64, &str)>(), 0),
                )?,
            )?;
            admission.scratch(checked_add(segments_bytes, entries_bytes)?)
        })
        .transpose()?;
    match context.admission {
        Some(admission) => mutation_run::validate_closure_with_context(
            manifest,
            mutation_runs,
            Some(admission.task),
        )?,
        None => mutation_run::validate_closure(manifest, mutation_runs)?,
    }
    Ok(validation_memory)
}

fn closure_analyzer_digest(
    context: &ClosureLoadContext<'_, '_>,
    manifest: &SearchOutOfCoreManifestBody,
) -> Result<u64> {
    if manifest.mutation_runs.is_empty() {
        return Ok(0);
    }
    match context.admission {
        Some(admission) => crate::lexical_projection::analyzer_digest_with_context(
            context.analyzer_lexicon,
            admission.task,
        ),
        None => Ok(lexical_analyzer_digest(context.analyzer_lexicon)),
    }
}

fn allocate_mutation_budget(
    config: &SearchOutOfCoreConfig,
    manifest: &SearchOutOfCoreManifestBody,
    admission: Option<&crate::build_memory::read::ReadAdmission<'_>>,
) -> Result<mutation_run::MutationRunBudget> {
    mutation_run::MutationRunBudget::new(
        config.max_mutation_working_bytes.get(),
        manifest.mutation_runs.len(),
        manifest.segments.len(),
    )
    .map_err(|error| match (admission.is_some(), error) {
        (true, HawDBError::Storage(message)) => HawDBError::Execution(message),
        (_, error) => error,
    })
}

/// Validates every segment and mutation run in `manifest` while retaining at
/// most one `SearchOutOfCoreSegmentReader` at a time, keeping cleanup
/// verification `O(1)` in segment `blocking_state` memory regardless of
/// corpus segment count.
fn validate_closure_analyzer_mode(
    manifest: &SearchOutOfCoreManifestBody,
    analyzer_lexicon: &SearchAnalyzerLexicon,
) -> Result<()> {
    let expected = manifest.lexical_analyzer_mode;
    let actual = analyzer_lexicon.lexical_analyzer_mode();
    let expected_lang = manifest.analyzer_language;
    let actual_lang = analyzer_lexicon.analyzer_language();
    let expected_compound = manifest.compound_splitting;
    let actual_compound = analyzer_lexicon.compound_splitting();
    if expected_lang.is_some()
        && (manifest.min_reader_version == manifest_version::LEGACY_LANGUAGE_ANALYZER_VERSION)
            != analyzer_lexicon.legacy_language
    {
        return Err(HawDBError::Semantic("language projection analyzer version mismatch; run an authorized startup migration or rebuild into a new directory".into()));
    }
    if expected != actual || expected_lang != actual_lang || expected_compound != actual_compound {
        return Err(HawDBError::Semantic(format!(
            "search projection uses lexical analyzer ({expected:?}, {expected_lang:?}, compound={expected_compound}), but ({actual:?}, {actual_lang:?}, compound={actual_compound}) was requested; reopen with matching mode/language, run an authorized startup migration, or rebuild into a new directory with EmbeddedStoreHandle::rebuild_out_of_core_search_projection"
        )));
    }
    Ok(())
}

fn verify_artifact_closure_with_context(
    context: ClosureLoadContext<'_, '_>,
    manifest: &SearchOutOfCoreManifestBody,
) -> Result<()> {
    validate_closure_context(&context)?;
    validate_closure_analyzer_mode(manifest, context.analyzer_lexicon)?;
    let has_mutations = !manifest.mutation_runs.is_empty();
    let cache_enabled = context.validation_source.is_some() || context.cleanup_source.is_some();
    let mut target_keys = BTreeMap::new();
    for segment_manifest in &manifest.segments {
        closure_checkpoint(context.admission)?;
        let opened = open_closure_segment(&context, manifest, segment_manifest)?;
        if has_mutations && cache_enabled {
            target_keys.insert(
                segment_manifest.segment_id,
                mutation_run::verified_target_segment_key(
                    &opened,
                    segment_manifest,
                    context.max_artifact_read_bytes,
                ),
            );
        }
    }
    let mut mutation_budget =
        allocate_mutation_budget(context.config, manifest, context.admission)?;
    let analyzer_digest = closure_analyzer_digest(&context, manifest)?;
    let mut mutation_runs = Vec::with_capacity(manifest.mutation_runs.len());
    for run in &manifest.mutation_runs {
        closure_checkpoint(context.admission)?;
        mutation_runs.push(open_closure_mutation_run(
            &context,
            run,
            analyzer_digest,
            &mut mutation_budget,
        )?);
    }
    let _validation_memory =
        validate_closure_mutation_metadata(&context, manifest, &mutation_runs)?;
    let cache_mode = if cache_enabled {
        mutation_run::TargetValidationCacheMode::Cleanup
    } else {
        mutation_run::TargetValidationCacheMode::Disabled
    };
    let mut validated_runs_to_record = Vec::new();
    let mut runs_to_validate = Vec::new();
    for (run, reference) in mutation_runs.iter().zip(&manifest.mutation_runs) {
        closure_checkpoint(context.admission)?;
        let verified_key = if cache_enabled {
            mutation_run::build_verified_targets_key_with(
                run,
                reference,
                analyzer_digest,
                context.lexical_source_policy,
                |segment_id| target_keys.get(&segment_id).and_then(Clone::clone),
            )
        } else {
            None
        };
        if cache_enabled
            && let Some(count) = verified_key
                .as_ref()
                .and_then(mutation_run::known_verified_mutation_targets)
            && run.record_vector_retraction_count(count).is_ok()
        {
            continue;
        }
        if let Some(key) = verified_key {
            validated_runs_to_record.push((run, key));
        }
        runs_to_validate.push(run);
    }
    if !runs_to_validate.is_empty() {
        let context_ref = &context;
        mutation_run::validate_targets_with_source(
            context.root,
            mutation_run::SegmentTargetSource::Streaming {
                segments: &manifest.segments,
                open_segment: Box::new(move |segment_manifest| {
                    open_closure_segment(context_ref, manifest, segment_manifest)
                }),
            },
            runs_to_validate.into_iter(),
            context.config,
            context.analyzer_lexicon,
            context.lexical_source_policy,
            mutation_run::TargetValidationContext {
                admission: context
                    .admission
                    .map(|admission| (admission, context.max_artifact_read_bytes)),
                source: context.validation_source.or(context.cleanup_source),
                capture: context.capture,
                active_manifest: Some(manifest),
                segment_manifests: Some(&manifest.segments),
                cache_mode,
            },
        )?;
        for (run, key) in validated_runs_to_record {
            if let Some(count) = run.recorded_vector_retraction_count() {
                mutation_run::remember_verified_mutation_targets(key, count);
            }
        }
    }
    closure_checkpoint(context.admission)?;
    Ok(())
}

fn load_artifact_closure_with_context(
    context: ClosureLoadContext<'_, '_>,
    manifest: SearchOutOfCoreManifestBody,
) -> Result<LoadedArtifactClosure> {
    validate_closure_context(&context)?;
    validate_closure_analyzer_mode(&manifest, context.analyzer_lexicon)?;
    let ClosureLoadContext {
        cleanup_source,
        validation_source,
        capture,
        root,
        config,
        analyzer_lexicon,
        lexical_term_policy: _,
        lexical_source_policy,
        previous,
        admission,
        fd_pool: _,
        max_artifact_read_bytes,
    } = context;
    let checkpoint = || closure_checkpoint(admission);
    let collections_memory = admission
        .map(|admission| {
            use crate::build_memory::{checked_add, checked_mul};
            admission.retained(checked_add(
                checked_mul(
                    manifest.segments.len(),
                    std::mem::size_of::<SearchOutOfCoreSegmentReader>(),
                )?,
                checked_mul(
                    manifest.mutation_runs.len(),
                    std::mem::size_of::<mutation_run::SearchMutationRun>(),
                )?,
            )?)
        })
        .transpose()?;
    let previous = previous.filter(|reader| {
        reader.manifest.embedding_dimension == manifest.embedding_dimension
            && reader.manifest.embedding_model == manifest.embedding_model
            && reader.manifest.embedding_version == manifest.embedding_version
    });
    let mut refresh = SearchOutOfCoreRefreshReport {
        generation: manifest.generation,
        generation_changed: true,
        validated_retractions: 0,
        reused_retractions: 0,
        opened_content_segments: 0,
        reused_content_segments: 0,
    };
    let previous_segment_index: std::collections::HashMap<u64, usize> = previous
        .map(|reader| {
            reader
                .manifest
                .segments
                .iter()
                .enumerate()
                .map(|(index, segment)| (segment.segment_id, index))
                .collect()
        })
        .unwrap_or_default();
    let mut reused_segment_ids = std::collections::HashSet::new();
    let opened_segments = manifest.segments.iter().map(|segment| {
        checkpoint()?;
        if let Some(previous) = previous
            && let Some(&position) = previous_segment_index.get(&segment.segment_id)
            && &previous.manifest.segments[position] == segment
        {
            previous.segments[position].validate_pinned_paths(root, segment)?;
            refresh.reused_content_segments += 1;
            reused_segment_ids.insert(segment.segment_id);
            // Share immutable descriptor/layout metadata as well as file
            // handles, avoiding a corpus-sized ID-summary copy per refresh.
            return Ok(previous.segments[position].clone());
        }
        refresh.opened_content_segments += 1;
        open_closure_segment(&context, &manifest, segment)
    });
    let segments = if admission.is_some() {
        let mut segments = Vec::new();
        segments
            .try_reserve_exact(manifest.segments.len())
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("reader segment list allocation failed: {error}"))
                })
            })?;
        if segments.capacity() > manifest.segments.len() {
            return Err(HawDBError::Execution(
                "reader segment list exceeded admitted capacity".into(),
            ));
        }
        for segment in opened_segments {
            segments.push(segment?);
        }
        segments
    } else {
        opened_segments.collect::<Result<Vec<_>>>()?
    };
    let mut mutation_budget = allocate_mutation_budget(config, &manifest, admission)?;
    let allocation_error = |message| {
        if admission.is_some() {
            HawDBError::Execution(message)
        } else {
            HawDBError::Storage(message)
        }
    };
    let mut mutation_runs = Vec::new();
    mutation_runs
        .try_reserve_exact(manifest.mutation_runs.len())
        .map_err(|error| {
            allocation_error(format!(
                "search mutation-run list allocation failed: {error}"
            ))
        })?;
    if mutation_runs.capacity() > manifest.mutation_runs.len() {
        return Err(allocation_error(
            "search mutation-run list exceeded admitted capacity".into(),
        ));
    }
    let analyzer_digest = closure_analyzer_digest(&context, &manifest)?;
    let previous_run_index: std::collections::HashMap<&str, usize> = previous
        .map(|reader| {
            reader
                .manifest
                .mutation_runs
                .iter()
                .enumerate()
                .map(|(index, run)| (run.file.as_str(), index))
                .collect()
        })
        .unwrap_or_default();
    let mut reused_runs = Vec::with_capacity(manifest.mutation_runs.len());
    for run in &manifest.mutation_runs {
        checkpoint()?;
        // On ordinary refreshes (`admission.is_none() && cleanup_source.is_none()`),
        // reuse unchanged immutable mutation runs directly from `previous` instead
        // of re-opening, re-decoding, and re-checksumming every historical run on
        // every incremental publish.
        if admission.is_none()
            && cleanup_source.is_none()
            && let Some(previous) = previous
            && let Some(&position) = previous_run_index.get(run.file.as_str())
            && &previous.manifest.mutation_runs[position] == run
            && let Some(existing) = previous.visibility.run(position)
            && previous
                .visibility
                .vector_retraction_count(position)
                .is_some()
            && existing
                .entries()
                .iter()
                .all(|entry| reused_segment_ids.contains(&entry.target_segment_id))
        {
            if fs::metadata(root.join(&run.file))?.len() != run.len {
                return Err(HawDBError::Storage(
                    "pinned mutation-run artifact length changed".into(),
                ));
            }
            existing.retain_reused_in_budget(run, &mut mutation_budget)?;
            mutation_runs.push(existing.clone());
            reused_runs.push(true);
            continue;
        }
        let opened =
            open_closure_mutation_run(&context, run, analyzer_digest, &mut mutation_budget);
        mutation_runs.push(opened?);
        reused_runs.push(false);
    }
    let _validation_memory =
        validate_closure_mutation_metadata(&context, &manifest, &mutation_runs)?;
    let target_cache_mode = if validation_source.is_some() || cleanup_source.is_some() {
        mutation_run::TargetValidationCacheMode::Cleanup
    } else if previous.is_some() {
        mutation_run::TargetValidationCacheMode::Refresh
    } else {
        mutation_run::TargetValidationCacheMode::Disabled
    };
    let allow_verified_target_cache =
        target_cache_mode == mutation_run::TargetValidationCacheMode::Cleanup;
    let mut validated_runs_to_record: Vec<(
        &mutation_run::SearchMutationRun,
        mutation_run::VerifiedMutationTargetsKey,
    )> = Vec::new();
    let mut runs_to_validate: Vec<&mutation_run::SearchMutationRun> = Vec::new();
    for ((run, reference), &was_reused) in mutation_runs
        .iter()
        .zip(&manifest.mutation_runs)
        .zip(&reused_runs)
    {
        checkpoint()?;
        if was_reused {
            refresh.reused_retractions += run.entries().len();
            continue;
        }
        let reusable = previous
            .and_then(|reader| {
                let index = *previous_run_index.get(reference.file.as_str())?;
                if &reader.manifest.mutation_runs[index] != reference {
                    return None;
                }
                if run
                    .entries()
                    .iter()
                    .all(|entry| reused_segment_ids.contains(&entry.target_segment_id))
                {
                    reader.visibility.vector_retraction_count(index)
                } else {
                    None
                }
            })
            .is_some_and(|count| run.record_vector_retraction_count(count).is_ok());
        if reusable {
            refresh.reused_retractions += run.entries().len();
            continue;
        }
        let verified_key = if allow_verified_target_cache {
            mutation_run::build_verified_targets_key(
                run,
                reference,
                &segments,
                &manifest.segments,
                analyzer_digest,
                lexical_source_policy,
                max_artifact_read_bytes,
            )
        } else {
            None
        };
        if allow_verified_target_cache
            && let Some(count) = verified_key
                .as_ref()
                .and_then(mutation_run::known_verified_mutation_targets)
            && run.record_vector_retraction_count(count).is_ok()
        {
            refresh.reused_retractions += run.entries().len();
            continue;
        }
        refresh.validated_retractions += run.entries().len();
        if let Some(key) = verified_key {
            validated_runs_to_record.push((run, key));
        }
        runs_to_validate.push(run);
    }
    mutation_run::validate_targets_with_admission(
        root,
        &segments,
        runs_to_validate.into_iter(),
        config,
        analyzer_lexicon,
        lexical_source_policy,
        mutation_run::TargetValidationContext {
            admission: admission.map(|admission| (admission, max_artifact_read_bytes)),
            source: validation_source.or(cleanup_source),
            capture,
            active_manifest: Some(&manifest),
            segment_manifests: Some(&manifest.segments),
            cache_mode: target_cache_mode,
        },
    )?;
    for (run, key) in validated_runs_to_record {
        if let Some(count) = run.recorded_vector_retraction_count() {
            mutation_run::remember_verified_mutation_targets(key, count);
        }
    }
    checkpoint()?;
    #[cfg(feature = "vector-search")]
    let hidden_memory = admission
        .filter(|_| !mutation_runs.is_empty())
        .map(|admission| {
            admission.retained(hidden_vectors::HiddenVectors::retained_bytes(&segments)?)
        })
        .transpose()?;
    #[cfg(not(feature = "vector-search"))]
    let hidden_memory = None;
    Ok(LoadedArtifactClosure {
        manifest,
        segments,
        visibility: mutation_run::MutationVisibility::from_validated_runs(mutation_runs),
        refresh,
        collections_memory,
        hidden_memory,
    })
}

pub(super) struct PublishedArtifactGenerations {
    pub(super) active_generation: u64,
    pub(super) lexical_generations: BTreeSet<u64>,
    /// Generations of the content segments the manifest references.
    pub(super) out_of_core_generations: BTreeSet<u64>,
    /// Generations of the mutation runs the manifest references. Kept apart
    /// from content: a compaction that rewrites the mutation closure drops a
    /// run whose generation may still name a live content segment, and that
    /// run must not be retained by it (#2116).
    pub(super) mutation_run_generations: BTreeSet<u64>,
    pub(super) rabitq_generations: BTreeSet<u64>,
}

/// Returns the advanced source epoch when the selector records a verified
/// metadata-only advance past the snapshot's stamp (#1756).
pub(super) fn validate_resident_snapshot_identity(
    index: &SearchIndex,
    root: &Path,
) -> Result<Option<u64>> {
    let path = root.join(OUT_OF_CORE_MANIFEST_FILE);
    if !fs::try_exists(&path)? {
        return Ok(None);
    }
    let bytes = read_bounded_file(&path, MAX_OUT_OF_CORE_MANIFEST_BYTES)?;
    validate_resident_snapshot_manifest(index, &bytes)
}

pub(super) fn validate_captured_resident_snapshot_identity(
    index: &SearchIndex,
    publication: &SearchProjectionPublishLease,
) -> Result<Option<u64>> {
    let file = match publication.open_captured_child(OUT_OF_CORE_MANIFEST_FILE) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let bytes = crate::bounded_file::read_bounded_open_file(
        file,
        OUT_OF_CORE_MANIFEST_FILE,
        MAX_OUT_OF_CORE_MANIFEST_BYTES,
    )?;
    validate_resident_snapshot_manifest(index, &bytes)
}

pub(super) fn validate_registered_artifact_closure(
    index: &SearchIndex,
    publication: &SearchProjectionPublishLease,
) -> Result<()> {
    let task = hawdb_core::RuntimeTaskContext::default();
    let source = captured_cleanup::Source::new(
        publication,
        &task,
        captured_cleanup::Limits {
            artifact_bytes: u64::MAX,
            total_bytes: u64::MAX,
            files: usize::MAX,
        },
    );
    let bytes = source.head()?.ok_or_else(|| {
        HawDBError::StorageIntegrity("missing registered out-of-core manifest".into())
    })?;
    let manifest = SearchOutOfCoreManifestBody::decode(&bytes)?;
    let config = SearchOutOfCoreConfig::default();
    let closure = load_artifact_closure_with_context(
        ClosureLoadContext {
            cleanup_source: Some(&source),
            validation_source: Some(&source),
            capture: None,
            root: index
                .path
                .as_deref()
                .expect("persistent registered projection"),
            config: &config,
            analyzer_lexicon: &index.analyzer_lexicon,
            lexical_term_policy: Default::default(),
            lexical_source_policy: Default::default(),
            previous: None,
            admission: None,
            fd_pool: None,
            max_artifact_read_bytes: u64::MAX,
        },
        manifest,
    )?;
    if closure.manifest.source_graph_commit_epoch != index.source_graph_commit_epoch
        || closure.manifest.document_count != index.documents.len()
    {
        return Err(HawDBError::StorageIntegrity(
            "registered generation does not match its snapshot".into(),
        ));
    }
    Ok(())
}

/// Compares the in-memory resident projection with the published selector.
/// Epochs compare by content stamp: the snapshot and the lexical and vector
/// artifacts it validates were written at the selector's content epoch, which
/// a metadata-only advance (#1756) leaves behind its source epoch.
pub(super) fn validate_resident_snapshot_manifest(
    index: &SearchIndex,
    bytes: &[u8],
) -> Result<Option<u64>> {
    let manifest = SearchOutOfCoreManifestBody::decode(bytes)?;
    let manifest_content_epoch = manifest
        .content_source_graph_commit_epoch
        .or(manifest.source_graph_commit_epoch);
    let embedding = index.embedding_manifest.as_ref();
    let summary = index.vector_document_summary;
    let digest = summary.map_or_else(
        || lexical_documents_digest(&index.documents),
        |summary| summary.documents_digest,
    );
    let snapshot_mismatch = summary.is_some_and(|summary| {
        !manifest.resident_snapshot.is_some_and(|snapshot| {
            snapshot.metadata_only
                && snapshot.vector_document_count == summary.vector_document_count
        })
    }) || manifest
        .resident_snapshot
        .is_some_and(|snapshot| snapshot.metadata_only != summary.is_some());
    if snapshot_mismatch
        || manifest.document_count != index.document_count()
        || manifest.documents_digest != digest
        || manifest_content_epoch != index.artifact_source_graph_commit_epoch()
        || manifest.import_source_graph_commit_epoch != index.import_source_graph_commit_epoch
        || manifest.vector_scoring != index.vector_scoring
        || manifest.embedding_dimension != index.embedding_dimension
        || manifest.vector_index_binding
            != index
                .vector_index_descriptor
                .as_ref()
                .map(crate::vector_index::encode)
        || manifest.embedding_model.as_deref() != embedding.map(|identity| identity.model.as_str())
        || manifest.embedding_version.as_deref()
            != embedding.and_then(|identity| identity.version.as_deref())
    {
        return Err(HawDBError::SearchProjectionMismatch {
            projection: index.path.clone(),
            message: "resident search snapshot does not match the published immutable projection; incremental catch-up cannot repair it: rebuild it from the graph into a new directory with EmbeddedStoreHandle::rebuild_out_of_core_search_projection, or rebuild a resident projection with Database::rebuild_search_projection".into(),
        });
    }
    Ok(manifest
        .content_source_graph_commit_epoch
        .and(manifest.source_graph_commit_epoch))
}

#[cfg(test)]
pub(super) fn published_artifact_generations(
    root: &Path,
    analyzer_lexicon: &SearchAnalyzerLexicon,
) -> Result<Option<PublishedArtifactGenerations>> {
    let manifest_path = root.join(OUT_OF_CORE_MANIFEST_FILE);
    if !fs::try_exists(&manifest_path)? {
        return Ok(None);
    }
    let bytes = read_bounded_file(&manifest_path, MAX_OUT_OF_CORE_MANIFEST_BYTES)?;
    let manifest = SearchOutOfCoreManifestBody::decode(&bytes)?;
    let closure = load_artifact_closure_for_manifest(
        root,
        &SearchOutOfCoreConfig::default(),
        analyzer_lexicon,
        Default::default(),
        Default::default(),
        manifest,
        None,
        None,
    )?;
    Ok(Some(artifact_generations_from_manifest(&closure.manifest)))
}

pub(super) struct CapturedGenerations {
    pub(super) generations: Option<PublishedArtifactGenerations>,
    pub(super) memory: Option<crate::build_memory::read::ReaderMemory>,
    pub(super) resident_vector_absence_verified: bool,
    pub(super) resident_vector_receipt_verified: bool,
    pub(super) resident_snapshot_absent: bool,
    pub(super) work: captured_cleanup::VerificationWork,
}

pub(super) fn captured_artifact_generations(
    root_label: &Path,
    publication: &SearchProjectionPublishLease,
    analyzer_lexicon: &SearchAnalyzerLexicon,
    task: &hawdb_core::RuntimeTaskContext,
    options: crate::SearchProjectionCleanupOptions,
    admission: Option<&crate::build_memory::read::ReadAdmission<'_>>,
) -> Result<CapturedGenerations> {
    let task = admission.map_or(task, |admission| admission.task);
    let limits = captured_cleanup::Limits {
        artifact_bytes: options.max_verification_bytes.get(),
        total_bytes: options.max_verification_bytes.get(),
        files: options.max_verification_files.get(),
    };
    let source = captured_cleanup::Source::new(publication, task, limits);
    let config = SearchOutOfCoreConfig::default();
    match admission {
        Some(admission) => {
            let capture = if admission.is_synchronous() {
                None
            } else {
                Some(publication.cleanup_capture(admission)?)
            };
            let Some(file) = source.head_file(Some(admission))? else {
                source.prove_no_projection_files(root_label, Some(admission))?;
                return Ok(CapturedGenerations {
                    generations: None,
                    memory: None,
                    resident_vector_absence_verified: true,
                    resident_vector_receipt_verified: false,
                    resident_snapshot_absent: false,
                    work: source.work(),
                });
            };
            let bytes = admission.read_unbound_file(
                &file,
                MAX_OUT_OF_CORE_MANIFEST_BYTES.min(limits.total_bytes),
            )?;
            let _decode =
                admission.retained(SearchOutOfCoreManifestBody::decode_capacity(&bytes, task)?)?;
            let manifest = SearchOutOfCoreManifestBody::decode_with_context(&bytes, Some(task))?;
            // Fresh relative names must match the selected references even if
            // the shared FD cache already holds an older unlinked native file.
            if !admission.is_synchronous() {
                source.verify_manifest(&manifest, Some(admission))?;
            }
            let resident_vector_absence_verified = source.verify_resident_vector_absence(
                manifest.resident_snapshot,
                manifest.resident_snapshot_absent,
                Some(admission),
            )?;
            let resident_vector_receipt_verified = manifest.resident_snapshot.is_some();
            let records = manifest
                .segments
                .len()
                .checked_mul(4)
                .and_then(|n| n.checked_add(manifest.mutation_runs.len()))
                .ok_or_else(|| HawDBError::Execution("cleanup retention size overflow".into()))?;
            let memory = admission.retained(crate::build_memory::checked_mul(
                records,
                crate::build_memory::SET_ENTRY_BYTES,
            )?)?;
            verify_artifact_closure_with_context(
                ClosureLoadContext {
                    cleanup_source: admission.is_synchronous().then_some(&source),
                    validation_source: Some(&source),
                    capture: capture.as_ref(),
                    root: root_label,
                    config: &config,
                    analyzer_lexicon,
                    lexical_term_policy: Default::default(),
                    lexical_source_policy: Default::default(),
                    previous: None,
                    admission: Some(admission),
                    fd_pool: None,
                    // The verification ceiling bounds re-hashing, which the
                    // source enforces (and which skips files this process
                    // already verified). Opening the closure only needs each
                    // artifact the manifest names; in-memory metadata reads
                    // keep their reader-configuration maxima (#1755).
                    max_artifact_read_bytes: limits
                        .artifact_bytes
                        .max(manifest.largest_closure_artifact()),
                },
                &manifest,
            )?;
            Ok(CapturedGenerations {
                generations: Some(artifact_generations_from_manifest(&manifest)),
                memory: Some(memory),
                resident_vector_absence_verified,
                resident_vector_receipt_verified,
                resident_snapshot_absent: manifest.resident_snapshot.is_none()
                    && manifest.resident_snapshot_absent,
                work: source.work(),
            })
        }
        None => {
            if task.memory_reservation().is_some() {
                return Err(HawDBError::Execution(
                    "bound cleanup requires the originating admission".into(),
                ));
            }
            let _io = task
                .acquire_io_wave(std::num::NonZeroUsize::MIN)
                .map_err(HawDBError::from_execution_error)?;
            let Some(bytes) = source.head()? else {
                source.prove_no_projection_files(root_label, None)?;
                return Ok(CapturedGenerations {
                    generations: None,
                    memory: None,
                    resident_vector_absence_verified: true,
                    resident_vector_receipt_verified: false,
                    resident_snapshot_absent: false,
                    work: source.work(),
                });
            };
            let manifest = SearchOutOfCoreManifestBody::decode_with_context(&bytes, Some(task))?;
            let resident_vector_absence_verified = source.verify_resident_vector_absence(
                manifest.resident_snapshot,
                manifest.resident_snapshot_absent,
                None,
            )?;
            let resident_vector_receipt_verified = manifest.resident_snapshot.is_some();
            verify_artifact_closure_with_context(
                ClosureLoadContext {
                    cleanup_source: Some(&source),
                    validation_source: Some(&source),
                    capture: None,
                    root: root_label,
                    config: &config,
                    analyzer_lexicon,
                    lexical_term_policy: Default::default(),
                    lexical_source_policy: Default::default(),
                    previous: None,
                    admission: None,
                    fd_pool: None,
                    // The verification ceiling bounds re-hashing, which the
                    // source enforces (and which skips files this process
                    // already verified). Opening the closure only needs each
                    // artifact the manifest names (#1755).
                    max_artifact_read_bytes: limits
                        .artifact_bytes
                        .max(manifest.largest_closure_artifact()),
                },
                &manifest,
            )?;
            Ok(CapturedGenerations {
                generations: Some(artifact_generations_from_manifest(&manifest)),
                memory: None,
                resident_vector_absence_verified,
                resident_vector_receipt_verified,
                resident_snapshot_absent: manifest.resident_snapshot.is_none()
                    && manifest.resident_snapshot_absent,
                work: source.work(),
            })
        }
    }
}

impl SearchOutOfCoreManifestBody {
    /// Length of the largest artifact this manifest's closure names.
    fn largest_closure_artifact(&self) -> u64 {
        let segments = self.segments.iter().flat_map(|segment| {
            let objects = segment.objects;
            [
                objects.descriptor,
                objects.payload,
                objects.metadata,
                objects.vector,
                objects.layout,
                objects.lexical_manifest,
                objects.lexical_payload,
            ]
            .into_iter()
            .chain(objects.rabitq)
            .map(|object| object.byte_length)
        });
        let runs = self.mutation_runs.iter().map(|run| run.object.byte_length);
        segments.chain(runs).max().unwrap_or(0)
    }
}

fn artifact_generations_from_manifest(
    manifest: &SearchOutOfCoreManifestBody,
) -> PublishedArtifactGenerations {
    let mut lexical_generations = BTreeSet::new();
    let mut out_of_core_generations = BTreeSet::new();
    let mut rabitq_generations = BTreeSet::new();
    for artifact in &manifest.segments {
        lexical_generations.insert(artifact.generation);
        lexical_generations.insert(artifact.objects.lexical_generation);
        out_of_core_generations.insert(artifact.generation);
        if artifact.rabitq_artifact_file.is_some() {
            rabitq_generations.insert(artifact.generation);
        }
    }
    PublishedArtifactGenerations {
        active_generation: manifest.generation,
        lexical_generations,
        out_of_core_generations,
        mutation_run_generations: manifest
            .mutation_runs
            .iter()
            .map(|run| run.generation)
            .collect(),
        rabitq_generations,
    }
}

struct ResidentProducerReferences {
    descriptor: ArtifactObject,
    payload: ArtifactObject,
    lexical_generation: u64,
    lexical: crate::lexical_projection::ProducerReferences,
}

#[cfg(feature = "vector-search")]
pub(super) struct ResidentRaBitQArtifact {
    pub(super) reference: hawdb_storage::immutable_object::ObjectReference,
    pub(super) checksum: u64,
    pub(super) source_digest: u64,
    pub(super) vector_document_count: usize,
    pub(super) payload_checksum: u32,
    pub(super) peak_build_working_bytes: usize,
    pub(super) diskann_source_digest: Option<[u8; 32]>,
}

pub(super) struct ResidentPublicationPlan {
    pub(super) generation: u64,
    /// Write only generation-named artifacts, publish the selector, then
    /// install the unsuffixed current names as aliases. See
    /// [`recover_resident_aliases`] for the reopen half of this protocol.
    pub(super) deferred_aliases: bool,
    #[cfg(feature = "vector-search")]
    pub(super) rabitq: Option<ResidentRaBitQArtifact>,
}

pub(super) fn write_resident_artifacts(
    index: &SearchIndex,
    root: &Path,
    snapshot: &crate::snapshot_writer::SearchSnapshotWriteReport,
    plan: ResidentPublicationPlan,
    task: &hawdb_core::RuntimeTaskContext,
) -> Result<PublishedOutOfCoreProjection> {
    let generation = plan.generation;
    let memory = crate::build_memory::BuildMemory::new(task)?;
    let io = generation_writer::io::GenerationIo::new(&memory, task);
    let mut descriptor = SearchSegmentDescriptor::build(&index.documents);
    let (payload_name, descriptor_name) = if plan.deferred_aliases {
        (
            format!("search_projection_segment_payloads.{generation}.hawdb"),
            format!("search_projection_segments.{generation}.hawdb"),
        )
    } else {
        (
            SEARCH_SEGMENT_PAYLOAD_FILE.to_owned(),
            SEARCH_SEGMENT_DESCRIPTOR_FILE.to_owned(),
        )
    };
    let payload = super::write_search_segment_payloads(
        root,
        &payload_name,
        &index.documents,
        &mut descriptor,
        |file| ArtifactObject::from_reference(io.seal_file(file)?.reference),
    )?;
    let (descriptor_bytes, descriptor_object) = super::write_search_segment_descriptor_output(
        root,
        &descriptor_name,
        &descriptor,
        u64::MAX,
        |file| ArtifactObject::from_reference(io.seal_file(file)?.reference),
    )?;
    #[cfg(test)]
    resident_checkpoint_fault(ResidentCheckpointStep::SegmentArtifacts)?;
    let lexical_generation = generation;
    let writer = super::LexicalProjectionWriter::new(index.lexical_config)
        .with_context(memory.clone(), task.clone());
    let writer = if plan.deferred_aliases {
        writer.with_generation_manifest()
    } else {
        writer
    };
    let projection = writer.write(
        root,
        lexical_generation,
        index.source_graph_commit_epoch,
        lexical_analyzer_digest(&index.analyzer_lexicon),
        lexical_documents_digest(&index.documents),
        index.documents.values(),
        &index.analyzer_lexicon,
    )?;
    let lexical = projection.producer_references().ok_or_else(|| {
        HawDBError::StorageIntegrity(
            "resident checkpoint requires lexical producer references".into(),
        )
    })?;
    let producer_bytes = descriptor_bytes
        .saturating_add(payload.byte_length)
        .saturating_add(lexical.manifest.byte_length)
        .saturating_add(lexical.artifact.byte_length);
    index.replace_lexical_projection(Some(projection));
    #[cfg(test)]
    resident_checkpoint_fault(ResidentCheckpointStep::Lexical)?;
    let mut published = publish_out_of_core_projection(
        index,
        root,
        snapshot,
        &descriptor,
        plan,
        ResidentProducerReferences {
            descriptor: descriptor_object,
            payload,
            lexical_generation,
            lexical,
        },
        &io,
    )?;
    published.bytes_written = published.bytes_written.saturating_add(producer_bytes);
    Ok(published)
}

fn publish_out_of_core_projection(
    index: &SearchIndex,
    root: &Path,
    snapshot: &crate::snapshot_writer::SearchSnapshotWriteReport,
    descriptor: &SearchSegmentDescriptor,
    plan: ResidentPublicationPlan,
    producer: ResidentProducerReferences,
    io: &generation_writer::io::GenerationIo<'_>,
) -> Result<PublishedOutOfCoreProjection> {
    let generation = plan.generation;
    #[cfg(feature = "vector-search")]
    let rabitq = plan.rabitq;
    if !descriptor.matches_documents(&index.documents) {
        return Err(HawDBError::Storage(
            "search segment descriptor does not match checkpoint documents".to_string(),
        ));
    }
    let descriptor_file = format!("search_projection_segments.{generation}.hawdb");
    let payload_file = format!("search_projection_segment_payloads.{generation}.hawdb");
    let metadata_payload_file = format!("search_projection_metadata_payloads.{generation}.hawdb");
    let vector_payload_file = format!("search_projection_vector_payloads.{generation}.hawdb");
    let layout_file = format!("search_projection_out_of_core_layout.{generation}.hawdb");
    let lexical_manifest_file = format!("search_lexical.manifest.{generation}.hawdb");
    let mut bytes_written = 0u64;
    if !plan.deferred_aliases {
        // Legacy registered order: current names were written first and are
        // linked to their generation names before the selector.
        for (current, generation_file) in [
            (SEARCH_SEGMENT_DESCRIPTOR_FILE, &descriptor_file),
            (SEARCH_SEGMENT_PAYLOAD_FILE, &payload_file),
            (MANIFEST_FILE, &lexical_manifest_file),
        ] {
            bytes_written = bytes_written
                .saturating_add(io.link(&root.join(current), &root.join(generation_file))?);
        }
    }

    let (layout, metadata_object, vector_object) = write_out_of_core_sidecars(
        index,
        descriptor,
        generation,
        &root.join(&metadata_payload_file),
        &root.join(&vector_payload_file),
        io,
    )?;
    let metadata_payload_len = metadata_object.byte_length;
    let vector_payload_len = vector_object.byte_length;
    let layout_bytes = layout.encode()?;
    let layout_object = ArtifactObject::for_bytes(&layout_bytes);
    bytes_written = bytes_written.saturating_add(write_generation_artifact(
        &root.join(&layout_file),
        &layout_bytes,
    )?);
    bytes_written = bytes_written
        .saturating_add(metadata_payload_len)
        .saturating_add(vector_payload_len);

    let descriptor_bytes = fs::read(root.join(&descriptor_file))?;
    let lexical_manifest_bytes = fs::read(root.join(&lexical_manifest_file))?;
    let lexical_payload_file =
        crate::lexical_projection::artifact_file(producer.lexical_generation);
    let lexical_manifest_object = ArtifactObject::from_reference(producer.lexical.manifest)?;
    let lexical_payload_object = ArtifactObject::from_reference(producer.lexical.artifact)?;
    #[cfg(test)]
    AFTER_RESIDENT_SIDECARS.with(|hook| {
        if let Some(index) = hook.take() {
            let snapshot_file = crate::resident_snapshot_file(generation);
            let name = [
                &metadata_payload_file,
                &vector_payload_file,
                &layout_file,
                &descriptor_file,
                &payload_file,
                &lexical_manifest_file,
                &lexical_payload_file,
                &snapshot_file,
            ][index];
            let path = root.join(name);
            let mut bytes = fs::read(&path).unwrap();
            bytes[0] ^= 1;
            fs::write(&path, bytes).unwrap();
        }
    });
    for (name, object) in [
        (&metadata_payload_file, metadata_object),
        (&vector_payload_file, vector_object),
        (&layout_file, layout_object),
        (&descriptor_file, producer.descriptor),
        (&payload_file, producer.payload),
        (&lexical_manifest_file, lexical_manifest_object),
        (&lexical_payload_file, lexical_payload_object),
    ] {
        io.verify_object(&root.join(name), object)?;
    }
    if plan.deferred_aliases {
        // The selector's receipt is the writer's in-memory reference. Bind it
        // to the installed generation snapshot before the selector names it.
        io.verify_object(
            &root.join(crate::resident_snapshot_file(generation)),
            ArtifactObject::from_reference(snapshot.encoded_object)?,
        )?;
    }
    // The writer counted the vectors it encoded into exactly these bytes;
    // cleanup uses the count only for a snapshot inode verified above.
    captured_cleanup::remember_resident_vector_count(
        snapshot.encoded_object,
        snapshot.vector_document_count,
    );
    #[cfg(feature = "vector-search")]
    if let Some(artifact) = rabitq.as_ref() {
        io.verify_object(
            &root.join(format!("search_rabitq.{generation}.hawdb")),
            ArtifactObject::from_reference(artifact.reference)?,
        )?;
    }
    let objects = SegmentObjects {
        lexical_generation: producer.lexical_generation,
        descriptor: producer.descriptor,
        payload: producer.payload,
        metadata: metadata_object,
        vector: vector_object,
        layout: layout_object,
        lexical_manifest: lexical_manifest_object,
        lexical_payload: lexical_payload_object,
        #[cfg(feature = "vector-search")]
        rabitq: rabitq
            .as_ref()
            .map(|artifact| ArtifactObject::from_reference(artifact.reference))
            .transpose()?,
        #[cfg(not(feature = "vector-search"))]
        rabitq: None,
    };
    let embedding = index.embedding_manifest.as_ref();
    let manifest = SearchOutOfCoreManifestBody {
        format: OUT_OF_CORE_FORMAT.to_string(),
        format_version: manifest_version::BASE_VERSION,
        min_reader_version: manifest_version::BASE_VERSION,
        generation,
        resident_snapshot: Some(ResidentSnapshot {
            object: ArtifactObject::from_reference(snapshot.encoded_object)?,
            vector_document_count: snapshot.vector_document_count,
            metadata_only: false,
        }),
        resident_snapshot_absent: false,
        segments: vec![SearchOutOfCoreSegmentManifest {
            #[cfg(feature = "vector-search")]
            diskann_source_digest: rabitq
                .as_ref()
                .and_then(|artifact| artifact.diskann_source_digest),
            #[cfg(not(feature = "vector-search"))]
            diskann_source_digest: None,
            objects,
            segment_id: 0,
            level: 0,
            generation,
            descriptor_file,
            descriptor_len: descriptor_bytes.len() as u64,
            descriptor_checksum: checksum_bytes(&descriptor_bytes),
            payload_file,
            payload_len: fs::metadata(root.join(format!(
                "search_projection_segment_payloads.{generation}.hawdb"
            )))?
            .len(),
            metadata_payload_file,
            metadata_payload_len,
            vector_payload_file,
            vector_payload_len,
            layout_file,
            layout_len: layout_bytes.len() as u64,
            layout_checksum: checksum_bytes(&layout_bytes),
            lexical_manifest_file,
            lexical_manifest_len: lexical_manifest_bytes.len() as u64,
            lexical_manifest_checksum: checksum_bytes(&lexical_manifest_bytes),
            #[cfg(feature = "vector-search")]
            rabitq_artifact_file: rabitq
                .as_ref()
                .map(|_| format!("search_rabitq.{generation}.hawdb")),
            #[cfg(not(feature = "vector-search"))]
            rabitq_artifact_file: None,
            #[cfg(feature = "vector-search")]
            rabitq_artifact_len: rabitq
                .as_ref()
                .map(|artifact| artifact.reference.byte_length),
            #[cfg(not(feature = "vector-search"))]
            rabitq_artifact_len: None,
            #[cfg(feature = "vector-search")]
            rabitq_artifact_checksum: rabitq.as_ref().map(|artifact| artifact.checksum),
            #[cfg(not(feature = "vector-search"))]
            rabitq_artifact_checksum: None,
            #[cfg(feature = "vector-search")]
            rabitq_source_digest: rabitq.as_ref().map(|artifact| artifact.source_digest),
            #[cfg(not(feature = "vector-search"))]
            rabitq_source_digest: None,
            #[cfg(feature = "vector-search")]
            rabitq_vector_document_count: rabitq
                .as_ref()
                .map(|artifact| artifact.vector_document_count),
            #[cfg(not(feature = "vector-search"))]
            rabitq_vector_document_count: None,
            #[cfg(feature = "vector-search")]
            rabitq_payload_checksum: rabitq.as_ref().map(|artifact| artifact.payload_checksum),
            #[cfg(not(feature = "vector-search"))]
            rabitq_payload_checksum: None,
            #[cfg(feature = "vector-search")]
            rabitq_peak_build_working_bytes: rabitq
                .as_ref()
                .map(|artifact| artifact.peak_build_working_bytes),
            #[cfg(not(feature = "vector-search"))]
            rabitq_peak_build_working_bytes: None,
            document_count: index.documents.len(),
            documents_digest: lexical_documents_digest(&index.documents),
            source_graph_commit_epoch: index.source_graph_commit_epoch,
            // The resident descriptor keeps complete value sets (V3).
            descriptor_version: None,
            // The resident snapshot writer frames segments as envelopes.
            content_encoding: content_blocks::ContentEncoding::Stream1,
            metadata_encoding: metadata_blocks::MetadataEncoding::Stream1,
            vector_storage: VectorStorageMode::Replicated,
            vector_quantization: SearchVectorQuantizationMode::default(),
        }],
        mutation_runs: Vec::new(),
        document_count: index.documents.len(),
        documents_digest: lexical_documents_digest(&index.documents),
        source_graph_commit_epoch: index.source_graph_commit_epoch,
        content_source_graph_commit_epoch: None,
        import_source_graph_commit_epoch: index.import_source_graph_commit_epoch,
        embedding_model: embedding.map(|manifest| manifest.model.clone()),
        embedding_version: embedding.and_then(|manifest| manifest.version.clone()),
        embedding_dimension: embedding
            .map(|manifest| manifest.dimension)
            .or(index.embedding_dimension),
        vector_scoring: index.vector_scoring,
        vector_quantization: SearchVectorQuantizationMode::default(),
        lexical_analyzer_mode: index.analyzer_lexicon.lexical_analyzer_mode(),
        analyzer_language: index.analyzer_lexicon.analyzer_language(),
        compound_splitting: index.analyzer_lexicon.compound_splitting(),
        vector_index_binding: index
            .vector_index_descriptor
            .as_ref()
            .map(crate::vector_index::encode),
    };
    let manifest_path = root.join(OUT_OF_CORE_MANIFEST_FILE);
    let tmp_path = manifest_path.with_extension(format!("tmp.{generation}"));
    let manifest_bytes = manifest.encode()?;
    manifest_limit::admit_publication(root, manifest_bytes.len() as u64)?;
    {
        let mut file = File::create(&tmp_path)?;
        file.write_all(&manifest_bytes)?;
        file.sync_all()?;
    }
    #[cfg(test)]
    resident_checkpoint_fault(ResidentCheckpointStep::BeforeSelector)?;
    durable_replace_file(&tmp_path, &manifest_path)?;
    // The selector rename above is the commit point. Aliases are derived
    // names; reopen re-derives them if this process stops before they land.
    if plan.deferred_aliases {
        #[cfg(test)]
        resident_checkpoint_fault(ResidentCheckpointStep::AfterSelector)?;
        for (current, generation_file) in resident_aliases(generation) {
            bytes_written = bytes_written
                .saturating_add(io.link(&root.join(generation_file), &root.join(current))?);
            #[cfg(test)]
            resident_checkpoint_fault(ResidentCheckpointStep::AfterAlias(current))?;
        }
    }
    Ok(PublishedOutOfCoreProjection {
        generation,
        bytes_written: bytes_written.saturating_add(manifest_bytes.len() as u64),
    })
}

/// Unnumbered v1 compatibility alias filenames linked alongside a resident
/// snapshot by [`resident_aliases`]. Safe to retire only once no active or
/// retained fallback selector relies on a resident snapshot or names them.
pub(crate) const RESIDENT_COMPATIBILITY_ALIASES: [&str; 4] = [
    crate::SEARCH_SNAPSHOT_FILE,
    SEARCH_SEGMENT_PAYLOAD_FILE,
    SEARCH_SEGMENT_DESCRIPTOR_FILE,
    MANIFEST_FILE,
];

pub(crate) fn is_resident_compatibility_alias(name: &str) -> bool {
    RESIDENT_COMPATIBILITY_ALIASES.contains(&name)
}

fn manifest_allows_retiring_resident_aliases(manifest: &SearchOutOfCoreManifestBody) -> bool {
    manifest.resident_snapshot.is_none()
        && manifest.resident_snapshot_absent
        && !manifest.segments.iter().any(|segment| {
            [
                segment.descriptor_file.as_str(),
                segment.payload_file.as_str(),
                segment.metadata_payload_file.as_str(),
                segment.vector_payload_file.as_str(),
                segment.layout_file.as_str(),
                segment.lexical_manifest_file.as_str(),
            ]
            .into_iter()
            .chain(segment.rabitq_artifact_file.as_deref())
            .any(is_resident_compatibility_alias)
        })
        && !manifest
            .mutation_runs
            .iter()
            .any(|run| is_resident_compatibility_alias(&run.file))
}

/// Returns `true` only when no reader holds `publication`, the active selector
/// exists and decodes cleanly, and every present selector (active, `.prev`,
/// `.synced`) proves `resident_snapshot` is absent and names none of the
/// unnumbered compatibility aliases.
pub(crate) fn captured_selectors_allow_retiring_resident_aliases(
    publication: &SearchProjectionPublishLease,
) -> bool {
    if publication.has_readers() {
        return false;
    }
    let read_selector = |name: &str| -> Result<Option<SearchOutOfCoreManifestBody>> {
        let file = match publication.open_captured_child(name) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let bytes = crate::bounded_file::read_bounded_open_file(
            file,
            name,
            MAX_OUT_OF_CORE_MANIFEST_BYTES,
        )?;
        SearchOutOfCoreManifestBody::decode(&bytes).map(Some)
    };
    let Ok(Some(active)) = read_selector(OUT_OF_CORE_MANIFEST_FILE) else {
        return false;
    };
    if !manifest_allows_retiring_resident_aliases(&active) {
        return false;
    }
    for fallback in [PREVIOUS_MANIFEST_FILE, SYNCED_MANIFEST_FILE] {
        match read_selector(fallback) {
            Ok(Some(manifest)) if !manifest_allows_retiring_resident_aliases(&manifest) => {
                return false;
            }
            Ok(Some(_) | None) => {}
            Err(_) => return false,
        }
    }
    true
}

/// Current (unsuffixed) names and the generation names they alias, in the
/// order a resident checkpoint installs them after its selector.
fn resident_aliases(generation: u64) -> [(&'static str, String); 4] {
    [
        (
            crate::SEARCH_SNAPSHOT_FILE,
            crate::resident_snapshot_file(generation),
        ),
        // The payload precedes the descriptor that addresses its ranges.
        (
            SEARCH_SEGMENT_PAYLOAD_FILE,
            format!("search_projection_segment_payloads.{generation}.hawdb"),
        ),
        (
            SEARCH_SEGMENT_DESCRIPTOR_FILE,
            format!("search_projection_segments.{generation}.hawdb"),
        ),
        (
            MANIFEST_FILE,
            crate::lexical_projection::generation_manifest_file(generation),
        ),
    ]
}

/// Steps of a resident checkpoint at which tests stop it as a process abort
/// would: every earlier file operation has completed and nothing later runs.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResidentCheckpointStep {
    RaBitQ,
    Snapshot,
    SegmentArtifacts,
    Lexical,
    BeforeSelector,
    AfterSelector,
    AfterAlias(&'static str),
    Cleanup,
    EpochAdvanceBeforeSelector,
    EpochAdvanceAfterSelector,
}

#[cfg(test)]
thread_local! {
    static RESIDENT_CHECKPOINT_FAULT: std::cell::Cell<Option<ResidentCheckpointStep>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn inject_resident_checkpoint_fault(step: Option<ResidentCheckpointStep>) {
    RESIDENT_CHECKPOINT_FAULT.with(|fault| fault.set(step));
}

#[cfg(test)]
pub(crate) fn published_generation_for_test(root: &Path) -> u64 {
    SearchOutOfCoreManifestBody::decode(&fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap())
        .unwrap()
        .generation
}

#[cfg(test)]
pub(crate) fn resident_checkpoint_fault(step: ResidentCheckpointStep) -> Result<()> {
    if RESIDENT_CHECKPOINT_FAULT.with(|fault| fault.get()) == Some(step) {
        RESIDENT_CHECKPOINT_FAULT.with(|fault| fault.set(None));
        return Err(HawDBError::Storage(format!(
            "injected resident checkpoint abort at {step:?}"
        )));
    }
    Ok(())
}

/// Reopen half of the resident checkpoint protocol.
///
/// A resident checkpoint writes every artifact, including its snapshot, under
/// generation names and then renames the out-of-core manifest: that rename is
/// the single commit point. Only afterwards are the unsuffixed current names
/// (`search_projection.hawdb` and the descriptor, payload and lexical
/// manifest) replaced by hard links to the selected generation. A process or
/// power loss before the selector leaves every current name and the manifest
/// at the previous checkpoint. A loss after it leaves some current names one
/// generation behind; this repair re-links them from the generation the
/// manifest selects, after verifying each source against its manifest object.
///
/// The repair applies only when the selected generation's own snapshot exists
/// and matches the manifest receipt. Older layouts (no generation snapshot)
/// and generations published by other writers keep their existing behavior.
pub(super) fn recover_resident_aliases(root: &Path) -> Result<()> {
    sweep_resident_scratch(root);
    sweep_dead_generation_stages(root);
    let manifest_path = root.join(OUT_OF_CORE_MANIFEST_FILE);
    if !fs::try_exists(&manifest_path)? {
        return Ok(());
    }
    let Ok(manifest) = read_bounded_file(&manifest_path, MAX_OUT_OF_CORE_MANIFEST_BYTES)
        .and_then(|bytes| SearchOutOfCoreManifestBody::decode(&bytes))
    else {
        // Existing open validation reports an unreadable selector.
        return Ok(());
    };
    let Some(snapshot) = manifest
        .resident_snapshot
        .filter(|snapshot| !snapshot.metadata_only)
    else {
        return Ok(());
    };
    let [segment] = manifest.segments.as_slice() else {
        return Ok(());
    };
    // A metadata-only epoch advance (#1756) selects the same resident closure
    // under a newer selector generation; its aliases still name the content's.
    let generation = if manifest.content_source_graph_commit_epoch.is_some() {
        segment.generation
    } else {
        manifest.generation
    };
    let aliases = resident_aliases(generation);
    if !manifest.mutation_runs.is_empty()
        || segment.generation != generation
        || segment.payload_file != aliases[1].1
        || segment.descriptor_file != aliases[2].1
        || segment.lexical_manifest_file != aliases[3].1
    {
        return Ok(());
    }
    let objects = [
        snapshot.object,
        segment.objects.payload,
        segment.objects.descriptor,
        segment.objects.lexical_manifest,
    ];
    let task = hawdb_core::RuntimeTaskContext::default();
    let memory = crate::build_memory::BuildMemory::new(&task)?;
    let io = generation_writer::io::GenerationIo::new(&memory, &task);
    for (index, ((current, generation_file), object)) in aliases.iter().zip(objects).enumerate() {
        let source = root.join(generation_file);
        let target = root.join(current);
        if !fs::try_exists(&source)? {
            if index == 0 {
                // Not a deferred-alias publication: nothing to re-derive.
                return Ok(());
            }
            continue;
        }
        if same_file(&source, &target)?
            || (fs::try_exists(&target)? && file_matches_object(&target, object)?)
        {
            continue;
        }
        if !file_matches_object(&source, object)? {
            if index == 0 {
                return Ok(());
            }
            continue;
        }
        io.link(&source, &target)?;
    }
    Ok(())
}

/// Families a resident checkpoint writes under generation names and then
/// aliases. Their scratch names are private to that checkpoint.
const RESIDENT_ALIAS_STEMS: [&str; 4] = [
    "search_projection",
    "search_projection_segment_payloads",
    "search_projection_segments",
    "search_lexical.manifest",
];

/// Scratch a resident checkpoint can leave after a crash: an alias link
/// temporary (`<stem>.tmp.<pid>.<sequence>`) or a generation file's write
/// temporary (`<stem>.<generation>.hawdb.tmp` / `.hawdb.zstd.tmp`). Neither
/// is ever selected; a snapshot-sized one would otherwise persist forever.
fn is_resident_scratch(name: &str) -> bool {
    let digits = |value: &str| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit());
    RESIDENT_ALIAS_STEMS.iter().any(|stem| {
        let Some(rest) = name.strip_prefix(stem) else {
            return false;
        };
        if let Some(sequence) = rest.strip_prefix(".tmp.") {
            return sequence
                .split_once('.')
                .is_some_and(|(pid, sequence)| digits(pid) && digits(sequence));
        }
        rest.strip_prefix('.')
            .and_then(|rest| {
                rest.strip_suffix(".hawdb.zstd.tmp")
                    .or_else(|| rest.strip_suffix(".hawdb.tmp"))
            })
            .is_some_and(digits)
    })
}

/// Runs only while the caller holds the root's publication lease, so no live
/// checkpoint owns any of these names. Best effort, like generation cleanup:
/// a name that cannot be removed now is retried on the next open.
fn sweep_resident_scratch(root: &Path) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        if let Some(name) = entry.file_name().to_str()
            && is_resident_scratch(name)
        {
            let _ = fs::remove_file(root.join(name));
        }
    }
}

/// Conservative age required before sweeping a generation stage whose owning
/// PID namespace differs from the caller's or is unknown.
#[cfg(target_os = "linux")]
const STAGE_STALE_GRACE_PERIOD: Duration = Duration::from_secs(60 * 60);

#[cfg(target_os = "linux")]
struct GenerationStageOwner<'a> {
    pid: u32,
    scope: Option<&'a str>,
}

/// Formats a generation-writer stage directory name.
///
/// On Linux, when the current kernel boot id and PID namespace inode are
/// available, the name includes `<boot_id>-<pid_ns_inode>` so a later sweep in
/// another PID namespace never mistakes a live foreign writer for a dead local
/// PID while still allowing immediate reclamation within the same PID
/// namespace.
pub(crate) fn generation_stage_dir_name(pid: u32, sequence: u64) -> String {
    #[cfg(target_os = "linux")]
    let scope = linux_pid_namespace_scope();
    #[cfg(not(target_os = "linux"))]
    let scope: Option<String> = None;
    generation_stage_dir_name_with_scope(pid, sequence, scope.as_deref())
}

fn generation_stage_dir_name_with_scope(pid: u32, sequence: u64, scope: Option<&str>) -> String {
    use std::fmt::Write as _;
    let mut name = String::with_capacity(128);
    match scope {
        Some(scope) => {
            let _ = write!(name, ".search-generation.{pid}.{sequence}.{scope}.stage");
        }
        None => {
            let _ = write!(name, ".search-generation.{pid}.{sequence}.stage");
        }
    }
    name
}

#[cfg(target_os = "linux")]
fn linux_pid_namespace_scope() -> Option<String> {
    let boot_id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let mut boot_hex = String::with_capacity(32);
    for byte in boot_id.trim().bytes() {
        if byte == b'-' {
            continue;
        }
        if !byte.is_ascii_hexdigit() {
            return None;
        }
        boot_hex.push((byte as char).to_ascii_lowercase());
    }
    if boot_hex.len() != 32 {
        return None;
    }
    let ns_link = std::fs::read_link("/proc/self/ns/pid").ok()?;
    let inode_str = ns_link.to_str()?.strip_prefix("pid:[")?.strip_suffix(']')?;
    let inode = inode_str.parse::<u64>().ok()?;
    Some(format!("{boot_hex}-{inode}"))
}

/// Parses `.search-generation.<pid>.<sequence>[.<scope>].stage`, returning
/// `None` for any other name.
#[cfg(target_os = "linux")]
fn parse_generation_stage_dir_name(name: &str) -> Option<GenerationStageOwner<'_>> {
    let rest = name
        .strip_prefix(".search-generation.")?
        .strip_suffix(".stage")?;
    let mut parts = rest.split('.');
    let pid_str = parts.next()?;
    let sequence_str = parts.next()?;
    let scope = parts.next();
    if parts.next().is_some() {
        return None;
    }
    let digits = |value: &str| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit());
    if !digits(pid_str) || !digits(sequence_str) {
        return None;
    }
    if let Some(scope_str) = scope
        && (scope_str.is_empty()
            || !scope_str
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'))
    {
        return None;
    }
    let pid = pid_str.parse::<u32>().ok()?;
    Some(GenerationStageOwner { pid, scope })
}

/// Verifies `/proc` belongs to this process's own PID namespace (for example,
/// `unshare --pid` without remounting `/proc` leaves `/proc/self` pointing at
/// the outer namespace's PID).
#[cfg(target_os = "linux")]
fn proc_matches_own_pid(own_pid: u32) -> bool {
    std::fs::read_link("/proc/self")
        .ok()
        .and_then(|target| target.to_str().map(|s| s == own_pid.to_string()))
        .unwrap_or(false)
}

#[cfg(target_os = "linux")]
fn stage_exceeds_grace_period(path: &Path, now: SystemTime, grace: Duration) -> bool {
    let Ok(root_meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if !root_meta.is_dir() {
        return false;
    }
    let Ok(mut newest_mtime) = root_meta.modified() else {
        return false;
    };
    let mut pending_dirs = vec![path.to_path_buf()];
    while let Some(dir) = pending_dirs.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            return false;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                return false;
            };
            let entry_path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&entry_path) else {
                return false;
            };
            let Ok(mtime) = meta.modified() else {
                return false;
            };
            if mtime > newest_mtime {
                newest_mtime = mtime;
            }
            if meta.is_dir() {
                pending_dirs.push(entry_path);
            }
        }
    }
    let Ok(age) = now.duration_since(newest_mtime) else {
        return false;
    };
    age >= grace
}

#[cfg(target_os = "linux")]
fn should_sweep_stage_owner(
    owner: GenerationStageOwner<'_>,
    own_pid: u32,
    local_scope: Option<&str>,
    proc_trusted: bool,
    path: &Path,
    now: SystemTime,
    grace: Duration,
) -> bool {
    match (owner.scope, local_scope) {
        // Same boot and PID namespace: `/proc/<pid>` is authoritative, so dead
        // writers are reclaimed immediately while live writers are always kept.
        (Some(stage_scope), Some(local)) if stage_scope == local => {
            owner.pid != own_pid
                && proc_trusted
                && !Path::new("/proc").join(owner.pid.to_string()).exists()
        }
        // Foreign PID namespace / different boot / unreadable local scope:
        // local `/proc/<pid>` cannot prove the writer is dead. Require every
        // entry in the stage to age past the conservative grace window.
        (Some(_), _) => stage_exceeds_grace_period(path, now, grace),
        // Unscoped stage (legacy name or namespace metadata unavailable): never
        // sweep a locally live PID, and still enforce the grace window when the
        // PID is absent locally in case it belongs to another PID namespace.
        (None, _) => {
            if proc_trusted
                && (owner.pid == own_pid || Path::new("/proc").join(owner.pid.to_string()).exists())
            {
                return false;
            }
            stage_exceeds_grace_period(path, now, grace)
        }
    }
}

/// Removes `.search-generation.<pid>.<seq>[.<scope>].stage` directories left
/// by a dead writer process. A stage is private build scratch: its artifacts
/// are linked into the root before a selector names them, so no selector reads
/// one.
///
/// Conservative by construction. Same-namespace stages are swept immediately
/// when `/proc/<pid>` is absent; stages from another PID namespace (or unscoped
/// stages whose owner PID is not live locally) are swept only after their
/// newest entry mtime is older than [`STAGE_STALE_GRACE_PERIOD`]. Directories
/// are also kept when not a real directory (never follows a symlink), or when
/// the active or previous selector mentions their name. Runs only under the
/// root's publication lease, like [`sweep_resident_scratch`]. Best effort:
/// failures are retried on the next open.
#[cfg(target_os = "linux")]
fn sweep_dead_generation_stages(root: &Path) {
    sweep_dead_generation_stages_with(root, SystemTime::now(), STAGE_STALE_GRACE_PERIOD);
}

#[cfg(not(target_os = "linux"))]
fn sweep_dead_generation_stages(_root: &Path) {}

#[cfg(target_os = "linux")]
fn sweep_dead_generation_stages_with(root: &Path, now: SystemTime, grace: Duration) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    let own_pid = std::process::id();
    let local_scope = linux_pid_namespace_scope();
    let proc_trusted = proc_matches_own_pid(own_pid);
    let mut selectors: Option<Vec<u8>> = None;
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let Some(owner) = parse_generation_stage_dir_name(name) else {
            continue;
        };
        let path = root.join(name);
        if !fs::symlink_metadata(&path).is_ok_and(|metadata| metadata.is_dir()) {
            continue;
        }
        if !should_sweep_stage_owner(
            owner,
            own_pid,
            local_scope.as_deref(),
            proc_trusted,
            &path,
            now,
            grace,
        ) {
            continue;
        }
        let selectors = selectors.get_or_insert_with(|| {
            let mut bytes = Vec::new();
            for file in [OUT_OF_CORE_MANIFEST_FILE, PREVIOUS_MANIFEST_FILE] {
                if let Ok(contents) = fs::read(root.join(file)) {
                    bytes.extend_from_slice(&contents);
                }
            }
            bytes
        });
        if selectors
            .windows(name.len())
            .any(|window| window == name.as_bytes())
        {
            continue;
        }
        let _ = fs::remove_dir_all(&path);
    }
}

#[cfg(unix)]
pub(super) fn same_file(left: &Path, right: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let left = fs::metadata(left)?;
    let right = match fs::metadata(right) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    Ok(left.dev() == right.dev() && left.ino() == right.ino())
}

#[cfg(windows)]
pub(super) fn same_file(left: &Path, right: &Path) -> Result<bool> {
    hawdb_storage::file_io::same_native_file(left, right).map_err(Into::into)
}

#[cfg(not(any(unix, windows)))]
pub(super) fn same_file(_left: &Path, _right: &Path) -> Result<bool> {
    // Keep content verification as the conservative fallback on targets
    // without a native file identity implementation.
    Ok(false)
}

fn file_matches_object(path: &Path, object: ArtifactObject) -> Result<bool> {
    use hawdb_storage::immutable_object::ObjectReferenceWriter;
    let expected = object.reference();
    let mut file = File::open(path)?;
    if file.metadata()?.len() != expected.byte_length {
        return Ok(false);
    }
    let mut writer =
        ObjectReferenceWriter::new(expected.kind, expected.format_version, expected.byte_length)
            .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        writer.write_all(&buffer[..read])?;
    }
    Ok(writer.finish().ok() == Some(expected))
}

#[cfg(test)]
thread_local! {
    static AFTER_RESIDENT_SIDECARS: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

fn write_out_of_core_sidecars(
    index: &SearchIndex,
    descriptor: &SearchSegmentDescriptor,
    generation: u64,
    metadata_path: &Path,
    vector_path: &Path,
    io: &generation_writer::io::GenerationIo<'_>,
) -> Result<(SearchOutOfCoreLayoutBody, ArtifactObject, ArtifactObject)> {
    let metadata_tmp = temporary_artifact_path(metadata_path);
    let vector_tmp = temporary_artifact_path(vector_path);
    let mut metadata_guard = CandidateFileGuard::new(metadata_tmp.clone());
    let mut vector_guard = CandidateFileGuard::new(vector_tmp.clone());
    let mut metadata_offset = 0u64;
    let mut vector_offset = 0u64;
    let mut vector_ordinal = 0u64;
    let mut layouts = Vec::with_capacity(descriptor.segments.len());
    let metadata_object;
    let vector_object;
    {
        let mut metadata_file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&metadata_tmp)?;
        let mut vector_file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&vector_tmp)?;

        for segment in &descriptor.segments {
            let documents = index
                .documents
                .range_documents(&segment.first_document_id, &segment.last_document_id)
                .map(|(_, document)| document)
                .collect::<Vec<_>>();
            if documents.len() != segment.document_count {
                return Err(HawDBError::Storage(format!(
                    "search sidecar segment {} has {} documents, expected {}",
                    segment.segment_id,
                    documents.len(),
                    segment.document_count
                )));
            }

            let mut metadata_body = String::from("HAWDB_SEARCH_METADATA_SEGMENT_V1\n");
            let mut vectors = Vec::new();
            for &document in &documents {
                let document_vector_ordinal = document.embedding.as_ref().map(|_| vector_ordinal);
                metadata_body.push_str(&format!(
                    "meta\t{}\t{}\t{}\n",
                    encode_string(&document.id),
                    document_vector_ordinal
                        .map(|ordinal| ordinal.to_string())
                        .unwrap_or_else(|| "-".to_string()),
                    encode_metadata(&document.metadata)
                ));
                if let Some(embedding) = document.embedding.as_deref() {
                    if embedding.is_empty() {
                        return Err(HawDBError::Storage(format!(
                            "search document {} has an empty embedding",
                            document.id
                        )));
                    }
                    vectors.push((document.id.as_str(), embedding));
                    vector_ordinal = vector_ordinal.checked_add(1).ok_or_else(|| {
                        HawDBError::Storage("search vector ordinal overflow".to_string())
                    })?;
                }
            }
            let vector_count = vectors.len();

            let metadata_payload = encode_search_snapshot_text(&metadata_body)?;
            let mut vector_payload = Vec::new();
            vector_segment::encode_into(&vectors, &mut vector_payload, || Ok(()))?;
            let metadata = append_sidecar_payload(
                &mut metadata_file,
                &mut metadata_offset,
                &metadata_payload,
                segment.document_count,
            )?;
            let postings = if postings::write_enabled() {
                let defaults = SearchOutOfCoreConfig::default();
                let limit = defaults
                    .max_uncompressed_segment_bytes
                    .get()
                    .min(defaults.max_compressed_segment_bytes.get());
                postings::encode(&documents, None, limit, || Ok(()))?
                    .map(|encoded| {
                        append_sidecar_payload(
                            &mut metadata_file,
                            &mut metadata_offset,
                            &encoded.payload,
                            segment.document_count,
                        )
                    })
                    .transpose()?
            } else {
                None
            };
            let vectors = append_sidecar_payload(
                &mut vector_file,
                &mut vector_offset,
                &vector_payload,
                vector_count,
            )?;
            layouts.push(SearchOutOfCoreSegmentLayout {
                segment_id: segment.segment_id,
                vector_ordinal_base: vector_ordinal.saturating_sub(vector_count as u64),
                metadata,
                vectors,
                postings,
            });
        }

        metadata_file.sync_all()?;
        vector_file.sync_all()?;
        metadata_object =
            ArtifactObject::from_reference(io.seal_file(&mut metadata_file)?.reference)?;
        vector_object = ArtifactObject::from_reference(io.seal_file(&mut vector_file)?.reference)?;
    }
    durable_replace_file(&metadata_tmp, metadata_path)?;
    metadata_guard.disarm();
    durable_replace_file(&vector_tmp, vector_path)?;
    vector_guard.disarm();
    Ok((
        SearchOutOfCoreLayoutBody {
            format: postings::layout_format().to_string(),
            generation,
            document_count: descriptor.document_count,
            segments: layouts,
        },
        metadata_object,
        vector_object,
    ))
}

fn append_sidecar_payload(
    file: &mut impl Write,
    offset: &mut u64,
    payload: &[u8],
    entry_count: usize,
) -> Result<SearchOutOfCoreRange> {
    append_sidecar_payload_with_context(file, offset, payload, entry_count, None)
}

fn append_sidecar_payload_with_context(
    file: &mut impl Write,
    offset: &mut u64,
    payload: &[u8],
    entry_count: usize,
    task: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<SearchOutOfCoreRange> {
    let length = u64::try_from(payload.len()).map_err(|_| {
        HawDBError::Storage("search sidecar payload length exceeds u64".to_string())
    })?;
    let checksum = crate::build_control::write_checksummed(file, payload, task)?;
    let range = SearchOutOfCoreRange {
        offset: *offset,
        length,
        checksum,
        entry_count,
    };
    *offset = offset
        .checked_add(length)
        .ok_or_else(|| HawDBError::Storage("search sidecar payload offset overflow".to_string()))?;
    Ok(range)
}

enum HydratedHits {
    Empty,
    Documents(hydration::query::Loaded),
    Sidecars(hydration::sidecar::Hits),
}

enum HydratedHit {
    Document(hydration::query::Document),
    Sidecar(hydration::sidecar::SidecarHit),
}

impl HydratedHits {
    fn remove(&mut self, id: &str) -> Option<HydratedHit> {
        match self {
            Self::Empty => None,
            Self::Documents(loaded) => loaded.remove(id).map(HydratedHit::Document),
            Self::Sidecars(hits) => hits.remove(id).map(HydratedHit::Sidecar),
        }
    }
}

struct HitHydrationContext<'a> {
    overlay: Option<&'a SearchOutOfCoreDeltaOverlay>,
    query_terms: &'a BTreeSet<String>,
    query_embedding: Option<&'a [f32]>,
    mode: SearchMode,
    fallback_reason_codes: &'a [SearchFallbackReasonCode],
    fallback_reasons: &'a [String],
    projection_freshness: &'a SearchProjectionFreshness,
    query: Option<crate::lexical_projection::QueryContext<'a>>,
    output_memory: query_output::Memory<'a>,
}

struct CandidateFileGuard {
    path: PathBuf,
    armed: bool,
}

impl CandidateFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CandidateFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn search_document_bytes(document: &SearchDocument) -> u64 {
    let scalar = document
        .id
        .len()
        .saturating_add(document.title.len())
        .saturating_add(document.content.len())
        .saturating_add(
            document
                .metadata
                .iter()
                .fold(0usize, |bytes, (key, value)| {
                    bytes.saturating_add(key.len()).saturating_add(value.len())
                }),
        );
    let vector = document
        .embedding
        .as_ref()
        .map(|embedding| embedding.len().saturating_mul(std::mem::size_of::<f32>()))
        .unwrap_or(0);
    scalar.saturating_add(vector) as u64
}

fn validate_out_of_core_range(
    range: SearchOutOfCoreRange,
    expected_offset: u64,
    artifact_len: u64,
    max_compressed_segment_bytes: u64,
    segment_id: u64,
    kind: &str,
) -> Result<()> {
    if range.offset != expected_offset || range.length == 0 {
        return Err(HawDBError::Storage(format!(
            "search segment {segment_id} has an invalid {kind} sidecar range"
        )));
    }
    if range.length > max_compressed_segment_bytes {
        return Err(HawDBError::Storage(format!(
            "search segment {segment_id} {kind} sidecar requires {} compressed bytes, exceeding {max_compressed_segment_bytes}",
            range.length
        )));
    }
    let end = range.offset.checked_add(range.length).ok_or_else(|| {
        HawDBError::Storage(format!(
            "search segment {segment_id} {kind} sidecar range overflows"
        ))
    })?;
    if end > artifact_len {
        return Err(HawDBError::Storage(format!(
            "search segment {segment_id} {kind} sidecar exceeds its payload length"
        )));
    }
    Ok(())
}

fn select_disk_candidates<'a>(
    candidates: &'a [SearchScoredCandidate],
    mut is_superseded: impl FnMut(&str) -> bool,
) -> std::borrow::Cow<'a, [SearchScoredCandidate]> {
    if !candidates
        .iter()
        .any(|candidate| is_superseded(&candidate.id))
    {
        return std::borrow::Cow::Borrowed(candidates);
    }
    std::borrow::Cow::Owned(
        candidates
            .iter()
            .filter(|candidate| !is_superseded(&candidate.id))
            .cloned()
            .collect(),
    )
}

fn read_out_of_core_payload_range(
    file: &File,
    range: SearchOutOfCoreRange,
    segment_id: u64,
    kind: &str,
    metrics: &mut SearchOutOfCoreMetrics,
) -> Result<Vec<u8>> {
    let mut payload = Vec::new();
    read_out_of_core_payload_range_into(file, range, segment_id, kind, metrics, &mut payload)?;
    Ok(payload)
}

fn read_out_of_core_payload_range_into(
    file: &File,
    range: SearchOutOfCoreRange,
    segment_id: u64,
    kind: &str,
    metrics: &mut SearchOutOfCoreMetrics,
    payload: &mut Vec<u8>,
) -> Result<()> {
    payload.clear();
    let length = usize::try_from(range.length).map_err(|_| {
        HawDBError::Storage(format!(
            "search segment {segment_id} {kind} payload length exceeds the platform address space"
        ))
    })?;
    payload.resize(length, 0);
    if let Err(error) = read_search_range(file, range.offset, payload) {
        payload.clear();
        return Err(error);
    }
    metrics.segment_range_reads = metrics.segment_range_reads.saturating_add(1);
    metrics.segment_bytes_read = metrics.segment_bytes_read.saturating_add(range.length);
    let actual_checksum = checksum_bytes(payload);
    if actual_checksum != range.checksum {
        payload.clear();
        return Err(HawDBError::SearchProjectionIntegrity {
            detail: format!(
                "search segment {segment_id} {kind} payload checksum mismatch: expected {}, got {actual_checksum}",
                range.checksum
            ),
            artifact: Some(hawdb_core::SearchProjectionArtifact {
                kind: format!("segment_{kind}_payload"),
                path: String::new(),
            }),
        });
    }
    Ok(())
}

fn decode_metadata_segment(
    text: &str,
    segment: &SearchSegmentDescriptorEntry,
    expected_count: usize,
    keys: Option<&crate::MetadataKeys>,
) -> Result<Vec<SearchMetadataDocument>> {
    let mut lines = text.lines();
    if lines.next() != Some("HAWDB_SEARCH_METADATA_SEGMENT_V1") {
        return Err(HawDBError::Storage(format!(
            "search segment {} metadata sidecar has an invalid header",
            segment.segment_id
        )));
    }
    let mut documents = Vec::with_capacity(expected_count);
    for line in lines {
        let fields = line.split('\t').collect::<Vec<_>>();
        match fields.as_slice() {
            ["meta", raw_id, raw_vector_ordinal, raw_metadata] => {
                documents.push(SearchMetadataDocument {
                    id: decode_string(raw_id)?,
                    vector_ordinal: decode_optional_vector_ordinal(raw_vector_ordinal)?,
                    metadata: crate::decode_metadata_keys(raw_metadata, keys)?,
                })
            }
            _ => {
                return Err(HawDBError::Storage(format!(
                    "search segment {} has an invalid metadata sidecar line",
                    segment.segment_id
                )));
            }
        }
    }
    if documents.len() != expected_count
        || documents.first().map(|document| document.id.as_str())
            != Some(segment.first_document_id.as_str())
        || documents.last().map(|document| document.id.as_str())
            != Some(segment.last_document_id.as_str())
        || documents.windows(2).any(|pair| pair[0].id >= pair[1].id)
    {
        return Err(HawDBError::Storage(format!(
            "search segment {} metadata sidecar count, bounds, or ordering mismatch",
            segment.segment_id
        )));
    }
    Ok(documents)
}

fn decode_optional_vector_ordinal(raw: &str) -> Result<Option<u64>> {
    if raw == "-" {
        return Ok(None);
    }
    raw.parse::<u64>().map(Some).map_err(|_| {
        HawDBError::Storage("search metadata sidecar has an invalid vector ordinal".to_string())
    })
}

fn matched_span_bytes_for(span: &super::SearchMatchedSpan) -> u64 {
    (span.field.len() as u64)
        .saturating_add(span.text.len() as u64)
        .saturating_add(span.term.len() as u64)
        .saturating_add(std::mem::size_of::<super::SearchMatchedSpan>() as u64)
}

fn read_bound_artifact(
    path: &Path,
    expected_len: u64,
    expected_checksum: u64,
    max_bytes: u64,
    name: &str,
) -> Result<Vec<u8>> {
    if expected_len > max_bytes {
        return Err(HawDBError::Storage(format!(
            "{name} exceeds the manifest read budget"
        )));
    }
    let bytes = read_bound_file(path, expected_len, name)?;
    if bytes.len() as u64 != expected_len || checksum_bytes(&bytes) != expected_checksum {
        return Err(HawDBError::Storage(format!(
            "{name} length or checksum mismatch"
        )));
    }
    Ok(bytes)
}

fn open_exact_length_artifact(path: &Path, expected_len: u64, name: &str) -> Result<File> {
    let file = File::open(path)?;
    let actual_len = file.metadata()?.len();
    if actual_len != expected_len {
        return Err(HawDBError::Storage(format!(
            "{name} length mismatch: expected {expected_len}, got {actual_len}"
        )));
    }
    Ok(file)
}

fn open_exact_length_artifact_with_pool(
    path: &Path,
    expected_len: u64,
    name: &str,
    fd_pool: Option<(
        &hawdb_storage::file_io::ReadOnlyFilePool,
        Option<hawdb_storage::file_io::SourceDirectoryIdentity>,
    )>,
    artifact_key: artifact_key::ArtifactKey,
) -> Result<File> {
    match fd_pool {
        Some((pool, identity)) => {
            let pin_factory = identity
                .map(|id| root_registry::OrdinaryReaderPin::eviction_pin_factory(id, artifact_key));
            File::open_pooled_read_only_with_pin(pool, path, expected_len, pin_factory).map_err(
                |error| {
                    if error.kind() == std::io::ErrorKind::InvalidData {
                        HawDBError::or_stop(&error, || {
                            HawDBError::Storage(format!("{name}: {error}"))
                        })
                    } else if error.kind() == std::io::ErrorKind::NotFound {
                        // A derived Search artifact that the selector names is
                        // gone. The graph is untouched, so this is damage to
                        // the projection (the host degrades Search and
                        // rebuilds), never a failure of the canonical store.
                        HawDBError::SearchProjectionIntegrity {
                            detail: format!("{name} is missing"),
                            artifact: Some(hawdb_core::SearchProjectionArtifact {
                                kind: name.to_string(),
                                path: path.display().to_string(),
                            }),
                        }
                    } else {
                        error.into()
                    }
                },
            )
        }
        None => open_exact_length_artifact(path, expected_len, name),
    }
}

fn read_marker_lines_bounded(path: &Path, max_bytes: u64) -> Result<Vec<String>> {
    // Only a missing entry means no marker. Do not hide lookup errors or
    // treat an existing but unreadable symlink as proof of freshness.
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    }
    let bytes = read_bounded_file(path, max_bytes)?;
    let content = std::str::from_utf8(&bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("search marker is not UTF-8: {error}"))
        })
    })?;
    Ok(content
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect())
}

pub(super) fn next_generation(root: &Path, max_lexical_manifest_bytes: u64) -> Result<u64> {
    let manifest_path = root.join(OUT_OF_CORE_MANIFEST_FILE);
    if !fs::try_exists(&manifest_path)? {
        return Ok(1);
    }
    let active_generation = match read_bounded_file(&manifest_path, MAX_OUT_OF_CORE_MANIFEST_BYTES)
        .and_then(|bytes| SearchOutOfCoreManifestBody::decode(&bytes))
        .map(|manifest| manifest.generation)
    {
        Ok(generation) => generation,
        // A selector for a newer reader is intact; never publish over it (#1763).
        Err(error @ (HawDBError::FileDescriptors(_) | HawDBError::UnsupportedStorageFormat(_))) => {
            return Err(error)
        }
        Err(_) => latest_recoverable_lexical_generation(root, max_lexical_manifest_bytes)?,
    };
    active_generation
        .checked_add(1)
        .ok_or_else(|| HawDBError::Storage("search out-of-core generation overflow".to_string()))
}

fn latest_recoverable_lexical_generation(root: &Path, max_manifest_bytes: u64) -> Result<u64> {
    let mut latest = 0u64;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Some(generation) = name
            .strip_prefix("search_lexical.manifest.")
            .and_then(|value| value.strip_suffix(".hawdb"))
            .and_then(|value| value.parse::<u64>().ok())
        else {
            continue;
        };
        if lexical_manifest_generation(&entry.path(), max_manifest_bytes)? == Some(generation) {
            latest = latest.max(generation);
        }
    }
    Ok(latest)
}

fn write_generation_artifact(target: &Path, bytes: &[u8]) -> Result<u64> {
    let tmp = temporary_artifact_path(target);
    let mut guard = CandidateFileGuard::new(tmp.clone());
    {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    durable_replace_file(&tmp, target)?;
    guard.disarm();
    Ok(bytes.len() as u64)
}

fn temporary_artifact_path(target: &Path) -> PathBuf {
    target.with_extension(format!(
        "tmp.{}.{}",
        std::process::id(),
        CANDIDATE_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ))
}

/// Unadmitted serving source for one vector segment payload.
struct PlainVectorSource<'a> {
    file: &'a File,
    offset: u64,
}

impl vector_segment::Source for PlainVectorSource<'_> {
    fn read_exact_at(&mut self, offset: u64, output: &mut [u8]) -> Result<()> {
        let offset = self
            .offset
            .checked_add(offset)
            .ok_or_else(|| HawDBError::Storage("search vector range offset overflow".into()))?;
        read_search_range(self.file, offset, output)
    }

    fn reserve(&mut self, _bytes: usize) -> Result<()> {
        Ok(())
    }

    fn checkpoint(&mut self) -> Result<()> {
        Ok(())
    }
}

fn read_search_range(file: &File, offset: u64, bytes: &mut [u8]) -> Result<()> {
    #[cfg(any(unix, windows))]
    {
        match hawdb_storage::io::read_exact_at(file, bytes, offset) {
            Ok(()) => Ok(()),
            #[cfg(windows)]
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => Err(
                HawDBError::Storage("search range read reached an unexpected EOF".to_string()),
            ),
            // A pooled artifact reopened by name after an eviction is gone: the
            // projection is damaged, the canonical store is not.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Err(HawDBError::SearchProjectionIntegrity {
                    detail: "a search artifact the selector names is missing".into(),
                    artifact: None,
                })
            }
            Err(error) => Err(error.into()),
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (file, offset, bytes);
        Err(HawDBError::Storage(
            "search out-of-core range reads are unsupported on this platform".to_string(),
        ))
    }
}

fn descriptor_segment_for_document<'a>(
    segments: &'a [SearchSegmentDescriptorEntry],
    id: &str,
) -> Option<&'a SearchSegmentDescriptorEntry> {
    let index = segments
        .binary_search_by(|segment| {
            if segment.last_document_id.as_str() < id {
                CmpOrdering::Less
            } else if segment.first_document_id.as_str() > id {
                CmpOrdering::Greater
            } else {
                CmpOrdering::Equal
            }
        })
        .ok()?;
    segments.get(index)
}

#[cfg(feature = "vector-search")]
pub(super) fn seal_resident_candidate(
    file: &mut File,
    task: &hawdb_core::RuntimeTaskContext,
) -> Result<(hawdb_storage::immutable_object::ObjectReference, u64)> {
    let memory = crate::build_memory::BuildMemory::new(task)?;
    let (seal, checksum) =
        generation_writer::io::GenerationIo::new(&memory, task).seal_file_with_checksum(file)?;
    Ok((seal.reference, checksum))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "out_of_core/recovery_tests.rs"]
mod recovery_tests;

#[cfg(test)]
mod slice17_buffer_tests {
    use super::*;
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn payload_range_into_reuses_buffer_long_to_short_and_clears_on_errors() {
        let path = std::env::temp_dir().join(format!(
            "hawdb_s17_payload_range_{}_{}.bin",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let long_bytes = vec![0xA5u8; 4096];
        let short_bytes = b"tiny".to_vec();
        {
            let mut file = File::create(&path).unwrap();
            file.write_all(&long_bytes).unwrap();
            file.write_all(&short_bytes).unwrap();
            file.sync_all().unwrap();
        }
        let file = File::open(&path).unwrap();
        let mut metrics = SearchOutOfCoreMetrics::default();
        let mut buf = Vec::new();

        let long_range = SearchOutOfCoreRange {
            offset: 0,
            length: long_bytes.len() as u64,
            checksum: checksum_bytes(&long_bytes),
            entry_count: 1,
        };
        read_out_of_core_payload_range_into(
            &file,
            long_range,
            1,
            "postings",
            &mut metrics,
            &mut buf,
        )
        .unwrap();
        assert_eq!(buf, long_bytes);
        let orig_ptr = buf.as_ptr();
        let orig_cap = buf.capacity();

        // Short read reuses the exact allocation with no trailing bytes from the long read.
        let short_range = SearchOutOfCoreRange {
            offset: long_bytes.len() as u64,
            length: short_bytes.len() as u64,
            checksum: checksum_bytes(&short_bytes),
            entry_count: 1,
        };
        read_out_of_core_payload_range_into(
            &file,
            short_range,
            2,
            "postings",
            &mut metrics,
            &mut buf,
        )
        .unwrap();
        assert_eq!(buf.as_ptr(), orig_ptr);
        assert_eq!(buf.capacity(), orig_cap);
        assert_eq!(buf, short_bytes);

        // Checksum mismatch clears buffer so stale bytes never remain.
        let bad_checksum = SearchOutOfCoreRange {
            checksum: short_range.checksum.wrapping_add(1),
            ..short_range
        };
        let err = read_out_of_core_payload_range_into(
            &file,
            bad_checksum,
            3,
            "postings",
            &mut metrics,
            &mut buf,
        )
        .unwrap_err();
        assert!(matches!(err, HawDBError::SearchProjectionIntegrity { .. }));
        assert!(buf.is_empty());

        // Populate again, then verify short/EOF read error also clears buffer.
        read_out_of_core_payload_range_into(
            &file,
            short_range,
            4,
            "postings",
            &mut metrics,
            &mut buf,
        )
        .unwrap();
        assert_eq!(buf, short_bytes);
        let past_eof = SearchOutOfCoreRange {
            offset: (long_bytes.len() + short_bytes.len()) as u64,
            length: 16,
            checksum: 0,
            entry_count: 1,
        };
        assert!(read_out_of_core_payload_range_into(
            &file,
            past_eof,
            5,
            "postings",
            &mut metrics,
            &mut buf,
        )
        .is_err());
        assert!(buf.is_empty());

        drop(file);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn select_disk_candidates_borrows_unless_overlay_supersedes() {
        let candidate = |id: &str| SearchScoredCandidate {
            id: id.to_string(),
            score: 1.0,
            vector_score: 1.0,
            text_score: 0.0,
            rrf_score: 0.0,
            vector_rrf_score: 0.0,
            text_rrf_score: 0.0,
            vector_rank: Some(0),
            text_rank: None,
        };
        let candidates = vec![candidate("d1"), candidate("d2"), candidate("d3")];

        // No superseded candidates: borrows the input slice without cloning.
        let borrowed = select_disk_candidates(&candidates, |_| false);
        assert!(matches!(borrowed, std::borrow::Cow::Borrowed(_)));
        assert!(std::ptr::eq(borrowed.as_ref(), candidates.as_slice()));

        // Partial supersede: allocates only the surviving subset.
        let partial = select_disk_candidates(&candidates, |id| id == "d2");
        assert!(matches!(partial, std::borrow::Cow::Owned(_)));
        assert_eq!(
            partial.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            vec!["d1", "d3"]
        );

        // Full supersede: yields an empty owned vec.
        let empty = select_disk_candidates(&candidates, |_| true);
        assert!(matches!(empty, std::borrow::Cow::Owned(_)));
        assert!(empty.is_empty());
    }
}
