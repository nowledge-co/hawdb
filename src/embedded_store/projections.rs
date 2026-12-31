// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// Initial-import pages applied to the resident search projection since the
/// last [`EmbeddedStore::checkpoint_initial_import_projection`]. These pages
/// are lost on crash and must be replayed by the host.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InitialImportProjectionPending {
    /// Number of `apply_initial_import_projection_delta` calls not yet
    /// checkpointed.
    pub uncheckpointed_deltas: u64,
    /// Estimated input bytes (row text, metadata, embeddings, ids) of those
    /// deltas, using the same estimate as the maintenance admission.
    pub uncheckpointed_input_bytes: u64,
}

#[derive(Debug)]
pub struct SearchProjection {
    pub(super) index: SearchIndex,
    /// Estimated input bytes applied through
    /// [`EmbeddedStore::apply_initial_import_projection_delta`] since the last
    /// [`EmbeddedStore::checkpoint_initial_import_projection`]. Process memory
    /// only; never persisted.
    pub(super) uncheckpointed_initial_import_bytes: u64,
    pub(super) uncheckpointed_initial_import_deltas: u64,
}

#[derive(Debug)]
pub struct OutOfCoreSearchProjection {
    pub(super) reader: Arc<SearchOutOfCoreReader>,
    pub(super) pending_overlay: Option<Arc<crate::search::SearchOutOfCoreDeltaOverlay>>,
    pub(super) maintenance: Option<(PathBuf, IncrementalSearchMaintenanceOptions)>,
    pub(super) pending_batch: Option<incremental_search::PendingSearchDeltaBatch>,
    /// Present when the projection defers its syncs to checkpoints (#27).
    /// Declared last so `Drop` runs flush/cleanup before scope deregistration.
    pub(super) deferred_sync: Option<Arc<incremental_search::DeferredProjectionSync>>,
}

/// Out-of-core candidates share the same explicit coverage boundary as resident candidates.
pub type OutOfCoreSearchCandidateOutput = SearchCandidateOutput;

#[derive(Debug, Clone, PartialEq)]
pub struct SearchHydrationOutput {
    pub documents: Vec<SearchDocument>,
    pub out_of_core_metrics: Option<SearchOutOfCoreMetrics>,
}

/// The result of [`EmbeddedReadSnapshot::lookup_search_projection_documents`].
///
/// Every requested id appears exactly once: either as a document in
/// `documents` or in `missing_document_ids`. Both lists follow request order.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchProjectionDocumentLookup {
    /// The requested documents the pinned projection contains.
    pub documents: Vec<SearchDocument>,
    /// The requested ids the pinned projection does not contain: never
    /// published, or deleted.
    pub missing_document_ids: Vec<String>,
    /// Physical read evidence on the out-of-core path; `None` on the resident
    /// path.
    pub out_of_core_metrics: Option<SearchOutOfCoreMetrics>,
}

/// Deferred metadata-only lookup result for residual filtering before hydrating
/// full document payloads (#2964).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SearchProjectionMetadataLookup {
    pub documents: Vec<hawdb_search::SearchDocumentMetadata>,
    pub missing_document_ids: Vec<String>,
    pub metadata_bytes_read: u64,
    pub lookup_batches: usize,
    pub out_of_core_metrics: Option<SearchOutOfCoreMetrics>,
}

impl OutOfCoreSearchProjection {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            reader: Arc::new(SearchOutOfCoreReader::open(path)?),
            pending_overlay: None,
            maintenance: None,
            pending_batch: None,
            deferred_sync: None,
        })
    }

    pub fn open_with_config(path: impl AsRef<Path>, config: SearchOutOfCoreConfig) -> Result<Self> {
        Ok(Self {
            reader: Arc::new(SearchOutOfCoreReader::open_with_config(path, config)?),
            pending_overlay: None,
            maintenance: None,
            pending_batch: None,
            deferred_sync: None,
        })
    }

    pub fn open_production(
        path: impl AsRef<Path>,
        qualification: &SearchLexicalProductionQualificationReport,
        expected_identity: &crate::ProductionQualificationIdentity,
    ) -> Result<Self> {
        let projection = Self::open(path)?;
        projection.validate_lexical_production_qualification(qualification, expected_identity)?;
        Ok(projection)
    }

    pub fn open_production_with_config(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        qualification: &SearchLexicalProductionQualificationReport,
        expected_identity: &crate::ProductionQualificationIdentity,
    ) -> Result<Self> {
        let projection = Self::open_with_config(path, config)?;
        projection.validate_lexical_production_qualification(qualification, expected_identity)?;
        Ok(projection)
    }

    pub(crate) fn open_production_with_config_and_term_policy(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        lexical_term_policy: SearchLexicalTermPolicy,
        qualification: &SearchLexicalProductionQualificationReport,
        expected_identity: &crate::ProductionQualificationIdentity,
    ) -> Result<Self> {
        let reader = SearchOutOfCoreReader::open_with_lexical_policies(
            path,
            config,
            Default::default(),
            lexical_term_policy,
            Default::default(),
        )?;
        let projection = Self {
            reader: Arc::new(reader),
            pending_overlay: None,
            maintenance: None,
            pending_batch: None,
            deferred_sync: None,
        };
        projection.validate_lexical_production_qualification(qualification, expected_identity)?;
        Ok(projection)
    }

    pub fn validate_lexical_production_qualification(
        &self,
        qualification: &SearchLexicalProductionQualificationReport,
        expected_identity: &crate::ProductionQualificationIdentity,
    ) -> Result<()> {
        qualification.validate_for_projection_and_release(
            &self.reader.production_qualification_identity(),
            expected_identity,
        )
    }

    pub fn reader(&self) -> &SearchOutOfCoreReader {
        &self.reader
    }

    pub(super) fn visit_projection_documents(
        &self,
        budget: crate::search::SearchProjectionScanBudget,
        task: &RuntimeTaskContext,
        visitor: &mut dyn FnMut(&SearchDocument) -> Result<()>,
    ) -> Result<crate::search::SearchProjectionScanReport> {
        self.reader.visit_projection_documents_with_overlay(
            self.pending_overlay.as_deref(),
            budget,
            task,
            visitor,
        )
    }

    pub(super) fn read_snapshot(&self) -> Self {
        Self {
            reader: Arc::clone(&self.reader),
            pending_overlay: self.pending_overlay.clone(),
            maintenance: None,
            pending_batch: None,
            deferred_sync: None,
        }
    }

    pub fn freshness(&self) -> SearchProjectionFreshness {
        self.reader
            .projection_freshness_with_overlay(self.pending_overlay.as_deref())
    }

    pub(super) fn runtime_admission_memory_bytes(
        &self,
        working_memory_bytes: u64,
        result_budget_bytes: u64,
    ) -> u64 {
        let config = self.reader.config();
        working_memory_bytes
            .saturating_add(config.max_vector_search_working_bytes.get() as u64)
            .saturating_add(config.max_uncompressed_segment_bytes.get())
            .saturating_add(config.max_candidate_block_bytes.get())
            .saturating_add(config.max_hydrated_bytes.get().min(result_budget_bytes))
            .saturating_add(config.max_matched_span_bytes.get())
    }

    pub fn hydrate_documents(
        &self,
        document_ids: &[String],
    ) -> Result<SearchOutOfCoreHydrationOutput> {
        self.reader
            .hydrate_documents_with_overlay(self.pending_overlay.as_deref(), document_ids)
    }

    /// See [`SearchOutOfCoreReader::lookup_documents`].
    pub fn lookup_documents(
        &self,
        document_ids: &[String],
    ) -> Result<SearchOutOfCoreDocumentLookup> {
        self.reader
            .lookup_documents_with_overlay(self.pending_overlay.as_deref(), document_ids)
    }

    pub fn lookup_document_metadata(
        &self,
        document_ids: &[String],
        task_context: Option<&crate::RuntimeTaskContext>,
    ) -> Result<hawdb_search::SearchOutOfCoreMetadataLookup> {
        self.reader.lookup_document_metadata_with_overlay(
            self.pending_overlay.as_deref(),
            document_ids,
            task_context,
        )
    }

    /// Opens a pull-based resumable vector scan cursor pinned to this
    /// out-of-core projection and its current delta overlay (#2965).
    pub fn open_resumable_vector_cursor(
        &self,
        query_embedding: &[f32],
        options: hawdb_search::ResumableVectorCursorOptions,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<hawdb_search::SearchOutOfCoreResumableVectorCursor<'_>> {
        self.reader.open_resumable_vector_cursor(
            self.pending_overlay.as_deref(),
            query_embedding,
            options,
            task_context,
        )
    }

    /// Runs a pull-based resumable vector scan with batched residual predicate
    /// evaluation over this pinned out-of-core projection (#2965).
    pub fn search_vector_resumable_with_residual(
        &self,
        query_embedding: &[f32],
        limit: usize,
        offset: usize,
        options: hawdb_search::ResumableVectorCursorOptions,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        residual_batch_eval: impl FnMut(&[hawdb_search::ResumableVectorCandidate]) -> Result<Vec<bool>>,
    ) -> Result<hawdb_search::ResumableVectorFilterResult> {
        let mut cursor =
            self.open_resumable_vector_cursor(query_embedding, options, task_context)?;
        cursor.collect_with_batched_residual(
            self.pending_overlay.as_deref(),
            limit,
            offset,
            task_context,
            residual_batch_eval,
        )
    }

    pub fn prepare_shared_eligibility(
        &self,
        metadata_filters: &BTreeMap<String, String>,
        typed_predicates: &hawdb_search::TypedSearchPredicateSet,
        external_ids: Option<&ExternalEligibleIds>,
        policy_epoch: Option<u64>,
        task_context: Option<&crate::RuntimeTaskContext>,
    ) -> Result<SharedSearchEligibility> {
        self.reader.prepare_shared_eligibility_with_overlay(
            self.pending_overlay.as_deref(),
            metadata_filters,
            typed_predicates,
            external_ids,
            policy_epoch,
            task_context,
        )
    }

    pub fn search_candidates_with_shared_eligibility_admitted(
        &self,
        request: &SearchCandidateRequest,
        shared: &SharedSearchEligibility,
        policy_epoch: Option<u64>,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
        permit: &RuntimePermit,
    ) -> Result<OutOfCoreSearchCandidateOutput> {
        self.reader
            .search_candidates_with_shared_eligibility_overlay_admitted(
                self.pending_overlay.as_deref(),
                request,
                shared,
                policy_epoch,
                vector_execution_options,
                permit,
            )
    }
    pub fn search_candidates(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report(request)
    }

    pub fn search_candidates_with_report(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<OutOfCoreSearchCandidateOutput> {
        self.search_candidates_with_report_context(request, VectorSearchExecutionOptions::default())
    }

    pub fn search_candidates_with_report_context(
        &self,
        request: &SearchCandidateRequest,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<OutOfCoreSearchCandidateOutput> {
        self.reader.search_candidates_with_overlay_report_context(
            self.pending_overlay.as_deref(),
            request,
            vector_execution_options,
        )
    }

    /// See [`SearchOutOfCoreReader::exact_vector_search_capacity`].
    pub fn exact_vector_search_capacity(
        &self,
        working_bytes: usize,
        max_document_id_bytes: usize,
    ) -> usize {
        self.reader
            .exact_vector_search_capacity(working_bytes, max_document_id_bytes)
    }

    /// Like [`Self::search_candidates_with_report_context`], under the
    /// caller's runtime admission: every allocation that scales with the
    /// eligible set is charged to `vector_execution_options.max_working_bytes`
    /// (at most the task's memory reservation), and a request that does not
    /// fit is refused with a typed memory-budget error. A hybrid request
    /// without a rank window charges both complete rankings.
    /// `vector_execution_options.task_context` must be bound to `permit`.
    pub fn search_candidates_with_report_admitted(
        &self,
        request: &SearchCandidateRequest,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
        permit: &RuntimePermit,
    ) -> Result<OutOfCoreSearchCandidateOutput> {
        self.reader.search_candidates_with_overlay_report_admitted(
            self.pending_overlay.as_deref(),
            request,
            vector_execution_options,
            permit,
        )
    }

    pub fn search_typed_candidates_with_report_context(
        &self,
        request: &TypedSearchCandidateRequest,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<OutOfCoreSearchCandidateOutput> {
        self.reader
            .search_typed_candidates_with_overlay_report_context(
                self.pending_overlay.as_deref(),
                request,
                vector_execution_options,
            )
    }

    pub fn search_typed_candidates_with_report_admitted(
        &self,
        request: &TypedSearchCandidateRequest,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
        permit: &RuntimePermit,
    ) -> Result<OutOfCoreSearchCandidateOutput> {
        self.reader
            .search_typed_candidates_with_overlay_report_admitted(
                self.pending_overlay.as_deref(),
                request,
                vector_execution_options,
                permit,
            )
    }
}

impl SearchProjection {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self::from_index(SearchIndex::open(path)?))
    }

    pub fn open_with_term_policy(
        path: impl AsRef<Path>,
        policy: SearchLexicalTermPolicy,
    ) -> Result<Self> {
        Ok(Self::from_index(SearchIndex::open_with_term_policy(
            path, policy,
        )?))
    }

    pub fn from_index(index: SearchIndex) -> Self {
        Self {
            index,
            uncheckpointed_initial_import_bytes: 0,
            uncheckpointed_initial_import_deltas: 0,
        }
    }

    pub fn set_range_read_config(&mut self, config: SearchRangeReadConfig) {
        self.index.set_range_read_config(config);
    }

    pub fn set_lexical_query_term_policy(&mut self, policy: LexicalQueryTermPolicy) {
        self.index.set_lexical_query_term_policy(policy);
    }

    pub fn set_max_lexical_query_terms(&mut self, max_terms: std::num::NonZeroUsize) {
        self.index.set_max_lexical_query_terms(max_terms);
    }

    pub fn set_lexical_term_policy(&mut self, policy: SearchLexicalTermPolicy) -> Result<()> {
        self.index.set_lexical_term_policy(policy)
    }

    pub fn index(&self) -> &SearchIndex {
        &self.index
    }

    pub fn index_mut(&mut self) -> &mut SearchIndex {
        &mut self.index
    }

    pub fn set_telemetry_sink(&mut self, telemetry: Option<Arc<dyn TelemetrySink>>) {
        self.index.set_telemetry_sink(telemetry);
    }

    pub fn into_index(self) -> SearchIndex {
        self.index
    }

    pub fn probe_json(&self, options: SearchProjectionProbeOptions) -> serde_json::Value {
        self.index.nowledge_search_projection_probe_json(options)
    }

    pub fn evidence_json(&self, options: SearchProjectionProbeOptions) -> serde_json::Value {
        nowledge_search_projection_evidence_json(&self.probe_json(options))
    }

    pub fn evidence_report(
        &self,
        options: SearchProjectionProbeOptions,
    ) -> NowledgeSearchProjectionEvidenceReport {
        NowledgeSearchProjectionEvidenceReport::from_probe(&self.probe_json(options))
    }

    pub fn validate_sampled_vector_recall(
        &self,
        options: VectorRecallValidationOptions,
    ) -> VectorRecallValidationReport {
        self.index.validate_sampled_vector_recall(options)
    }

    pub fn qualify_sampled_vector_recall_for_production(
        &self,
        options: VectorRecallValidationOptions,
        evidence_binding: crate::ProductionEvidenceBinding,
        expected_identity: crate::ProductionQualificationIdentity,
    ) -> VectorRecallProductionQualificationReport {
        self.index.qualify_sampled_vector_recall_for_production(
            options,
            evidence_binding,
            expected_identity,
        )
    }

    pub fn shadow_evidence_json(
        &self,
        primary_probe: &serde_json::Value,
        options: SearchProjectionProbeOptions,
    ) -> serde_json::Value {
        nowledge_search_projection_shadow_evidence_json(primary_probe, &self.probe_json(options))
    }

    pub fn freshness(&self) -> SearchProjectionFreshness {
        self.index.projection_freshness()
    }

    /// Retrieve candidates while retaining the explicit coverage choice.
    ///
    /// The former implicit raw-result return is deliberately rejected:
    ///
    /// ```compile_fail
    /// use hawdb::{Result, SearchCandidateRequest, SearchProjection, SearchResultSet};
    /// fn unchecked(projection: &SearchProjection, request: &SearchCandidateRequest)
    ///     -> Result<SearchResultSet>
    /// {
    ///     projection.search_candidates(request)
    /// }
    /// ```
    pub fn search_candidates(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report(request)
    }

    pub fn search_candidates_with_report(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.index.search_candidates_with_report(request)
    }

    pub fn try_search_candidates_with_report(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.try_search_candidates_with_report_context(
            request,
            VectorSearchExecutionOptions::default(),
        )
    }

    pub fn try_search_candidates_with_report_context(
        &self,
        request: &SearchCandidateRequest,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        self.index
            .try_search_candidates_with_report_context(request, vector_execution_options)
    }

    pub fn try_search_typed_candidates_with_report_context(
        &self,
        request: &TypedSearchCandidateRequest,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        self.index
            .try_search_typed_candidates_with_report_context(request, vector_execution_options)
    }

    pub fn prepare_shared_eligibility(
        &self,
        metadata_filters: &BTreeMap<String, String>,
        typed_predicates: &hawdb_search::TypedSearchPredicateSet,
        external_ids: Option<&ExternalEligibleIds>,
        policy_epoch: Option<u64>,
        task_context: Option<&crate::RuntimeTaskContext>,
    ) -> Result<SharedSearchEligibility> {
        self.index.prepare_shared_eligibility(
            metadata_filters,
            typed_predicates,
            external_ids,
            policy_epoch,
            task_context,
        )
    }

    pub fn try_search_with_shared_eligibility_context(
        &self,
        request: &SearchCandidateRequest,
        shared: &SharedSearchEligibility,
        policy_epoch: Option<u64>,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        self.index.try_search_with_shared_eligibility_context(
            request,
            shared,
            policy_epoch,
            vector_execution_options,
        )
    }

    pub fn search_candidate_readiness(
        &self,
        request: &SearchCandidateRequest,
        options: &SearchCandidateReadinessOptions,
    ) -> Result<SearchCandidateReadinessReport> {
        self.search_candidates_with_report(request)
            .map(|output| output.readiness_report(options))
    }

    pub fn search_candidate_shadow_evidence<I, S>(
        &self,
        request: &SearchCandidateRequest,
        primary_candidate_ids: I,
    ) -> Result<SearchCandidateShadowEvidence>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let output = self.search_candidates_with_report(request)?;
        let mut accumulator = SearchCandidateShadowAccumulator::new();
        accumulator.record_search_candidate_output(primary_candidate_ids, &output);
        Ok(accumulator.evidence())
    }

    pub fn search_candidate_shadow_evidence_json<I, S>(
        &self,
        request: &SearchCandidateRequest,
        primary_candidate_ids: I,
    ) -> Result<serde_json::Value>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.search_candidate_shadow_evidence(request, primary_candidate_ids)
            .map(|evidence| evidence.json())
    }
}

#[derive(Debug)]
pub(in crate::embedded_store) enum ActiveSearchProjection {
    Resident(Box<SearchProjection>),
    OutOfCore(Box<OutOfCoreSearchProjection>),
}

impl ActiveSearchProjection {
    pub(in crate::embedded_store) fn resident(&self) -> Option<&SearchProjection> {
        match self {
            Self::Resident(projection) => Some(projection),
            Self::OutOfCore(_) => None,
        }
    }

    pub(in crate::embedded_store) fn resident_mut(&mut self) -> Option<&mut SearchProjection> {
        match self {
            Self::Resident(projection) => Some(projection),
            Self::OutOfCore(_) => None,
        }
    }

    pub(in crate::embedded_store) fn out_of_core(&self) -> Option<&OutOfCoreSearchProjection> {
        match self {
            Self::OutOfCore(projection) => Some(projection),
            Self::Resident(_) => None,
        }
    }

    pub(in crate::embedded_store) fn out_of_core_mut(
        &mut self,
    ) -> Option<&mut OutOfCoreSearchProjection> {
        match self {
            Self::OutOfCore(projection) => Some(projection),
            Self::Resident(_) => None,
        }
    }

    pub(in crate::embedded_store) fn as_external_ref(&self) -> SearchProjectionRef<'_> {
        match self {
            Self::Resident(projection) => {
                SearchProjectionRef::Resident(ResidentProjectionRef::Live(projection))
            }
            Self::OutOfCore(projection) => SearchProjectionRef::OutOfCore(projection),
        }
    }

    pub(in crate::embedded_store) fn freshness(&self) -> SearchProjectionFreshness {
        match self {
            Self::Resident(projection) => projection.freshness(),
            Self::OutOfCore(projection) => projection.freshness(),
        }
    }

    pub(in crate::embedded_store) fn external_seed_io_slots(&self) -> usize {
        match self {
            Self::Resident(projection) => projection.index().range_read_config().io_depth.get(),
            Self::OutOfCore(_) => 1,
        }
    }

    pub(in crate::embedded_store) fn publish(&self) -> PublishedSearchProjection {
        match self {
            Self::Resident(projection) => {
                PublishedSearchProjection::Resident(projection.index().read_snapshot().publish())
            }
            Self::OutOfCore(projection) => {
                PublishedSearchProjection::OutOfCore(Box::new(projection.read_snapshot()))
            }
        }
    }
}

#[derive(Debug)]
pub(in crate::embedded_store) enum PublishedSearchProjection {
    Resident(crate::search::SearchIndexPublishedSnapshot),
    OutOfCore(Box<OutOfCoreSearchProjection>),
}

impl PublishedSearchProjection {
    pub(in crate::embedded_store) fn capture(&self) -> CapturedSearchProjection {
        match self {
            Self::Resident(published) => {
                CapturedSearchProjection::Resident(published.snapshot().clone())
            }
            Self::OutOfCore(projection) => {
                CapturedSearchProjection::OutOfCore(Box::new(projection.read_snapshot()))
            }
        }
    }
}

pub(in crate::embedded_store) enum CapturedSearchProjection {
    Resident(crate::search::SearchIndexReadSnapshot),
    OutOfCore(Box<OutOfCoreSearchProjection>),
}

impl CapturedSearchProjection {
    pub(in crate::embedded_store) fn retain(
        self,
        permit: &RuntimePermit,
    ) -> Result<RetainedSearchProjection> {
        match self {
            Self::Resident(snapshot) => Ok(RetainedSearchProjection::Resident(
                snapshot.retain_with_permit(permit)?,
            )),
            Self::OutOfCore(projection) => Ok(RetainedSearchProjection::OutOfCore(projection)),
        }
    }
}

pub(in crate::embedded_store) enum RetainedSearchProjection {
    Resident(crate::search::SearchIndexReadLease),
    OutOfCore(Box<OutOfCoreSearchProjection>),
}

impl RetainedSearchProjection {
    pub(in crate::embedded_store) fn as_external_ref(&self) -> SearchProjectionRef<'_> {
        match self {
            Self::Resident(lease) => {
                SearchProjectionRef::Resident(ResidentProjectionRef::Snapshot(lease.snapshot()))
            }
            Self::OutOfCore(projection) => SearchProjectionRef::OutOfCore(projection),
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::embedded_store) enum SearchProjectionRef<'a> {
    Resident(ResidentProjectionRef<'a>),
    OutOfCore(&'a OutOfCoreSearchProjection),
}

impl SearchProjectionRef<'_> {
    pub(in crate::embedded_store) fn freshness(&self) -> SearchProjectionFreshness {
        match self {
            Self::Resident(projection) => projection.freshness(),
            Self::OutOfCore(projection) => projection.freshness(),
        }
    }
}
