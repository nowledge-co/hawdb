// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Bind candidate evidence to the request used by the actual retriever.

use super::{
    effective_search_candidate_mode, ExternalEligibleIds, SearchCandidateOutput,
    SearchCandidateRequest, SharedEligibilityBacking, SharedEligibilityFence,
    SharedSearchEligibility, TypedSearchCandidateRequest,
};
use crate::resident_documents::DocumentView;
use crate::{
    AdaptiveVectorSearchOptions, HawDBError, Result, SearchIndex, SearchOutOfCoreExecutionContext,
    SearchOutOfCoreReader, SearchQueryOptions, VectorSearchExecutionOptions,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Instant;

fn query_options(request: &SearchCandidateRequest) -> SearchQueryOptions {
    SearchQueryOptions {
        limit: request.limit,
        offset: request.offset,
        rank_window: request.rank_window,
        fusion_weights: request.fusion_weights,
        metadata_filters: request.metadata_filters.clone(),
        policy_epoch: None,
    }
}

fn adaptive_options(request: &SearchCandidateRequest) -> AdaptiveVectorSearchOptions {
    AdaptiveVectorSearchOptions {
        compression_mode: effective_search_candidate_mode(request),
        backend_policy: request.adaptive_vector_backend_policy,
        recall_validation_probe: request.recall_validation_probe,
        release_mapped_pages_after_search: false,
    }
}

impl SearchIndex {
    /// Retrieve resident candidates and bind their evidence before returning them.
    pub fn search_candidates_with_report(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        if request.exact_vector_search {
            return self.try_search_candidates_with_report_context(
                request,
                VectorSearchExecutionOptions::default(),
            );
        }
        let adaptive = adaptive_options(request);
        let result = self.search_with_options_adaptive_vector_projection(
            &request.query_text,
            request.query_embedding.as_deref(),
            request.mode,
            query_options(request),
            adaptive,
        )?;
        SearchCandidateOutput::from_search_result(request, adaptive.compression_mode, result, None)
    }

    /// Preserve the admitted execution limits and persisted-range read path.
    pub fn try_search_candidates_with_report_context(
        &self,
        request: &SearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        let execution = request.vector_execution_options(execution)?;
        let adaptive = adaptive_options(request);
        let result = self.try_search_with_options_adaptive_vector_projection_context(
            &request.query_text,
            request.query_embedding.as_deref(),
            request.mode,
            query_options(request),
            adaptive,
            execution,
        )?;
        SearchCandidateOutput::from_search_result(request, adaptive.compression_mode, result, None)
    }

    /// Retrieve resident candidates with typed predicates under caller execution limits.
    pub fn try_search_typed_candidates_with_report_context(
        &self,
        request: &TypedSearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        let inner = request.request();
        let execution = inner.vector_execution_options(execution)?;
        let compression = effective_search_candidate_mode(inner);
        let typed = self.try_search_with_typed_options_context(
            &inner.query_text,
            inner.query_embedding.as_deref(),
            inner.mode,
            crate::TypedSearchQueryOptions::new(
                query_options(inner),
                request.typed_predicates().clone(),
            ),
            execution,
        )?;
        let report = typed.typed_predicate_report().clone();
        SearchCandidateOutput::from_search_result_with_typed_report(
            inner,
            compression,
            typed.into_result(),
            None,
            Some(report),
        )
    }

    fn resident_snapshot_fingerprint(&self, policy_epoch: Option<u64>) -> String {
        let src = self
            .source_graph_commit_epoch
            .map_or_else(|| "none".to_string(), |e| e.to_string());
        let pol = policy_epoch.map_or_else(|| "none".to_string(), |p| p.to_string());
        format!("res:docs={}:src={}:pol={}", self.documents.len(), src, pol)
    }

    /// Computes a consistency-fenced [`SharedSearchEligibility`] handle over
    /// this resident [`SearchIndex`] (#2964).
    pub fn prepare_shared_eligibility(
        &self,
        metadata_filters: &BTreeMap<String, String>,
        typed_predicates: &hawdb_optimizer_predicate::TypedSearchPredicateSet,
        external_ids: Option<&ExternalEligibleIds>,
        policy_epoch: Option<u64>,
        task_context: Option<&crate::RuntimeTaskContext>,
    ) -> Result<SharedSearchEligibility> {
        let t0 = Instant::now();
        if let Some(task) = task_context {
            crate::build_control::checkpoint(task)?;
        }
        if let Some(ext) = external_ids
            && let Some(expected) = ext.expected_source_epoch
            && self.source_graph_commit_epoch != Some(expected)
        {
            return Err(HawDBError::Execution(format!(
                "external eligible IDs snapshot epoch mismatch: expected {expected}, pinned snapshot has {:?}",
                self.source_graph_commit_epoch
            )));
        }
        let fence = SharedEligibilityFence {
            snapshot_fingerprint: self.resident_snapshot_fingerprint(policy_epoch),
            source_graph_commit_epoch: self.source_graph_commit_epoch,
            policy_epoch,
            metadata_filters: metadata_filters.clone(),
            typed_predicates: typed_predicates.clone(),
        };
        if metadata_filters.is_empty()
            && typed_predicates.is_empty()
            && !typed_predicates.is_unsatisfiable()
            && external_ids.is_none()
        {
            return Ok(SharedSearchEligibility {
                fence,
                backing: SharedEligibilityBacking::All(self.documents.len()),
                construction_micros: u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX),
                resident_bytes: 0,
                external_ids_input: 0,
                external_ids_deduped: 0,
                external_ids_mapped: 0,
                external_ids_stale: 0,
                reuse_count: Arc::new(AtomicUsize::new(0)),
            });
        }

        let mut external_ids_input = 0usize;
        let mut external_ids_deduped = 0usize;
        let external_set: Option<BTreeSet<String>> = if let Some(ext) = external_ids {
            external_ids_input = ext.ids.len();
            let mut deduped = BTreeSet::new();
            for chunk in ext.ids.chunks(ext.batch_size.max(1)) {
                if let Some(task) = task_context {
                    crate::build_control::checkpoint(task)?;
                }
                for raw in chunk {
                    if raw.is_empty() {
                        continue;
                    }
                    let mapped = match ext.kind {
                        Some(kind) => format!("{}:{raw}", kind.as_str()),
                        None => raw.clone(),
                    };
                    deduped.insert(mapped);
                }
            }
            external_ids_deduped = deduped.len();
            Some(deduped)
        } else {
            None
        };

        let predicates =
            hawdb_optimizer_predicate::SearchPredicateSet::from_metadata_filters(metadata_filters)
                .map_err(|err| HawDBError::Semantic(err.to_string()))?;
        let mut ids = Vec::new();
        let mut resident_bytes = 0usize;
        let mut malformed = 0usize;
        if !typed_predicates.is_unsatisfiable()
            && !external_set.as_ref().is_some_and(BTreeSet::is_empty)
        {
            for (_, doc) in self.documents.iter() {
                if let Some(task) = task_context {
                    crate::build_control::checkpoint(task)?;
                }
                if let Some(ext) = &external_set
                    && !ext.contains(&doc.id)
                {
                    continue;
                }
                if !crate::out_of_core::resident_document_matches_eligibility(
                    doc,
                    &predicates,
                    typed_predicates,
                    &mut malformed,
                ) {
                    continue;
                }
                resident_bytes = resident_bytes
                    .saturating_add(doc.id.len())
                    .saturating_add(std::mem::size_of::<String>());
                ids.push(doc.id.clone());
            }
            ids.sort_unstable();
            ids.dedup();
        }
        let external_ids_mapped = if external_set.is_some() { ids.len() } else { 0 };
        let external_ids_stale = external_ids_deduped.saturating_sub(external_ids_mapped);
        Ok(SharedSearchEligibility {
            fence,
            backing: SharedEligibilityBacking::Resident { ids },
            construction_micros: u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX),
            resident_bytes,
            external_ids_input,
            external_ids_deduped,
            external_ids_mapped,
            external_ids_stale,
            reuse_count: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Executes a candidate request against a pinned resident
    /// [`SharedSearchEligibility`] handle (#2964).
    pub fn try_search_with_shared_eligibility_context(
        &self,
        request: &SearchCandidateRequest,
        shared: &SharedSearchEligibility,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        let actual_fp = self.resident_snapshot_fingerprint(None);
        if shared.fence.snapshot_fingerprint != actual_fp {
            return Err(HawDBError::Execution(format!(
                "shared search eligibility snapshot consistency fence mismatch: prepared on {}, current snapshot is {}",
                shared.fence.snapshot_fingerprint, actual_fp
            )));
        }
        if shared.fence.metadata_filters != request.metadata_filters {
            return Err(HawDBError::Execution(
                "shared search eligibility metadata filters differ from request".into(),
            ));
        }
        shared.record_reuse();
        let typed_req = request
            .clone()
            .with_typed_predicates(shared.fence.typed_predicates.clone());
        match &shared.backing {
            SharedEligibilityBacking::All(_) => {
                self.try_search_typed_candidates_with_report_context(&typed_req, execution)
            }
            SharedEligibilityBacking::Resident { ids } => {
                if shared.external_ids_input == 0 {
                    self.try_search_typed_candidates_with_report_context(&typed_req, execution)
                } else {
                    // External IDs further narrow eligibility: retrieve over the full
                    // filtered set then retain only IDs admitted by `shared`.
                    let mut wide = request.clone();
                    wide.offset = 0;
                    wide.limit = self.documents.len().max(1);
                    let wide_typed = wide.with_typed_predicates(shared.fence.typed_predicates.clone());
                    let mut out = self
                        .try_search_typed_candidates_with_report_context(&wide_typed, execution)?;
                    out.result
                        .hits
                        .retain(|hit| ids.binary_search(&hit.id).is_ok());
                    let total_hits = out.result.hits.len();
                    let end = request.offset.saturating_add(request.limit);
                    out.result.total_hits = total_hits;
                    out.result.filtered_document_count = ids.len();
                    out.result.truncated = total_hits > end;
                    out.result.limit = request.limit;
                    out.result.offset = request.offset;
                    let sliced: Vec<_> = out
                        .result
                        .hits
                        .into_iter()
                        .skip(request.offset)
                        .take(request.limit)
                        .collect();
                    out.result.hits = sliced;
                    let compression = effective_search_candidate_mode(request);
                    let report = out.typed_predicate_report.clone();
                    SearchCandidateOutput::from_search_result_with_typed_report(
                        request,
                        compression,
                        out.result,
                        None,
                        report,
                    )
                }
            }
            SharedEligibilityBacking::OutOfCore { .. } => Err(HawDBError::Execution(
                "shared search eligibility was prepared on an out-of-core projection and cannot be used on a resident projection".into(),
            )),
        }
    }
}

impl SearchOutOfCoreReader {
    /// Bind out-of-core evidence and metrics to the executed request.
    pub fn search_candidates_with_report_context(
        &self,
        request: &SearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report_execution(None, request, execution, None)
    }

    /// Bind candidate evidence while charging the caller's admitted working memory.
    ///
    /// See [`Self::search_with_options_admitted`] for the working-memory and
    /// result-budget contract. The execution task context must be bound to `permit`.
    pub fn search_candidates_with_report_admitted(
        &self,
        request: &SearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report_execution(None, request, execution, Some(permit))
    }

    #[doc(hidden)]
    pub fn search_candidates_with_overlay_report_context(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &SearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report_execution(overlay, request, execution, None)
    }

    #[doc(hidden)]
    pub fn search_candidates_with_overlay_report_admitted(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &SearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report_execution(overlay, request, execution, Some(permit))
    }

    fn search_candidates_with_report_execution(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &SearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
        permit: Option<&hawdb_qos::RuntimePermit>,
    ) -> Result<SearchCandidateOutput> {
        let compression = effective_search_candidate_mode(request);
        let execution = request.vector_execution_options(execution)?;
        let output = match permit {
            Some(permit) => self.search_with_options_overlay_admitted(
                overlay,
                &request.query_text,
                request.query_embedding.as_deref(),
                request.mode,
                query_options(request),
                SearchOutOfCoreExecutionContext {
                    access_control: None,
                    compressed_vector_search_mode: compression,
                    vector_execution_options: execution,
                },
                permit,
            )?,
            None => self.search_with_options_compressed_overlay_execution_options(
                overlay,
                &request.query_text,
                request.query_embedding.as_deref(),
                request.mode,
                query_options(request),
                compression,
                execution,
            )?,
        };
        SearchCandidateOutput::from_search_result(
            request,
            compression,
            output.result,
            Some(output.metrics),
        )
    }

    /// Bind out-of-core typed-predicate candidate evidence under caller execution options.
    pub fn search_typed_candidates_with_report_context(
        &self,
        request: &TypedSearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        self.search_typed_candidates_with_report_execution(None, request, execution, None)
    }

    /// Bind out-of-core typed-predicate candidate evidence under caller runtime admission.
    pub fn search_typed_candidates_with_report_admitted(
        &self,
        request: &TypedSearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchCandidateOutput> {
        self.search_typed_candidates_with_report_execution(None, request, execution, Some(permit))
    }

    #[doc(hidden)]
    pub fn search_typed_candidates_with_overlay_report_context(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &TypedSearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        self.search_typed_candidates_with_report_execution(overlay, request, execution, None)
    }

    #[doc(hidden)]
    pub fn search_typed_candidates_with_overlay_report_admitted(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &TypedSearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchCandidateOutput> {
        self.search_typed_candidates_with_report_execution(
            overlay,
            request,
            execution,
            Some(permit),
        )
    }

    fn search_typed_candidates_with_report_execution(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &TypedSearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
        permit: Option<&hawdb_qos::RuntimePermit>,
    ) -> Result<SearchCandidateOutput> {
        let inner = request.request();
        let compression = effective_search_candidate_mode(inner);
        let execution = inner.vector_execution_options(execution)?;
        let typed_options = crate::TypedSearchQueryOptions::new(
            query_options(inner),
            request.typed_predicates().clone(),
        );
        let typed = match permit {
            Some(permit) => self.search_with_typed_options_admitted(
                overlay,
                &inner.query_text,
                inner.query_embedding.as_deref(),
                inner.mode,
                typed_options,
                SearchOutOfCoreExecutionContext {
                    access_control: None,
                    compressed_vector_search_mode: compression,
                    vector_execution_options: execution,
                },
                permit,
            )?,
            None => self.search_with_typed_options_execution_options(
                overlay,
                &inner.query_text,
                inner.query_embedding.as_deref(),
                inner.mode,
                typed_options,
                compression,
                execution,
            )?,
        };
        let report = typed.typed_predicate_report().clone();
        let output = typed.into_output();
        SearchCandidateOutput::from_search_result_with_typed_report(
            inner,
            compression,
            output.result,
            Some(output.metrics),
            Some(report),
        )
    }

    #[doc(hidden)]
    pub fn search_candidates_with_shared_eligibility_overlay_context(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &SearchCandidateRequest,
        shared: &SharedSearchEligibility,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        let compression = effective_search_candidate_mode(request);
        let execution = request.vector_execution_options(execution)?;
        let typed = self.search_with_shared_eligibility_execution_options(
            overlay,
            request,
            query_options(request),
            shared,
            SearchOutOfCoreExecutionContext {
                access_control: None,
                compressed_vector_search_mode: compression,
                vector_execution_options: execution,
            },
        )?;
        let report = typed.typed_predicate_report().clone();
        let output = typed.into_output();
        SearchCandidateOutput::from_search_result_with_typed_report(
            request,
            compression,
            output.result,
            Some(output.metrics),
            Some(report),
        )
    }

    #[doc(hidden)]
    pub fn search_candidates_with_shared_eligibility_overlay_admitted(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &SearchCandidateRequest,
        shared: &SharedSearchEligibility,
        execution: VectorSearchExecutionOptions<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchCandidateOutput> {
        let compression = effective_search_candidate_mode(request);
        let execution = request.vector_execution_options(execution)?;
        let typed = self.search_with_shared_eligibility_admitted(
            overlay,
            request,
            query_options(request),
            shared,
            SearchOutOfCoreExecutionContext {
                access_control: None,
                compressed_vector_search_mode: compression,
                vector_execution_options: execution,
            },
            permit,
        )?;
        let report = typed.typed_predicate_report().clone();
        let output = typed.into_output();
        SearchCandidateOutput::from_search_result_with_typed_report(
            request,
            compression,
            output.result,
            Some(output.metrics),
            Some(report),
        )
    }
}
