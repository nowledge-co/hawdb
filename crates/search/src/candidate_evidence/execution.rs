// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Bind candidate evidence to the request used by the actual retriever.

use super::{
    effective_search_candidate_mode, SearchCandidateOutput, SearchCandidateRequest,
    TypedSearchCandidateRequest,
};
use crate::{
    AdaptiveVectorSearchOptions, Result, SearchIndex, SearchOutOfCoreExecutionContext,
    SearchOutOfCoreReader, SearchQueryOptions, VectorSearchExecutionOptions,
};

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
        let typed_options = crate::TypedSearchQueryOptions::new(
            query_options(request),
            hawdb_optimizer_predicate::TypedSearchPredicateSet::empty(),
        );
        let typed = match permit {
            Some(permit) => self.search_with_typed_options_admitted(
                overlay,
                &request.query_text,
                request.query_embedding.as_deref(),
                request.mode,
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
                &request.query_text,
                request.query_embedding.as_deref(),
                request.mode,
                typed_options,
                compression,
                execution,
            )?,
        };
        let decision = typed.hybrid_vector_plan_decision().cloned();
        let output = typed.into_output();
        Ok(SearchCandidateOutput::from_search_result(
            request,
            compression,
            output.result,
            Some(output.metrics),
        )?
        .with_hybrid_vector_plan_decision(decision))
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
        let decision = typed.hybrid_vector_plan_decision().cloned();
        let output = typed.into_output();
        Ok(SearchCandidateOutput::from_search_result_with_typed_report(
            inner,
            compression,
            output.result,
            Some(output.metrics),
            Some(report),
        )?
        .with_hybrid_vector_plan_decision(decision))
    }
}
