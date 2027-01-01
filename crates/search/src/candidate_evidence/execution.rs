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
        format!(
            "res:state={}:docs={}:src={}:pol={}",
            self.documents.state_id(),
            self.documents.len(),
            src,
            pol
        )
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
            backing: SharedEligibilityBacking::Resident {
                ids,
                external_ids_applied: external_ids.is_some(),
            },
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
        policy_epoch: Option<u64>,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        let actual_fp = self.resident_snapshot_fingerprint(policy_epoch);
        if shared.fence.snapshot_fingerprint != actual_fp {
            return Err(HawDBError::Execution(format!(
                "shared search eligibility snapshot consistency fence mismatch: prepared on {}, current snapshot is {}",
                shared.fence.snapshot_fingerprint, actual_fp
            )));
        }
        if shared.fence.policy_epoch != policy_epoch {
            return Err(HawDBError::Execution(
                "shared search eligibility policy epoch mismatch".into(),
            ));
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
                let mut out =
                    self.try_search_typed_candidates_with_report_context(&typed_req, execution)?;
                if out.result.candidate_set.policy_epoch != policy_epoch {
                    out.result.candidate_set.policy_epoch = policy_epoch;
                    let compression = effective_search_candidate_mode(request);
                    let report = out.typed_predicate_report.clone();
                    return SearchCandidateOutput::from_search_result_with_typed_report(
                        request,
                        compression,
                        out.result,
                        None,
                        report,
                    );
                }
                Ok(out)
            }
            SharedEligibilityBacking::Resident {
                ids,
                external_ids_applied,
            } => {
                if !external_ids_applied {
                    let mut out = self
                        .try_search_typed_candidates_with_report_context(&typed_req, execution)?;
                    if out.result.candidate_set.policy_epoch != policy_epoch {
                        out.result.candidate_set.policy_epoch = policy_epoch;
                        let compression = effective_search_candidate_mode(request);
                        let report = out.typed_predicate_report.clone();
                        return SearchCandidateOutput::from_search_result_with_typed_report(
                            request,
                            compression,
                            out.result,
                            None,
                            report,
                        );
                    }
                    Ok(out)
                } else {
                    // External IDs further narrow eligibility (including an
                    // explicitly empty semi-join set): retrieve over the full
                    // filtered set then retain only IDs admitted by `shared`.
                    let mut wide = request.clone();
                    wide.offset = 0;
                    wide.limit = self.documents.len().max(1);
                    let wide_typed =
                        wide.with_typed_predicates(shared.fence.typed_predicates.clone());
                    let mut out = self
                        .try_search_typed_candidates_with_report_context(&wide_typed, execution)?;
                    out.result
                        .hits
                        .retain(|hit| ids.binary_search(&hit.id).is_ok());
                    let total_hits = out.result.hits.len();
                    let end = request.offset.saturating_add(request.limit);
                    let truncated = total_hits > end;
                    let sliced: Vec<_> = out
                        .result
                        .hits
                        .into_iter()
                        .skip(request.offset)
                        .take(request.limit)
                        .collect();
                    let truncation_reason_codes = if truncated {
                        vec![crate::SearchTruncationReasonCode::LimitExceeded]
                    } else {
                        Vec::new()
                    };
                    let truncation_reasons = if truncated {
                        vec![format!(
                            "search results truncated by offset {} and limit {} ({total_hits} total hits)",
                            request.offset, request.limit
                        )]
                    } else {
                        Vec::new()
                    };
                    let filtered_document_count = ids.len();
                    let total_document_count = out.result.document_count;
                    let empty_reason_codes = crate::search_empty_reason_codes(
                        sliced.is_empty(),
                        total_document_count,
                        filtered_document_count,
                        total_hits,
                    );
                    let empty_reasons = crate::search_empty_reasons(
                        sliced.is_empty(),
                        total_document_count,
                        filtered_document_count,
                        total_hits,
                        crate::SearchPageWindow {
                            offset: request.offset,
                            limit: request.limit,
                        },
                        &truncation_reasons,
                        &out.result.fallback_reasons,
                    );
                    out.result.total_hits = total_hits;
                    out.result.filtered_document_count = filtered_document_count;
                    out.result.truncated = truncated;
                    out.result.truncation_reason_codes = truncation_reason_codes;
                    out.result.truncation_reasons = truncation_reasons;
                    out.result.empty_reason_codes = empty_reason_codes;
                    out.result.empty_reasons = empty_reasons;
                    out.result.limit = request.limit;
                    out.result.offset = request.offset;
                    out.result.hits = sliced;
                    out.result.candidate_set.representation =
                        "shared_sorted_document_ids".to_string();
                    out.result.candidate_set.cardinality = filtered_document_count;
                    out.result.candidate_set.exact = true;
                    out.result.candidate_set.policy_epoch = policy_epoch;
                    out.result.candidate_set.filtered_out_count =
                        total_document_count.saturating_sub(filtered_document_count);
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

    #[doc(hidden)]
    pub fn search_candidates_with_shared_eligibility_overlay_context(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &SearchCandidateRequest,
        shared: &SharedSearchEligibility,
        policy_epoch: Option<u64>,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        let compression = effective_search_candidate_mode(request);
        let execution = request.vector_execution_options(execution)?;
        let mut options = query_options(request);
        options.policy_epoch = policy_epoch;
        let typed = self.search_with_shared_eligibility_execution_options(
            overlay,
            request,
            options,
            shared,
            SearchOutOfCoreExecutionContext {
                access_control: None,
                compressed_vector_search_mode: compression,
                vector_execution_options: execution,
            },
        )?;
        let report = typed.typed_predicate_report().clone();
        let decision = typed.hybrid_vector_plan_decision().cloned();
        let output = typed.into_output();
        Ok(SearchCandidateOutput::from_search_result_with_typed_report(
            request,
            compression,
            output.result,
            Some(output.metrics),
            Some(report),
        )?
        .with_hybrid_vector_plan_decision(decision))
    }

    #[doc(hidden)]
    pub fn search_candidates_with_shared_eligibility_overlay_admitted(
        &self,
        overlay: Option<&crate::SearchOutOfCoreDeltaOverlay>,
        request: &SearchCandidateRequest,
        shared: &SharedSearchEligibility,
        policy_epoch: Option<u64>,
        execution: VectorSearchExecutionOptions<'_>,
        permit: &hawdb_qos::RuntimePermit,
    ) -> Result<SearchCandidateOutput> {
        let compression = effective_search_candidate_mode(request);
        let execution = request.vector_execution_options(execution)?;
        let mut options = query_options(request);
        options.policy_epoch = policy_epoch;
        let typed = self.search_with_shared_eligibility_admitted(
            overlay,
            request,
            options,
            shared,
            SearchOutOfCoreExecutionContext {
                access_control: None,
                compressed_vector_search_mode: compression,
                vector_execution_options: execution,
            },
            permit,
        )?;
        let report = typed.typed_predicate_report().clone();
        let decision = typed.hybrid_vector_plan_decision().cloned();
        let output = typed.into_output();
        Ok(SearchCandidateOutput::from_search_result_with_typed_report(
            request,
            compression,
            output.result,
            Some(output.metrics),
            Some(report),
        )?
        .with_hybrid_vector_plan_decision(decision))
    }
}

#[cfg(all(test, feature = "full-text-search", feature = "vector-search"))]
mod tests {
    use super::*;
    use crate::{SearchDocument, SearchEmptyReasonCode, TypedSearchPredicateSet};

    fn test_resident_index() -> SearchIndex {
        let mut index = SearchIndex::in_memory();
        index.source_graph_commit_epoch = Some(5);
        for (id, text, vec) in [
            ("memory:doc_a", "alpha rust query", vec![1.0, 0.0, 0.0, 0.0]),
            ("memory:doc_b", "alpha beta query", vec![0.8, 0.6, 0.0, 0.0]),
        ] {
            let mut metadata = BTreeMap::new();
            metadata.insert("space_id".to_string(), "s1".to_string());
            index
                .upsert(SearchDocument {
                    id: id.to_string(),
                    title: id.to_string(),
                    content: text.to_string(),
                    embedding: Some(vec),
                    metadata,
                })
                .expect("upsert resident doc");
        }
        index
    }

    #[test]
    fn resident_shared_eligibility_distinguishes_none_from_explicitly_empty_external_ids() {
        let index = test_resident_index();
        let mut filters = BTreeMap::new();
        filters.insert("space_id".to_string(), "s1".to_string());
        let typed = TypedSearchPredicateSet::empty();

        let unrestricted = index
            .prepare_shared_eligibility(&filters, &typed, None, None, None)
            .expect("prepare without external ids");
        let empty_ext = ExternalEligibleIds::from_projection_ids(Vec::new());
        let empty_semijoin = index
            .prepare_shared_eligibility(&filters, &typed, Some(&empty_ext), None, None)
            .expect("prepare with explicitly empty external ids");
        assert_eq!(unrestricted.cardinality(), 2);
        assert_eq!(empty_semijoin.cardinality(), 0);

        let vec_req = SearchCandidateRequest::vector(vec![1.0, 0.0, 0.0, 0.0], 10)
            .with_metadata_filters(filters.clone());
        let bm25_req =
            SearchCandidateRequest::text("alpha", 10).with_metadata_filters(filters.clone());

        for req in [&vec_req, &bm25_req] {
            let unrestricted_out = index
                .try_search_with_shared_eligibility_context(
                    req,
                    &unrestricted,
                    None,
                    VectorSearchExecutionOptions::default(),
                )
                .expect("unrestricted resident search");
            let unrestricted_res = unrestricted_out.accept_bounded();
            assert_eq!(unrestricted_res.hits.len(), 2);
            assert_eq!(unrestricted_res.total_hits, 2);
            assert_eq!(unrestricted_res.filtered_document_count, 2);
            assert_eq!(unrestricted_res.candidate_set.cardinality, 2);
            assert_eq!(unrestricted_out.report().candidate_set.cardinality, 2);
            assert_eq!(unrestricted_out.report().returned_hit_count, 2);

            let empty_out = index
                .try_search_with_shared_eligibility_context(
                    req,
                    &empty_semijoin,
                    None,
                    VectorSearchExecutionOptions::default(),
                )
                .expect("empty semi-join resident search");
            let empty_res = empty_out.accept_bounded();
            assert!(
                empty_res.hits.is_empty(),
                "empty semi-join must return 0 hits"
            );
            assert_eq!(empty_res.total_hits, 0);
            assert_eq!(empty_res.filtered_document_count, 0);
            assert!(!empty_res.truncated);
            assert_eq!(
                empty_res.empty_reason_codes,
                vec![SearchEmptyReasonCode::MetadataFilterEmpty]
            );
            assert_eq!(empty_res.candidate_set.cardinality, 0);
            assert_eq!(empty_res.candidate_set.filtered_out_count, 2);
            assert_eq!(
                empty_res.candidate_set.representation,
                "shared_sorted_document_ids"
            );
            assert_eq!(empty_out.report().candidate_set.cardinality, 0);
            assert_eq!(empty_out.report().candidate_set.filtered_out_count, 2);
            assert_eq!(empty_out.report().returned_hit_count, 0);
        }
    }

    #[test]
    fn resident_shared_eligibility_reuses_matching_policy_epoch_and_rejects_mismatch() {
        let index = test_resident_index();
        let filters = BTreeMap::new();
        let typed = TypedSearchPredicateSet::empty();

        let shared = index
            .prepare_shared_eligibility(&filters, &typed, None, Some(42), None)
            .expect("prepare with policy epoch");
        assert_eq!(shared.policy_epoch(), Some(42));

        let vec_req = SearchCandidateRequest::vector(vec![1.0, 0.0, 0.0, 0.0], 10);
        let bm25_req = SearchCandidateRequest::text("alpha", 10);

        for req in [&vec_req, &bm25_req] {
            let ok = index
                .try_search_with_shared_eligibility_context(
                    req,
                    &shared,
                    Some(42),
                    VectorSearchExecutionOptions::default(),
                )
                .expect("matching policy epoch must succeed on same snapshot");
            assert_eq!(ok.accept_bounded().hits.len(), 2);
            assert_eq!(ok.accept_bounded().candidate_set.policy_epoch, Some(42));
            assert_eq!(ok.report().candidate_set.policy_epoch, Some(42));

            let err_none = index
                .try_search_with_shared_eligibility_context(
                    req,
                    &shared,
                    None,
                    VectorSearchExecutionOptions::default(),
                )
                .expect_err("None policy epoch must fail closed against Some(42)");
            assert!(err_none.to_string().contains("fence mismatch"));

            let err_other = index
                .try_search_with_shared_eligibility_context(
                    req,
                    &shared,
                    Some(43),
                    VectorSearchExecutionOptions::default(),
                )
                .expect_err("different policy epoch must fail closed");
            assert!(err_other.to_string().contains("fence mismatch"));
        }
    }

    #[test]
    fn shared_eligibility_rejects_same_id_upsert_independent_equal_size_indexes_and_divergent_ooc_overlays(
    ) {
        use crate::{
            RuntimeTaskContext, SearchOutOfCoreDeltaOverlay, SearchOutOfCoreGenerationBuildOptions,
            SearchOutOfCoreGenerationWriter, SearchOutOfCoreReader, SearchOutOfCoreStorageFormat,
            SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow,
        };

        // 1. Same-ID upsert keeping identical document count and source epoch MUST fail closed
        //    on the mutated index, while an immutable read_snapshot captured prior to upsert succeeds.
        let mut index = test_resident_index();
        let filters = BTreeMap::new();
        let typed = TypedSearchPredicateSet::empty();
        let ext = ExternalEligibleIds::from_projection_ids(vec!["memory:doc_a".into()]);
        let pinned_snapshot = index.read_snapshot();
        let shared = index
            .prepare_shared_eligibility(&filters, &typed, Some(&ext), None, None)
            .expect("prepare resident shared eligibility");

        index
            .upsert(SearchDocument {
                id: "memory:doc_a".to_string(),
                title: "memory:doc_a".to_string(),
                content: "replacement".to_string(),
                embedding: Some(vec![1.0, 0.0, 0.0, 0.0]),
                metadata: BTreeMap::new(),
            })
            .expect("same-id replacement upsert");
        assert_eq!(index.source_graph_commit_epoch, Some(5));
        assert_eq!(index.documents.len(), 2);

        let req = SearchCandidateRequest::text("replacement", 10);
        let err = index
            .try_search_with_shared_eligibility_context(
                &req,
                &shared,
                None,
                VectorSearchExecutionOptions::default(),
            )
            .expect_err("same-ID upsert must invalidate resident shared eligibility handle");
        assert!(err.to_string().contains("fence mismatch"));

        // Immutable snapshot captured before mutation still accepts the handle cleanly.
        let snap_out = pinned_snapshot
            .try_search_with_shared_eligibility_context(
                &SearchCandidateRequest::text("alpha", 10),
                &shared,
                None,
                VectorSearchExecutionOptions::default(),
            )
            .expect("immutable pre-mutation snapshot must still accept pinned handle");
        assert_eq!(snap_out.accept_bounded().hits.len(), 1);
        assert_eq!(snap_out.accept_bounded().hits[0].id, "memory:doc_a");

        // 2. Equal-size independent resident indexes with identical epochs MUST fail closed.
        let independent = test_resident_index();
        assert_eq!(independent.documents.len(), 2);
        assert_eq!(independent.source_graph_commit_epoch, Some(5));
        let cross_err = independent
            .try_search_with_shared_eligibility_context(
                &SearchCandidateRequest::text("alpha", 10),
                &shared,
                None,
                VectorSearchExecutionOptions::default(),
            )
            .expect_err(
                "handle from one resident index must fail closed on independent equal-size index",
            );
        assert!(cross_err.to_string().contains("fence mismatch"));

        // 3. Same-revision divergent OOC overlays and equal-size independent OOC readers MUST fail closed.
        let make_ooc_dir = |tag: &str| {
            let dir = std::env::temp_dir().join(format!(
                "hawdb-shared-elig-fence-{tag}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let mut docs = vec![
                SearchDocument {
                    id: "memory:doc_a".to_string(),
                    title: String::new(),
                    content: "alpha doc_a".to_string(),
                    embedding: Some(vec![1.0, 0.0, 0.0, 0.0]),
                    metadata: BTreeMap::new(),
                },
                SearchDocument {
                    id: "memory:doc_b".to_string(),
                    title: String::new(),
                    content: "alpha doc_b".to_string(),
                    embedding: Some(vec![0.8, 0.6, 0.0, 0.0]),
                    metadata: BTreeMap::new(),
                },
            ];
            docs.sort_by(|a, b| a.id.cmp(&b.id));
            let mut writer = SearchOutOfCoreGenerationWriter::create(
                &dir,
                SearchOutOfCoreGenerationBuildOptions::default(),
            )
            .unwrap()
            .with_storage_format(SearchOutOfCoreStorageFormat::default());
            for doc in docs {
                writer.push(doc).unwrap();
            }
            writer.finish().unwrap();
            dir
        };

        let dir_a = make_ooc_dir("a");
        let dir_b = make_ooc_dir("b");
        struct Cleanup(std::path::PathBuf, std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
                let _ = std::fs::remove_dir_all(&self.1);
            }
        }
        let _cleanup = Cleanup(dir_a.clone(), dir_b.clone());

        let reader_a = SearchOutOfCoreReader::open(&dir_a).unwrap();
        let reader_b = SearchOutOfCoreReader::open(&dir_b).unwrap();
        let build_opts = SearchOutOfCoreGenerationBuildOptions::default();

        let make_overlay = |ext_id: &str, body: &str| {
            let mut ov = SearchOutOfCoreDeltaOverlay::default();
            ov.validate_and_apply(
                SearchProjectionDelta {
                    upserts: vec![SearchProjectionRow {
                        kind: SearchProjectionKind::Memory,
                        external_id: ext_id.to_string(),
                        title: String::new(),
                        body: body.to_string(),
                        embedding: Some(vec![1.0, 0.0, 0.0, 0.0]),
                        source_id: None,
                        metadata: BTreeMap::new(),
                    }],
                    source_graph_commit_epoch: Some(2),
                    ..Default::default()
                },
                &reader_a,
                &build_opts,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
            ov
        };

        let ov_a = make_overlay("doc_a", "replacement_a");
        let ov_b = make_overlay("doc_b", "replacement_b");
        assert_eq!(ov_a.revision(), 1);
        assert_eq!(ov_b.revision(), 1);
        assert_eq!(ov_a.entry_count(), 1);
        assert_eq!(ov_b.entry_count(), 1);
        assert_eq!(ov_a.source_graph_commit_epoch(), Some(2));
        assert_eq!(ov_b.source_graph_commit_epoch(), Some(2));
        assert_ne!(ov_a.state_id(), ov_b.state_id());

        let ooc_shared_ov = reader_a
            .prepare_shared_eligibility_with_overlay(
                Some(&ov_a),
                &filters,
                &typed,
                None,
                None,
                None,
            )
            .expect("prepare OOC shared eligibility on ov_a");
        let ok_ov = reader_a
            .search_candidates_with_shared_eligibility_overlay_context(
                Some(&ov_a.clone()),
                &SearchCandidateRequest::text("replacement_a", 10),
                &ooc_shared_ov,
                None,
                VectorSearchExecutionOptions::default(),
            )
            .expect("immutable clone of ov_a must succeed");
        assert_eq!(ok_ov.accept_bounded().hits.len(), 1);

        let err_ov = reader_a
            .search_candidates_with_shared_eligibility_overlay_context(
                Some(&ov_b),
                &SearchCandidateRequest::text("replacement_b", 10),
                &ooc_shared_ov,
                None,
                VectorSearchExecutionOptions::default(),
            )
            .expect_err("divergent same-revision overlay must fail closed");
        assert!(err_ov.to_string().contains("fence mismatch"));

        // Equal-size independent OOC reader MUST fail closed.
        let ooc_shared_base = reader_a
            .prepare_shared_eligibility_with_overlay(None, &filters, &typed, None, None, None)
            .expect("prepare OOC shared eligibility on reader_a");
        let err_reader = reader_b
            .search_candidates_with_shared_eligibility_overlay_context(
                None,
                &SearchCandidateRequest::text("alpha", 10),
                &ooc_shared_base,
                None,
                VectorSearchExecutionOptions::default(),
            )
            .expect_err("independent equal-size OOC reader must fail closed");
        assert!(err_reader.to_string().contains("fence mismatch"));
    }
}
