// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::search::{
    SearchIndexReadSnapshot, SearchProjectionScanBudget, SearchProjectionScanReport,
    SearchResidentTextSeedOutput,
};
use hawdb_executor::QueryMemoryAccount;

#[derive(Clone, Copy)]
pub(super) enum ResidentProjectionRef<'a> {
    Live(&'a SearchProjection),
    Snapshot(&'a SearchIndexReadSnapshot),
}

macro_rules! read_projection {
    ($source:expr, $method:ident($($argument:expr),* $(,)?)) => {
        match $source {
            ResidentProjectionRef::Live(projection) => projection.index().$method($($argument),*),
            ResidentProjectionRef::Snapshot(snapshot) => snapshot.$method($($argument),*),
        }
    };
}

impl ResidentProjectionRef<'_> {
    pub(super) fn document(&self, id: &str) -> Option<&SearchDocument> {
        read_projection!(self, document(id))
    }

    pub(super) fn exact_vector_search_capacity(
        &self,
        working_bytes: usize,
        max_document_id_bytes: usize,
    ) -> usize {
        read_projection!(
            self,
            exact_vector_search_capacity(working_bytes, max_document_id_bytes)
        )
    }

    pub(super) fn freshness(&self) -> SearchProjectionFreshness {
        match self {
            Self::Live(projection) => projection.freshness(),
            Self::Snapshot(snapshot) => snapshot.projection_freshness().clone(),
        }
    }

    pub(super) fn text_seed_scores_with_context(
        &self,
        query: &str,
        filters: &BTreeMap<String, String>,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &RuntimeTaskContext,
    ) -> Result<SearchResidentTextSeedOutput> {
        read_projection!(
            self,
            text_seed_scores_with_context(query, filters, max_candidates, memory, task)
        )
    }

    pub(super) fn complete_text_seed_scores_with_context(
        &self,
        query: &str,
        filters: &BTreeMap<String, String>,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &RuntimeTaskContext,
    ) -> Result<SearchResidentTextSeedOutput> {
        read_projection!(
            self,
            complete_text_seed_scores_with_context(query, filters, max_candidates, memory, task)
        )
    }

    pub(super) fn visit_projection_documents(
        &self,
        budget: SearchProjectionScanBudget,
        task: &RuntimeTaskContext,
        visitor: &mut dyn FnMut(&SearchDocument) -> Result<()>,
    ) -> Result<SearchProjectionScanReport> {
        read_projection!(self, visit_projection_documents(budget, task, visitor))
    }

    pub(super) fn try_search_candidates_with_report_context(
        &self,
        request: &SearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        read_projection!(
            self,
            try_search_candidates_with_report_context(request, execution)
        )
    }

    pub(super) fn try_search_typed_candidates_with_report_context(
        &self,
        request: &TypedSearchCandidateRequest,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        read_projection!(
            self,
            try_search_typed_candidates_with_report_context(request, execution)
        )
    }

    pub(super) fn prepare_shared_eligibility(
        &self,
        metadata_filters: &BTreeMap<String, String>,
        typed_predicates: &hawdb_search::TypedSearchPredicateSet,
        external_ids: Option<&ExternalEligibleIds>,
        policy_epoch: Option<u64>,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<SharedSearchEligibility> {
        read_projection!(
            self,
            prepare_shared_eligibility(
                metadata_filters,
                typed_predicates,
                external_ids,
                policy_epoch,
                task_context
            )
        )
    }

    pub(super) fn try_search_with_shared_eligibility_context(
        &self,
        request: &SearchCandidateRequest,
        shared: &SharedSearchEligibility,
        policy_epoch: Option<u64>,
        execution: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        read_projection!(
            self,
            try_search_with_shared_eligibility_context(request, shared, policy_epoch, execution)
        )
    }
}
