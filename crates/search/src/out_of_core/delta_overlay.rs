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

//! Bounded in-memory delta overlay for batched out-of-core search publication
//! (#2418). Preserves read-your-writes across text, vector, hybrid, hydration,
//! lookup, scan, and ID-page APIs without publishing a disk generation per write.

use super::generation_writer::delta::validate_delta_id_slices;
use super::{
    BoundedScoreCollector, DocumentTargetRequest, SearchOutOfCoreMetrics, SearchOutOfCoreReader,
};
use crate::build_memory::{
    checked_add, document_bytes, MAP_ENTRY_BYTES, SCORE_MAP_ENTRY_BYTES, SET_ENTRY_BYTES,
};
use crate::error::{HawDBError, Result};
use crate::lexical_projection::{
    analyze_delta_document, bm25_term_score, idf as bm25_idf, LexicalCorpusStatistics,
    LexicalProjectionConfig, PostingBlockCache, QueryContext,
};
use crate::{
    search_document_matches_predicates, SearchDocument, SearchOutOfCoreGenerationBuildOptions,
    SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow, SearchVectorScoring,
    VectorRelevanceQuery,
};
use hawdb_core::{RuntimeTaskContext, VectorDistance};
use hawdb_executor::QueryMemoryLease;
use hawdb_optimizer_predicate::SearchPredicateSet;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static NEXT_OVERLAY_STATE_ID: AtomicU64 = AtomicU64::new(1);

fn next_overlay_state_id() -> u64 {
    NEXT_OVERLAY_STATE_ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, Clone)]
pub(crate) struct OverlayDocument {
    pub(crate) document: SearchDocument,
    pub(crate) kind: SearchProjectionKind,
    pub(crate) external_id: String,
    pub(crate) source_id: Option<String>,
    pub(crate) document_len: u32,
    pub(crate) frequencies: BTreeMap<String, u32>,
    pub(crate) resident_bytes: usize,
}

impl OverlayDocument {
    fn to_projection_row(&self) -> SearchProjectionRow {
        let mut metadata = self.document.metadata.clone();
        metadata.remove("kind");
        metadata.remove("external_id");
        metadata.remove("source_id");
        SearchProjectionRow {
            kind: self.kind,
            external_id: self.external_id.clone(),
            title: self.document.title.clone(),
            body: self.document.content.clone(),
            embedding: self.document.embedding.clone(),
            source_id: self.source_id.clone(),
            metadata,
        }
    }
}

#[derive(Debug, Clone)]
struct DiskLexicalRetraction {
    document_len: u32,
    unique_terms: BTreeSet<String>,
    resident_bytes: usize,
}

/// Bounded immutable snapshot (clone-on-flush / copy-on-publish) of uncommitted
/// incremental deltas sitting ahead of the on-disk [`SearchOutOfCoreReader`].
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct SearchOutOfCoreDeltaOverlay {
    entries: BTreeMap<String, Option<Arc<OverlayDocument>>>,
    disk_retractions: BTreeMap<String, Arc<DiskLexicalRetraction>>,
    live_count: usize,
    total_document_len: u64,
    resident_bytes: usize,
    embedding_dimension: Option<usize>,
    source_graph_commit_epoch: Option<u64>,
    revision: u64,
    state_id: u64,
}

impl Default for SearchOutOfCoreDeltaOverlay {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            disk_retractions: BTreeMap::new(),
            live_count: 0,
            total_document_len: 0,
            resident_bytes: 0,
            embedding_dimension: None,
            source_graph_commit_epoch: None,
            revision: 0,
            state_id: next_overlay_state_id(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct OverlayApplyReport {
    pub upserted_documents: usize,
    pub deleted_documents: usize,
    pub operation_count: usize,
    pub source_graph_commit_epoch_before: Option<u64>,
    pub source_graph_commit_epoch_after: Option<u64>,
    pub source_graph_commit_epoch_updated: bool,
}

impl SearchOutOfCoreDeltaOverlay {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    pub fn superseded_disk_count(&self) -> usize {
        self.disk_retractions.len()
    }

    pub fn live_count(&self) -> usize {
        self.live_count
    }

    pub fn resident_bytes(&self) -> usize {
        self.resident_bytes
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Unique per-state identity allocated on creation and updated on every
    /// mutation so independent overlays with identical revision, count, and
    /// source epoch never collide in snapshot consistency fences.
    pub fn state_id(&self) -> u64 {
        self.state_id
    }

    pub fn embedding_dimension(&self) -> Option<usize> {
        self.embedding_dimension
    }

    pub fn source_graph_commit_epoch(&self) -> Option<u64> {
        self.source_graph_commit_epoch
    }

    pub fn set_source_graph_commit_epoch(&mut self, epoch: Option<u64>) {
        if let Some(epoch) = epoch {
            self.source_graph_commit_epoch = Some(epoch);
            self.revision = self.revision.saturating_add(1);
            self.state_id = next_overlay_state_id();
        }
    }

    pub fn is_superseded(&self, id: &str) -> bool {
        self.entries.contains_key(id)
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(String::as_str)
    }

    pub fn document(&self, id: &str) -> Option<Option<&SearchDocument>> {
        self.entries
            .get(id)
            .map(|entry| entry.as_ref().map(|doc| &doc.document))
    }

    pub fn live_document(&self, id: &str) -> Option<&SearchDocument> {
        self.entries
            .get(id)
            .and_then(|entry| entry.as_ref().map(|doc| &doc.document))
    }

    pub fn live_documents(&self) -> impl Iterator<Item = &SearchDocument> {
        self.entries
            .values()
            .filter_map(|entry| entry.as_ref().map(|doc| &doc.document))
    }

    pub(crate) fn live_documents_after(
        &self,
        kinds: &BTreeSet<SearchProjectionKind>,
        after: Option<&str>,
    ) -> impl Iterator<Item = &SearchDocument> {
        let start = match after {
            Some(after) => std::ops::Bound::Excluded(after),
            None => std::ops::Bound::Unbounded,
        };
        self.entries
            .range::<str, _>((start, std::ops::Bound::Unbounded))
            .filter_map(move |(_, entry)| {
                let doc = entry.as_ref()?;
                kinds.contains(&doc.kind).then_some(&doc.document)
            })
    }

    pub fn validate_and_apply(
        &mut self,
        delta: SearchProjectionDelta,
        reader: &SearchOutOfCoreReader,
        build_options: &SearchOutOfCoreGenerationBuildOptions,
        task: &RuntimeTaskContext,
    ) -> Result<OverlayApplyReport> {
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let operation_count = delta.operation_count();
        if let Some(limit) = delta.max_operations
            && operation_count > limit
        {
            return Err(HawDBError::SearchProjectionBatchBudgetExceeded {
                budget: hawdb_core::SearchProjectionBatchBudget::ProjectionDelta,
                commit_epoch: None,
                required_operations: operation_count,
                limit,
            });
        }

        let source_graph_commit_epoch_before = self
            .source_graph_commit_epoch
            .or_else(|| reader.source_graph_commit_epoch());
        crate::validate_delta_source_epoch(
            source_graph_commit_epoch_before,
            delta.source_graph_commit_epoch,
        )?;
        let epoch_updated = delta.source_graph_commit_epoch.is_some();
        let source_graph_commit_epoch_after = delta
            .source_graph_commit_epoch
            .or(source_graph_commit_epoch_before);

        let lexical_config = LexicalProjectionConfig {
            max_manifest_bytes: reader.config.max_lexical_manifest_bytes,
            max_term_bytes: reader.lexical_term_policy.max_term_bytes(),
            oversized_term_policy: reader.lexical_term_policy.oversized_term_policy(),
            build_memory_bytes: build_options.lexical_build_memory_bytes,
            max_spill_bytes: build_options.lexical_max_spill_bytes,
            max_spill_runs: build_options.lexical_max_spill_runs,
            max_merge_fan_in: build_options.lexical_max_merge_fan_in,
            max_document_source_bytes: build_options.lexical_max_document_source_bytes,
            max_document_tokens: build_options.lexical_max_document_tokens,
            ..LexicalProjectionConfig::default()
        };

        let vector_index_descriptor = reader.vector_index_descriptor()?;
        let embedding_manifest = reader.embedding_manifest();
        let mut next_dim = reader
            .manifest
            .embedding_dimension
            .or(self.embedding_dimension);
        let mut prepared_upserts = Vec::with_capacity(delta.upserts.len());
        for row in delta.upserts {
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
            let kind = row.kind;
            let external_id = row.external_id.clone();
            let source_id = row.source_id.clone();
            let document = row.into_document();
            if let Some(embedding) = document.embedding.as_deref() {
                if embedding.is_empty() || !embedding.iter().all(|value| value.is_finite()) {
                    return Err(HawDBError::Storage(format!(
                        "search generation document {} has an empty or non-finite embedding",
                        document.id
                    )));
                }
                crate::vector_index::validate_embedding(
                    vector_index_descriptor.as_ref(),
                    embedding,
                    || Ok(()),
                )?;
                if let Some(manifest) = embedding_manifest.as_ref()
                    && manifest.dimension != embedding.len()
                {
                    return Err(HawDBError::Storage(format!(
                        "search generation embedding manifest expects dimension {}, document {} has {}",
                        manifest.dimension,
                        document.id,
                        embedding.len()
                    )));
                }
                if let Some(dimension) = next_dim {
                    if dimension != embedding.len() {
                        return Err(HawDBError::Storage(format!(
                            "search generation embedding dimension mismatch: expected {dimension}, document {} has {}",
                            document.id,
                            embedding.len()
                        )));
                    }
                } else {
                    next_dim = Some(embedding.len());
                }
            }
            let analyzed =
                analyze_delta_document(&document, &reader.analyzer_lexicon, lexical_config)?;
            let doc_mem = document_bytes(&document)?;
            let lex_mem = usize::try_from(analyzed.resident_bytes).unwrap_or(usize::MAX);
            let resident_bytes = doc_mem
                .saturating_add(lex_mem)
                .saturating_add(external_id.len())
                .saturating_add(source_id.as_ref().map_or(0, String::len))
                .saturating_add(MAP_ENTRY_BYTES);
            prepared_upserts.push(Arc::new(OverlayDocument {
                document,
                kind,
                external_id,
                source_id,
                document_len: analyzed.document_len,
                frequencies: analyzed.frequencies,
                resident_bytes,
            }));
        }

        let mut sorted_upsert_ids: Vec<&str> = prepared_upserts
            .iter()
            .map(|entry| entry.document.id.as_str())
            .collect();
        sorted_upsert_ids.sort_unstable();
        let mut sorted_delete_ids: Vec<&str> = delta.deletes.iter().map(String::as_str).collect();
        sorted_delete_ids.sort_unstable();
        validate_delta_id_slices(&sorted_upsert_ids, &sorted_delete_ids, task)?;

        let mut pending_probe_ids: BTreeSet<&str> = BTreeSet::new();
        for &id in &sorted_upsert_ids {
            if !self.disk_retractions.contains_key(id) && !self.entries.contains_key(id) {
                pending_probe_ids.insert(id);
            }
        }
        for &id in &sorted_delete_ids {
            if !self.disk_retractions.contains_key(id) && !self.entries.contains_key(id) {
                pending_probe_ids.insert(id);
            }
        }
        let mut new_retractions = Vec::new();
        if !pending_probe_ids.is_empty() && !reader.segments.is_empty() {
            let probe_slices: Vec<&str> = pending_probe_ids.iter().copied().collect();
            let routes = reader.segments_for_documents_with_context(
                &probe_slices,
                None,
                &mut SearchOutOfCoreMetrics::default(),
            )?;
            let mut present_on_disk = BTreeSet::new();
            for (&id, route) in pending_probe_ids.iter().zip(routes.routes) {
                if route.is_some() {
                    present_on_disk.insert(id.to_owned());
                }
            }
            if !present_on_disk.is_empty() {
                let mut metrics = SearchOutOfCoreMetrics::default();
                let loaded = reader.load_document_targets(
                    &present_on_disk,
                    &mut metrics,
                    DocumentTargetRequest::TextHits,
                )?;
                for (id, target) in loaded {
                    let analyzed = analyze_delta_document(
                        &target.document,
                        &reader.analyzer_lexicon,
                        lexical_config,
                    )?;
                    let unique_terms: BTreeSet<String> = analyzed.frequencies.into_keys().collect();
                    let term_bytes = unique_terms.iter().fold(0usize, |acc, term| {
                        acc.saturating_add(SET_ENTRY_BYTES.saturating_add(term.len()))
                    });
                    let resident_bytes = id
                        .len()
                        .saturating_add(MAP_ENTRY_BYTES)
                        .saturating_add(term_bytes);
                    new_retractions.push((
                        id,
                        Arc::new(DiskLexicalRetraction {
                            document_len: analyzed.document_len,
                            unique_terms,
                            resident_bytes,
                        }),
                    ));
                }
            }
        }

        let upserted_documents = prepared_upserts.len();
        let deleted_documents = delta.deletes.len();

        // Commit phase: all validation succeeded cleanly; mutate atomically.
        for (id, retraction) in new_retractions {
            self.resident_bytes = self
                .resident_bytes
                .saturating_add(retraction.resident_bytes);
            self.disk_retractions.insert(id, retraction);
        }
        for id in delta.deletes {
            let entry_bytes = id.len().saturating_add(MAP_ENTRY_BYTES);
            self.remove_existing_accounting(&id);
            self.resident_bytes = self.resident_bytes.saturating_add(entry_bytes);
            self.entries.insert(id, None);
        }
        for doc in prepared_upserts {
            let id = doc.document.id.clone();
            self.remove_existing_accounting(&id);
            self.live_count = self.live_count.saturating_add(1);
            self.total_document_len = self
                .total_document_len
                .saturating_add(u64::from(doc.document_len));
            self.resident_bytes = self.resident_bytes.saturating_add(doc.resident_bytes);
            self.entries.insert(id, Some(doc));
        }
        self.embedding_dimension = next_dim;
        if epoch_updated {
            self.source_graph_commit_epoch = delta.source_graph_commit_epoch;
        }
        self.revision = self.revision.saturating_add(1);
        self.state_id = next_overlay_state_id();

        Ok(OverlayApplyReport {
            upserted_documents,
            deleted_documents,
            operation_count,
            source_graph_commit_epoch_before,
            source_graph_commit_epoch_after,
            source_graph_commit_epoch_updated: epoch_updated,
        })
    }

    fn remove_existing_accounting(&mut self, id: &str) {
        if let Some(previous) = self.entries.get(id) {
            match previous {
                Some(doc) => {
                    self.live_count = self.live_count.saturating_sub(1);
                    self.total_document_len = self
                        .total_document_len
                        .saturating_sub(u64::from(doc.document_len));
                    self.resident_bytes = self.resident_bytes.saturating_sub(doc.resident_bytes);
                }
                None => {
                    let tombstone_bytes = id.len().saturating_add(MAP_ENTRY_BYTES);
                    self.resident_bytes = self.resident_bytes.saturating_sub(tombstone_bytes);
                }
            }
        }
    }

    /// Exports all coalesced operations as one [`SearchProjectionDelta`].
    /// `base_reader` prunes pure intra-batch `insert -> delete` pairs where the
    /// ID never existed on disk so flushing skips an unnecessary mutation run.
    pub fn to_search_projection_delta(
        &self,
        base_reader: Option<&SearchOutOfCoreReader>,
    ) -> Result<SearchProjectionDelta> {
        let mut upserts = Vec::new();
        let mut deletes = Vec::new();
        for (id, entry) in &self.entries {
            match entry {
                Some(doc) => upserts.push(doc.to_projection_row()),
                None => {
                    let keep_delete = self.disk_retractions.contains_key(id)
                        || match base_reader {
                            Some(reader) => reader.resolve_mutation_segment(id)?.is_some(),
                            None => true,
                        };
                    if keep_delete {
                        deletes.push(id.clone());
                    }
                }
            }
        }
        Ok(SearchProjectionDelta {
            upserts,
            deletes,
            max_operations: None,
            source_graph_commit_epoch: self.source_graph_commit_epoch,
        })
    }

    pub(crate) fn matching_predicates_count(
        &self,
        predicates: &SearchPredicateSet,
        typed_predicates: &hawdb_optimizer_predicate::TypedSearchPredicateSet,
        malformed_count: &mut usize,
    ) -> usize {
        if typed_predicates.is_unsatisfiable() || predicates.is_unsatisfiable() {
            return 0;
        }
        if predicates.is_empty() && typed_predicates.is_empty() {
            return self.live_count;
        }
        self.live_documents()
            .filter(|doc| {
                search_document_matches_predicates(doc, predicates)
                    && (typed_predicates.is_empty()
                        || crate::typed_predicates::evaluate_typed_predicates(
                            &doc.id,
                            &doc.metadata,
                            typed_predicates,
                            malformed_count,
                        ))
            })
            .count()
    }

    pub(crate) fn add_lexical_statistics(
        &self,
        query_terms: &BTreeSet<String>,
        stats: &mut LexicalCorpusStatistics,
    ) -> Result<()> {
        if !self.disk_retractions.is_empty() {
            stats.retract_term_sets(
                self.disk_retractions
                    .values()
                    .map(|retraction| (retraction.document_len, &retraction.unique_terms)),
            )?;
        }
        for entry in self.entries.values().flatten() {
            stats.add_overlay_document_terms(
                entry.document_len,
                query_terms,
                &entry.frequencies,
            )?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn score_text_into(
        &self,
        query_terms: &BTreeSet<String>,
        stats: &LexicalCorpusStatistics,
        predicates: &SearchPredicateSet,
        typed_predicates: &hawdb_optimizer_predicate::TypedSearchPredicateSet,
        allowed_overlay_ids: Option<&[String]>,
        mut retained: Option<&mut BoundedScoreCollector>,
        values: &mut BTreeMap<String, f64>,
        matching_count: &mut usize,
        mut values_memory: Option<&mut QueryMemoryLease>,
        cache: &PostingBlockCache,
        context: Option<QueryContext<'_>>,
    ) -> Result<()> {
        if query_terms.is_empty() || self.live_count == 0 || typed_predicates.is_unsatisfiable() {
            return Ok(());
        }
        let average_len = stats.average_document_len();
        let idfs: Vec<(&String, f64)> = query_terms
            .iter()
            .map(|term| {
                let df = usize::try_from(stats.document_frequency(term)).unwrap_or(usize::MAX);
                (term, bm25_idf(stats.document_count(), df))
            })
            .collect();
        let mut malformed_ignored = 0usize;
        for entry in self.entries.values().flatten() {
            if let Some(context) = context {
                context.checkpoint()?;
            }
            if let Some(allowed) = allowed_overlay_ids {
                if allowed.binary_search(&entry.document.id).is_err() {
                    continue;
                }
            } else if (!predicates.is_empty()
                && !search_document_matches_predicates(&entry.document, predicates))
                || (!typed_predicates.is_empty()
                    && !crate::typed_predicates::evaluate_typed_predicates(
                        &entry.document.id,
                        &entry.document.metadata,
                        typed_predicates,
                        &mut malformed_ignored,
                    ))
            {
                continue;
            }
            let mut score = 0.0;
            for (term, idf_val) in &idfs {
                if let Some(&tf) = entry.frequencies.get(term.as_str()) {
                    score += bm25_term_score(*idf_val, tf, entry.document_len, average_len);
                }
            }
            if score > 0.0 {
                if let Some(collector) = retained.as_deref_mut() {
                    PostingBlockCache::reclaim_on_refusal(Some(cache), || {
                        collector.push(entry.document.id.clone(), score)
                    })?;
                    *matching_count = matching_count.checked_add(1).ok_or_else(|| {
                        HawDBError::Storage("search text match count overflow".into())
                    })?;
                } else {
                    if let Some(memory) = values_memory.as_deref_mut() {
                        PostingBlockCache::reclaim_on_refusal(Some(cache), || {
                            memory.grow(checked_add(
                                SCORE_MAP_ENTRY_BYTES,
                                entry.document.id.capacity(),
                            )?)
                        })?;
                    }
                    values.insert(entry.document.id.clone(), score);
                    *matching_count = matching_count.checked_add(1).ok_or_else(|| {
                        HawDBError::Storage("search text match count overflow".into())
                    })?;
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn visit_scored_vectors<F>(
        &self,
        query_embedding: &[f32],
        metric: VectorDistance,
        scoring: SearchVectorScoring,
        predicates: &SearchPredicateSet,
        typed_predicates: &hawdb_optimizer_predicate::TypedSearchPredicateSet,
        allowed_overlay_ids: Option<&[String]>,
        vector_document_count: &mut usize,
        task_context: Option<&RuntimeTaskContext>,
        mut visit: F,
    ) -> Result<()>
    where
        F: FnMut(&str, f64) -> Result<()>,
    {
        if self.live_count == 0 || typed_predicates.is_unsatisfiable() {
            return Ok(());
        }
        let query_scorer = VectorRelevanceQuery::with_work(query_embedding, metric, || {
            task_context.map_or(Ok(()), crate::build_control::checkpoint)
        })?
        .with_scoring(scoring);
        let mut malformed_ignored = 0usize;
        for entry in self.entries.values().flatten() {
            if let Some(task) = task_context {
                crate::build_control::checkpoint(task)?;
            }
            if let Some(allowed) = allowed_overlay_ids {
                if allowed.binary_search(&entry.document.id).is_err() {
                    continue;
                }
            } else if (!predicates.is_empty()
                && !search_document_matches_predicates(&entry.document, predicates))
                || (!typed_predicates.is_empty()
                    && !crate::typed_predicates::evaluate_typed_predicates(
                        &entry.document.id,
                        &entry.document.metadata,
                        typed_predicates,
                        &mut malformed_ignored,
                    ))
            {
                continue;
            }
            let Some(embedding) = entry.document.embedding.as_deref() else {
                continue;
            };
            if embedding.is_empty() || embedding.len() != query_embedding.len() {
                continue;
            }
            *vector_document_count = vector_document_count.saturating_add(1);
            if let Some(score) = query_scorer.score(embedding)
                && score > 0.0
            {
                visit(&entry.document.id, score)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn score_vectors_into(
        &self,
        query_embedding: &[f32],
        metric: VectorDistance,
        scoring: SearchVectorScoring,
        predicates: &SearchPredicateSet,
        typed_predicates: &hawdb_optimizer_predicate::TypedSearchPredicateSet,
        allowed_overlay_ids: Option<&[String]>,
        collector: &mut BoundedScoreCollector,
        vector_document_count: &mut usize,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        self.visit_scored_vectors(
            query_embedding,
            metric,
            scoring,
            predicates,
            typed_predicates,
            allowed_overlay_ids,
            vector_document_count,
            task_context,
            |id, score| collector.push_borrowed(id, score),
        )
    }
}
