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

use super::*;
use crate::lexical_projection::{
    AccountedCorpusStatistics, DocumentIdProber, PostingBlockCache, QueryContext, ScoreCollector,
    ScoringInputs,
};
use hawdb_executor::{QueryMemoryAccount, QueryMemoryLease};

#[cfg(all(test, feature = "full-text-search"))]
#[path = "text_seed_reuse_tests.rs"]
mod reuse_tests;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchTextSeedReport {
    pub generation: u64,
    pub source_graph_commit_epoch: Option<u64>,
    pub corpus_document_count: usize,
    pub normalized_term_count: usize,
    /// Analyzed terms not scored because the query exceeded the scored-term
    /// cap; the lowest-document-frequency terms were kept.
    pub dropped_term_count: usize,
    pub matching_document_count: usize,
    pub returned_count: usize,
    pub postings_visited: u64,
    pub bytes_read: u64,
    pub document_bytes_read: u64,
}

/// Raw BM25 seeds bound to one immutable artifact closure and caller account.
///
/// Scores remain charged while this owner is alive. Consumers borrow entries
/// and admit their own downstream rows before making copies.
#[derive(Debug)]
pub struct SearchTextSeedOutput {
    scores: BTreeMap<String, f64>,
    external_ids: BTreeMap<String, Option<String>>,
    pub report: SearchTextSeedReport,
    _memory: Option<QueryMemoryLease>,
    _external_ids_memory: Option<QueryMemoryLease>,
}

impl SearchTextSeedOutput {
    pub fn scores(&self) -> &BTreeMap<String, f64> {
        &self.scores
    }

    pub fn external_id(&self, id: &str) -> Option<&str> {
        self.external_ids.get(id).and_then(Option::as_deref)
    }
}

impl SearchOutOfCoreReader {
    /// Produces bounded raw BM25 seeds without loading document bodies.
    ///
    /// `max_candidates` is an explicit producer window, independent of a
    /// downstream scoring K. The predicate supplies canonical scope selection;
    /// current content visibility is always enforced by this reader.
    pub fn text_seed_scores_with_context(
        &self,
        query_text: &str,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &crate::RuntimeTaskContext,
        mut allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<SearchTextSeedOutput> {
        self.text_seed_scores(
            query_text,
            max_candidates,
            memory,
            task,
            &mut allowed,
            false,
        )
    }

    /// Exhaust the pinned lexical source without applying a document Top-K floor.
    pub fn complete_text_seed_scores_with_context(
        &self,
        query_text: &str,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &crate::RuntimeTaskContext,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<SearchTextSeedOutput> {
        self.text_seed_scores(query_text, max_candidates, memory, task, allowed, true)
    }

    fn text_seed_scores(
        &self,
        query_text: &str,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &crate::RuntimeTaskContext,
        mut allowed: impl FnMut(&str) -> Result<bool>,
        complete: bool,
    ) -> Result<SearchTextSeedOutput> {
        let context = QueryContext {
            io_scope: None,
            execution: None,
            memory,
            task,
        };
        context.checkpoint()?;
        self.require_search_capabilities(SearchMode::Text)?;
        if !complete && max_candidates > self.config.max_score_entries.get() {
            return Err(HawDBError::Storage(format!(
                "text seed window exceeds the admitted {} score entries",
                self.config.max_score_entries
            )));
        }
        let mut report = SearchTextSeedReport {
            generation: self.manifest.generation,
            source_graph_commit_epoch: self.manifest.source_graph_commit_epoch,
            corpus_document_count: self.manifest.document_count,
            normalized_term_count: 0,
            dropped_term_count: 0,
            matching_document_count: 0,
            returned_count: 0,
            postings_visited: 0,
            bytes_read: 0,
            document_bytes_read: 0,
        };
        if !complete && max_candidates == 0 {
            return Ok(SearchTextSeedOutput {
                scores: BTreeMap::new(),
                external_ids: BTreeMap::new(),
                report,
                _memory: None,
                _external_ids_memory: None,
            });
        }
        let max_term_bytes = self.lexical_term_policy.max_term_bytes();
        let mut terms = self
            .primary_segment()
            .lexical_projection
            .tokenize_accounted_with_policy(
                query_text,
                &self.analyzer_lexicon,
                max_term_bytes,
                self.lexical_term_policy.oversized_term_policy(),
                context,
            )?;
        report.normalized_term_count = terms.terms.len();
        crate::lexical_projection::refuse_exact_overflow(
            terms.terms.len(),
            self.primary_segment().lexical_projection.max_query_terms(),
            self.primary_segment()
                .lexical_projection
                .query_term_policy(),
        )?;
        let cache = PostingBlockCache::new_with_shared(
            context.memory.available_bytes(),
            Some(self.posting_cache.clone()),
        );
        let _reclaimer = cache.register_with_account(context.memory);
        let mut statistics = AccountedCorpusStatistics::aggregate_cached(
            self.segments
                .iter()
                .map(|segment| &segment.lexical_projection),
            &terms.terms,
            max_term_bytes,
            context,
            Some(&cache),
        )?;
        statistics.statistics.retract_streamed_with_context(
            self.visibility.retractions().map(|entry| {
                (
                    entry.retraction.lexical_document_len,
                    &entry.retraction.unique_terms,
                )
            }),
            Some(context),
        )?;
        if statistics.statistics.document_count() != self.manifest.document_count {
            return Err(HawDBError::Storage(
                "text seed corpus statistics do not match the selected manifest".into(),
            ));
        }
        report.bytes_read = statistics.statistics.bytes_read();
        report.dropped_term_count = crate::lexical_projection::retain_most_selective_terms(
            &mut terms.terms,
            self.primary_segment().lexical_projection.max_query_terms(),
            self.primary_segment()
                .lexical_projection
                .query_term_policy(),
            |term| statistics.statistics.document_frequency(term),
            Some(context),
        )?
        .dropped();
        let delta = crate::LexicalMiniDelta::default();
        let mut collector = PostingBlockCache::reclaim_on_refusal(Some(&cache), || {
            ScoreCollector::new(
                (!complete).then_some(max_candidates),
                self.config.max_score_entries.get(),
                Some(context),
            )
        })?;
        for segment in &self.segments {
            context.checkpoint()?;
            let scored = segment.lexical_projection.score_terms_accounted(
                &terms.terms,
                ScoringInputs {
                    posting_cache: Some(&cache),
                    complete_candidate_limit: complete
                        .then_some(max_candidates.saturating_sub(report.matching_document_count)),
                    delta: &delta,
                    max_term_bytes,
                    retained_score_limit: (!complete).then_some(max_candidates),
                    global_statistics: Some(&statistics.statistics),
                    prune_blocks: false,
                    context: Some(context),
                },
                |id| {
                    if self.visibility.is_visible(segment.content_segment_id, id) {
                        PostingBlockCache::reclaim_on_refusal(Some(&cache), || allowed(id))
                    } else {
                        Ok(false)
                    }
                },
            )?;
            cache.release_reader(&segment.lexical_projection);
            report.matching_document_count = report
                .matching_document_count
                .checked_add(scored.report.matching_document_count)
                .ok_or_else(|| HawDBError::Storage("text seed match count overflow".into()))?;
            report.postings_visited = report
                .postings_visited
                .saturating_add(scored.report.postings_visited);
            report.bytes_read = report.bytes_read.saturating_add(scored.report.bytes_read);
            report.document_bytes_read = report
                .document_bytes_read
                .saturating_add(scored.report.document_bytes_read);
            if complete && report.matching_document_count > max_candidates {
                return Err(crate::resident_text_seed::complete_candidate_budget_error(
                    max_candidates,
                    report.matching_document_count,
                ));
            }
            for (id, score) in &scored.report.scores {
                // The complete artifact result remains charged while the global
                // collector admits its copy, including replacement overlap.
                PostingBlockCache::reclaim_on_refusal(Some(&cache), || collector.push(id, *score))?;
            }
        }
        cache.clear();
        let (scores, memory) = collector.finish()?;
        report.returned_count = scores.len();
        let output = SearchTextSeedOutput {
            scores,
            external_ids: BTreeMap::new(),
            report,
            _memory: memory,
            _external_ids_memory: None,
        };
        drop(statistics);
        drop(terms);
        context.checkpoint()?;
        Ok(output)
    }

    /// Applies generic metadata predicates before ranking and retains the
    /// external identities needed by a bounded query result.
    pub fn text_seed_scores_with_metadata_filters(
        &self,
        query_text: &str,
        metadata_filters: &BTreeMap<String, String>,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &crate::RuntimeTaskContext,
    ) -> Result<SearchTextSeedOutput> {
        self.text_seed_scores_with_metadata_filters_and_observer(
            query_text,
            metadata_filters,
            max_candidates,
            memory,
            task,
            |_| Ok(()),
        )
    }

    pub(super) fn text_seed_scores_with_metadata_filters_and_observer(
        &self,
        query_text: &str,
        metadata_filters: &BTreeMap<String, String>,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &crate::RuntimeTaskContext,
        mut observe_candidate: impl FnMut(&str) -> Result<()>,
    ) -> Result<SearchTextSeedOutput> {
        self.text_seed_scores_with_metadata_filters_mode(
            query_text,
            metadata_filters,
            max_candidates,
            memory,
            task,
            (false, &mut observe_candidate),
        )
    }

    /// Exhaust every visible matching document, or refuse the complete request.
    pub fn complete_text_seed_scores_with_metadata_filters(
        &self,
        query_text: &str,
        metadata_filters: &BTreeMap<String, String>,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &crate::RuntimeTaskContext,
    ) -> Result<SearchTextSeedOutput> {
        self.text_seed_scores_with_metadata_filters_mode(
            query_text,
            metadata_filters,
            max_candidates,
            memory,
            task,
            (true, |_| Ok(())),
        )
    }

    fn text_seed_scores_with_metadata_filters_mode(
        &self,
        query_text: &str,
        metadata_filters: &BTreeMap<String, String>,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &crate::RuntimeTaskContext,
        (complete, mut observe_candidate): (bool, impl FnMut(&str) -> Result<()>),
    ) -> Result<SearchTextSeedOutput> {
        let predicates = super::query_memory::Predicates::new(
            metadata_filters,
            Some(QueryContext {
                memory,
                task,
                execution: None,
                io_scope: None,
            }),
        )?;
        let mut metadata = AdmittedMetadataLookup::new(self, memory, task, &predicates.predicates);
        let mut output = self.text_seed_scores(
            query_text,
            max_candidates,
            memory,
            task,
            |id| {
                observe_candidate(id)?;
                metadata.matches(id)
            },
            complete,
        )?;
        let mut external_ids_memory = match memory.reserve(0) {
            Ok(lease) => lease,
            Err(HawDBError::ResourceBudgetExceeded(_)) if metadata.has_probers() => {
                metadata.clear_probers();
                memory.reserve(0)?
            }
            Err(error) => return Err(error),
        };
        for id in output.scores.keys() {
            let external_id_len = metadata
                .get(id)?
                .metadata
                .get("external_id")
                .map_or(0, String::len);
            let bytes = std::mem::size_of::<(String, Option<String>)>()
                .checked_add(128)
                .and_then(|bytes| bytes.checked_add(id.len()))
                .and_then(|bytes| bytes.checked_add(external_id_len))
                .ok_or_else(|| HawDBError::Execution("text external ID size overflow".into()))?;
            match external_ids_memory.grow(bytes) {
                Ok(()) => {}
                Err(HawDBError::ResourceBudgetExceeded(_)) if metadata.has_probers() => {
                    metadata.clear_probers();
                    external_ids_memory.grow(bytes)?;
                }
                Err(error) => return Err(error),
            }
            let owned_external_id = metadata
                .cached_document_ref(id)
                .metadata
                .get("external_id")
                .cloned();
            output.external_ids.insert(id.clone(), owned_external_id);
        }
        output._external_ids_memory = Some(external_ids_memory);
        crate::query_control::checkpoint(task)?;
        Ok(output)
    }
}

struct AdmittedMetadataSegment {
    layer: usize,
    segment_id: u64,
    documents: Vec<SearchMetadataDocument>,
    _memory: QueryMemoryLease,
}

struct AdmittedMetadataLookup<'a> {
    reader: &'a SearchOutOfCoreReader,
    memory: &'a QueryMemoryAccount,
    task: &'a crate::RuntimeTaskContext,
    predicates: &'a crate::SearchPredicateSet,
    probers: Vec<Option<DocumentIdProber<'a>>>,
    cached: Option<AdmittedMetadataSegment>,
    last_document: Option<usize>,
    last_match: Option<bool>,
}

impl<'a> AdmittedMetadataLookup<'a> {
    fn new(
        reader: &'a SearchOutOfCoreReader,
        memory: &'a QueryMemoryAccount,
        task: &'a crate::RuntimeTaskContext,
        predicates: &'a crate::SearchPredicateSet,
    ) -> Self {
        let layer_count = reader.segments.len();
        Self {
            reader,
            memory,
            task,
            predicates,
            probers: (0..layer_count).map(|_| None).collect(),
            cached: None,
            last_document: None,
            last_match: None,
        }
    }

    fn has_probers(&self) -> bool {
        self.probers.iter().any(Option::is_some)
    }

    fn clear_probers(&mut self) {
        self.probers.fill_with(|| None);
    }

    fn cached_document_ref(&self, id: &str) -> &SearchMetadataDocument {
        let document = &self
            .cached
            .as_ref()
            .expect("validated metadata is retained")
            .documents[self
            .last_document
            .expect("validated document offset exists")];
        debug_assert_eq!(document.id, id);
        document
    }

    fn matches(&mut self, id: &str) -> Result<bool> {
        crate::query_control::checkpoint(self.task)?;
        let predicates = self.predicates;
        if predicates.is_empty() {
            return Ok(true);
        }
        if predicates.is_unsatisfiable() {
            return Ok(false);
        }
        if self.cached_document(id)
            && let Some(matches) = self.last_match
        {
            return Ok(matches);
        }
        let memory = self.memory;
        let value_bytes =
            self.get(id)?
                .metadata
                .iter()
                .try_fold(id.len(), |total, (key, value)| {
                    total
                        .checked_add(key.len())
                        .and_then(|total| total.checked_add(value.len()))
                        .ok_or_else(|| {
                            HawDBError::Execution("text filter value size overflow".into())
                        })
                })?;
        let scratch_bytes = value_bytes
            .checked_mul(8)
            .and_then(|bytes| bytes.checked_add(predicates.predicates().len().saturating_mul(1024)))
            .ok_or_else(|| HawDBError::Execution("text filter scratch overflow".into()))?;
        let _scratch = match memory.reserve(scratch_bytes) {
            Ok(lease) => lease,
            Err(HawDBError::ResourceBudgetExceeded(_)) if self.has_probers() => {
                self.clear_probers();
                memory.reserve(scratch_bytes)?
            }
            Err(error) => return Err(error),
        };
        let document = self.cached_document_ref(id);
        let matches =
            crate::search_metadata_matches_predicates(&document.id, &document.metadata, predicates);
        self.last_match = Some(matches);
        Ok(matches)
    }

    fn cached_document(&self, id: &str) -> bool {
        self.last_document
            .and_then(|index| self.cached.as_ref()?.documents.get(index))
            .is_some_and(|document| document.id == id)
    }

    fn get(&mut self, id: &str) -> Result<&SearchMetadataDocument> {
        crate::query_control::checkpoint(self.task)?;
        // Only this exact ID has completed the cross-layer membership check.
        // A cached segment's range does not establish ownership of other IDs.
        if self.cached_document(id) {
            return Ok(&self
                .cached
                .as_ref()
                .expect("validated metadata is retained")
                .documents[self
                .last_document
                .expect("validated document offset exists")]);
        }
        self.last_document = None;
        self.last_match = None;
        // Descriptor bounds are only a routing hint: a sparse newer artifact
        // can span IDs that still belong to an older layer. Reuse per-layer
        // streaming `DocumentIdProber`s across ascending posting IDs so each
        // lexical document block is read and verified once rather than per hit.
        let query_context = Some(QueryContext {
            memory: self.memory,
            task: self.task,
            execution: None,
            io_scope: None,
        });
        let route = match self.reader.segment_for_document_with_probers(
            id,
            query_context,
            &mut self.probers,
        ) {
            Ok(route) => route,
            Err(HawDBError::ResourceBudgetExceeded(_))
                if self.probers.iter().any(Option::is_some) =>
            {
                self.clear_probers();
                self.reader
                    .segment_for_document_with_context(id, query_context)?
            }
            Err(error) => return Err(error),
        }
        .ok_or_else(|| HawDBError::Storage(format!("text seed document {id} is missing")))?;
        let layer = route.artifact_index;
        let segment_id = route.segment.segment_id;
        let artifact = &self.reader.segments[layer];
        let cache_hit = self.cached.as_ref().is_some_and(|cached| {
            cached.layer == layer
                && cached.segment_id == segment_id
                && (artifact.metadata_encoding == super::metadata_blocks::MetadataEncoding::Stream1
                    || cached
                        .documents
                        .binary_search_by(|document| document.id.as_str().cmp(id))
                        .is_ok())
        });
        if !cache_hit {
            self.cached = None;
            let segment = artifact
                .descriptor
                .segments
                .iter()
                .find(|segment| segment.segment_id == segment_id)
                .expect("selected metadata segment exists");
            let (memory, documents) = match self.load_metadata_segment(artifact, segment, id) {
                Ok(loaded) => loaded,
                Err(HawDBError::ResourceBudgetExceeded(_))
                    if self.probers.iter().any(Option::is_some) =>
                {
                    self.clear_probers();
                    self.load_metadata_segment(artifact, segment, id)?
                }
                Err(error) => return Err(error),
            };
            self.cached = Some(AdmittedMetadataSegment {
                layer,
                segment_id,
                documents,
                _memory: memory,
            });
        }
        let cached = self.cached.as_ref().expect("metadata segment was loaded");
        let offset = cached
            .documents
            .binary_search_by(|document| document.id.as_str().cmp(id))
            .map_err(|_| HawDBError::Storage(format!("text seed document {id} is missing")))?;
        crate::query_control::checkpoint(self.task)?;
        self.last_document = Some(offset);
        Ok(&cached.documents[offset])
    }

    fn load_metadata_segment(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
        id: &str,
    ) -> Result<(
        hawdb_executor::QueryMemoryLease,
        Vec<SearchMetadataDocument>,
    )> {
        if artifact.metadata_encoding == super::metadata_blocks::MetadataEncoding::Blocks1 {
            let layout =
                SearchOutOfCoreReader::artifact_layout_range(artifact, segment.segment_id)?;
            let (_, documents, lease) = super::metadata_blocks::read_block_for_id(
                super::metadata_blocks::SegmentRef {
                    artifact,
                    segment,
                    layout,
                    max_uncompressed_bytes: self.reader.config.max_uncompressed_segment_bytes.get(),
                },
                id,
                &mut SearchOutOfCoreMetrics::default(),
                self.memory,
                self.task,
            )?;
            Ok((lease, documents))
        } else {
            let lease = self.reserve_segment(artifact, segment)?;
            let documents = self.reader.read_metadata_segment_admitted(
                artifact,
                segment,
                &mut SearchOutOfCoreMetrics::default(),
                self.memory,
                self.task,
            )?;
            Ok((lease, documents))
        }
    }

    fn reserve_segment(
        &self,
        artifact: &SearchOutOfCoreSegmentReader,
        segment: &SearchSegmentDescriptorEntry,
    ) -> Result<QueryMemoryLease> {
        let range =
            SearchOutOfCoreReader::artifact_layout_range(artifact, segment.segment_id)?.metadata;
        let prefix_len = usize::try_from(range.length.min(512)).map_err(|_| {
            HawDBError::Execution("text metadata header exceeds address space".into())
        })?;
        let mut prefix = [0u8; 512];
        read_search_range(
            &artifact.metadata_payload,
            range.offset,
            &mut prefix[..prefix_len],
        )?;
        let header_end = prefix[..prefix_len]
            .windows(2)
            .position(|window| window == b"\n\n")
            .ok_or_else(|| HawDBError::Storage("text metadata header is missing".into()))?;
        let header = std::str::from_utf8(&prefix[..header_end]).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("text metadata header is invalid: {error}"))
            })
        })?;
        let uncompressed_len = crate::parse_snapshot_header(header)?
            .uncompressed_len
            .ok_or_else(|| HawDBError::Storage("text metadata length is missing".into()))?;
        if uncompressed_len as u64 > self.reader.config.max_uncompressed_segment_bytes.get() {
            return Err(HawDBError::Storage(
                "text metadata length exceeds the segment limit".into(),
            ));
        }
        let compressed_bytes = usize::try_from(range.length).map_err(|_| {
            HawDBError::Execution("text metadata range exceeds address space".into())
        })?;
        let bytes = compressed_bytes
            .checked_mul(2)
            .and_then(|bytes| uncompressed_len.checked_mul(16)?.checked_add(bytes))
            .and_then(|bytes| {
                segment
                    .document_count
                    .checked_mul(std::mem::size_of::<SearchMetadataDocument>() + 256)?
                    .checked_add(bytes)
            })
            .ok_or_else(|| HawDBError::Execution("text metadata admission overflow".into()))?;
        self.memory.reserve(bytes)
    }
}
