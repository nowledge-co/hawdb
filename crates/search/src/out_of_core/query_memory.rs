// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Query stages share one working account. Native result ownership is coordinated
//! separately; ordinary APIs and complete registered serving remain distinct.

use super::*;
use crate::build_memory::{
    checked_add, SCORE_MAP_ENTRY_BYTES, SCORE_MAP_ROOT_BYTES, SET_ENTRY_BYTES,
};
use crate::lexical_projection::{
    retain_most_selective_terms, AccountedCorpusStatistics, PostingBlockCache, QueryContext,
    QueryTermSelection, ScoringInputs,
};
use hawdb_executor::{QueryMemoryAccount, QueryMemoryClass, QueryMemoryLease, QueryMemoryLedger};
use hawdb_optimizer_predicate::{SearchPredicateConstructionError, SearchPredicateSet};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy)]
pub(super) struct Execution<'a> {
    pub(super) base: SearchOutOfCoreExecutionContext<'a>,
    pub(super) query: Option<QueryContext<'a>>,
    pub(super) immutable_freshness: bool,
    pub(super) scratch: Option<&'a ScratchDirectory>,
    pub(super) output: Option<&'a super::query_output::Frame<'a>>,
    pub(super) typed_predicates: Option<&'a hawdb_optimizer_predicate::TypedSearchPredicateSet>,
    pub(super) shared_eligibility: Option<&'a crate::candidate_evidence::SharedSearchEligibility>,
}

impl<'a> From<SearchOutOfCoreExecutionContext<'a>> for Execution<'a> {
    fn from(base: SearchOutOfCoreExecutionContext<'a>) -> Self {
        Self {
            base,
            query: None,
            immutable_freshness: false,
            scratch: None,
            output: None,
            typed_predicates: None,
            shared_eligibility: None,
        }
    }
}

/// The working account of an ordinary read served under a caller's runtime
/// admission. Native roots fund their accounts from their own admission.
pub(super) struct Working {
    ledger: QueryMemoryLedger,
    account: QueryMemoryAccount,
}

impl Working {
    pub(super) fn new(max_working_bytes: usize, task: &crate::RuntimeTaskContext) -> Result<Self> {
        crate::query_control::checkpoint(task)?;
        let reservation = task
            .memory_reservation()
            .map(|reservation| usize::try_from(reservation.memory_bytes()).unwrap_or(usize::MAX));
        let (bytes, option) = match reservation {
            Some(reserved) if reserved < max_working_bytes => (
                reserved,
                hawdb_core::ResourceBudgetOption::RuntimeTaskContextMemoryReservationMemoryBytes,
            ),
            _ => (
                max_working_bytes,
                hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes,
            ),
        };
        let bytes = NonZeroUsize::new(bytes)
            .ok_or_else(|| HawDBError::Execution("admitted search has no working memory".into()))?;
        let ledger = QueryMemoryLedger::new_with_budget_option(bytes, option);
        let account = ledger.account_with_budget_option(
            QueryMemoryClass::BlockingState,
            "search out-of-core query",
            bytes,
            option,
        );
        Ok(Self { ledger, account })
    }

    pub(super) fn context<'a>(
        &'a self,
        task: &'a crate::RuntimeTaskContext,
        permit: &'a hawdb_qos::RuntimePermit,
        io: &'a crate::build_memory::read::QueryIoScope<'a>,
    ) -> QueryContext<'a> {
        QueryContext {
            memory: &self.account,
            task,
            execution: Some(permit),
            io_scope: Some(io),
        }
    }

    pub(super) fn peak_bytes(&self) -> u64 {
        u64::try_from(self.ledger.snapshot().peak_bytes).unwrap_or(u64::MAX)
    }
}

pub(super) struct Predicates {
    pub(super) predicates: SearchPredicateSet,
    pub(super) report: SearchPredicatePushdownReport,
    // Both AST and diagnostic payload close before their construction envelope.
    _memory: Option<QueryMemoryLease>,
}

impl Predicates {
    pub(super) fn new(
        filters: &BTreeMap<String, String>,
        query: Option<QueryContext<'_>>,
    ) -> Result<Self> {
        let mut memory = query.map(|query| query.memory.reserve(0)).transpose()?;
        let parsed = SearchPredicateSet::from_metadata_filters_with_admission(filters, |bytes| {
            if let Some(query) = query {
                query.checkpoint()?;
            }
            memory.as_mut().map_or(Ok(()), |memory| memory.grow(bytes))
        });
        let (predicates, parse_error) = match parsed {
            Ok(predicates) => (predicates, None),
            Err(SearchPredicateConstructionError::Parse(error)) => {
                (SearchPredicateSet::unsatisfiable(), Some(error.to_string()))
            }
            Err(SearchPredicateConstructionError::Admission(error)) => return Err(error),
            Err(SearchPredicateConstructionError::SizeOverflow) => {
                return Err(HawDBError::Execution(
                    "metadata predicate construction size overflow".into(),
                ));
            }
        };
        let pushdown = crate::metadata_predicate_pushdown(filters.len(), predicates, parse_error);
        let output = Self {
            predicates: pushdown.predicates,
            report: pushdown.report,
            _memory: memory,
        };
        if let Some(query) = query {
            query.checkpoint()?;
        }
        Ok(output)
    }
}

pub(super) struct Terms {
    pub(super) values: BTreeSet<String>,
    _memory: Option<QueryMemoryLease>,
}

enum QueryStatistics {
    // The accounted variant keeps its query-memory charge alive with the map.
    Accounted(AccountedCorpusStatistics),
    Ordinary(LexicalCorpusStatistics),
}

impl QueryStatistics {
    fn get(&self) -> &LexicalCorpusStatistics {
        match self {
            Self::Accounted(accounted) => &accounted.statistics,
            Self::Ordinary(statistics) => statistics,
        }
    }
}

pub(super) struct TextScores {
    pub(super) values: BTreeMap<String, f64>,
    pub(super) matching_count: usize,
    pub(super) postings_visited: u64,
    pub(super) bytes_read: u64,
    pub(super) blocks_skipped: u64,
    _memory: Option<QueryMemoryLease>,
}

impl SearchOutOfCoreReader {
    pub(super) fn query_terms(
        &self,
        text: &str,
        context: Option<QueryContext<'_>>,
    ) -> Result<Terms> {
        let projection = &self.primary_segment().lexical_projection;
        let Some(context) = context else {
            return Ok(Terms {
                values: projection.tokenize_query_with_policy(
                    text,
                    &self.analyzer_lexicon,
                    self.lexical_term_policy.max_term_bytes(),
                    self.lexical_term_policy.oversized_term_policy(),
                )?,
                _memory: None,
            });
        };
        let normalized = projection.tokenize_accounted_with_policy(
            text,
            &self.analyzer_lexicon,
            self.lexical_term_policy.max_term_bytes(),
            self.lexical_term_policy.oversized_term_policy(),
            context,
        )?;
        // Hydration currently consumes String terms. Admit its separate set
        // before copying; both normalization and the destination remain funded.
        let bytes = normalized.terms.iter().try_fold(0, |bytes, term| {
            checked_add(bytes, checked_add(SET_ENTRY_BYTES, term.len())?)
        })?;
        let memory = context.memory.reserve(bytes)?;
        let mut terms = Terms {
            values: BTreeSet::new(),
            _memory: Some(memory),
        };
        for term in &normalized.terms {
            context.checkpoint()?;
            let value = term.as_str().to_owned();
            if value.capacity() > term.len() {
                return Err(HawDBError::Execution(
                    "query term copy exceeded admission".into(),
                ));
            }
            terms.values.insert(value);
        }
        context.checkpoint()?;
        Ok(terms)
    }

    /// Corpus statistics over every live segment, net of visible retractions and pending overlay.
    fn query_statistics(
        &self,
        terms: &BTreeSet<String>,
        context: Option<QueryContext<'_>>,
        cache: Option<&PostingBlockCache>,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
    ) -> Result<QueryStatistics> {
        let mut accounted = context
            .map(|context| {
                AccountedCorpusStatistics::aggregate_cached(
                    self.segments
                        .iter()
                        .map(|segment| &segment.lexical_projection),
                    terms,
                    self.lexical_term_policy.max_term_bytes(),
                    context,
                    cache,
                )
            })
            .transpose()?;
        let mut ordinary = if context.is_none() && cache.is_none() {
            Some(LexicalCorpusStatistics::aggregate(
                self.segments
                    .iter()
                    .map(|segment| &segment.lexical_projection),
                terms,
                self.lexical_term_policy.max_term_bytes(),
            )?)
        } else if context.is_none() {
            let mut statistics = LexicalCorpusStatistics::default();
            for segment in &self.segments {
                statistics.merge(&segment.lexical_projection.query_statistics_cached(
                    terms,
                    self.lexical_term_policy.max_term_bytes(),
                    None,
                    cache,
                )?)?;
            }
            Some(statistics)
        } else {
            None
        };
        let statistics = match &mut accounted {
            Some(accounted) => &mut accounted.statistics,
            None => ordinary.as_mut().expect("ordinary query statistics"),
        };
        if !self.visibility.is_empty() {
            let retractions = self.visibility.retractions().map(|entry| {
                (
                    entry.retraction.lexical_document_len,
                    &entry.retraction.unique_terms,
                )
            });
            if context.is_some() {
                statistics.retract_streamed_with_context(retractions, context)?;
            } else {
                statistics.retract_streamed(retractions)?;
            }
        }
        if let Some(overlay) = overlay {
            overlay.add_lexical_statistics(terms, statistics)?;
        }
        Ok(match (accounted, ordinary) {
            (Some(accounted), _) => QueryStatistics::Accounted(accounted),
            (None, Some(ordinary)) => QueryStatistics::Ordinary(ordinary),
            (None, None) => unreachable!("query statistics are always computed"),
        })
    }

    /// Fits analyzed terms to the scored-term cap by keeping the lowest
    /// live-corpus document frequencies, which are the terms BM25 weighs most.
    #[cfg(test)]
    pub(super) fn select_query_terms(
        &self,
        terms: &mut BTreeSet<String>,
        context: Option<QueryContext<'_>>,
    ) -> Result<QueryTermSelection> {
        self.select_query_terms_with_overlay(terms, context, None)
    }

    pub(super) fn select_query_terms_with_overlay(
        &self,
        terms: &mut BTreeSet<String>,
        context: Option<QueryContext<'_>>,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
    ) -> Result<QueryTermSelection> {
        let limit = self.primary_segment().lexical_projection.max_query_terms();
        if terms.len() <= limit.get() {
            return Ok(QueryTermSelection::unchanged(terms.len(), limit));
        }
        crate::lexical_projection::refuse_exact_overflow(
            terms.len(),
            limit,
            self.primary_segment()
                .lexical_projection
                .query_term_policy(),
        )?;
        let statistics = self.query_statistics(terms, context, None, overlay)?;
        let statistics = statistics.get();
        retain_most_selective_terms(
            terms,
            limit,
            self.primary_segment()
                .lexical_projection
                .query_term_policy(),
            |term| statistics.document_frequency(term),
            context,
        )
    }

    #[cfg(test)]
    pub(super) fn query_text_scores(
        &self,
        terms: &BTreeSet<String>,
        retained_limit: Option<usize>,
        prune: bool,
        candidates: &CandidateSet<'_>,
        metrics: &mut SearchOutOfCoreMetrics,
        context: Option<QueryContext<'_>>,
    ) -> Result<TextScores> {
        let predicates = hawdb_optimizer_predicate::SearchPredicateSet::default();
        let empty_typed = hawdb_optimizer_predicate::TypedSearchPredicateSet::empty();
        self.query_text_scores_with_overlay(
            terms,
            retained_limit,
            prune,
            candidates,
            &predicates,
            &empty_typed,
            None,
            None,
            metrics,
            context,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn query_text_scores_with_overlay(
        &self,
        terms: &BTreeSet<String>,
        retained_limit: Option<usize>,
        prune: bool,
        candidates: &CandidateSet<'_>,
        predicates: &hawdb_optimizer_predicate::SearchPredicateSet,
        typed_predicates: &hawdb_optimizer_predicate::TypedSearchPredicateSet,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        allowed_overlay_ids: Option<&[String]>,
        metrics: &mut SearchOutOfCoreMetrics,
        context: Option<QueryContext<'_>>,
    ) -> Result<TextScores> {
        let cache_budget = context.map_or(
            self.config.max_vector_search_working_bytes.get(),
            |context| context.memory.available_bytes(),
        );
        let cache =
            PostingBlockCache::new_with_shared(cache_budget, Some(self.posting_cache.clone()));
        let _reclaimer = context.map(|context| cache.register_with_account(context.memory));
        let statistics = self.query_statistics(terms, context, Some(&cache), overlay)?;
        let statistics = statistics.get();
        let mut output = TextScores {
            values: BTreeMap::new(),
            matching_count: 0,
            postings_visited: 0,
            bytes_read: statistics.bytes_read(),
            blocks_skipped: 0,
            // The complete score map's root node; entries add their nodes.
            _memory: context
                .map(|context| {
                    PostingBlockCache::reclaim_on_refusal(Some(&cache), || {
                        context.memory.reserve(SCORE_MAP_ROOT_BYTES)
                    })
                })
                .transpose()?,
        };
        // These frequencies are exact over the pinned live corpus. No segment
        // can contribute a visible hit, so stream workspaces are unnecessary.
        if terms
            .iter()
            .all(|term| statistics.document_frequency(term) == 0)
        {
            if let Some(context) = context {
                context.checkpoint()?;
            }
            return Ok(output);
        }
        let mut retained = retained_limit
            .map(|limit| {
                PostingBlockCache::reclaim_on_refusal(Some(&cache), || {
                    BoundedScoreCollector::with_context(
                        Some(limit),
                        self.config.max_score_entries.get(),
                        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxScoreEntries,
                        context,
                    )
                })
            })
            .transpose()?;
        for (layer, segment) in self.segments.iter().enumerate() {
            if let Some(context) = context {
                context.checkpoint()?;
            }
            let layer_card = candidates.layer_cardinality(layer);
            if layer_card == 0 {
                continue;
            }
            let doc_count = segment.descriptor.document_count;
            // When the filtered eligible set for this layer is selective and
            // fits comfortably in the caller's admitted memory, resolve its
            // sorted lexical ordinals once and drive posting streams via
            // `skip_to` instead of decoding every non-eligible posting and
            // document-ID block (#2964).
            let est_selective_bytes = layer_card.saturating_mul(64);
            let fits_selective_memory = context.is_none_or(|ctx| {
                ctx.memory.available_bytes() >= est_selective_bytes.saturating_mul(2)
            });
            let (selective_ordinals, _selective_memory) =
                if !matches!(candidates, CandidateSet::All(_))
                    && fits_selective_memory
                    && layer_card <= 16_384
                    && layer_card.saturating_mul(4) <= doc_count
                {
                    let mut lease = context
                        .map(|ctx| {
                            PostingBlockCache::reclaim_on_refusal(Some(&cache), || {
                                ctx.memory.reserve(est_selective_bytes)
                            })
                        })
                        .transpose()?;
                    if let Some(mut layer_ids) =
                        PostingBlockCache::reclaim_on_refusal(Some(&cache), || {
                            candidates.collect_layer_sorted_ids(layer, 16_384, metrics)
                        })?
                    {
                        layer_ids.retain(|id| {
                            !overlay.is_some_and(|overlay| overlay.is_superseded(id))
                                && self.visibility.is_visible(segment.content_segment_id, id)
                        });
                        if layer_ids.is_empty() {
                            continue;
                        }
                        let ords = segment
                            .lexical_projection
                            .resolve_sorted_document_ordinals(&layer_ids, context)?;
                        drop(layer_ids);
                        if ords.is_empty() {
                            continue;
                        }
                        if let Some(lease) = lease.as_mut() {
                            let actual = ords.len().saturating_mul(std::mem::size_of::<u64>());
                            if actual > est_selective_bytes {
                                lease.grow(actual - est_selective_bytes)?;
                            }
                        }
                        (Some(ords), lease)
                    } else {
                        (None, None)
                    }
                } else {
                    (None, None)
                };
            let scoring_inputs = ScoringInputs {
                posting_cache: Some(&cache),
                complete_candidate_limit: None,
                delta: &crate::lexical_projection::LexicalMiniDelta::default(),
                max_term_bytes: self.lexical_term_policy.max_term_bytes(),
                retained_score_limit: retained_limit,
                global_statistics: Some(statistics),
                prune_blocks: prune,
                context,
            };
            let floor = retained.as_ref().and_then(BoundedScoreCollector::floor);
            let report = if let Some(allowed_ordinals) = selective_ordinals.as_deref() {
                segment
                    .lexical_projection
                    .score_terms_with_allowed_ordinals_and_floor(
                        terms,
                        scoring_inputs,
                        floor,
                        allowed_ordinals,
                        |_| Ok(true),
                    )?
            } else {
                let allowed = |id: &str| {
                    Ok(!overlay.is_some_and(|overlay| overlay.is_superseded(id))
                        && self.visibility.is_visible(segment.content_segment_id, id)
                        && PostingBlockCache::reclaim_on_refusal(Some(&cache), || {
                            candidates.contains(id, metrics)
                        })?)
                };
                segment
                    .lexical_projection
                    .score_terms_with_stable_filter_and_floor(
                        terms,
                        scoring_inputs,
                        floor,
                        allowed,
                    )?
            };
            cache.release_reader(&segment.lexical_projection);
            output.matching_count = output
                .matching_count
                .checked_add(report.report.matching_document_count)
                .ok_or_else(|| HawDBError::Storage("search text match count overflow".into()))?;
            output.postings_visited = output
                .postings_visited
                .saturating_add(report.report.postings_visited);
            output.bytes_read = output.bytes_read.saturating_add(report.report.bytes_read);
            output.blocks_skipped = output
                .blocks_skipped
                .saturating_add(report.report.blocks_skipped);
            let mut probers: Vec<Option<crate::lexical_projection::DocumentIdProber<'_>>> =
                (0..self.segments.len()).map(|_| None).collect();
            for (id, score) in report.report.scores {
                if let Some(context) = context {
                    context.checkpoint()?;
                }
                if let Some(retained) = &mut retained {
                    // Do not rely on dropping a losing ID to hide a duplicate
                    // live layer. Bounds only identify possible overlaps; the
                    // streaming per-layer prober validates membership without
                    // re-reading the same document block for ascending IDs.
                    if self.segments.iter().any(|other| {
                        !std::ptr::eq(other, segment)
                            && self.visibility.is_visible(other.content_segment_id, &id)
                            && other.descriptor.segments.iter().any(|range| {
                                range.first_document_id <= id && id <= range.last_document_id
                            })
                    }) {
                        let route = PostingBlockCache::reclaim_on_refusal(Some(&cache), || {
                            match self.segment_for_document_with_probers(&id, context, &mut probers)
                            {
                                Ok(route) => Ok(route),
                                Err(HawDBError::ResourceBudgetExceeded(_))
                                    if probers.iter().any(Option::is_some) =>
                                {
                                    probers.fill_with(|| None);
                                    self.segment_for_document_with_context(&id, context)
                                }
                                Err(error) => Err(error),
                            }
                        })?;
                        if let Some(route) = route {
                            output.bytes_read = output
                                .bytes_read
                                .saturating_add(route.lexical_document_bytes_read);
                        }
                    }
                    // Only global K and the current segment's K remain
                    // resident together, including admission during transfer.
                    retained.push_cached(id, score, &cache)?;
                    continue;
                }
                if output.values.contains_key(&id) {
                    return Err(HawDBError::Storage(format!(
                        "search out-of-core segment set has duplicate document {id}"
                    )));
                }
                if let Some(memory) = &mut output._memory {
                    PostingBlockCache::reclaim_on_refusal(Some(&cache), || {
                        memory.grow(checked_add(SCORE_MAP_ENTRY_BYTES, id.capacity())?)
                    })?;
                }
                output.values.insert(id, score);
            }
        }
        if let Some(overlay) = overlay {
            overlay.score_text_into(
                terms,
                statistics,
                predicates,
                typed_predicates,
                allowed_overlay_ids,
                retained.as_mut(),
                &mut output.values,
                &mut output.matching_count,
                output._memory.as_mut(),
                &cache,
                context,
            )?;
        }
        cache.clear();
        if let Some(retained) = retained {
            let scores = retained.finish()?;
            output.values = scores.values;
            output._memory = scores.memory;
        }
        if let Some(context) = context {
            context.checkpoint()?;
        }
        Ok(output)
    }
}
