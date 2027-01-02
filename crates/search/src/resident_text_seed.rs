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
use crate::analyzer_memory::Memory;
use crate::analyzer_stream::{visit_admitted_field_token_list, visit_admitted_token_list, Control};
use crate::lexical_projection::{QueryContext, ScoreCollector, ScoringInputs};
use hawdb_executor::{QueryMemoryAccount, QueryMemoryLease};
use std::borrow::Borrow;
use std::mem::size_of;

/// Bounded raw BM25 scores retained by the caller's query working account.
#[derive(Debug)]
pub struct SearchResidentTextSeedOutput {
    scores: BTreeMap<String, f64>,
    pub corpus_document_count: usize,
    pub matching_document_count: usize,
    /// Analyzed query terms not scored because the query exceeded the
    /// scored-term cap; the most selective terms were kept.
    pub dropped_query_term_count: usize,
    _memory: Option<QueryMemoryLease>,
}

impl SearchResidentTextSeedOutput {
    pub fn scores(&self) -> &BTreeMap<String, f64> {
        &self.scores
    }
}

impl SearchIndex {
    /// Scores the filtered resident corpus without materializing its candidate IDs.
    /// The in-memory path scans and tokenizes twice to retain corpus statistics
    /// without caching per-document frequencies outside the query memory account.
    pub fn text_seed_scores_with_context(
        &self,
        query_text: &str,
        metadata_filters: &BTreeMap<String, String>,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &RuntimeTaskContext,
    ) -> Result<SearchResidentTextSeedOutput> {
        self.text_seed_scores(
            query_text,
            metadata_filters,
            max_candidates,
            memory,
            task,
            false,
        )
    }

    /// Exhaust the visible lexical domain; the ceiling is an admission bound,
    /// never a ranking window. Scores use full live-corpus BM25 statistics.
    pub fn complete_text_seed_scores_with_context(
        &self,
        query_text: &str,
        metadata_filters: &BTreeMap<String, String>,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &RuntimeTaskContext,
    ) -> Result<SearchResidentTextSeedOutput> {
        self.text_seed_scores(
            query_text,
            metadata_filters,
            max_candidates,
            memory,
            task,
            true,
        )
    }

    fn text_seed_scores(
        &self,
        query_text: &str,
        metadata_filters: &BTreeMap<String, String>,
        max_candidates: usize,
        memory: &QueryMemoryAccount,
        task: &RuntimeTaskContext,
        complete: bool,
    ) -> Result<SearchResidentTextSeedOutput> {
        let context = QueryContext {
            io_scope: None,
            memory,
            task,
            execution: None,
        };
        context.checkpoint()?;
        self.require_search_capabilities(SearchMode::Text)?;
        if !complete && max_candidates > self.lexical_config.max_query_score_entries.get() {
            return Err(HawDBError::Storage(format!(
                "text seed window exceeds the admitted {} score entries",
                self.lexical_config.max_query_score_entries
            )));
        }
        if !complete && max_candidates == 0 {
            return Ok(SearchResidentTextSeedOutput {
                scores: BTreeMap::new(),
                corpus_document_count: 0,
                matching_document_count: 0,
                dropped_query_term_count: 0,
                _memory: None,
            });
        }

        let filter_bytes = metadata_filters
            .iter()
            .try_fold(0usize, |bytes, (key, value)| {
                bytes
                    .checked_add(key.len())
                    .and_then(|bytes| bytes.checked_add(value.len()))
                    .ok_or_else(|| HawDBError::Execution("text filter size overflow".into()))
            })?;
        let filter_reservation = filter_bytes
            .checked_mul(16)
            .and_then(|bytes| bytes.checked_add(metadata_filters.len().saturating_mul(4096)))
            .ok_or_else(|| HawDBError::Execution("text filter admission overflow".into()))?;
        let _filter_memory = memory.reserve(filter_reservation)?;
        let predicates = search_metadata_predicate_pushdown(metadata_filters).predicates;

        let control = Control {
            memory: Some(Memory::Query(memory)),
            task: Some(task),
            skip_term_bytes_above: self.lexical_config.skip_term_bytes_above(),
            ..Control::default()
        };
        let mut query_terms = BTreeMap::<String, usize>::new();
        let mut term_nodes = memory.reserve(0)?;
        visit_admitted_token_list(
            query_text,
            &self.analyzer_lexicon,
            Control {
                query: true,
                ..control
            },
            |term, _| {
                if !crate::lexical_projection::admit_or_skip_term_bytes(
                    term.len() as u64,
                    self.lexical_config.max_term_bytes,
                    self.lexical_config.oversized_term_policy,
                )? {
                    return Ok(());
                }
                if query_terms.contains_key(term.as_str()) {
                    return Ok(());
                }
                if query_terms.len() >= self.lexical_config.analyzed_query_term_limit() {
                    return Err(self.lexical_config.analyzed_query_term_error());
                }
                term_nodes.grow(size_of::<(String, usize)>() + 128 + term.len())?;
                let index = query_terms.len();
                query_terms.insert(term.as_str().to_owned(), index);
                Ok(())
            },
        )?;
        if query_terms.is_empty() {
            return Ok(SearchResidentTextSeedOutput {
                scores: BTreeMap::new(),
                corpus_document_count: 0,
                matching_document_count: 0,
                dropped_query_term_count: 0,
                _memory: None,
            });
        }
        // Refuse before any corpus statistics are read (#1476).
        crate::lexical_projection::refuse_exact_overflow(
            query_terms.len(),
            self.lexical_config.max_query_terms,
            self.lexical_config.query_term_policy,
        )?;

        if let Some((projection, delta)) = self.lexical_snapshot() {
            let term_ref_bytes = query_terms
                .len()
                .checked_mul(size_of::<&str>() + 128)
                .ok_or_else(|| HawDBError::Execution("text term reference size overflow".into()))?;
            let _term_refs_memory = memory.reserve(term_ref_bytes)?;
            let mut terms = query_terms
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            let selection = projection.fit_query_terms(
                &mut terms,
                &delta,
                self.lexical_config.max_term_bytes,
                self.lexical_config.max_query_terms,
                self.lexical_config.query_term_policy,
                Some(context),
            )?;
            let scored = projection.score_terms_with_stable_filter(
                &terms,
                ScoringInputs {
                    posting_cache: None,
                    complete_candidate_limit: complete.then_some(max_candidates),
                    delta: &delta,
                    max_term_bytes: self.lexical_config.max_term_bytes,
                    retained_score_limit: (!complete).then_some(max_candidates),
                    global_statistics: None,
                    prune_blocks: false,
                    context: Some(context),
                },
                |id| {
                    let document = self.documents.get(id).ok_or_else(|| {
                        HawDBError::Storage(format!("text seed document {id} is missing"))
                    })?;
                    admitted_filter_match(document, &predicates, metadata_filters, memory)
                },
            )?;
            context.checkpoint()?;
            if complete && scored.report.scores.len() > max_candidates {
                return Err(complete_candidate_budget_error(
                    max_candidates,
                    scored.report.scores.len(),
                ));
            }
            return Ok(SearchResidentTextSeedOutput {
                scores: scored.report.scores,
                corpus_document_count: self.documents.len(),
                matching_document_count: scored.report.matching_document_count,
                dropped_query_term_count: selection.dropped(),
                _memory: scored._memory,
            });
        }

        let vector_bytes = query_terms
            .len()
            .checked_mul(2 * size_of::<usize>())
            .ok_or_else(|| HawDBError::Execution("text statistic size overflow".into()))?;
        let _vectors_memory = memory.reserve(vector_bytes)?;
        let mut document_frequency = vec![0usize; query_terms.len()];
        let mut frequencies = vec![0usize; query_terms.len()];
        let mut corpus_document_count = 0usize;
        let mut corpus_token_count = 0usize;
        for document in self.documents.values() {
            context.checkpoint()?;
            if !complete && !admitted_filter_match(document, &predicates, metadata_filters, memory)?
            {
                continue;
            }
            frequencies.fill(0);
            let document_len = count_document_tokens(
                document,
                &self.analyzer_lexicon,
                &query_terms,
                &mut frequencies,
                control,
            )?;
            corpus_document_count += 1;
            corpus_token_count = corpus_token_count.saturating_add(document_len);
            for (frequency, document_frequency) in frequencies.iter().zip(&mut document_frequency) {
                if *frequency > 0 {
                    *document_frequency += 1;
                }
            }
        }
        // Unscored terms are zeroed so the BM25 loop below skips them.
        let dropped_query_term_count = if query_terms.len()
            > self.lexical_config.max_query_terms.get()
        {
            let term_ref_bytes = query_terms
                .len()
                .checked_mul(size_of::<&str>() + 128)
                .ok_or_else(|| HawDBError::Execution("text term reference size overflow".into()))?;
            let _term_refs_memory = memory.reserve(term_ref_bytes)?;
            let mut selected = query_terms
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            let selection = crate::lexical_projection::retain_most_selective_terms(
                &mut selected,
                self.lexical_config.max_query_terms,
                self.lexical_config.query_term_policy,
                |term| document_frequency[query_terms[term]] as u64,
                Some(context),
            )?;
            for (term, index) in &query_terms {
                if !selected.contains(term.as_str()) {
                    document_frequency[*index] = 0;
                }
            }
            selection.dropped()
        } else {
            0
        };
        let average_document_len = if corpus_document_count == 0 {
            0.0
        } else {
            corpus_token_count as f64 / corpus_document_count as f64
        };

        let mut collector = ScoreCollector::new(
            (!complete).then_some(max_candidates),
            self.lexical_config.max_query_score_entries.get(),
            Some(context),
        )?;
        let mut matching_document_count = 0usize;
        for document in self.documents.values() {
            context.checkpoint()?;
            if !admitted_filter_match(document, &predicates, metadata_filters, memory)? {
                continue;
            }
            frequencies.fill(0);
            let document_len = count_document_tokens(
                document,
                &self.analyzer_lexicon,
                &query_terms,
                &mut frequencies,
                control,
            )?;
            let mut score = 0.0;
            for index in query_terms.values() {
                let frequency = frequencies[*index];
                let df = document_frequency[*index];
                if frequency == 0 || df == 0 {
                    continue;
                }
                let idf =
                    ((corpus_document_count as f64 - df as f64 + 0.5) / (df as f64 + 0.5)).ln_1p();
                let frequency = frequency as f64;
                let denominator = frequency
                    + BM25_K1
                        * (1.0 - BM25_B
                            + BM25_B * document_len as f64 / average_document_len.max(1.0));
                score += idf * (frequency * (BM25_K1 + 1.0)) / denominator;
            }
            if score > 0.0 {
                if complete && matching_document_count == max_candidates {
                    return Err(complete_candidate_budget_error(
                        max_candidates,
                        matching_document_count.saturating_add(1),
                    ));
                }
                matching_document_count += 1;
                collector.push(&document.id, score)?;
            }
        }
        let (scores, retained_memory) = collector.finish()?;
        context.checkpoint()?;
        Ok(SearchResidentTextSeedOutput {
            scores,
            corpus_document_count,
            matching_document_count,
            dropped_query_term_count,
            _memory: retained_memory,
        })
    }
}

pub(crate) fn complete_candidate_budget_error(limit: usize, requested: usize) -> HawDBError {
    hawdb_core::ResourceBudgetError {
        resource: hawdb_core::ResourceBudgetKind::MetadataEntries,
        scope: hawdb_core::ResourceBudgetScope::Operator,
        owner: "complete lexical candidates".into(),
        memory_class: None,
        requested: requested as u64,
        used: 0,
        budget: limit as u64,
        budget_option: hawdb_core::ResourceBudgetOption::TextSearchMaxCandidates,
        message: "complete lexical domain exceeds its candidate ceiling".into(),
        retryable: false,
    }
    .into()
}

pub(super) fn count_document_tokens<T: Borrow<str> + Ord>(
    document: &SearchDocument,
    analyzer: &SearchAnalyzerLexicon,
    query_terms: &BTreeMap<T, usize>,
    frequencies: &mut [usize],
    control: Control<'_>,
) -> Result<usize> {
    let mut document_len = 0usize;
    for (field, weight) in document_token_fields(document) {
        visit_admitted_field_token_list(field, analyzer, control, |term| {
            if control
                .skip_term_bytes_above
                .is_some_and(|limit| term.len() as u64 > limit.get())
            {
                return Ok(());
            }
            document_len = document_len.saturating_add(weight);
            if let Some(index) = query_terms.get(term.as_str()) {
                frequencies[*index] = frequencies[*index].saturating_add(weight);
            }
            Ok(())
        })?;
    }
    Ok(document_len)
}

fn admitted_filter_match(
    document: &SearchDocument,
    predicates: &SearchPredicateSet,
    metadata_filters: &BTreeMap<String, String>,
    memory: &QueryMemoryAccount,
) -> Result<bool> {
    if metadata_filters.is_empty() {
        return Ok(true);
    }
    let value_bytes = predicates
        .predicates()
        .iter()
        .try_fold(0usize, |bytes, predicate| {
            let key = predicate.field().name();
            bytes
                .checked_add(if key == SEARCH_DOCUMENT_ID_FIELD {
                    document.id.len()
                } else {
                    document.metadata.get(key).map_or(0, String::len)
                })
                .ok_or_else(|| HawDBError::Execution("text filter value size overflow".into()))
        })?;
    let scratch = value_bytes
        .checked_mul(8)
        .and_then(|bytes| bytes.checked_add(metadata_filters.len().saturating_mul(1024)))
        .ok_or_else(|| HawDBError::Execution("text filter scratch overflow".into()))?;
    let _scratch = memory.reserve(scratch)?;
    Ok(search_document_matches_predicates(document, predicates))
}

#[cfg(all(test, feature = "full-text-search"))]
mod tests {
    use super::*;
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
    use std::num::NonZeroUsize;

    #[test]
    fn raw_text_seed_scores_preserve_repeated_field_phrase_aliases() {
        let mut index = SearchIndex::in_memory();
        for (id, repeats) in [("a", 5), ("b", 1), ("c", 30)] {
            index
                .upsert_projection_row(SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: id.into(),
                    title: "graph ".repeat(repeats),
                    body: "graph".into(),
                    embedding: None,
                    source_id: None,
                    metadata: BTreeMap::new(),
                })
                .unwrap();
        }
        let corpus =
            TextCorpusStats::from_documents(index.documents.values(), &index.analyzer_lexicon);
        let terms = BTreeSet::from(["graph".to_string()]);
        let expected = index
            .documents
            .values()
            .map(|document| {
                (
                    document.id.clone(),
                    bm25_score(&terms, document, &corpus, &index.analyzer_lexicon),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let budget = NonZeroUsize::new(1 << 20).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(
            QueryMemoryClass::ExternalRead,
            "field phrase parity",
            budget,
        );
        let task = RuntimeTaskContext::default();
        for complete in [false, true] {
            let actual = if complete {
                index.complete_text_seed_scores_with_context(
                    "graph",
                    &BTreeMap::new(),
                    3,
                    &account,
                    &task,
                )
            } else {
                index.text_seed_scores_with_context("graph", &BTreeMap::new(), 3, &account, &task)
            }
            .unwrap();
            assert_eq!(actual.scores().len(), 3);
            for (id, score) in actual.scores() {
                assert!(
                    (score - expected[id]).abs() < 1e-12,
                    "{id}: {score} != {}",
                    expected[id]
                );
            }
        }
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn complete_text_seeds_use_full_corpus_scores_and_refuse_incomplete_domains() {
        let mut index = SearchIndex::in_memory();
        for (id, title, content, space) in [
            ("a", "graph graph", "storage", "eligible"),
            ("b", "graph", "graph graph", "eligible"),
            ("c", "storage", "graph", "other"),
            ("d", "unrelated", "longer unrelated document body", "other"),
        ] {
            index
                .upsert(SearchDocument {
                    id: id.into(),
                    title: title.into(),
                    content: content.into(),
                    metadata: BTreeMap::from([("space_id".into(), space.into())]),
                    embedding: None,
                })
                .unwrap();
        }
        let bytes = NonZeroUsize::new(1 << 20).unwrap();
        let ledger = QueryMemoryLedger::new(bytes);
        let memory = ledger.account(QueryMemoryClass::ExternalRead, "complete reference", bytes);
        let task = RuntimeTaskContext::default();
        let reference = index
            .text_seed_scores_with_context("graph", &BTreeMap::new(), 4, &memory, &task)
            .unwrap();
        let filters = BTreeMap::from([("space_id".into(), "eligible".into())]);
        for cap in [2, 100_000_000, usize::MAX] {
            let actual = index
                .complete_text_seed_scores_with_context("graph", &filters, cap, &memory, &task)
                .unwrap();
            assert_eq!(actual.matching_document_count, 2);
            assert_eq!(actual.corpus_document_count, 4);
            assert_eq!(actual.scores().len(), 2);
            for id in ["a", "b"] {
                assert_eq!(
                    actual.scores()[id].to_bits(),
                    reference.scores()[id].to_bits()
                );
            }
        }
        for cap in [0, 1] {
            assert!(
                matches!(index.complete_text_seed_scores_with_context("graph", &filters, cap, &memory, &task),
                Err(HawDBError::ResourceBudgetExceeded(cause)) if cause.budget_option == hawdb_core::ResourceBudgetOption::TextSearchMaxCandidates && cause.budget == cap as u64)
            );
        }
        assert!(index
            .complete_text_seed_scores_with_context("absent", &filters, 0, &memory, &task)
            .unwrap()
            .scores()
            .is_empty());
        drop(reference);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert!(ledger.snapshot().peak_bytes < bytes.get());
        task.cancellation().cancel();
        assert!(index
            .complete_text_seed_scores_with_context("graph", &filters, 2, &memory, &task)
            .is_err());
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn resident_text_seed_preserves_filtered_bm25_scores_and_releases_budget() {
        let mut index = SearchIndex::in_memory();
        for (id, title, body, space, labels) in [
            (
                "a",
                "Graph graph",
                "storage relation",
                "team",
                r#"["database"]"#,
            ),
            (
                "b",
                "中国 graph",
                "storage relation",
                "other",
                r#"["planning"]"#,
            ),
            (
                "c",
                "Graph",
                "storage graph graph",
                "team",
                r#"["planning"]"#,
            ),
        ] {
            index
                .upsert_projection_row(SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: id.into(),
                    title: title.into(),
                    body: body.into(),
                    embedding: None,
                    source_id: None,
                    metadata: BTreeMap::from([
                        ("space_id".into(), space.into()),
                        ("labels".into(), labels.into()),
                    ]),
                })
                .unwrap();
        }
        let budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "resident text", budget);
        let task = RuntimeTaskContext::default();
        for query in ["graph storage", "Graph GRAPH", "中国 graph", "absent"] {
            for filters in [
                BTreeMap::new(),
                BTreeMap::from([("space_id".into(), "team".into())]),
                BTreeMap::from([("labels__in".into(), r#"["planning"]"#.into())]),
            ] {
                for limit in [1, 2, 3] {
                    let expected = index
                        .try_search_with_options(
                            query,
                            None,
                            SearchMode::Text,
                            SearchQueryOptions {
                                limit,
                                offset: 0,
                                rank_window: None,
                                fusion_weights: SearchFusionWeights::default(),
                                metadata_filters: filters.clone(),
                                policy_epoch: None,
                            },
                        )
                        .unwrap()
                        .hits
                        .into_iter()
                        .map(|hit| (hit.id, hit.text_score.to_bits()))
                        .collect::<BTreeMap<_, _>>();
                    let actual = index
                        .text_seed_scores_with_context(query, &filters, limit, &account, &task)
                        .unwrap();
                    let actual_bits = actual
                        .scores()
                        .iter()
                        .map(|(id, score)| (id.clone(), score.to_bits()))
                        .collect::<BTreeMap<_, _>>();
                    assert_eq!(
                        actual_bits, expected,
                        "query={query} filters={filters:?} limit={limit}"
                    );
                    drop(actual);
                    assert_eq!(ledger.snapshot().used_bytes, 0);
                }
            }
        }

        let tiny = NonZeroUsize::new(256).unwrap();
        let tiny_ledger = QueryMemoryLedger::new(tiny);
        let tiny_account = tiny_ledger.account(QueryMemoryClass::ExternalRead, "tiny text", tiny);
        assert!(index
            .text_seed_scores_with_context(
                "graph",
                &BTreeMap::from([("space_id".into(), "team".into())]),
                1,
                &tiny_account,
                &task,
            )
            .is_err());
        assert_eq!(tiny_ledger.snapshot().used_bytes, 0);

        let cancellation = crate::RuntimeCancellationToken::new();
        let cancelled_task = RuntimeTaskContext::without_deadline(cancellation.clone());
        cancellation.cancel();
        assert!(index
            .text_seed_scores_with_context("graph", &BTreeMap::new(), 1, &account, &cancelled_task,)
            .is_err());
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn resident_text_seed_peak_allocation_fits_its_working_account() {
        let _serial = crate::test_allocation::serial();
        let mut index = SearchIndex::in_memory();
        for number in 0..48 {
            index
                .upsert_projection_row(SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: format!("memory-{number}"),
                    title: "Graph storage title".into(),
                    body: "Graph storage body with repeated searchable terms".into(),
                    embedding: None,
                    source_id: None,
                    metadata: BTreeMap::from([
                        ("space_id".into(), "team".into()),
                        ("labels".into(), r#"["database","planning","rust"]"#.into()),
                    ]),
                })
                .unwrap();
        }
        let budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "resident peak", budget);
        let filters = BTreeMap::from([
            ("space_id".into(), "team".into()),
            ("labels__in".into(), r#"["planning"]"#.into()),
        ]);
        let task = RuntimeTaskContext::default();
        let baseline = crate::test_allocation::live();
        let (output, peak) = crate::test_allocation::measure(|| {
            index
                .text_seed_scores_with_context("graph storage", &filters, 3, &account, &task)
                .unwrap()
        });
        let allocated = peak.checked_sub(baseline).unwrap();
        let charged = ledger.snapshot().peak_bytes;
        assert!(
            allocated <= charged && allocated <= budget.get(),
            "resident text peak exceeded its account: allocated {allocated}, charged {charged}"
        );
        drop(output);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn persisted_resident_text_seed_matches_segmented_search_scores() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::test_temp_dir().join(format!(
            "resident-text-seed-persisted-{}-{nonce}",
            std::process::id()
        ));
        let mut index = SearchIndex::open(&path).unwrap();
        for (id, space) in [("a", "team"), ("b", "other"), ("c", "team")] {
            index
                .upsert_projection_row(SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: id.into(),
                    title: format!("Graph {id}"),
                    body: "storage graph query".into(),
                    embedding: None,
                    source_id: None,
                    metadata: BTreeMap::from([("space_id".into(), space.into())]),
                })
                .unwrap();
        }
        index.checkpoint().unwrap();
        drop(index);
        let index = SearchIndex::open(&path).unwrap();
        assert!(index.lexical_snapshot().is_some());
        let budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "persisted text", budget);
        for filters in [
            BTreeMap::new(),
            BTreeMap::from([("space_id".into(), "team".into())]),
        ] {
            let expected = index
                .try_search_with_options(
                    "graph storage",
                    None,
                    SearchMode::Text,
                    SearchQueryOptions {
                        limit: 3,
                        offset: 0,
                        rank_window: None,
                        fusion_weights: SearchFusionWeights::default(),
                        metadata_filters: filters.clone(),
                        policy_epoch: None,
                    },
                )
                .unwrap()
                .hits
                .into_iter()
                .map(|hit| (hit.id, hit.text_score.to_bits()))
                .collect::<BTreeMap<_, _>>();
            let actual = index
                .text_seed_scores_with_context(
                    "graph storage",
                    &filters,
                    3,
                    &account,
                    &RuntimeTaskContext::default(),
                )
                .unwrap();
            let actual_bits = actual
                .scores()
                .iter()
                .map(|(id, score)| (id.clone(), score.to_bits()))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(actual_bits, expected, "filters={filters:?}");
            drop(actual);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
        let _serial = crate::test_allocation::serial();
        let measured_ledger = QueryMemoryLedger::new(budget);
        let measured_account = measured_ledger.account(
            QueryMemoryClass::ExternalRead,
            "persisted text peak",
            budget,
        );
        let filters = BTreeMap::from([("space_id".into(), "team".into())]);
        let task = RuntimeTaskContext::default();
        let baseline = crate::test_allocation::live();
        let (output, peak) = crate::test_allocation::measure(|| {
            index
                .text_seed_scores_with_context(
                    "graph storage",
                    &filters,
                    2,
                    &measured_account,
                    &task,
                )
                .unwrap()
        });
        let allocated = peak.checked_sub(baseline).unwrap();
        let charged = measured_ledger.snapshot().peak_bytes;
        assert!(
            allocated <= charged && allocated <= budget.get(),
            "persisted text peak exceeded its account: allocated {allocated}, charged {charged}"
        );
        drop(output);
        assert_eq!(measured_ledger.snapshot().used_bytes, 0);
        drop(index);
        std::fs::remove_dir_all(path).unwrap();
    }

    fn long_query_rows() -> Vec<SearchProjectionRow> {
        // `lexeme{k}` occurs in the first k + 1 rows, ordering its frequency.
        (0..24)
            .map(|number| SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: format!("{number:02}"),
                title: format!("note {number}"),
                body: (number..24)
                    .map(|k| format!("lexeme{k}"))
                    .collect::<Vec<_>>()
                    .join(" "),
                embedding: None,
                source_id: None,
                metadata: BTreeMap::new(),
            })
            .collect()
    }

    fn long_query_text() -> String {
        (0..24)
            .map(|k| format!("lexeme{k}"))
            .chain((0..40).map(|k| format!("absent{k}")))
            .collect::<Vec<_>>()
            .join(" ")
    }

    #[test]
    fn resident_long_text_seed_scores_its_most_selective_terms() {
        let mut index = SearchIndex::in_memory();
        // These cases score the most selective terms (opt-in).
        index.set_lexical_query_term_policy(crate::LexicalQueryTermPolicy::MostSelective);
        for row in long_query_rows() {
            index.upsert_projection_row(row).unwrap();
        }
        let query = long_query_text();
        let analyzed = crate::tokenize(&query, &index.analyzer_lexicon);
        let limit = index.lexical_config.max_query_terms.get();
        assert!(analyzed.len() > limit, "{} analyzed terms", analyzed.len());
        let corpus =
            TextCorpusStats::from_documents(index.documents.values(), &index.analyzer_lexicon);
        let mut ranked = analyzed
            .iter()
            .map(|term| match corpus.document_frequency.get(term).copied() {
                None | Some(0) => (usize::MAX, term.clone()),
                Some(frequency) => (frequency, term.clone()),
            })
            .collect::<Vec<_>>();
        ranked.sort();
        let selected = ranked
            .into_iter()
            .take(limit)
            .map(|(_, term)| term)
            .collect::<BTreeSet<_>>();
        let expected = index
            .documents
            .values()
            .map(|document| {
                (
                    document.id.clone(),
                    bm25_score(&selected, document, &corpus, &index.analyzer_lexicon),
                )
            })
            .filter(|(_, score)| *score > 0.0)
            .collect::<BTreeMap<_, _>>();
        let budget = NonZeroUsize::new(4 << 20).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "long text seed", budget);
        let output = index
            .text_seed_scores_with_context(
                &query,
                &BTreeMap::new(),
                24,
                &account,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert_eq!(output.dropped_query_term_count, analyzed.len() - limit);
        assert_eq!(output.scores().len(), expected.len());
        for (id, score) in output.scores() {
            assert!((score - expected[id]).abs() < 1e-12, "{id}");
        }
        // Snapshot-free resident search selects the same terms and ranks
        // exactly as the seed, in both text and hybrid modes.
        let seeded = output
            .scores()
            .iter()
            .map(|(id, score)| (id.clone(), score.to_bits()))
            .collect::<BTreeMap<_, _>>();
        drop(output);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert!(index.lexical_snapshot().is_none());
        let modes: &[SearchMode] = &[
            SearchMode::Text,
            #[cfg(feature = "vector-search")]
            SearchMode::Hybrid,
        ];
        for &mode in modes {
            let searched = index
                .try_search_with_options(
                    &query,
                    None,
                    mode,
                    SearchQueryOptions {
                        limit: 24,
                        offset: 0,
                        rank_window: Some(24),
                        fusion_weights: SearchFusionWeights::default(),
                        metadata_filters: BTreeMap::new(),
                        policy_epoch: None,
                    },
                )
                .unwrap();
            assert!(searched
                .fallback_reason_codes
                .contains(&SearchFallbackReasonCode::TextQueryTermsReduced));
            assert!(searched
                .fallback_reasons
                .iter()
                .any(|reason| { reason.contains(&format!("dropped {}", analyzed.len() - limit)) }));
            assert!(searched
                .hits
                .iter()
                .flat_map(|hit| &hit.matched_terms)
                .all(|term| selected.contains(term)));
            let actual = searched
                .hits
                .into_iter()
                .map(|hit| (hit.id, hit.text_score.to_bits()))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(actual, seeded, "{mode:?}");
        }
    }

    #[test]
    fn resident_search_and_seed_refuse_analyzed_term_overflow() {
        let mut index = SearchIndex::in_memory();
        // These cases score the most selective terms (opt-in).
        index.set_lexical_query_term_policy(crate::LexicalQueryTermPolicy::MostSelective);
        for row in long_query_rows() {
            index.upsert_projection_row(row).unwrap();
        }
        index.lexical_config.max_query_terms = NonZeroUsize::new(4).unwrap();
        index.lexical_config.max_query_analyzed_terms = NonZeroUsize::new(8).unwrap();
        let query = long_query_text();
        let modes: &[SearchMode] = &[
            SearchMode::Text,
            #[cfg(feature = "vector-search")]
            SearchMode::Hybrid,
        ];
        for &mode in modes {
            let error = index
                .try_search_with_options(
                    &query,
                    None,
                    mode,
                    SearchQueryOptions {
                        limit: 5,
                        offset: 0,
                        rank_window: Some(5),
                        fusion_weights: SearchFusionWeights::default(),
                        metadata_filters: BTreeMap::new(),
                        policy_epoch: None,
                    },
                )
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("more than 8 analyzed terms (max_query_analyzed_terms)"),
                "{mode:?}: {error}"
            );
        }
        let budget = NonZeroUsize::new(4 << 20).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "analyzed cap", budget);
        let error = index
            .text_seed_scores_with_context(
                &query,
                &BTreeMap::new(),
                5,
                &account,
                &RuntimeTaskContext::default(),
            )
            .unwrap_err()
            .to_string();
        assert!(error.contains("more than 8 analyzed terms"), "{error}");
        assert_eq!(ledger.snapshot().used_bytes, 0);
        // Within the analyzed cap, the scored cap of 4 is applied.
        let short = "lexeme0 lexeme1 lexeme22";
        let analyzed = crate::tokenize(short, &index.analyzer_lexicon).len();
        assert!(analyzed > 4, "{analyzed}");
        index.lexical_config.max_query_analyzed_terms = NonZeroUsize::new(analyzed).unwrap();
        let searched = index
            .try_search_with_options(
                short,
                None,
                SearchMode::Text,
                SearchQueryOptions {
                    limit: 24,
                    offset: 0,
                    rank_window: None,
                    fusion_weights: SearchFusionWeights::default(),
                    metadata_filters: BTreeMap::new(),
                    policy_epoch: None,
                },
            )
            .unwrap();
        assert!(searched
            .fallback_reasons
            .iter()
            .any(|reason| reason.contains("scored the 4 most selective")));
    }

    #[test]
    fn persisted_resident_long_query_search_and_seed_keep_selective_terms() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::test_temp_dir().join(format!(
            "resident-long-query-{}-{nonce}",
            std::process::id()
        ));
        let mut index = SearchIndex::open(&path).unwrap();
        for row in long_query_rows() {
            index.upsert_projection_row(row).unwrap();
        }
        index.checkpoint().unwrap();
        drop(index);
        // A reopened projection-backed index starts at `Exact` and refuses
        // the long query in both search and seeds.
        let exact = SearchIndex::open(&path).unwrap();
        assert!(exact.lexical_snapshot().is_some());
        let options = SearchQueryOptions {
            limit: 24,
            offset: 0,
            rank_window: None,
            fusion_weights: SearchFusionWeights::default(),
            metadata_filters: BTreeMap::new(),
            policy_epoch: None,
        };
        let error = exact
            .try_search_with_options(&long_query_text(), None, SearchMode::Text, options)
            .map(|_| ())
            .unwrap_err();
        assert!(error.to_string().contains("max_query_terms"), "{error}");
        let budget = NonZeroUsize::new(16 << 20).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "exact seed", budget);
        let error = exact
            .text_seed_scores_with_context(
                &long_query_text(),
                &BTreeMap::new(),
                24,
                &account,
                &RuntimeTaskContext::default(),
            )
            .map(|_| ())
            .unwrap_err();
        assert!(error.to_string().contains("max_query_terms"), "{error}");
        drop((account, exact));
        // The policy is an open-time setting; it is not persisted.
        let index = SearchIndex::open(&path)
            .unwrap()
            .with_lexical_query_term_policy(crate::LexicalQueryTermPolicy::MostSelective);
        assert!(index.lexical_snapshot().is_some());
        let query = long_query_text();
        let analyzed = crate::tokenize(&query, &index.analyzer_lexicon).len();
        let limit = index.lexical_config.max_query_terms.get();
        assert!(analyzed > limit);
        let searched = index
            .try_search_with_options(
                &query,
                None,
                SearchMode::Text,
                SearchQueryOptions {
                    limit: 24,
                    offset: 0,
                    rank_window: None,
                    fusion_weights: SearchFusionWeights::default(),
                    metadata_filters: BTreeMap::new(),
                    policy_epoch: None,
                },
            )
            .unwrap();
        assert!(searched
            .fallback_reason_codes
            .contains(&SearchFallbackReasonCode::TextQueryTermsReduced));
        assert!(searched
            .fallback_reasons
            .iter()
            .any(|reason| reason.contains(&format!("dropped {}", analyzed - limit))));
        assert!(searched
            .hits
            .iter()
            .flat_map(|hit| &hit.matched_terms)
            .all(|term| !term.contains("absent")));
        let expected = searched
            .hits
            .into_iter()
            .map(|hit| (hit.id, hit.text_score.to_bits()))
            .collect::<BTreeMap<_, _>>();
        assert!(!expected.is_empty());
        let budget = NonZeroUsize::new(4 << 20).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "long persisted", budget);
        let seeded = index
            .text_seed_scores_with_context(
                &query,
                &BTreeMap::new(),
                24,
                &account,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert_eq!(seeded.dropped_query_term_count, analyzed - limit);
        let actual = seeded
            .scores()
            .iter()
            .map(|(id, score)| (id.clone(), score.to_bits()))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual, expected);
        drop(seeded);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        drop(index);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn resident_query_refusal_stops_analysis_at_the_analyzed_cap() {
        let mut index = SearchIndex::in_memory();
        for row in long_query_rows() {
            index.upsert_projection_row(row).unwrap();
        }
        let limit = index.lexical_config.analyzed_query_term_limit();
        // Every distinct word adds at least one new term, so the cap is
        // passed within `limit + 1` words of this 50,000-word query.
        let words = 50_000;
        let query = (0..words)
            .map(|word| format!("word{word}"))
            .collect::<Vec<_>>()
            .join(" ");
        let visits = || crate::analyzer_stream::IDENTIFIER_VISITS.with(std::cell::Cell::get);
        let budget = NonZeroUsize::new(16 << 20).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "bounded refusal", budget);
        for seed in [false, true] {
            let before = visits();
            let error = if seed {
                index
                    .text_seed_scores_with_context(
                        &query,
                        &BTreeMap::new(),
                        5,
                        &account,
                        &RuntimeTaskContext::default(),
                    )
                    .unwrap_err()
            } else {
                index
                    .try_search_with_options(
                        &query,
                        None,
                        SearchMode::Text,
                        SearchQueryOptions {
                            limit: 5,
                            offset: 0,
                            rank_window: None,
                            fusion_weights: SearchFusionWeights::default(),
                            metadata_filters: BTreeMap::new(),
                            policy_epoch: None,
                        },
                    )
                    .unwrap_err()
            }
            .to_string();
            let visited = visits() - before;
            assert!(error.contains("max_query_analyzed_terms"), "{error}");
            assert!(
                visited <= limit + 1,
                "seed={seed}: analyzed {visited} of {words} words before refusing"
            );
        }
        assert_eq!(ledger.snapshot().used_bytes, 0);
        // The explicit host-side count still analyzes the whole input.
        assert!(index.analyzer_lexicon.analyzed_query_term_count(&query) > words);
    }

    /// With a scored cap of one, a common term plus a rare one is refused by
    /// default; the opt-in reduction scores only the rare term, so documents
    /// matching only the common term are omitted although the result window
    /// has room (#1476).
    #[test]
    fn exact_policy_refuses_and_most_selective_drops_the_common_term() {
        let mut index = SearchIndex::in_memory();
        for number in 0..6 {
            index
                .upsert_projection_row(SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: format!("{number:02}"),
                    title: String::new(),
                    body: if number == 0 { "common rare" } else { "common" }.into(),
                    embedding: None,
                    source_id: None,
                    metadata: BTreeMap::new(),
                })
                .unwrap();
        }
        let search = |index: &SearchIndex| {
            index.try_search_with_options(
                "common rare",
                None,
                SearchMode::Text,
                SearchQueryOptions {
                    limit: 10,
                    offset: 0,
                    rank_window: None,
                    fusion_weights: SearchFusionWeights::default(),
                    metadata_filters: BTreeMap::new(),
                    policy_epoch: None,
                },
            )
        };
        let seed = |index: &SearchIndex| {
            let budget = NonZeroUsize::new(4 << 20).unwrap();
            let ledger = QueryMemoryLedger::new(budget);
            let account = ledger.account(QueryMemoryClass::ExternalRead, "policy seed", budget);
            index
                .text_seed_scores_with_context(
                    "common rare",
                    &BTreeMap::new(),
                    10,
                    &account,
                    &RuntimeTaskContext::default(),
                )
                .map(|output| output.scores().keys().cloned().collect::<Vec<_>>())
        };
        let analyzed = crate::tokenize("common rare", &index.analyzer_lexicon).len();
        assert!(analyzed >= 2, "{analyzed}");
        index.lexical_config.max_query_terms = NonZeroUsize::new(1).unwrap();
        // Snapshot-free resident search keeps its pre-cap behaviour under
        // Exact: every analyzed term is scored. The seed path refuses.
        let uncapped = search(&index).unwrap();
        assert_eq!(uncapped.hits.len(), 6);
        assert!(!uncapped
            .fallback_reason_codes
            .contains(&SearchFallbackReasonCode::TextQueryTermsReduced));
        let error = seed(&index).map(|_| ()).unwrap_err();
        assert!(error.to_string().contains("max_query_terms"), "{error}");
        // Complete BM25 for the supplied query, once the cap admits it.
        index.lexical_config.max_query_terms = NonZeroUsize::new(analyzed).unwrap();
        let exact = search(&index).unwrap();
        assert_eq!(exact.hits.len(), 6);
        assert!(!exact
            .fallback_reason_codes
            .contains(&SearchFallbackReasonCode::TextQueryTermsReduced));
        assert_eq!(seed(&index).unwrap().len(), 6);
        // The reduction keeps the rare term and reports the dropped one.
        index.lexical_config.max_query_terms = NonZeroUsize::new(1).unwrap();
        index.set_lexical_query_term_policy(crate::LexicalQueryTermPolicy::MostSelective);
        let reduced = search(&index).unwrap();
        assert_eq!(
            reduced
                .hits
                .iter()
                .map(|hit| hit.external_id.clone().unwrap_or_default())
                .collect::<Vec<_>>(),
            vec!["00".to_string()]
        );
        assert!(reduced
            .fallback_reason_codes
            .contains(&SearchFallbackReasonCode::TextQueryTermsReduced));
        assert_eq!(seed(&index).unwrap().len(), 1);
    }
}
