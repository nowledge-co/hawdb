// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Candidate filtering owns native spill files and query-funded caches.

use super::*;
use crate::build_memory::{
    checked_add as add, checked_mul as mul, read::io_error, reserve_capacity,
};
use crate::lexical_projection::QueryContext;
use hawdb_executor::QueryMemoryLease;

mod spill_file;
use spill_file::SpillFile;
mod eligibility;
use eligibility::EligibleMapping;

#[cfg(test)]
pub(super) mod tests;

pub(super) struct CandidateFilter<'a> {
    pub(super) predicates: &'a hawdb_optimizer_predicate::SearchPredicateSet,
    pub(super) typed_predicates: Option<&'a hawdb_optimizer_predicate::TypedSearchPredicateSet>,
    pub(super) eligible: Option<&'a hawdb_executor::vector_eligibility::VectorEligibleDomain<'a>>,
    pub(super) overlay: Option<&'a SearchOutOfCoreDeltaOverlay>,
}

impl SearchOutOfCoreReader {
    #[cfg(any(test, feature = "vector-search"))]
    pub(super) fn build_candidate_set<'a>(
        &'a self,
        filter: CandidateFilter<'_>,
        report: &mut SearchPredicatePushdownReport,
        metrics: &mut SearchOutOfCoreMetrics,
        context: Option<QueryContext<'a>>,
        scratch: Option<&'a ScratchDirectory>,
        output: super::query_output::Memory<'_>,
    ) -> Result<CandidateSet<'a>> {
        let mut typed_report = crate::TypedSearchPredicateReport::default();
        self.build_candidate_set_typed(
            filter,
            report,
            &mut typed_report,
            metrics,
            context,
            scratch,
            output,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn build_candidate_set_typed<'a>(
        &'a self,
        filter: CandidateFilter<'_>,
        report: &mut SearchPredicatePushdownReport,
        typed_report: &mut crate::TypedSearchPredicateReport,
        metrics: &mut SearchOutOfCoreMetrics,
        context: Option<QueryContext<'a>>,
        scratch: Option<&'a ScratchDirectory>,
        output: super::query_output::Memory<'_>,
    ) -> Result<CandidateSet<'a>> {
        let predicates = filter.predicates;
        let empty_typed = hawdb_optimizer_predicate::TypedSearchPredicateSet::empty();
        let typed_predicates = filter.typed_predicates.unwrap_or(&empty_typed);
        let mut eligibility = filter
            .eligible
            .map(|domain| {
                let context = context.ok_or_else(|| {
                    HawDBError::Execution("eligible mapping requires admitted query memory".into())
                })?;
                EligibleMapping::new(domain, context.memory)
            })
            .transpose()?;
        report.segment_count = self
            .segments
            .iter()
            .map(|segment| segment.descriptor.segments.len())
            .sum();
        report.segment_pruning_candidate_document_count = self.manifest.document_count;
        report.persisted_segment_descriptor_used = true;
        let mut field_pruning = super::query_output::report::Fields::new(predicates, context)?;

        if predicates.is_empty()
            && typed_predicates.is_empty()
            && !typed_predicates.is_unsatisfiable()
            && self.visibility.is_empty()
            && eligibility.is_none()
        {
            report.field_summaries = field_pruning.into_reports(output)?;
            return Ok(CandidateSet::All(
                self.effective_document_count(filter.overlay),
            ));
        }

        let mut block_memory = context
            .map(|context| context.memory.reserve(0))
            .transpose()?;
        let block_count = self.segments.iter().try_fold(0usize, |count, artifact| {
            add(count, artifact.descriptor.segments.len())
        })?;
        let mut blocks = Vec::new();
        if let Some(memory) = block_memory.as_mut() {
            reserve_capacity(&mut blocks, block_count, memory)?;
        } else {
            blocks = Vec::with_capacity(block_count);
        }
        let mut file = SpillFile::create(&self.config, context, scratch, output.0.is_some())?;
        file.write_all(CANDIDATE_FILE_HEADER)?;
        let keys = crate::MetadataKeys::for_predicates_and_typed(predicates, typed_predicates);
        let postings_query = if typed_predicates.is_unsatisfiable() {
            None
        } else {
            super::postings::Query::new(predicates, context.map(|context| context.memory))?
        };
        let residual_keys = postings_query
            .as_ref()
            .filter(|query| !query.is_complete() || !typed_predicates.is_empty())
            .map(|query| {
                crate::MetadataKeys::for_predicate_iter_and_typed(
                    query.residual().iter().copied(),
                    typed_predicates,
                )
            });
        if let Some(query) = &postings_query {
            report.postings_predicate_count = query.indexed_count();
            report.postings_residual_predicate_count = query
                .residual()
                .len()
                .saturating_add(typed_predicates.predicates().len());
        }
        let mut offset = CANDIDATE_FILE_HEADER.len() as u64;
        let mut cardinality = 0usize;
        let mut encoded_memory = context
            .map(|context| context.memory.reserve(0))
            .transpose()?;
        let mut encoded = Vec::new();
        let mut postings_buf = Vec::new();
        let visibility_only_filter = predicates.is_empty()
            && typed_predicates.is_empty()
            && !typed_predicates.is_unsatisfiable()
            && eligibility.is_none();
        // When only visibility applies with no overlay, size `encoded` once to
        // the largest segment's exact visible count so an earlier smaller layer
        // never allocates a throwaway buffer before a larger layer (#1918).
        let max_visibility_entries = if visibility_only_filter && filter.overlay.is_none() {
            let mut max_count = 0usize;
            for artifact in &self.segments {
                for segment in &artifact.descriptor.segments {
                    let count = self
                        .visibility
                        .visible_count(artifact.content_segment_id, segment)?;
                    max_count = max_count.max(count);
                }
            }
            Some(max_count)
        } else {
            None
        };

        for (layer, artifact) in self.segments.iter().enumerate() {
            for segment in &artifact.descriptor.segments {
                if let Some(context) = context {
                    context.checkpoint()?;
                }
                let visible_count = self
                    .visibility
                    .visible_count(artifact.content_segment_id, segment)?;
                field_pruning.observe(segment, predicates);
                let legacy_match = segment.may_match_predicates(predicates);
                if legacy_match
                    && segment.has_typed_synopsis
                    && !typed_predicates.is_empty()
                    && !typed_predicates.is_unsatisfiable()
                {
                    typed_report.typed_synopsis_used = true;
                }
                let typed_match = if legacy_match {
                    segment.may_match_typed_predicates(typed_predicates)
                } else {
                    true
                };
                if !legacy_match || !typed_match {
                    report.pruned_segment_count = report.pruned_segment_count.saturating_add(1);
                    report.segment_pruned_document_count = report
                        .segment_pruned_document_count
                        .saturating_add(visible_count);
                    if legacy_match && !typed_match && !typed_predicates.is_unsatisfiable() {
                        typed_report.typed_pruned_segment_count =
                            typed_report.typed_pruned_segment_count.saturating_add(1);
                    }
                    blocks.push(CandidateBlock::empty(layer, segment));
                    continue;
                }
                report.scanned_segment_count = report.scanned_segment_count.saturating_add(1);
                report.segment_scanned_document_count = report
                    .segment_scanned_document_count
                    .saturating_add(visible_count);
                encoded.clear();
                let mut block_cardinality = 0usize;
                // Shared by the postings, vector-head, and metadata scan paths.
                let mut append_entry =
                    |id: &str,
                     vector_ordinal: Option<u64>,
                     document: Option<&SearchMetadataDocument>,
                     satisfied_legacy: bool,
                     satisfied_typed: bool,
                     expected_entries: Option<usize>| {
                        if let Some(eligibility) = &eligibility {
                            eligibility.charge_visit()?;
                        }
                        if !self.visibility.is_visible(artifact.content_segment_id, id)
                            || filter
                                .overlay
                                .is_some_and(|overlay| overlay.is_superseded(id))
                        {
                            return Ok(());
                        }
                        if !satisfied_legacy {
                            let document = document
                                .expect("legacy predicate check requires metadata document");
                            if !crate::search_metadata_matches_predicates(
                                &document.id,
                                &document.metadata,
                                predicates,
                            ) {
                                return Ok(());
                            }
                        }
                        if !satisfied_typed {
                            let document =
                                document.expect("typed predicate check requires metadata document");
                            if !crate::typed_predicates::evaluate_typed_predicates(
                                &document.id,
                                &document.metadata,
                                typed_predicates,
                                &mut typed_report.malformed_typed_metadata_count,
                            ) {
                                return Ok(());
                            }
                        }
                        if let Some(eligibility) = &mut eligibility {
                            let document =
                                document.expect("eligibility check requires metadata document");
                            if !eligibility.admit(document)? {
                                return Ok(());
                            }
                        }
                        let id_len = u32::try_from(id.len()).map_err(|_| {
                            HawDBError::Storage(format!(
                                "search candidate id {id} exceeds the supported length"
                            ))
                        })?;
                        let entry_bytes = crate::build_memory::checked_add(id.len(), 12)?;
                        let required =
                            crate::build_memory::checked_add(encoded.len(), entry_bytes)?;
                        if required > encoded.capacity() {
                            let limit =
                                usize::try_from(self.config.max_candidate_block_bytes.get())
                                    .unwrap_or(usize::MAX);
                            let available_bytes = encoded_memory
                                .as_ref()
                                .and_then(|_| context.map(|ctx| ctx.memory.available_bytes()));
                            let capacity = encoded_capacity_target(
                                encoded.is_empty(),
                                encoded.capacity(),
                                entry_bytes,
                                required,
                                expected_entries,
                                limit,
                                available_bytes,
                            );
                            if let Some(memory) = &mut encoded_memory {
                                crate::build_memory::reserve_capacity(
                                    &mut encoded,
                                    capacity,
                                    memory,
                                )?;
                            } else {
                                encoded
                                    .try_reserve_exact(capacity.saturating_sub(encoded.len()))
                                    .map_err(|error| {
                                        HawDBError::or_stop(&error, || {
                                            HawDBError::Execution(format!(
                                                "search candidate block allocation failed: {error}"
                                            ))
                                        })
                                    })?;
                            }
                        }
                        encoded.extend_from_slice(&id_len.to_le_bytes());
                        encoded.extend_from_slice(id.as_bytes());
                        encoded
                            .extend_from_slice(&vector_ordinal.unwrap_or(u64::MAX).to_le_bytes());
                        block_cardinality = block_cardinality.saturating_add(1);
                        Ok(())
                    };
                // Equality filters read only the matching documents' postings;
                // other filters decode only the predicates' fields (#1613).
                let mut indexed = false;
                let mut prefiltered = false;
                if let Some(query) = &postings_query {
                    if query.is_complete() && typed_predicates.is_empty() {
                        indexed = self.visit_postings_segment(
                            artifact,
                            segment,
                            query,
                            metrics,
                            context,
                            &mut postings_buf,
                            |id, vector_ordinal, expected| {
                                append_entry(id, vector_ordinal, None, true, true, Some(expected))
                            },
                        )?;
                    } else if let Some(selection) = self.select_postings_segment(
                        artifact,
                        segment,
                        query,
                        metrics,
                        context,
                        &mut postings_buf,
                    )? {
                        prefiltered = true;
                        let selected_count = selection.indexes().len();
                        if !selection.is_empty() {
                            let residual_keys = residual_keys
                                .as_ref()
                                .expect("residual postings plan has metadata keys");
                            if let Some(context) = context {
                                self.visit_query_metadata_segment(
                                    artifact,
                                    segment,
                                    metrics,
                                    context,
                                    super::metadata_query::MetadataVisit::selected(
                                        residual_keys,
                                        selection.indexes(),
                                    ),
                                    |document| {
                                        if query.matches_residual(document) {
                                            append_entry(
                                                &document.id,
                                                document.vector_ordinal,
                                                Some(document),
                                                true,
                                                typed_predicates.is_empty(),
                                                Some(selected_count),
                                            )?;
                                        }
                                        Ok(())
                                    },
                                )?;
                            } else {
                                let mut selected = selection.indexes().iter().copied().peekable();
                                for (index, document) in self
                                    .read_metadata_segment_keys(
                                        artifact,
                                        segment,
                                        metrics,
                                        Some(residual_keys),
                                    )?
                                    .into_iter()
                                    .enumerate()
                                {
                                    if selected.peek() != Some(&index) {
                                        continue;
                                    }
                                    selected.next();
                                    if query.matches_residual(&document) {
                                        append_entry(
                                            &document.id,
                                            document.vector_ordinal,
                                            Some(&document),
                                            true,
                                            typed_predicates.is_empty(),
                                            Some(selected_count),
                                        )?;
                                    }
                                }
                                debug_assert!(selected.next().is_none());
                            }
                        }
                    }
                }
                if indexed {
                    report.postings_segment_count = report.postings_segment_count.saturating_add(1);
                } else if prefiltered {
                    report.postings_prefiltered_segment_count =
                        report.postings_prefiltered_segment_count.saturating_add(1);
                } else if visibility_only_filter
                    && Self::artifact_layout_range(artifact, segment.segment_id)?
                        .vectors
                        .entry_count
                        == segment.document_count
                {
                    // When every document in the segment has a vector and only
                    // visibility/overlay filtering applies, read verified
                    // `(ordinal, id)` entries from the vector segment head
                    // instead of decompressing every metadata block.
                    let expected = max_visibility_entries.unwrap_or(visible_count);
                    self.visit_vector_segment_ids(
                        artifact,
                        segment,
                        metrics,
                        context,
                        |ordinal, id| {
                            append_entry(id, Some(ordinal), None, true, true, Some(expected))
                        },
                    )?;
                } else if let Some(context) = context {
                    self.visit_query_metadata_segment(
                        artifact,
                        segment,
                        metrics,
                        context,
                        super::metadata_query::MetadataVisit::all(Some(&keys)),
                        |document| {
                            append_entry(
                                &document.id,
                                document.vector_ordinal,
                                Some(document),
                                false,
                                typed_predicates.is_empty(),
                                None,
                            )
                        },
                    )?;
                } else {
                    for document in
                        self.read_metadata_segment_keys(artifact, segment, metrics, Some(&keys))?
                    {
                        append_entry(
                            &document.id,
                            document.vector_ordinal,
                            Some(&document),
                            false,
                            typed_predicates.is_empty(),
                            None,
                        )?;
                    }
                }
                if encoded.len() as u64 > self.config.max_candidate_block_bytes.get() {
                    return Err(ResourceBudgetError {
                        resource: ResourceBudgetKind::MemoryBytes,
                        scope: ResourceBudgetScope::Operator,
                        owner: "search candidate block".to_string(),
                        memory_class: None,
                        requested: encoded.len() as u64,
                        used: 0,
                        budget: self.config.max_candidate_block_bytes.get(),
                        budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxCandidateBlockBytes,
                        message: format!(
                            "search candidate block for layer {layer} segment {} requires {} bytes, exceeding {}",
                            segment.segment_id,
                            encoded.len(),
                            self.config.max_candidate_block_bytes
                        ),
                        retryable: false,
                    }
                    .into());
                }
                let next_spill_bytes = offset
                    .saturating_add(encoded.len() as u64)
                    .saturating_sub(CANDIDATE_FILE_HEADER.len() as u64);
                if next_spill_bytes > self.config.max_candidate_spill_bytes.get() {
                    return Err(ResourceBudgetError {
                        resource: ResourceBudgetKind::SpillBytes,
                        scope: ResourceBudgetScope::Operator,
                        owner: "search candidate spill".to_string(),
                        memory_class: None,
                        requested: encoded.len() as u64,
                        used: offset.saturating_sub(CANDIDATE_FILE_HEADER.len() as u64),
                        budget: self.config.max_candidate_spill_bytes.get(),
                        budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxCandidateSpillBytes,
                        message: format!(
                            "search candidate spill requires {next_spill_bytes} bytes, exceeding {}",
                            self.config.max_candidate_spill_bytes
                        ),
                        retryable: false,
                    }
                    .into());
                }
                file.write_all(&encoded)?;
                let mut block = CandidateBlock::empty(layer, segment);
                block.offset = offset;
                block.length = encoded.len() as u64;
                block.cardinality = block_cardinality;
                blocks.push(block);
                offset = offset.saturating_add(encoded.len() as u64);
                cardinality = cardinality.saturating_add(block_cardinality);
            }
        }
        if let Some(eligibility) = eligibility {
            eligibility.finish()?;
        }
        metrics.candidate_spill_bytes = offset.saturating_sub(CANDIDATE_FILE_HEADER.len() as u64);
        report.physical_range_read_count =
            usize::try_from(metrics.segment_range_reads).unwrap_or(usize::MAX);
        report.physical_bytes_read = metrics.segment_bytes_read;
        report.field_summaries = field_pruning.into_reports(output)?;
        let box_memory = context
            .map(|context| context.memory.reserve(size_of::<SpilledCandidateSet<'_>>()))
            .transpose()?;
        Ok(CandidateSet::Spilled(SpilledCandidateOwner {
            data: Box::new(SpilledCandidateSet {
                file,
                blocks,
                cardinality,
                max_block_bytes: self.config.max_candidate_block_bytes.get(),
                cache: Mutex::new(CacheState::default()),
                _memory: block_memory,
            }),
            _memory: box_memory,
        }))
    }
}

pub(super) enum CandidateSet<'a> {
    All(usize),
    Spilled(SpilledCandidateOwner<'a>),
}

pub(super) struct SpilledCandidateOwner<'a> {
    // Deallocate the Box before refunding its allocation, independently of
    // the data's payload leases which die after their vectors and strings.
    data: Box<SpilledCandidateSet<'a>>,
    _memory: Option<QueryMemoryLease>,
}
impl<'a> std::ops::Deref for SpilledCandidateOwner<'a> {
    type Target = SpilledCandidateSet<'a>;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl CandidateSet<'_> {
    #[cfg(feature = "vector-search")]
    pub(super) fn vector_allowlist_working_bytes(&self, layer: usize) -> Result<u64> {
        match self {
            Self::All(_) => Ok(0),
            Self::Spilled(set) => set
                .vector_allowlist_layout(layer)
                .map(|(_, _, bytes)| bytes),
        }
    }

    pub(super) fn cardinality(&self) -> usize {
        match self {
            Self::All(cardinality) => *cardinality,
            Self::Spilled(set) => set.cardinality,
        }
    }

    pub(super) fn representation(&self) -> &'static str {
        match self {
            Self::All(_) => "all_documents",
            Self::Spilled(_) => "spilled_sorted_document_ids",
        }
    }

    pub(super) fn contains(&self, id: &str, metrics: &mut SearchOutOfCoreMetrics) -> Result<bool> {
        match self {
            Self::All(_) => Ok(true),
            Self::Spilled(set) => set.contains(id, metrics),
        }
    }

    pub(super) fn is_unfiltered(&self) -> bool {
        matches!(self, Self::All(_))
    }

    pub(super) fn layer_cardinality(&self, layer: usize) -> usize {
        match self {
            Self::All(cardinality) => *cardinality,
            Self::Spilled(set) => set
                .blocks
                .iter()
                .filter(|block| block.layer == layer)
                .map(|block| block.cardinality)
                .fold(0usize, usize::saturating_add),
        }
    }

    /// Streams `(document_id, vector_ordinal)` for every eligible entry in
    /// `layer` directly from the spilled candidate blocks without allocating
    /// per-entry strings. Returns `Ok(false)` when unfiltered (`CandidateSet::All`).
    #[cfg(feature = "vector-search")]
    pub(super) fn visit_layer_entries(
        &self,
        layer: usize,
        task_context: Option<&crate::RuntimeTaskContext>,
        metrics: &mut SearchOutOfCoreMetrics,
        mut visit: impl FnMut(&str, Option<u64>) -> Result<()>,
    ) -> Result<bool> {
        let Self::Spilled(set) = self else {
            return Ok(false);
        };
        let mut scratch = BlockBuffer::default();
        for block in &set.blocks {
            if block.layer != layer || block.cardinality == 0 {
                continue;
            }
            if let Some(task) = task_context {
                crate::build_control::checkpoint(task)?;
            }
            let length = set.checked_block_length(block)?;
            let bytes = set.read_block_bytes_into(block, length, &mut scratch, metrics)?;
            let mut offset = 0usize;
            let mut count = 0usize;
            while offset < bytes.len() {
                if count & 63 == 0
                    && let Some(task) = task_context
                {
                    crate::build_control::checkpoint(task)?;
                }
                if count == block.cardinality {
                    return Err(HawDBError::Storage(
                        "search candidate block count exceeded".into(),
                    ));
                }
                let end = offset.saturating_add(4);
                let len_bytes = bytes.get(offset..end).ok_or_else(|| {
                    HawDBError::Storage("search candidate block has a truncated length".into())
                })?;
                let id_len = u32::from_le_bytes(len_bytes.try_into().unwrap()) as usize;
                offset = end;
                let end = offset.checked_add(id_len).ok_or_else(|| {
                    HawDBError::Storage("search candidate id length overflows".into())
                })?;
                let id = std::str::from_utf8(bytes.get(offset..end).ok_or_else(|| {
                    HawDBError::Storage("search candidate block has a truncated id".into())
                })?)
                .map_err(|error| {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Storage(format!("search candidate id is not UTF-8: {error}"))
                    })
                })?;
                offset = end;
                let end = offset.saturating_add(std::mem::size_of::<u64>());
                let ord_bytes = bytes.get(offset..end).ok_or_else(|| {
                    HawDBError::Storage(
                        "search candidate block has a truncated vector ordinal".into(),
                    )
                })?;
                let raw_ord = u64::from_le_bytes(ord_bytes.try_into().unwrap());
                offset = end;
                count = count.saturating_add(1);
                visit(id, (raw_ord != u64::MAX).then_some(raw_ord))?;
            }
            if count != block.cardinality {
                return Err(HawDBError::Storage(
                    "search candidate block count mismatch".into(),
                ));
            }
        }
        Ok(true)
    }

    pub(super) fn segment_cardinality(&self, layer: usize, segment_id: u64) -> usize {
        match self {
            Self::All(_) => usize::MAX,
            Self::Spilled(set) => set
                .blocks
                .iter()
                .find(|block| block.layer == layer && block.segment_id == segment_id)
                .map(|block| block.cardinality)
                .unwrap_or(0),
        }
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn vector_ordinals_for_layer(
        &self,
        layer: usize,
        max_bytes: u64,
        budget_option: hawdb_core::ResourceBudgetOption,
        task_context: Option<&crate::RuntimeTaskContext>,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<Option<Ordinals>> {
        match self {
            Self::All(_) => Ok(None),
            Self::Spilled(set) => set
                .vector_ordinals_for_layer(layer, max_bytes, budget_option, task_context, metrics)
                .map(Some),
        }
    }
}

#[cfg(test)]
impl CandidateSet<'_> {
    /// Every candidate as `(layer, segment, document ID, vector ordinal)`.
    pub(super) fn entries_for_test(&self) -> Vec<(usize, u64, String, Option<u64>)> {
        let Self::Spilled(set) = self else {
            return Vec::new();
        };
        let mut metrics = SearchOutOfCoreMetrics::default();
        let mut entries = Vec::new();
        let mut scratch = BlockBuffer::default();
        for block in &set.blocks {
            let length = set.checked_block_length(block).unwrap();
            let bytes = set
                .read_block_bytes_into(block, length, &mut scratch, &mut metrics)
                .unwrap();
            let mut offset = 0;
            while offset < bytes.len() {
                let length =
                    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
                let id = std::str::from_utf8(&bytes[offset + 4..offset + 4 + length]).unwrap();
                offset += 4 + length;
                let ordinal = u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap());
                offset += 8;
                entries.push((
                    block.layer,
                    block.segment_id,
                    id.to_string(),
                    (ordinal != u64::MAX).then_some(ordinal),
                ));
            }
            assert_eq!(
                entries
                    .iter()
                    .filter(|entry| entry.0 == block.layer && entry.1 == block.segment_id)
                    .count(),
                block.cardinality
            );
        }
        entries
    }
}

#[derive(Debug)]
struct CandidateBlock<'a> {
    layer: usize,
    segment_id: u64,
    first_document_id: &'a str,
    last_document_id: &'a str,
    offset: u64,
    length: u64,
    cardinality: usize,
}

impl<'a> CandidateBlock<'a> {
    fn empty(layer: usize, segment: &'a SearchSegmentDescriptorEntry) -> Self {
        Self {
            layer,
            segment_id: segment.segment_id,
            first_document_id: segment.first_document_id.as_str(),
            last_document_id: segment.last_document_id.as_str(),
            offset: 0,
            length: 0,
            cardinality: 0,
        }
    }

    fn contains_range(&self, id: &str) -> bool {
        self.first_document_id <= id && id <= self.last_document_id
    }
}

#[derive(Debug)]
struct CandidateCache {
    layer: usize,
    segment_id: u64,
    entries: Vec<CandidateEntry>,
    _memory: Option<QueryMemoryLease>,
}

#[derive(Debug, Default)]
struct CacheState {
    entry: Option<CandidateCache>,
    scratch: BlockBuffer,
}

#[derive(Debug)]
struct CandidateEntry {
    id: String,
}

pub(super) struct SpilledCandidateSet<'a> {
    file: SpillFile<'a>,
    blocks: Vec<CandidateBlock<'a>>,
    cardinality: usize,
    max_block_bytes: u64,
    cache: Mutex<CacheState>,
    _memory: Option<QueryMemoryLease>,
}

impl SpilledCandidateSet<'_> {
    fn contains(&self, id: &str, metrics: &mut SearchOutOfCoreMetrics) -> Result<bool> {
        if let Some(context) = self.file.context() {
            context.checkpoint()?;
        }
        let mut cache = self
            .cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for block in self
            .blocks
            .iter()
            .filter(|block| block.cardinality > 0 && block.contains_range(id))
        {
            if cache.entry.as_ref().is_none_or(|cached| {
                cached.layer != block.layer || cached.segment_id != block.segment_id
            }) {
                let length = self.checked_block_length(block)?;
                let memory = self
                    .file
                    .context()
                    .map(|context| {
                        context.memory.reserve(add(
                            length,
                            mul(block.cardinality, size_of::<CandidateEntry>())?,
                        )?)
                    })
                    .transpose()?;
                let CacheState { entry, scratch } = &mut *cache;
                let bytes = self.read_block_bytes_into(block, length, scratch, metrics)?;
                let entries = decode_candidate_entries(bytes, block.cardinality)?;
                *entry = Some(CandidateCache {
                    layer: block.layer,
                    segment_id: block.segment_id,
                    entries,
                    _memory: memory,
                });
            }
            if cache.entry.as_ref().is_some_and(|cached| {
                cached
                    .entries
                    .binary_search_by(|value| value.id.as_str().cmp(id))
                    .is_ok()
            }) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[cfg(feature = "vector-search")]
    fn vector_allowlist_layout(&self, layer: usize) -> Result<(usize, u64, u64)> {
        let cardinality = self
            .blocks
            .iter()
            .filter(|block| block.layer == layer)
            .try_fold(0usize, |total, block| total.checked_add(block.cardinality))
            .ok_or_else(|| {
                HawDBError::Storage("search vector candidate count overflow".to_string())
            })?;
        let ordinal_capacity_bytes = (cardinality as u64)
            .checked_mul(std::mem::size_of::<u64>() as u64)
            .ok_or_else(|| {
                HawDBError::Storage("search vector allowlist size overflow".to_string())
            })?;
        let max_block_bytes = self
            .blocks
            .iter()
            .filter(|block| block.layer == layer)
            .map(|block| block.length)
            .max()
            .unwrap_or_default();
        let required_working_bytes = ordinal_capacity_bytes
            .checked_add(max_block_bytes)
            .ok_or_else(|| {
                HawDBError::Storage("search vector allowlist working set overflow".to_string())
            })?;
        Ok((cardinality, max_block_bytes, required_working_bytes))
    }

    #[cfg(feature = "vector-search")]
    fn vector_ordinals_for_layer(
        &self,
        layer: usize,
        max_bytes: u64,
        budget_option: hawdb_core::ResourceBudgetOption,
        task_context: Option<&crate::RuntimeTaskContext>,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<Ordinals> {
        let (cardinality, max_block_bytes, required_working_bytes) =
            self.vector_allowlist_layout(layer)?;
        // `max_bytes` is the scan's remaining working set; `budget_option`
        // names the setting that bound it. Over budget is a resource refusal.
        if required_working_bytes > max_bytes {
            return Err(super::vector_serving::rabitq_working_budget_refusal(
                required_working_bytes,
                max_bytes,
                budget_option,
                format!(
                    "search vector candidate allowlist and block require {required_working_bytes} bytes, exceeding {max_bytes}"
                ),
            ));
        }
        let mut ordinals = Ordinals {
            values: Vec::new(),
            _memory: self
                .file
                .context()
                .map(|context| context.memory.reserve(0))
                .transpose()?,
        };
        if let Some(memory) = &mut ordinals._memory {
            reserve_capacity(&mut ordinals.values, cardinality, memory)?;
        } else {
            ordinals.values = Vec::with_capacity(cardinality);
        }
        let max_block_len = usize::try_from(max_block_bytes).map_err(|_| {
            HawDBError::Storage("search candidate block length exceeds usize".to_string())
        })?;
        let mut scratch = BlockBuffer::default();
        if max_block_len > 0 {
            scratch.prepare(max_block_len, self.file.context())?;
        }
        for block in self.blocks.iter().filter(|block| block.layer == layer) {
            if let Some(task_context) = task_context {
                task_context
                    .checkpoint()
                    .map_err(HawDBError::RuntimeTaskStopped)?;
            }
            if block.cardinality == 0 {
                continue;
            }
            let length = self.checked_block_length(block)?;
            let bytes = self.read_block_bytes_into(block, length, &mut scratch, metrics)?;
            decode_candidate_ordinals_into(bytes, block.cardinality, &mut ordinals.values)?;
        }
        if ordinals.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(HawDBError::Storage(
                "search vector candidate ordinals are not strictly ordered".to_string(),
            ));
        }
        Ok(ordinals)
    }

    fn checked_block_length(&self, block: &CandidateBlock<'_>) -> Result<usize> {
        if block.length > self.max_block_bytes {
            return Err(HawDBError::Storage(format!(
                "search candidate block {} exceeds its read budget",
                block.segment_id
            )));
        }
        usize::try_from(block.length).map_err(|_| {
            HawDBError::Storage("search candidate block length exceeds usize".to_string())
        })
    }

    fn read_block_bytes_into<'b>(
        &self,
        block: &CandidateBlock<'_>,
        length: usize,
        buffer: &'b mut BlockBuffer,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<&'b [u8]> {
        let bytes = buffer.prepare(length, self.file.context())?;
        self.file.read_exact_at(block.offset, bytes)?;
        metrics.candidate_block_reads = metrics.candidate_block_reads.saturating_add(1);
        metrics.candidate_bytes_read = metrics.candidate_bytes_read.saturating_add(block.length);
        Ok(bytes)
    }
}

#[derive(Debug, Default)]
struct BlockBuffer {
    values: Vec<u8>,
    memory: Option<QueryMemoryLease>,
}
impl BlockBuffer {
    fn prepare(&mut self, length: usize, context: Option<QueryContext<'_>>) -> Result<&mut [u8]> {
        if length > self.values.capacity() {
            let memory = context
                .map(|context| context.memory.reserve(length))
                .transpose()?;
            let mut values = Vec::with_capacity(length);
            if context.is_some() && values.capacity() != length {
                return Err(HawDBError::Execution(
                    "candidate block buffer exceeded admission".into(),
                ));
            }
            values.resize(length, 0);
            self.values = values;
            self.memory = memory;
        } else if length > self.values.len() {
            self.values.resize(length, 0);
        }
        Ok(&mut self.values[..length])
    }
}

#[cfg(feature = "vector-search")]
pub(super) struct Ordinals {
    values: Vec<u64>,
    _memory: Option<QueryMemoryLease>,
}
#[cfg(feature = "vector-search")]
impl std::ops::Deref for Ordinals {
    type Target = Vec<u64>;
    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

fn decode_candidate_entries(bytes: &[u8], expected: usize) -> Result<Vec<CandidateEntry>> {
    let mut offset = 0usize;
    let mut entries = Vec::with_capacity(expected);
    while offset < bytes.len() {
        if entries.len() == expected {
            return Err(HawDBError::Storage(
                "search candidate block count exceeded".into(),
            ));
        }
        let end = offset.saturating_add(4);
        let length_bytes = bytes.get(offset..end).ok_or_else(|| {
            HawDBError::Storage("search candidate block has a truncated length".to_string())
        })?;
        let length = u32::from_le_bytes(length_bytes.try_into().unwrap()) as usize;
        offset = end;
        let end = offset.checked_add(length).ok_or_else(|| {
            HawDBError::Storage("search candidate id length overflows".to_string())
        })?;
        let raw = bytes.get(offset..end).ok_or_else(|| {
            HawDBError::Storage("search candidate block has a truncated id".to_string())
        })?;
        let id = String::from_utf8(raw.to_vec()).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("search candidate id is not UTF-8: {error}"))
            })
        })?;
        offset = end;
        let end = offset.saturating_add(std::mem::size_of::<u64>());
        let raw_ordinal = bytes.get(offset..end).ok_or_else(|| {
            HawDBError::Storage("search candidate block has a truncated vector ordinal".to_string())
        })?;
        let _vector_ordinal = u64::from_le_bytes(raw_ordinal.try_into().unwrap());
        entries.push(CandidateEntry { id });
        offset = end;
    }
    if entries.len() != expected || entries.windows(2).any(|pair| pair[0].id >= pair[1].id) {
        return Err(HawDBError::Storage(
            "search candidate block count or ordering mismatch".to_string(),
        ));
    }
    Ok(entries)
}

#[cfg(feature = "vector-search")]
fn decode_candidate_ordinals_into(
    bytes: &[u8],
    expected: usize,
    ordinals: &mut Vec<u64>,
) -> Result<()> {
    let mut offset = 0usize;
    let mut count = 0usize;
    let mut previous_id = None;
    while offset < bytes.len() {
        if count == expected {
            return Err(HawDBError::Storage(
                "search candidate block count exceeded".into(),
            ));
        }
        let end = offset.saturating_add(std::mem::size_of::<u32>());
        let length_bytes = bytes.get(offset..end).ok_or_else(|| {
            HawDBError::Storage("search candidate block has a truncated length".to_string())
        })?;
        let length = u32::from_le_bytes(length_bytes.try_into().unwrap()) as usize;
        offset = end;
        let end = offset.checked_add(length).ok_or_else(|| {
            HawDBError::Storage("search candidate id length overflows".to_string())
        })?;
        let id = std::str::from_utf8(bytes.get(offset..end).ok_or_else(|| {
            HawDBError::Storage("search candidate block has a truncated id".to_string())
        })?)
        .map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("search candidate id is not UTF-8: {error}"))
            })
        })?;
        if previous_id.is_some_and(|previous| previous >= id) {
            return Err(HawDBError::Storage(
                "search candidate block ids are not strictly ordered".to_string(),
            ));
        }
        previous_id = Some(id);
        offset = end;
        let end = offset.saturating_add(std::mem::size_of::<u64>());
        let raw_ordinal = bytes.get(offset..end).ok_or_else(|| {
            HawDBError::Storage("search candidate block has a truncated vector ordinal".to_string())
        })?;
        let vector_ordinal = u64::from_le_bytes(raw_ordinal.try_into().unwrap());
        if vector_ordinal != u64::MAX {
            ordinals.push(vector_ordinal);
        }
        offset = end;
        count = count.saturating_add(1);
    }
    if count != expected {
        return Err(HawDBError::Storage(
            "search candidate block count mismatch".to_string(),
        ));
    }
    Ok(())
}

/// Chooses the next capacity for the per-segment candidate block buffer.
/// On the first entry of a segment with a known count estimate, size once to
/// avoid doubling reallocs while clamping to `max_candidate_block_bytes` and
/// the query account's currently available bytes (#1918).
fn encoded_capacity_target(
    is_empty: bool,
    encoded_capacity: usize,
    entry_bytes: usize,
    required: usize,
    expected_entries: Option<usize>,
    limit: usize,
    available_bytes: Option<usize>,
) -> usize {
    let estimate = if is_empty {
        expected_entries
            .and_then(|count| entry_bytes.checked_mul(count))
            .map(|bytes| bytes.min(limit))
    } else {
        None
    };
    let mut target = match estimate {
        Some(bytes) => required.max(bytes),
        None => required.max(encoded_capacity.saturating_mul(2).min(limit)),
    };
    if let Some(available) = available_bytes {
        // Never fail a tight-budget query prematurely on an overestimate; if
        // `required > available`, admission still refuses cleanly.
        target = target.min(available.max(required));
    }
    target
}

fn unique_candidate_path(directory: &Path) -> PathBuf {
    let sequence = CANDIDATE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    directory.join(format!(
        ".hawdb-search-candidates.{}.{}",
        std::process::id(),
        sequence
    ))
}
