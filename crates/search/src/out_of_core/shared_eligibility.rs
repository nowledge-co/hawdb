// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deferred metadata-only lookup and shared pinned-snapshot eligibility
//! construction/fencing for out-of-core search projections (#2964).

use super::*;
use crate::candidate_evidence::{
    ExternalEligibleIds, SharedEligibilityBacking, SharedEligibilityFence, SharedSearchEligibility,
};
use crate::search_document_matches_predicates;
use hawdb_core::RuntimeTaskContext;
use hawdb_optimizer_predicate::{SearchPredicateSet, TypedSearchPredicateSet};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Instant;

/// Lightweight document metadata hydrated from metadata sidecar blocks without
/// reading or inflating full document bodies or raw vector payloads (#2964).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SearchDocumentMetadata {
    pub id: String,
    pub kind: Option<String>,
    pub external_id: Option<String>,
    pub source_id: Option<String>,
    pub metadata: BTreeMap<String, String>,
}

impl SearchDocumentMetadata {
    pub fn from_document(document: &SearchDocument) -> Self {
        Self::from_id_and_metadata(document.id.clone(), document.metadata.clone())
    }

    pub(crate) fn from_id_and_metadata(id: String, metadata: BTreeMap<String, String>) -> Self {
        let kind = metadata.get("kind").cloned();
        let external_id = metadata.get("external_id").cloned();
        let source_id = metadata.get("source_id").cloned();
        Self {
            id,
            kind,
            external_id,
            source_id,
            metadata,
        }
    }

    /// Approximate payload bytes for bounded read-snapshot accounting.
    pub fn estimated_bytes(&self) -> usize {
        self.id
            .len()
            .saturating_add(self.kind.as_ref().map_or(0, String::len))
            .saturating_add(self.external_id.as_ref().map_or(0, String::len))
            .saturating_add(self.source_id.as_ref().map_or(0, String::len))
            .saturating_add(
                self.metadata
                    .iter()
                    .map(|(k, v)| k.len().saturating_add(v.len()))
                    .fold(0usize, usize::saturating_add),
            )
    }
}

/// Result of a deferred metadata-only lookup over an out-of-core search
/// projection (#2964).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SearchOutOfCoreMetadataLookup {
    pub documents: Vec<SearchDocumentMetadata>,
    pub missing_document_ids: Vec<String>,
    pub metadata_bytes_read: u64,
    pub lookup_batches: usize,
    pub metrics: SearchOutOfCoreMetrics,
}

impl SearchOutOfCoreReader {
    /// Stable consistency-fence fingerprint covering the pinned generation,
    /// layer set, document count, source commit epoch, overlay revision, and
    /// policy epoch.
    pub(super) fn shared_snapshot_fingerprint(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        policy_epoch: Option<u64>,
    ) -> String {
        let overlay = overlay.filter(|o| !o.is_empty());
        let overlay_rev = overlay.map_or(0, SearchOutOfCoreDeltaOverlay::revision);
        let overlay_entries = overlay.map_or(0, SearchOutOfCoreDeltaOverlay::entry_count);
        let overlay_state = overlay.map_or(0, SearchOutOfCoreDeltaOverlay::state_id);
        let source_epoch = overlay
            .and_then(SearchOutOfCoreDeltaOverlay::source_graph_commit_epoch)
            .or(self.manifest.source_graph_commit_epoch)
            .map_or_else(|| "none".to_string(), |e| e.to_string());
        let policy = policy_epoch.map_or_else(|| "none".to_string(), |p| p.to_string());
        format!(
            "ooc:reader={}:gen={}:layers={}:docs={}:src={}:ov_rev={}:ov_cnt={}:ov_state={}:pol={}",
            self.reader_id,
            self.manifest.generation,
            self.segments.len(),
            self.manifest.document_count,
            source_epoch,
            overlay_rev,
            overlay_entries,
            overlay_state,
            policy
        )
    }

    /// Reads only document metadata (without touching text content blocks or
    /// vector segments) so callers can evaluate residual predicates before
    /// hydrating full document bodies (#2964).
    pub fn lookup_document_metadata_with_overlay(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        document_ids: &[String],
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<SearchOutOfCoreMetadataLookup> {
        if let Some(task) = task_context {
            crate::build_control::checkpoint(task)?;
        }
        let requested = document_ids.iter().cloned().collect::<BTreeSet<_>>();
        if requested.len() != document_ids.len() {
            return Err(HawDBError::Semantic(
                "search metadata lookup document ids must be unique".to_string(),
            ));
        }
        if document_ids.len() > self.config.max_hydrated_documents.get() {
            return Err(hydrated_documents_refusal(
                "search metadata lookup by id",
                document_ids.len(),
                self.config.max_hydrated_documents.get(),
                format!(
                    "search metadata lookup by id requires {} documents, exceeding {}",
                    document_ids.len(),
                    self.config.max_hydrated_documents
                ),
            ));
        }

        let overlay = overlay.filter(|o| !o.is_empty());
        let mut disk_requested = BTreeSet::new();
        for id in &requested {
            if overlay.and_then(|o| o.document(id)).is_none() {
                disk_requested.insert(id.clone());
            }
        }

        let mut metrics = SearchOutOfCoreMetrics::default();
        let mut found = BTreeMap::<String, SearchDocumentMetadata>::new();
        let mut lookup_batches = 0usize;

        if !disk_requested.is_empty() {
            let id_refs: Vec<&str> = disk_requested.iter().map(String::as_str).collect();
            let mut by_segment: BTreeMap<(usize, u64), BTreeSet<&str>> = BTreeMap::new();
            let direct_single_layer = self.segments.len() == 1;
            if direct_single_layer {
                let artifact = &self.segments[0];
                for &id in &id_refs {
                    if !self.visibility.is_visible(artifact.content_segment_id, id) {
                        continue;
                    }
                    if let Some(segment) =
                        descriptor_segment_for_document(&artifact.descriptor.segments, id)
                    {
                        by_segment
                            .entry((0, segment.segment_id))
                            .or_default()
                            .insert(id);
                    }
                }
            } else {
                let routes =
                    self.segments_for_documents_with_context(&id_refs, None, &mut metrics)?;
                for (&id, route) in id_refs.iter().zip(&routes.routes) {
                    if let Some((artifact_index, segment)) = route {
                        by_segment
                            .entry((*artifact_index, segment.segment_id))
                            .or_default()
                            .insert(id);
                    }
                }
            }

            let mut scratch = metadata_blocks::MetadataBlockScratch::default();
            let mut decoder_borrowed = false;
            for ((layer, segment_id), seg_ids) in by_segment {
                if let Some(task) = task_context {
                    crate::build_control::checkpoint(task)?;
                }
                lookup_batches = lookup_batches.saturating_add(1);
                let artifact = self
                    .segments
                    .get(layer)
                    .ok_or_else(|| HawDBError::Storage("unknown metadata lookup layer".into()))?;
                let segment = usize::try_from(segment_id)
                    .ok()
                    .and_then(|index| artifact.descriptor.segments.get(index))
                    .filter(|seg| seg.segment_id == segment_id)
                    .ok_or_else(|| HawDBError::Storage("unknown metadata lookup segment".into()))?;
                if artifact.metadata_encoding == metadata_blocks::MetadataEncoding::Blocks1 {
                    if !decoder_borrowed && !scratch.has_decoder() {
                        scratch.install_decoder(self.metadata_decoder_pool.take());
                        decoder_borrowed = true;
                    }
                    let layout = Self::artifact_layout_range(artifact, segment.segment_id)?;
                    let seg_ref = metadata_blocks::SegmentRef {
                        artifact,
                        segment,
                        layout,
                        max_uncompressed_bytes: self.config.max_uncompressed_segment_bytes.get(),
                    };
                    if direct_single_layer {
                        metadata_blocks::read_existing_owned_documents_by_ids(
                            seg_ref,
                            &seg_ids,
                            &mut metrics,
                            None,
                            None,
                            &mut scratch,
                            |doc| {
                                found.insert(
                                    doc.id.clone(),
                                    SearchDocumentMetadata::from_id_and_metadata(
                                        doc.id,
                                        doc.metadata,
                                    ),
                                );
                                Ok(())
                            },
                        )?;
                    } else {
                        metadata_blocks::read_owned_documents_by_ids(
                            seg_ref,
                            &seg_ids,
                            &mut metrics,
                            None,
                            None,
                            &mut scratch,
                            |doc| {
                                found.insert(
                                    doc.id.clone(),
                                    SearchDocumentMetadata::from_id_and_metadata(
                                        doc.id,
                                        doc.metadata,
                                    ),
                                );
                                Ok(())
                            },
                        )?;
                    }
                } else {
                    for doc in self.read_metadata_segment(artifact, segment, &mut metrics)? {
                        if seg_ids.contains(doc.id.as_str()) {
                            found.insert(
                                doc.id.clone(),
                                SearchDocumentMetadata::from_id_and_metadata(doc.id, doc.metadata),
                            );
                        }
                    }
                }
            }
            if decoder_borrowed {
                self.metadata_decoder_pool.put_clean(scratch.take_decoder());
            }
        }

        let mut documents = Vec::with_capacity(document_ids.len());
        let mut missing_document_ids = Vec::new();
        for id in document_ids {
            if let Some(entry) = overlay.and_then(|o| o.document(id)) {
                match entry {
                    Some(doc) => documents.push(SearchDocumentMetadata::from_document(doc)),
                    None => missing_document_ids.push(id.clone()),
                }
                continue;
            }
            match found.remove(id) {
                Some(meta) => documents.push(meta),
                None => missing_document_ids.push(id.clone()),
            }
        }
        let metadata_bytes_read = metrics.metadata_segment_bytes_read;
        Ok(SearchOutOfCoreMetadataLookup {
            documents,
            missing_document_ids,
            metadata_bytes_read,
            lookup_batches,
            metrics,
        })
    }

    /// Computes a bounded, consistency-fenced [`SharedSearchEligibility`] set
    /// once over this pinned out-of-core snapshot so vector and BM25 legs can
    /// reuse predicate and external-ID work without re-scanning metadata (#2964).
    pub fn prepare_shared_eligibility_with_overlay(
        &self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        metadata_filters: &BTreeMap<String, String>,
        typed_predicates: &TypedSearchPredicateSet,
        external_ids: Option<&ExternalEligibleIds>,
        policy_epoch: Option<u64>,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<SharedSearchEligibility> {
        let t0 = Instant::now();
        if let Some(task) = task_context {
            crate::build_control::checkpoint(task)?;
        }
        let overlay = overlay.filter(|o| !o.is_empty());
        let effective_source_epoch = overlay
            .and_then(SearchOutOfCoreDeltaOverlay::source_graph_commit_epoch)
            .or(self.manifest.source_graph_commit_epoch);

        // Enforce explicit external-ID snapshot epoch consistency fence.
        if let Some(ext) = external_ids
            && let Some(expected) = ext.expected_source_epoch
            && effective_source_epoch != Some(expected)
        {
            return Err(HawDBError::Execution(format!(
                "external eligible IDs snapshot epoch mismatch: expected {expected}, pinned snapshot has {:?}",
                effective_source_epoch
            )));
        }

        let snapshot_fingerprint = self.shared_snapshot_fingerprint(overlay, policy_epoch);
        let fence = SharedEligibilityFence {
            snapshot_fingerprint,
            source_graph_commit_epoch: effective_source_epoch,
            policy_epoch,
            metadata_filters: metadata_filters.clone(),
            typed_predicates: typed_predicates.clone(),
        };

        // Retain the cheaper unfiltered baseline when no filters, visibility
        // exclusions, or external IDs constrain eligibility.
        if metadata_filters.is_empty()
            && typed_predicates.is_empty()
            && !typed_predicates.is_unsatisfiable()
            && external_ids.is_none()
            && self.visibility.is_empty()
        {
            return Ok(SharedSearchEligibility {
                fence,
                backing: SharedEligibilityBacking::All(self.effective_document_count(overlay)),
                construction_micros: u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX),
                resident_bytes: 0,
                external_ids_input: 0,
                external_ids_deduped: 0,
                external_ids_mapped: 0,
                external_ids_stale: 0,
                reuse_count: Arc::new(AtomicUsize::new(0)),
            });
        }

        // Deduplicate external IDs in bounded batches with cancellation checks.
        let mut external_ids_input = 0usize;
        let mut external_ids_deduped = 0usize;
        let external_projection_ids: Option<BTreeSet<String>> = if let Some(ext) = external_ids {
            external_ids_input = ext.ids.len();
            let mut deduped = BTreeSet::new();
            let batch_size = ext.batch_size.max(1);
            for chunk in ext.ids.chunks(batch_size) {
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

        let mut predicate_pushdown = query_memory::Predicates::new(metadata_filters, None)?;
        let mut typed_report = crate::TypedSearchPredicateReport::for_predicates(typed_predicates);
        let mut metrics = SearchOutOfCoreMetrics::default();

        // Fast path: when external_ids is empty, no document can match.
        let (blocks, base_cardinality, mut resident_bytes) = if external_projection_ids
            .as_ref()
            .is_some_and(BTreeSet::is_empty)
            || typed_predicates.is_unsatisfiable()
        {
            (Vec::new(), 0usize, 0usize)
        } else {
            let candidate_set = self.build_candidate_set_typed(
                candidate_set::CandidateFilter {
                    predicates: &predicate_pushdown.predicates,
                    typed_predicates: Some(typed_predicates),
                    eligible: None,
                    overlay,
                },
                &mut predicate_pushdown.report,
                &mut typed_report,
                &mut metrics,
                None,
                None,
                query_output::Memory(None),
            )?;
            match &candidate_set {
                CandidateSet::All(_) => {
                    // Only external_ids constrained an otherwise unfiltered snapshot:
                    // route external IDs directly to their metadata blocks without
                    // scanning unrelated segments.
                    let ext = external_projection_ids
                        .as_ref()
                        .expect("All branch requires external_ids");
                    self.build_shared_blocks_for_external_ids(
                        ext,
                        overlay,
                        task_context,
                        &mut metrics,
                    )?
                }
                CandidateSet::Spilled(_) | CandidateSet::Shared { .. } => candidate_set
                    .export_shared_blocks(external_projection_ids.as_ref(), &mut metrics)?,
            }
        };

        // Evaluate matching overlay documents once under the exact same predicates + external IDs.
        let mut overlay_ids = Vec::new();
        if let Some(ov) = overlay
            && !typed_predicates.is_unsatisfiable()
            && !external_projection_ids
                .as_ref()
                .is_some_and(BTreeSet::is_empty)
        {
            let mut malformed_ignored = 0usize;
            for doc in ov.live_documents() {
                if let Some(task) = task_context {
                    crate::build_control::checkpoint(task)?;
                }
                if let Some(ext) = &external_projection_ids
                    && !ext.contains(&doc.id)
                {
                    continue;
                }
                if !predicate_pushdown.predicates.is_empty()
                    && !search_document_matches_predicates(doc, &predicate_pushdown.predicates)
                {
                    continue;
                }
                if !typed_predicates.is_empty()
                    && !crate::typed_predicates::evaluate_typed_predicates(
                        &doc.id,
                        &doc.metadata,
                        typed_predicates,
                        &mut malformed_ignored,
                    )
                {
                    continue;
                }
                resident_bytes = resident_bytes
                    .saturating_add(doc.id.len())
                    .saturating_add(std::mem::size_of::<String>());
                overlay_ids.push(doc.id.clone());
            }
            overlay_ids.sort_unstable();
            overlay_ids.dedup();
        }

        let total_cardinality = base_cardinality.saturating_add(overlay_ids.len());
        let external_ids_mapped = if external_projection_ids.is_some() {
            total_cardinality
        } else {
            0
        };
        let external_ids_stale = external_ids_deduped.saturating_sub(external_ids_mapped);

        Ok(SharedSearchEligibility {
            fence,
            backing: SharedEligibilityBacking::OutOfCore {
                blocks,
                overlay_ids,
                base_cardinality,
                total_cardinality,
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

    fn build_shared_blocks_for_external_ids(
        &self,
        external_ids: &BTreeSet<String>,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        task_context: Option<&RuntimeTaskContext>,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<(
        Vec<crate::candidate_evidence::SharedCandidateBlock>,
        usize,
        usize,
    )> {
        let disk_ids: Vec<&str> = external_ids
            .iter()
            .filter(|id| !overlay.is_some_and(|o| o.is_superseded(id)))
            .map(String::as_str)
            .collect();
        if disk_ids.is_empty() {
            return Ok((Vec::new(), 0, 0));
        }
        let routes = self.segments_for_documents_with_context(&disk_ids, None, metrics)?;
        let mut by_segment: BTreeMap<(usize, u64), BTreeSet<&str>> = BTreeMap::new();
        for (&id, route) in disk_ids.iter().zip(&routes.routes) {
            if let Some((layer, segment)) = route {
                by_segment
                    .entry((*layer, segment.segment_id))
                    .or_default()
                    .insert(id);
            }
        }
        let mut blocks = Vec::new();
        let mut total = 0usize;
        let mut resident_bytes = 0usize;
        let mut scratch = metadata_blocks::MetadataBlockScratch::default();
        let mut decoder_borrowed = false;
        for ((layer, segment_id), seg_ids) in by_segment {
            if let Some(task) = task_context {
                crate::build_control::checkpoint(task)?;
            }
            let artifact = self
                .segments
                .get(layer)
                .ok_or_else(|| HawDBError::Storage("unknown external id layer".into()))?;
            let segment = usize::try_from(segment_id)
                .ok()
                .and_then(|idx| artifact.descriptor.segments.get(idx))
                .filter(|seg| seg.segment_id == segment_id)
                .ok_or_else(|| HawDBError::Storage("unknown external id segment".into()))?;
            let mut entries: Vec<(String, Option<u64>)> = Vec::with_capacity(seg_ids.len());
            if artifact.metadata_encoding == metadata_blocks::MetadataEncoding::Blocks1 {
                if !decoder_borrowed && !scratch.has_decoder() {
                    scratch.install_decoder(self.metadata_decoder_pool.take());
                    decoder_borrowed = true;
                }
                let layout = Self::artifact_layout_range(artifact, segment.segment_id)?;
                metadata_blocks::read_owned_documents_by_ids(
                    metadata_blocks::SegmentRef {
                        artifact,
                        segment,
                        layout,
                        max_uncompressed_bytes: self.config.max_uncompressed_segment_bytes.get(),
                    },
                    &seg_ids,
                    metrics,
                    None,
                    None,
                    &mut scratch,
                    |doc| {
                        entries.push((doc.id, doc.vector_ordinal));
                        Ok(())
                    },
                )?;
            } else {
                for doc in self.read_metadata_segment(artifact, segment, metrics)? {
                    if seg_ids.contains(doc.id.as_str()) {
                        entries.push((doc.id, doc.vector_ordinal));
                    }
                }
            }
            if !entries.is_empty() {
                entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                let first_document_id = entries.first().expect("non-empty").0.clone();
                let last_document_id = entries.last().expect("non-empty").0.clone();
                total = total.saturating_add(entries.len());
                for (id, _) in &entries {
                    resident_bytes = resident_bytes
                        .saturating_add(id.len())
                        .saturating_add(std::mem::size_of::<(String, Option<u64>)>());
                }
                resident_bytes = resident_bytes
                    .saturating_add(first_document_id.len())
                    .saturating_add(last_document_id.len())
                    .saturating_add(std::mem::size_of::<
                        crate::candidate_evidence::SharedCandidateBlock,
                    >());
                blocks.push(crate::candidate_evidence::SharedCandidateBlock {
                    layer,
                    segment_id,
                    first_document_id,
                    last_document_id,
                    entries,
                });
            }
        }
        if decoder_borrowed {
            self.metadata_decoder_pool.put_clean(scratch.take_decoder());
        }
        Ok((blocks, total, resident_bytes))
    }

    /// Validates that `shared` was constructed on this exact pinned snapshot,
    /// policy epoch, and equivalent metadata filter set.
    pub(super) fn validate_shared_eligibility_fence(
        &self,
        shared: &SharedSearchEligibility,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        policy_epoch: Option<u64>,
        metadata_filters: &BTreeMap<String, String>,
        typed_predicates: &TypedSearchPredicateSet,
    ) -> Result<()> {
        let actual_fp = self.shared_snapshot_fingerprint(overlay, policy_epoch);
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
        if &shared.fence.metadata_filters != metadata_filters {
            return Err(HawDBError::Execution(
                "shared search eligibility metadata filters differ from request".into(),
            ));
        }
        if !typed_predicates.is_empty() && &shared.fence.typed_predicates != typed_predicates {
            return Err(HawDBError::Execution(
                "shared search eligibility typed predicates differ from request".into(),
            ));
        }
        Ok(())
    }
}

/// Evaluates whether a resident `SearchDocument` satisfies `metadata_filters`
/// and `typed_predicates` (shared helper for resident `SearchIndex` parity).
pub(crate) fn resident_document_matches_eligibility(
    doc: &SearchDocument,
    predicates: &SearchPredicateSet,
    typed_predicates: &TypedSearchPredicateSet,
    malformed: &mut usize,
) -> bool {
    if !predicates.is_empty() && !search_document_matches_predicates(doc, predicates) {
        return false;
    }
    if !typed_predicates.is_empty()
        && !crate::typed_predicates::evaluate_typed_predicates(
            &doc.id,
            &doc.metadata,
            typed_predicates,
            malformed,
        )
    {
        return false;
    }
    true
}
