// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Shared pinned-snapshot eligibility set and batched external-ID semi-join
//! with explicit consistency fencing (#2964).

use crate::SearchProjectionKind;
use hawdb_optimizer_predicate::TypedSearchPredicateSet;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const DEFAULT_EXTERNAL_ID_BATCH_SIZE: usize = 256;

/// Host-supplied eligible document IDs (for example from an external SQLite
/// metadata query or canonical SQL table) with an optional snapshot epoch
/// consistency fence.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ExternalEligibleIds {
    pub ids: Vec<String>,
    pub kind: Option<SearchProjectionKind>,
    pub expected_source_epoch: Option<u64>,
    pub batch_size: usize,
}

impl ExternalEligibleIds {
    /// Treats `ids` as complete search-projection document IDs (for example
    /// `"memory:m001"`).
    pub fn from_projection_ids(ids: Vec<String>) -> Self {
        Self {
            ids,
            kind: None,
            expected_source_epoch: None,
            batch_size: DEFAULT_EXTERNAL_ID_BATCH_SIZE,
        }
    }

    /// Treats `ids` as external entity IDs belonging to `kind` and prefixes each
    /// with `"{kind}:"` during batched mapping.
    pub fn from_external_ids(kind: SearchProjectionKind, ids: Vec<String>) -> Self {
        Self {
            ids,
            kind: Some(kind),
            expected_source_epoch: None,
            batch_size: DEFAULT_EXTERNAL_ID_BATCH_SIZE,
        }
    }

    /// Requires the pinned snapshot's `source_graph_commit_epoch` to equal
    /// `epoch`, failing closed on any mismatch.
    pub fn with_expected_source_epoch(mut self, epoch: u64) -> Self {
        self.expected_source_epoch = Some(epoch);
        self
    }

    /// Sets the batch size used when deduplicating and mapping external IDs.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }
}

/// Construction, reuse, and external-ID mapping telemetry for a
/// [`SharedSearchEligibility`] handle.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SharedSearchEligibilityStats {
    pub cardinality: usize,
    pub representation: String,
    pub construction_micros: u64,
    pub reuse_count: usize,
    pub resident_bytes: usize,
    pub external_ids_input: usize,
    pub external_ids_deduped: usize,
    pub external_ids_mapped: usize,
    pub external_ids_stale: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SharedCandidateBlock {
    pub(crate) layer: usize,
    pub(crate) segment_id: u64,
    pub(crate) first_document_id: String,
    pub(crate) last_document_id: String,
    /// Strictly ascending `(document_id, vector_ordinal)` pairs for this segment.
    pub(crate) entries: Vec<(String, Option<u64>)>,
}

impl SharedCandidateBlock {
    pub(crate) fn contains_range(&self, id: &str) -> bool {
        self.first_document_id.as_str() <= id && id <= self.last_document_id.as_str()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SharedEligibilityFence {
    pub(crate) snapshot_fingerprint: String,
    pub(crate) source_graph_commit_epoch: Option<u64>,
    pub(crate) policy_epoch: Option<u64>,
    pub(crate) metadata_filters: BTreeMap<String, String>,
    pub(crate) typed_predicates: TypedSearchPredicateSet,
}

#[derive(Debug, Clone)]
pub(crate) enum SharedEligibilityBacking {
    /// Unfiltered baseline retained for small or predicate-free queries.
    All(usize),
    /// Out-of-core pre-resolved sorted candidate blocks plus matching overlay IDs.
    OutOfCore {
        blocks: Vec<SharedCandidateBlock>,
        overlay_ids: Vec<String>,
        base_cardinality: usize,
        total_cardinality: usize,
    },
    /// Resident in-memory pre-resolved sorted document IDs.
    Resident {
        ids: Vec<String>,
        external_ids_applied: bool,
    },
}

/// Bounded sorted-ID eligibility set pinned to a single snapshot, policy epoch,
/// and predicate contract so vector and BM25 legs can share predicate work
/// without re-evaluating filters or crossing snapshot boundaries (#2964).
#[derive(Debug, Clone)]
pub struct SharedSearchEligibility {
    pub(crate) fence: SharedEligibilityFence,
    pub(crate) backing: SharedEligibilityBacking,
    pub(crate) construction_micros: u64,
    pub(crate) resident_bytes: usize,
    pub(crate) external_ids_input: usize,
    pub(crate) external_ids_deduped: usize,
    pub(crate) external_ids_mapped: usize,
    pub(crate) external_ids_stale: usize,
    pub(crate) reuse_count: Arc<AtomicUsize>,
}

impl SharedSearchEligibility {
    pub(crate) fn record_reuse(&self) -> usize {
        self.reuse_count.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn cardinality(&self) -> usize {
        match &self.backing {
            SharedEligibilityBacking::All(count) => *count,
            SharedEligibilityBacking::OutOfCore {
                total_cardinality, ..
            } => *total_cardinality,
            SharedEligibilityBacking::Resident { ids, .. } => ids.len(),
        }
    }

    pub fn source_graph_commit_epoch(&self) -> Option<u64> {
        self.fence.source_graph_commit_epoch
    }

    pub fn policy_epoch(&self) -> Option<u64> {
        self.fence.policy_epoch
    }

    pub fn is_unfiltered_baseline(&self) -> bool {
        matches!(self.backing, SharedEligibilityBacking::All(_))
    }

    pub fn stats(&self) -> SharedSearchEligibilityStats {
        let representation = match &self.backing {
            SharedEligibilityBacking::All(_) => "all_documents",
            SharedEligibilityBacking::OutOfCore { .. }
            | SharedEligibilityBacking::Resident { .. } => "shared_sorted_document_ids",
        };
        SharedSearchEligibilityStats {
            cardinality: self.cardinality(),
            representation: representation.to_string(),
            construction_micros: self.construction_micros,
            reuse_count: self.reuse_count.load(Ordering::Relaxed),
            resident_bytes: self.resident_bytes,
            external_ids_input: self.external_ids_input,
            external_ids_deduped: self.external_ids_deduped,
            external_ids_mapped: self.external_ids_mapped,
            external_ids_stale: self.external_ids_stale,
        }
    }
}
