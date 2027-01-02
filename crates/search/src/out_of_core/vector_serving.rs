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

#[cfg(feature = "vector-search")]
use super::vector_reader::GraphWalk;
use super::{
    BoundedScoreCollector, CandidateSet, SearchOutOfCoreDeltaOverlay, SearchOutOfCoreMetrics,
    SearchOutOfCoreReader,
};
use crate::build_memory::{checked_add as add, ID_SET_ENTRY_BYTES, ID_SET_ROOT_BYTES};
use crate::error::{HawDBError, Result};
use crate::lexical_projection::QueryContext;
use crate::{CompressedVectorSearchMode, SearchFallbackReasonCode, VectorRelevanceQuery};
use hawdb_core::{ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope};
use hawdb_executor::QueryMemoryLease;
use hawdb_optimizer_predicate::SearchPredicateSet;
#[cfg(feature = "vector-search")]
use std::cmp::{Ordering, Reverse};
#[cfg(feature = "vector-search")]
use std::collections::BinaryHeap;
use std::collections::{BTreeMap, BTreeSet};
#[cfg(feature = "vector-search")]
use std::num::NonZeroUsize;

const VECTOR_SCORE_ENTRY_WORKING_BYTES: usize = 128;

/// Upper bound on retained DiskANN traversal scratch kept in the reader-wide
/// single-slot pool so an outlier large graph or beam cannot pin unbounded memory.
#[cfg(feature = "vector-search")]
const MAX_POOLED_SCRATCH_BYTES: usize = 4 << 20;

/// Bounded single-slot pool of reusable DiskANN traversal scratch shared
/// across queries on an out-of-core reader (#1918), matching `ResidentDiskAnn`.
///
/// Only scratches within `MAX_POOLED_SCRATCH_BYTES` and the calling query's
/// `projection_working_bytes` are returned; errors and cancellations simply
/// drop the borrowed scratch so it never lingers across queries. Pooling never
/// waives per-query admission: every DiskANN layer still reserves its full
/// `projection_working_bytes` before searching.
#[cfg(feature = "vector-search")]
#[derive(Clone, Default)]
pub(in crate::out_of_core) struct DiskAnnScratchPool(
    std::sync::Arc<
        std::sync::Mutex<Option<hawdb_vector_projection::diskann::DiskAnnSearchScratch>>,
    >,
);

#[cfg(feature = "vector-search")]
impl std::fmt::Debug for DiskAnnScratchPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskAnnScratchPool").finish()
    }
}

#[cfg(feature = "vector-search")]
impl DiskAnnScratchPool {
    pub(super) fn take(&self) -> hawdb_vector_projection::diskann::DiskAnnSearchScratch {
        self.0
            .try_lock()
            .ok()
            .and_then(|mut slot| slot.take())
            .unwrap_or_default()
    }

    pub(super) fn put_bounded(
        &self,
        mut scratch: hawdb_vector_projection::diskann::DiskAnnSearchScratch,
        max_working_bytes: usize,
    ) {
        let cap = MAX_POOLED_SCRATCH_BYTES.min(max_working_bytes);
        let bytes = scratch.allocated_bytes();
        if bytes == 0 || bytes > cap {
            scratch.release();
            return;
        }
        if let Ok(mut slot) = self.0.try_lock()
            && slot.is_none()
        {
            *slot = Some(scratch);
        } else {
            scratch.release();
        }
    }

    #[cfg(test)]
    pub(super) fn pooled_bytes(&self) -> usize {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map_or(
                0,
                hawdb_vector_projection::diskann::DiskAnnSearchScratch::allocated_bytes,
            )
    }
}

/// The option that binds the RaBitQ scan working set, which is the smaller of
/// the reader's configured cap and the per-query execution admission.
#[cfg(feature = "vector-search")]
pub(super) fn vector_working_bytes_option(
    configured_max_bytes: usize,
    execution_max_bytes: usize,
) -> hawdb_core::ResourceBudgetOption {
    if execution_max_bytes < configured_max_bytes {
        hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes
    } else {
        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxVectorSearchWorkingBytes
    }
}

/// A RaBitQ candidate scan whose working set exceeds its byte budget. This is
/// a resource refusal: `Preferred` mode falls back to exact scoring on it.
#[cfg(feature = "vector-search")]
pub(super) fn rabitq_working_budget_refusal(
    required: u64,
    available: u64,
    budget_option: hawdb_core::ResourceBudgetOption,
    message: String,
) -> HawDBError {
    ResourceBudgetError {
        resource: ResourceBudgetKind::MemoryBytes,
        scope: ResourceBudgetScope::Operator,
        owner: "RaBitQ candidate scan".into(),
        memory_class: None,
        requested: required,
        used: 0,
        budget: available,
        budget_option,
        message,
        retryable: false,
    }
    .into()
}

#[cfg(feature = "vector-search")]
#[derive(Debug)]
enum RabitqScanError {
    Budget(HawDBError),
    Failure(HawDBError),
}

#[cfg(feature = "vector-search")]
impl RabitqScanError {
    fn budget(required: u64, available: u64, message: String) -> Self {
        Self::working_budget(
            required,
            available,
            hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxVectorSearchWorkingBytes,
            message,
        )
    }

    /// A working-set refusal naming the option that bound `available`.
    fn working_budget(
        required: u64,
        available: u64,
        budget_option: hawdb_core::ResourceBudgetOption,
        message: String,
    ) -> Self {
        Self::Budget(rabitq_working_budget_refusal(
            required,
            available,
            budget_option,
            message,
        ))
    }

    fn into_error(self) -> HawDBError {
        match self {
            Self::Budget(error) | Self::Failure(error) => error,
        }
    }

    fn projection(error: hawdb_vector_projection::ProjectionError) -> Self {
        match error {
            hawdb_vector_projection::ProjectionError::ResourceBudgetExceeded {
                required,
                available,
            } => Self::budget(required as u64, available as u64, error.to_string()),
            _ => match vector_projection_error(error) {
                error @ HawDBError::FileDescriptors(_) => Self::Budget(error),
                error => Self::Failure(error),
            },
        }
    }
}

#[cfg(feature = "vector-search")]
impl From<HawDBError> for RabitqScanError {
    fn from(error: HawDBError) -> Self {
        Self::Failure(error)
    }
}

#[cfg(feature = "vector-search")]
type RabitqResult<T> = std::result::Result<T, RabitqScanError>;

#[cfg(feature = "vector-search")]
pub(super) fn candidate_working_bytes(limit: usize) -> Result<usize> {
    let entry_bytes = std::mem::size_of::<LayeredProjectionHit>() * 2
        + std::mem::size_of::<hawdb_vector_projection::ProjectionHit>() * 2;
    limit
        .checked_mul(entry_bytes)
        .ok_or_else(|| HawDBError::Storage("search RaBitQ candidate size overflow".into()))
}

pub(super) fn admitted_score_entries(configured_max_entries: usize, working_bytes: usize) -> usize {
    configured_max_entries.min(working_bytes / VECTOR_SCORE_ENTRY_WORKING_BYTES)
}

/// The option that bounds [`admitted_score_entries`].
pub(super) fn admitted_score_entries_option(
    configured_max_entries: usize,
    working_bytes: usize,
) -> hawdb_core::ResourceBudgetOption {
    if working_bytes / VECTOR_SCORE_ENTRY_WORKING_BYTES < configured_max_entries {
        hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes
    } else {
        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxScoreEntries
    }
}

#[cfg(feature = "vector-search")]
const INLINE_LOGICAL_ID_BYTES: usize = 22;

/// Compact optional logical document ID sized identically to `Option<String>`
/// (24 bytes on 64-bit targets): stores IDs up to 22 bytes inline without a
/// heap allocation while keeping `String` buffer reuse via `Box<String>` for
/// longer IDs.
#[cfg(feature = "vector-search")]
#[derive(Debug)]
enum OptionalLogicalId {
    None,
    Inline {
        len: u8,
        bytes: [u8; INLINE_LOGICAL_ID_BYTES],
    },
    // Keep OptionalLogicalId at 24 bytes (matching Option<String>) while preserving
    // String capacity reuse for IDs longer than INLINE_LOGICAL_ID_BYTES.
    #[allow(clippy::box_collection)]
    Heap(Box<String>),
}

#[cfg(all(feature = "vector-search", target_pointer_width = "64"))]
const _: () =
    assert!(std::mem::size_of::<OptionalLogicalId>() == std::mem::size_of::<Option<String>>());

#[cfg(feature = "vector-search")]
impl OptionalLogicalId {
    fn from_str(id: &str) -> Self {
        if id.len() <= INLINE_LOGICAL_ID_BYTES {
            let mut bytes = [0u8; INLINE_LOGICAL_ID_BYTES];
            bytes[..id.len()].copy_from_slice(id.as_bytes());
            Self::Inline {
                len: id.len() as u8,
                bytes,
            }
        } else {
            Self::Heap(Box::new(id.to_owned()))
        }
    }

    fn is_some(&self) -> bool {
        !matches!(self, Self::None)
    }

    fn as_deref(&self) -> Option<&str> {
        match self {
            Self::None => None,
            Self::Inline { len, bytes } => Some(
                std::str::from_utf8(&bytes[..*len as usize])
                    .expect("valid inline UTF-8 logical ID"),
            ),
            Self::Heap(value) => Some(value.as_str()),
        }
    }

    fn take(&mut self) -> Self {
        std::mem::replace(self, Self::None)
    }

    /// Tracked byte footprint matching `String::capacity()` for heap IDs and
    /// exact byte length for inline IDs.
    fn capacity(&self) -> usize {
        match self {
            Self::None => 0,
            Self::Inline { len, .. } => *len as usize,
            Self::Heap(value) => value.capacity(),
        }
    }
}

#[cfg(feature = "vector-search")]
impl PartialEq for OptionalLogicalId {
    fn eq(&self, other: &Self) -> bool {
        self.as_deref() == other.as_deref()
    }
}

#[cfg(feature = "vector-search")]
impl Eq for OptionalLogicalId {}

#[cfg(feature = "vector-search")]
impl PartialOrd for OptionalLogicalId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(feature = "vector-search")]
impl Ord for OptionalLogicalId {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_deref().cmp(&other.as_deref())
    }
}

#[cfg(feature = "vector-search")]
impl From<&str> for OptionalLogicalId {
    fn from(value: &str) -> Self {
        Self::from_str(value)
    }
}

#[cfg(feature = "vector-search")]
#[derive(Debug)]
struct LayeredProjectionHit {
    layer: usize,
    ordinal: u64,
    score: f64,
    logical_id: OptionalLogicalId,
}

#[cfg(feature = "vector-search")]
impl PartialEq for LayeredProjectionHit {
    fn eq(&self, other: &Self) -> bool {
        self.layer == other.layer
            && self.ordinal == other.ordinal
            && self.score.to_bits() == other.score.to_bits()
            && self.logical_id == other.logical_id
    }
}

#[cfg(feature = "vector-search")]
impl Eq for LayeredProjectionHit {}

#[cfg(feature = "vector-search")]
impl PartialOrd for LayeredProjectionHit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(feature = "vector-search")]
impl Ord for LayeredProjectionHit {
    fn cmp(&self, other: &Self) -> Ordering {
        self.score
            .total_cmp(&other.score)
            .then_with(|| other.logical_id.cmp(&self.logical_id))
            .then_with(|| other.layer.cmp(&self.layer))
            .then_with(|| other.ordinal.cmp(&self.ordinal))
    }
}

#[cfg(feature = "vector-search")]
struct BoundedLayeredProjectionHits {
    limit: usize,
    heap: BinaryHeap<Reverse<LayeredProjectionHit>>,
    logical_id_bytes: usize,
    max_logical_id_bytes: usize,
    id_memory: Option<QueryMemoryLease>,
}

#[cfg(feature = "vector-search")]
impl BoundedLayeredProjectionHits {
    fn new(limit: usize, max_logical_id_bytes: usize) -> Self {
        Self {
            limit,
            heap: BinaryHeap::with_capacity(limit),
            logical_id_bytes: 0,
            max_logical_id_bytes,
            id_memory: None,
        }
    }

    fn would_admit(&self, layer: usize, ordinal: u64, score: f64, logical_id: &str) -> bool {
        if self.limit == 0 {
            return false;
        }
        if self.heap.len() < self.limit {
            return true;
        }
        let Reverse(worst) = self.heap.peek().expect("a full nonempty heap has a root");
        score
            .total_cmp(&worst.score)
            .then_with(|| worst.logical_id.as_deref().cmp(&Some(logical_id)))
            .then_with(|| worst.layer.cmp(&layer))
            .then_with(|| worst.ordinal.cmp(&ordinal))
            .is_gt()
    }

    fn push(&mut self, candidate: LayeredProjectionHit) -> RabitqResult<()> {
        if self.limit == 0 {
            return Ok(());
        }
        let evicted_bytes = if self.heap.len() == self.limit {
            let Reverse(worst) = self.heap.peek().expect("a full nonempty heap has a root");
            if candidate.cmp(worst).is_le() {
                return Ok(());
            }
            worst.logical_id.capacity()
        } else {
            0
        };
        let required = self
            .logical_id_bytes
            .checked_sub(evicted_bytes)
            .and_then(|bytes| bytes.checked_add(candidate.logical_id.capacity()))
            .ok_or_else(|| {
                HawDBError::Storage("search RaBitQ logical candidate ID size overflow".into())
            })?;
        if required > self.max_logical_id_bytes {
            return Err(RabitqScanError::budget(
                required as u64,
                self.max_logical_id_bytes as u64,
                "search RaBitQ logical candidate IDs exceed the working budget".into(),
            ));
        }
        let incoming_bytes = candidate.logical_id.capacity();
        if let Some(memory) = &mut self.id_memory {
            memory.grow(incoming_bytes)?;
        }
        if self.heap.len() == self.limit {
            self.heap.pop();
            if let Some(memory) = &mut self.id_memory {
                memory.shrink(evicted_bytes);
            }
        }
        self.heap.push(Reverse(candidate));
        self.logical_id_bytes = required;
        Ok(())
    }

    fn push_borrowed_id(
        &mut self,
        layer: usize,
        ordinal: u64,
        score: f64,
        logical_id: &str,
        query: Option<QueryContext<'_>>,
    ) -> RabitqResult<()> {
        if self.limit == 0 {
            return Ok(());
        }
        if self.heap.len() == self.limit {
            let mut worst = self
                .heap
                .peek_mut()
                .expect("a full nonempty heap has a root");
            let order = score
                .total_cmp(&worst.0.score)
                .then_with(|| worst.0.logical_id.as_deref().cmp(&Some(logical_id)))
                .then_with(|| worst.0.layer.cmp(&layer))
                .then_with(|| worst.0.ordinal.cmp(&ordinal));
            if order.is_le() {
                return Ok(());
            }
            let mut reused = worst.0.logical_id.take();
            if reused.is_some() {
                let evicted_bytes = reused.capacity();
                if logical_id.len() <= evicted_bytes {
                    let shrunk = match &mut reused {
                        OptionalLogicalId::None => unreachable!("checked reused is_some"),
                        OptionalLogicalId::Inline { len, bytes } => {
                            let prev = *len as usize;
                            bytes[..logical_id.len()].copy_from_slice(logical_id.as_bytes());
                            *len = logical_id.len() as u8;
                            prev - logical_id.len()
                        }
                        OptionalLogicalId::Heap(buf) => {
                            buf.clear();
                            buf.push_str(logical_id);
                            debug_assert_eq!(buf.capacity(), evicted_bytes);
                            0
                        }
                    };
                    if shrunk > 0 {
                        self.logical_id_bytes = self
                            .logical_id_bytes
                            .checked_sub(shrunk)
                            .expect("tracked logical ID bytes cover evicted inline ID");
                        if let Some(memory) = &mut self.id_memory {
                            memory.shrink(shrunk);
                        }
                    }
                    worst.0 = LayeredProjectionHit {
                        layer,
                        ordinal,
                        score,
                        logical_id: reused,
                    };
                    return Ok(());
                }
                let required = self
                    .logical_id_bytes
                    .checked_sub(evicted_bytes)
                    .and_then(|bytes| bytes.checked_add(logical_id.len()))
                    .ok_or_else(|| {
                        HawDBError::Storage(
                            "search RaBitQ logical candidate ID size overflow".into(),
                        )
                    })?;
                if required > self.max_logical_id_bytes {
                    worst.0.logical_id = reused;
                    return Err(RabitqScanError::budget(
                        required as u64,
                        self.max_logical_id_bytes as u64,
                        "search RaBitQ logical candidate IDs exceed the working budget".into(),
                    ));
                }
                let _copy_memory = match query.map(|query| query.memory.reserve(logical_id.len())) {
                    Some(Ok(lease)) => Some(lease),
                    Some(Err(error)) => {
                        worst.0.logical_id = reused;
                        return Err(error.into());
                    }
                    None => None,
                };
                if let Some(memory) = &mut self.id_memory
                    && let Err(error) = memory.grow(logical_id.len())
                {
                    worst.0.logical_id = reused;
                    return Err(error.into());
                }
                drop(reused);
                if let Some(memory) = &mut self.id_memory {
                    memory.shrink(evicted_bytes);
                }
                let owned = OptionalLogicalId::from_str(logical_id);
                debug_assert_eq!(owned.capacity(), logical_id.len());
                worst.0 = LayeredProjectionHit {
                    layer,
                    ordinal,
                    score,
                    logical_id: owned,
                };
                self.logical_id_bytes = required;
                return Ok(());
            }
            drop(worst);
        }
        let _copy_memory = query
            .map(|query| query.memory.reserve(logical_id.len()))
            .transpose()?;
        self.push(LayeredProjectionHit {
            layer,
            ordinal,
            score,
            logical_id: OptionalLogicalId::from_str(logical_id),
        })
    }

    fn into_unsorted_vec(self) -> (Vec<LayeredProjectionHit>, Option<QueryMemoryLease>) {
        let hits = self
            .heap
            .into_iter()
            .map(|Reverse(hit)| hit)
            .collect::<Vec<_>>();
        (hits, self.id_memory)
    }

    #[cfg(test)]
    fn finish(self) -> (Vec<LayeredProjectionHit>, Option<QueryMemoryLease>) {
        let (mut hits, id_memory) = self.into_unsorted_vec();
        hits.sort_by(|left, right| right.cmp(left));
        (hits, id_memory)
    }
}

#[cfg(test)]
thread_local! {
    /// `(layer, result bound)` passed to each searched projection layer.
    pub(super) static RESULT_BOUNDS: std::cell::RefCell<Vec<(usize, Option<f64>)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Distances of the nearest results that earlier layers returned, at most as
/// many as the query keeps. Layers are visited in order, so the bound that a
/// layer receives is deterministic.
///
/// The distances fit the second layered representation of the candidate
/// envelope, which is not materialized before `BoundedLayeredProjectionHits`
/// is finished. The `8 * limit` bytes here are therefore covered by the
/// `candidate_working_bytes` reservation; this vector is dropped before the
/// second representation is materialized.
#[cfg(feature = "vector-search")]
struct NearestDistances {
    limit: usize,
    ascending: Vec<f64>,
}

#[cfg(feature = "vector-search")]
impl NearestDistances {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            ascending: Vec::with_capacity(limit),
        }
    }

    fn extend(&mut self, distances: impl IntoIterator<Item = f64>) {
        for distance in distances {
            let position = self.ascending.partition_point(|kept| *kept <= distance);
            if position == self.limit {
                continue;
            }
            if self.ascending.len() == self.limit {
                self.ascending.pop();
            }
            self.ascending.insert(position, distance);
        }
    }

    /// The worst kept distance, once the query could fill its result from them.
    fn bound(&self) -> Option<f64> {
        (self.ascending.len() == self.limit)
            .then(|| self.ascending.last().copied())
            .flatten()
    }
}

#[cfg(feature = "vector-search")]
#[derive(Clone, Copy)]
pub(super) struct RerankPolicy<'a> {
    pub(super) candidate_limit: usize,
    /// The projection's own metric; every final score uses it.
    pub(super) metric: hawdb_core::VectorDistance,
    pub(super) score: RerankScore,
    pub(super) query: Option<QueryContext<'a>>,
    pub(super) overlay: Option<&'a SearchOutOfCoreDeltaOverlay>,
    pub(super) allowed_overlay_ids: Option<&'a [String]>,
    pub(super) predicates: Option<&'a SearchPredicateSet>,
    pub(super) typed_predicates: Option<&'a hawdb_optimizer_predicate::TypedSearchPredicateSet>,
}

/// How exact reranked distances are reported. The shared collector maximizes.
#[cfg(feature = "vector-search")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RerankScore {
    /// Ordinary Search relevance in [0, 1]; see `VectorRelevanceQuery`.
    Relevance,
    /// Negated mathematical distance for schema-bound index results, which
    /// expose the distance itself.
    NegatedDistance,
}

#[derive(Debug)]
pub(super) struct VectorScoreScan {
    pub(super) scores: BTreeMap<String, f64>,
    pub(super) matching_count: usize,
    pub(super) vector_document_count: usize,
    pub(super) segment_scan_count: usize,
    pub(super) backend: String,
    pub(super) candidate_score_source: String,
    pub(super) generated_candidate_count: usize,
    pub(super) candidate_scan_rounds: usize,
    pub(super) reranked_candidate_count: usize,
    pub(super) candidate_scan_kernel: Option<String>,
    pub(super) candidate_scan_worker_count: usize,
    pub(super) candidate_scan_segment_count: usize,
    pub(super) candidate_scan_scanned_segment_count: usize,
    pub(super) candidate_scan_scored_document_count: usize,
    pub(super) candidate_scan_filtered_document_count: usize,
    pub(super) candidate_scan_scanned_block_count: usize,
    pub(super) candidate_scan_skipped_block_count: usize,
    pub(super) candidate_scan_adaptive_exact_scan_count: usize,
    pub(super) candidate_scan_payload_bytes_read: u64,
    pub(super) candidate_scan_admitted_working_bytes: usize,
    pub(super) fallback_reason_codes: Vec<SearchFallbackReasonCode>,
    pub(super) fallback_reasons: Vec<String>,
    pub(super) hybrid_plan_decision: Option<crate::HybridVectorPlanDecision>,
    pub(super) _memory: Option<QueryMemoryLease>,
}

impl Default for VectorScoreScan {
    fn default() -> Self {
        Self {
            scores: BTreeMap::new(),
            matching_count: 0,
            vector_document_count: 0,
            segment_scan_count: 0,
            backend: "scalar_vector_segment_scan".to_string(),
            candidate_score_source: "raw_vector".to_string(),
            generated_candidate_count: 0,
            candidate_scan_rounds: 0,
            reranked_candidate_count: 0,
            candidate_scan_kernel: None,
            candidate_scan_worker_count: 0,
            candidate_scan_segment_count: 0,
            candidate_scan_scanned_segment_count: 0,
            candidate_scan_scored_document_count: 0,
            candidate_scan_filtered_document_count: 0,
            candidate_scan_scanned_block_count: 0,
            candidate_scan_skipped_block_count: 0,
            candidate_scan_adaptive_exact_scan_count: 0,
            candidate_scan_payload_bytes_read: 0,
            candidate_scan_admitted_working_bytes: 0,
            fallback_reason_codes: Vec::new(),
            fallback_reasons: Vec::new(),
            hybrid_plan_decision: None,
            _memory: None,
        }
    }
}

pub(super) struct ScanOptions<'a> {
    pub(super) compressed: CompressedVectorSearchMode,
    pub(super) execution: super::VectorSearchExecutionOptions<'a>,
    #[cfg(feature = "vector-search")]
    pub(super) candidate_window: Option<usize>,
    pub(super) query: Option<QueryContext<'a>>,
    pub(super) overlay: Option<&'a SearchOutOfCoreDeltaOverlay>,
    pub(super) allowed_overlay_ids: Option<&'a [String]>,
    pub(super) predicates: &'a SearchPredicateSet,
    pub(super) typed_predicates: &'a hawdb_optimizer_predicate::TypedSearchPredicateSet,
}

impl SearchOutOfCoreReader {
    pub(super) fn default_compressed_vector_search_mode(&self) -> CompressedVectorSearchMode {
        #[cfg(feature = "vector-search")]
        if !self.segments.iter().any(|artifact| {
            Self::layer_has_vectors(artifact)
                && artifact
                    .rabitq_projection
                    .as_ref()
                    .is_some_and(|projection| projection.is_diskann())
        }) && self.segments.iter().any(|artifact| {
            Self::layer_has_vectors(artifact)
                && artifact
                    .rabitq_projection
                    .as_ref()
                    .is_some_and(|projection| !projection.is_diskann())
        }) {
            // An explicitly selected codec must be used or refused, rather
            // than silently serving an unbounded raw-vector scan.
            return CompressedVectorSearchMode::Required;
        }
        CompressedVectorSearchMode::Disabled
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn rank_exact_index_domain(
        &self,
        request: crate::VectorIndexQuery<'_>,
        query: QueryContext<'_>,
    ) -> Result<VectorScoreScan> {
        let domain = request.eligible.ok_or_else(|| {
            HawDBError::Semantic("exact vector search requires a complete eligible domain".into())
        })?;
        let mut collector = BoundedScoreCollector::with_context(
            Some(request.top_k.get()),
            self.config.max_score_entries.get(),
            hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxScoreEntries,
            Some(query),
        )?;
        for entry in domain.distances() {
            let (id, distance) = entry?;
            query.checkpoint()?;
            collector.push_borrowed(id, -distance)?;
        }
        let scores = collector.finish()?;
        Ok(VectorScoreScan {
            scores: scores.values,
            _memory: scores.memory,
            generated_candidate_count: domain.report().eligible_vectors,
            reranked_candidate_count: domain.report().scored_vectors,
            ..Default::default()
        })
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn scan_index_distances(
        &self,
        request: crate::VectorIndexQuery<'_>,
        candidates: &CandidateSet<'_>,
        query: QueryContext<'_>,
        metrics: &mut SearchOutOfCoreMetrics,
        release_mapped_pages: bool,
    ) -> Result<VectorScoreScan> {
        if self.segments.iter().all(|artifact| {
            artifact
                .layout
                .segments
                .iter()
                .all(|segment| segment.vectors.entry_count == 0)
        }) {
            return Ok(VectorScoreScan::default());
        }
        let working_bytes = self
            .config
            .max_vector_search_working_bytes
            .get()
            .min(query.memory.available_bytes());
        self.scan_rabitq_vector_scores(
            request.embedding,
            candidates,
            Some(request.top_k.get()),
            crate::VectorSearchExecutionOptions::bounded(
                NonZeroUsize::new(
                    self.config
                        .max_vector_search_parallelism
                        .get()
                        .min(query.task.admitted_parallelism().get()),
                )
                .expect("nonzero parallelism"),
                working_bytes,
                Some(query.task),
            )
            .with_release_mapped_pages(release_mapped_pages),
            metrics,
            RerankPolicy {
                candidate_limit: request.candidate_limit.get(),
                metric: request.descriptor.distance(),
                score: RerankScore::NegatedDistance,
                query: Some(query),
                overlay: None,
                allowed_overlay_ids: None,
                predicates: None,
                typed_predicates: None,
            },
        )
        .map_err(RabitqScanError::into_error)
    }

    pub(super) fn scan_vector_scores(
        &self,
        query_embedding: &[f32],
        candidate_set: &CandidateSet<'_>,
        retained_limit: Option<usize>,
        options: ScanOptions<'_>,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> Result<VectorScoreScan> {
        let vector_execution_options = options.execution;
        let task_context = vector_execution_options.task_context;
        checkpoint_vector_task(task_context)?;
        #[cfg(feature = "vector-search")]
        let metric = self.vector_metric()?;
        if vector_execution_options.exact
            && options.compressed != CompressedVectorSearchMode::Disabled
        {
            return Err(HawDBError::Semantic(
                "exact vector search cannot require a compressed candidate projection".into(),
            ));
        }
        #[cfg(feature = "vector-search")]
        let drops_raw = self.manifest.vector_quantization.drops_raw_vectors();
        #[cfg(not(feature = "vector-search"))]
        let drops_raw = false;
        #[cfg(feature = "vector-search")]
        if vector_execution_options.exact && drops_raw {
            return Err(HawDBError::Semantic(
                "exact vector search is unavailable on rabitq_4bit_only projections".into(),
            ));
        }

        // Evaluate the analytical hybrid vector cost model (#2963) before
        // choosing between exact prefilter, filtered DiskANN, and vector-first
        // batched membership probes.
        let total_vector_docs: usize = self
            .segments
            .iter()
            .map(|artifact| {
                artifact
                    .layout
                    .segments
                    .iter()
                    .map(|seg| seg.vectors.entry_count)
                    .fold(0usize, usize::saturating_add)
            })
            .fold(0usize, usize::saturating_add);
        let eligible_docs = (!candidate_set.is_unfiltered()).then(|| candidate_set.cardinality());
        #[cfg(feature = "vector-search")]
        let zero_query_vector = if metric == hawdb_core::VectorDistance::Cosine {
            let mut nonzero = false;
            for chunk in query_embedding.chunks(4096) {
                if nonzero {
                    break;
                }
                checkpoint_vector_task(task_context)?;
                if chunk.iter().any(|coordinate| *coordinate != 0.0) {
                    nonzero = true;
                    break;
                }
            }
            !nonzero
        } else {
            false
        };
        #[cfg(not(feature = "vector-search"))]
        let zero_query_vector = false;
        #[cfg(feature = "vector-search")]
        let diskann_available = options.compressed == CompressedVectorSearchMode::Disabled
            && self.vector_layers_use_diskann();
        #[cfg(not(feature = "vector-search"))]
        let diskann_available = false;
        #[cfg(feature = "vector-search")]
        let uses_external_direct_ordinals = self.segments.iter().all(|artifact| {
            !Self::layer_has_vectors(artifact)
                || artifact
                    .rabitq_projection
                    .as_ref()
                    .is_some_and(|projection| projection.is_diskann())
        });
        #[cfg(not(feature = "vector-search"))]
        let uses_external_direct_ordinals = false;
        #[cfg(feature = "vector-search")]
        let navigation_beam_for_cost =
            vector_execution_options
                .candidate_window()
                .unwrap_or_else(|| {
                    hawdb_vector_projection::diskann::DiskAnnSearchOptions::default()
                        .beam_width
                        .min(self.config.max_vector_candidates.get())
                });
        #[cfg(not(feature = "vector-search"))]
        let navigation_beam_for_cost = retained_limit.unwrap_or(1).max(1);
        let mut cost_input = crate::HybridVectorCostInput::new(
            total_vector_docs,
            query_embedding.len(),
            retained_limit.unwrap_or(1).max(1),
        );
        cost_input.eligible_docs = eligible_docs;
        cost_input.navigation_beam = navigation_beam_for_cost;
        cost_input.max_vector_candidates = self.config.max_vector_candidates.get();
        cost_input.max_working_bytes = self
            .config
            .max_vector_search_working_bytes
            .get()
            .min(vector_execution_options.max_working_bytes);
        cost_input.exact_requested = vector_execution_options.exact;
        cost_input.raw_vectors_available = !drops_raw;
        cost_input.diskann_available = diskann_available;
        cost_input.has_resumable_or_sufficient_source = diskann_available
            && !drops_raw
            && self.config.max_vector_candidates.get() >= retained_limit.unwrap_or(1).max(1);
        cost_input.uses_external_direct_ordinals = uses_external_direct_ordinals;
        cost_input.zero_query_vector = zero_query_vector;
        cost_input.plan_override = vector_execution_options.hybrid_plan_override();
        let plan_decision = match crate::plan_hybrid_vector_search(
            &cost_input,
            &crate::HybridVectorCostModel::default(),
        ) {
            Ok(decision) => Some(decision),
            Err(_)
                if vector_execution_options.hybrid_plan_override()
                    == crate::HybridVectorPlanOverride::Default
                    && drops_raw =>
            {
                // Pure quantized-only layers without raw vectors or a DiskANN
                // graph continue using the existing RaBitQ serving and
                // precision fail-closed guards in Default mode.
                None
            }
            Err(error) => return Err(HawDBError::Semantic(error.to_string())),
        };

        // When the caller enabled cost-based automatic selection or forced a
        // specific legal plan, execute the chosen physical strategy directly.
        if vector_execution_options.hybrid_plan_override()
            != crate::HybridVectorPlanOverride::Default
            && let Some(decision) = plan_decision.as_ref()
        {
            match decision.selected_plan {
                crate::HybridVectorPlanKind::ExactPrefilter => {
                    let mut scan = self.scan_scalar_vector_scores(
                        query_embedding,
                        candidate_set,
                        retained_limit,
                        vector_execution_options,
                        metrics,
                        options.query,
                        options.overlay,
                        options.allowed_overlay_ids,
                        options.predicates,
                        options.typed_predicates,
                    )?;
                    scan.hybrid_plan_decision = plan_decision;
                    return Ok(scan);
                }
                crate::HybridVectorPlanKind::VectorFirstBatchedMembership => {
                    #[cfg(feature = "vector-search")]
                    {
                        let mut scan = self
                            .scan_vector_first_batched_membership(
                                query_embedding,
                                candidate_set,
                                retained_limit,
                                decision,
                                &options,
                                metrics,
                            )
                            .map_err(RabitqScanError::into_error)?;
                        scan.hybrid_plan_decision = plan_decision;
                        return Ok(scan);
                    }
                    #[cfg(not(feature = "vector-search"))]
                    {
                        return Err(HawDBError::Semantic(
                            "vector-first batched membership requires the vector-search feature"
                                .into(),
                        ));
                    }
                }
                crate::HybridVectorPlanKind::FilteredDiskAnn | _ => {
                    // Fall through to the DiskANN path below and attach `plan_decision`.
                }
            }
        }

        #[cfg(feature = "vector-search")]
        if (options.compressed == CompressedVectorSearchMode::Disabled || drops_raw)
            && !vector_execution_options.exact
            && (self.vector_layers_use_diskann() || drops_raw)
        {
            if zero_query_vector {
                if drops_raw {
                    return Ok(VectorScoreScan {
                        hybrid_plan_decision: plan_decision,
                        ..VectorScoreScan::default()
                    });
                }
                // Ordinary Search historically treats undefined cosine scores
                // as absent. Schema-bound vector queries validate separately.
                let mut scan = self.scan_scalar_vector_scores(
                    query_embedding,
                    candidate_set,
                    retained_limit,
                    vector_execution_options,
                    metrics,
                    options.query,
                    options.overlay,
                    options.allowed_overlay_ids,
                    options.predicates,
                    options.typed_predicates,
                )?;
                scan.hybrid_plan_decision = plan_decision;
                return Ok(scan);
            }
            // A per-query window replaces the default navigation window; the
            // reader's candidate limit still applies below.
            let uses_f16_diskann = self.manifest.vector_quantization
                == crate::out_of_core::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ;
            let navigation_window =
                vector_execution_options
                    .candidate_window()
                    .unwrap_or_else(|| {
                        let default_beam = if uses_f16_diskann {
                            256usize
                        } else {
                            hawdb_vector_projection::diskann::DiskAnnSearchOptions::default()
                                .beam_width
                        };
                        default_beam.min(self.config.max_vector_candidates.get())
                    });
            let min_f16_rerank = if uses_f16_diskann {
                256.min(self.config.max_vector_candidates.get())
            } else {
                0
            };
            let base_candidate_limit = retained_limit
                .unwrap_or(1)
                .max(options.candidate_window.unwrap_or(0))
                .max(navigation_window)
                .max(min_f16_rerank);
            let overlay_headroom = options
                .overlay
                .map_or(0, SearchOutOfCoreDeltaOverlay::superseded_disk_count);
            let candidate_limit = base_candidate_limit.saturating_add(overlay_headroom).min(
                self.config
                    .max_vector_candidates
                    .get()
                    .max(base_candidate_limit),
            );
            let mut scan = self
                .scan_rabitq_vector_scores(
                    query_embedding,
                    candidate_set,
                    retained_limit,
                    vector_execution_options,
                    metrics,
                    RerankPolicy {
                        candidate_limit,
                        metric,
                        score: RerankScore::Relevance,
                        query: options.query,
                        overlay: options.overlay,
                        allowed_overlay_ids: options.allowed_overlay_ids,
                        predicates: Some(options.predicates),
                        typed_predicates: Some(options.typed_predicates),
                    },
                )
                .map_err(RabitqScanError::into_error)?;
            scan.hybrid_plan_decision = plan_decision;
            return Ok(scan);
        }
        match options.compressed {
            CompressedVectorSearchMode::Disabled => {
                #[cfg_attr(not(feature = "vector-search"), allow(unused_mut))]
                let mut scan = self.scan_scalar_vector_scores(
                    query_embedding,
                    candidate_set,
                    retained_limit,
                    vector_execution_options,
                    metrics,
                    options.query,
                    options.overlay,
                    options.allowed_overlay_ids,
                    options.predicates,
                    options.typed_predicates,
                )?;
                // A default (non-exact) query over vector layers without a
                // DiskANN graph is an exact scan; never leave that silent.
                #[cfg(feature = "vector-search")]
                if !vector_execution_options.exact && self.diskann_configured_but_graph_missing() {
                    scan.fallback_reason_codes
                        .push(SearchFallbackReasonCode::DiskAnnGraphUnavailable);
                    scan.fallback_reasons.push(
                        "one or more out-of-core vector layers have no DiskANN graph; used exact scalar vector segments"
                            .to_string(),
                    );
                }
                scan.hybrid_plan_decision = plan_decision;
                Ok(scan)
            }
            CompressedVectorSearchMode::Preferred => {
                #[cfg(feature = "vector-search")]
                if self.segments.iter().all(|artifact| {
                    !Self::layer_has_vectors(artifact)
                        || artifact
                            .rabitq_projection
                            .as_ref()
                            .is_some_and(|value| !value.is_diskann())
                }) {
                    match self.scan_rabitq_vector_scores(
                        query_embedding,
                        candidate_set,
                        retained_limit,
                        vector_execution_options,
                        metrics,
                        RerankPolicy {
                            candidate_limit: self.config.max_vector_candidates.get(),
                            metric,
                            score: RerankScore::Relevance,
                            query: options.query,
                            overlay: options.overlay,
                            allowed_overlay_ids: options.allowed_overlay_ids,
                            predicates: Some(options.predicates),
                            typed_predicates: Some(options.typed_predicates),
                        },
                    ) {
                        Ok(scan) => return Ok(scan),
                        Err(RabitqScanError::Failure(error)) => return Err(error),
                        Err(RabitqScanError::Budget(error)) => {
                            let mut scan = self.scan_scalar_vector_scores(
                                query_embedding,
                                candidate_set,
                                retained_limit,
                                vector_execution_options,
                                metrics,
                                options.query,
                                options.overlay,
                                options.allowed_overlay_ids,
                                options.predicates,
                                options.typed_predicates,
                            )?;
                            scan.fallback_reason_codes
                                .push(SearchFallbackReasonCode::CompressedVectorBudgetExceeded);
                            scan.fallback_reasons
                                .push(format!("{error}; used exact scalar vector segments"));
                            // Preserve a conservative admission receipt for the
                            // abandoned compressed attempt as well as its I/O.
                            scan.candidate_scan_admitted_working_bytes = self
                                .config
                                .max_vector_search_working_bytes
                                .get()
                                .min(vector_execution_options.max_working_bytes);
                            return Ok(scan);
                        }
                    }
                }
                let mut scan = self.scan_scalar_vector_scores(
                    query_embedding,
                    candidate_set,
                    retained_limit,
                    vector_execution_options,
                    metrics,
                    options.query,
                    options.overlay,
                    options.allowed_overlay_ids,
                    options.predicates,
                    options.typed_predicates,
                )?;
                scan.fallback_reason_codes
                    .push(SearchFallbackReasonCode::CompressedVectorProjectionUnavailable);
                scan.fallback_reasons.push(
                    "one or more out-of-core artifacts do not attach a RaBitQ projection; used exact scalar vector segments"
                        .to_string(),
                );
                Ok(scan)
            }
            CompressedVectorSearchMode::Required => {
                #[cfg(feature = "vector-search")]
                if self.segments.iter().all(|artifact| {
                    !Self::layer_has_vectors(artifact)
                        || artifact
                            .rabitq_projection
                            .as_ref()
                            .is_some_and(|value| !value.is_diskann())
                }) {
                    return self
                        .scan_rabitq_vector_scores(
                            query_embedding,
                            candidate_set,
                            retained_limit,
                            vector_execution_options,
                            metrics,
                            RerankPolicy {
                                candidate_limit: self.config.max_vector_candidates.get(),
                                metric,
                                score: RerankScore::Relevance,
                                query: options.query,
                                overlay: options.overlay,
                                allowed_overlay_ids: options.allowed_overlay_ids,
                                predicates: Some(options.predicates),
                                typed_predicates: Some(options.typed_predicates),
                            },
                        )
                        .map_err(RabitqScanError::into_error);
                }
                Err(HawDBError::Storage(
                    "out-of-core RaBitQ projection is required but unavailable for one or more artifacts"
                        .to_string(),
                ))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_scalar_vector_scores(
        &self,
        query_embedding: &[f32],
        candidate_set: &CandidateSet<'_>,
        retained_limit: Option<usize>,
        vector_execution_options: super::VectorSearchExecutionOptions<'_>,
        metrics: &mut SearchOutOfCoreMetrics,
        context: Option<QueryContext<'_>>,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        allowed_overlay_ids: Option<&[String]>,
        predicates: &SearchPredicateSet,
        typed_predicates: &hawdb_optimizer_predicate::TypedSearchPredicateSet,
    ) -> Result<VectorScoreScan> {
        let task_context = vector_execution_options.task_context;
        let metric = self.vector_metric()?;
        let max_scored_documents = admitted_score_entries(
            self.config.max_score_entries.get(),
            vector_execution_options.max_working_bytes,
        ) / 2;
        let entries_option = admitted_score_entries_option(
            self.config.max_score_entries.get(),
            vector_execution_options.max_working_bytes,
        );
        if max_scored_documents == 0 {
            return Err(super::score_entries_refusal(
                "search vector uniqueness check",
                1,
                0,
                0,
                entries_option,
                "search vector uniqueness check exceeds the admitted working memory".to_string(),
            ));
        }
        let mut collector = BoundedScoreCollector::with_context(
            retained_limit,
            max_scored_documents,
            entries_option,
            context,
        )?;
        let query_scorer = VectorRelevanceQuery::with_work(query_embedding, metric, || {
            context.map_or_else(
                || checkpoint_vector_task(task_context),
                |query| query.checkpoint(),
            )
        })?
        .with_scoring(self.vector_scoring());
        let mut vector_document_count = 0usize;
        let mut segment_scan_count = 0usize;
        // The uniqueness set's root node is funded with the set.
        let mut id_memory = context
            .map(|context| context.memory.reserve(ID_SET_ROOT_BYTES))
            .transpose()?;
        let mut scored_document_ids = BTreeSet::new();
        #[cfg(feature = "vector-search")]
        let mut direct_embedding = Vec::new();
        for (layer, artifact) in self.segments.iter().enumerate() {
            if candidate_set.layer_cardinality(layer) == 0 {
                continue;
            }
            // Fast path (#2963): when the query is filtered and the layer has a
            // DiskANN raw-vector mmap backing, read raw embeddings directly by
            // the eligible candidate block's stored `vector_ordinal` without
            // scanning the full vector segment head or probing `contains()`
            // across non-eligible rows.
            #[cfg(feature = "vector-search")]
            if !candidate_set.is_unfiltered()
                && !artifact.vector_quantization.drops_raw_vectors()
                && let Some(projection) = artifact
                    .rabitq_projection
                    .as_ref()
                    .filter(|projection| projection.is_diskann())
            {
                let active_segments = artifact
                    .descriptor
                    .segments
                    .iter()
                    .filter(|seg| candidate_set.segment_cardinality(layer, seg.segment_id) > 0)
                    .count();
                if active_segments == 0 {
                    continue;
                }
                segment_scan_count = segment_scan_count.saturating_add(active_segments);
                let mut vector_bytes_read = 0u64;
                let mut candidate_metrics = SearchOutOfCoreMetrics::default();
                candidate_set.visit_layer_entries(
                    layer,
                    task_context,
                    &mut candidate_metrics,
                    |id, vector_ordinal| {
                        let Some(ordinal) = vector_ordinal else {
                            return Ok(());
                        };
                        if overlay.is_some_and(|overlay| overlay.is_superseded(id))
                            || !self.visibility.is_visible(artifact.content_segment_id, id)
                        {
                            return Ok(());
                        }
                        let found = projection
                            .read_diskann_embedding(ordinal, &mut direct_embedding, task_context)
                            .expect("checked DiskANN projection")
                            .map_err(vector_projection_error)?;
                        if !found {
                            return Err(HawDBError::Storage(format!(
                                "search direct exact vector ordinal {ordinal} was not found in graph artifact"
                            )));
                        }
                        let embedding = direct_embedding.as_slice();
                        if embedding.len() != query_embedding.len() || embedding.is_empty() {
                            return Ok(());
                        }
                        if embedding.iter().any(|v| !v.is_finite()) {
                            return Err(HawDBError::Storage(format!(
                                "search direct exact vector ordinal {ordinal} contains non-finite value"
                            )));
                        }
                        if scored_document_ids.contains(id) {
                            return Err(HawDBError::Storage(format!(
                                "search out-of-core segment set has duplicate document {id}"
                            )));
                        }
                        if scored_document_ids.len() == max_scored_documents {
                            return Err(ResourceBudgetError {
                                resource: ResourceBudgetKind::MetadataEntries,
                                scope: ResourceBudgetScope::Operator,
                                owner: "search vector uniqueness check".into(),
                                memory_class: None,
                                requested: 1,
                                used: max_scored_documents as u64,
                                budget: max_scored_documents as u64,
                                budget_option: entries_option,
                                message: format!(
                                    "search vector uniqueness check requires more than {max_scored_documents} document ids"
                                ),
                                retryable: false,
                            }
                            .into());
                        }
                        if let Some(memory) = &mut id_memory {
                            memory.grow(add(ID_SET_ENTRY_BYTES, id.len())?)?;
                        }
                        scored_document_ids.insert(id.to_string());
                        vector_document_count = vector_document_count.saturating_add(1);
                        vector_bytes_read = vector_bytes_read.saturating_add(
                            (embedding.len() as u64)
                                .saturating_mul(std::mem::size_of::<f32>() as u64),
                        );
                        if let Some(score) = query_scorer.score(embedding)
                            && score > 0.0
                        {
                            if context.is_some() {
                                collector.push_borrowed(id, score)?;
                            } else {
                                collector.push(id.to_string(), score)?;
                            }
                        }
                        Ok(())
                    },
                )?;
                metrics.vector_bytes_read =
                    metrics.vector_bytes_read.saturating_add(vector_bytes_read);
                metrics.candidate_block_reads = metrics
                    .candidate_block_reads
                    .saturating_add(candidate_metrics.candidate_block_reads);
                metrics.candidate_bytes_read = metrics
                    .candidate_bytes_read
                    .saturating_add(candidate_metrics.candidate_bytes_read);
                continue;
            }
            for segment in &artifact.descriptor.segments {
                checkpoint_vector_task(task_context)?;
                if candidate_set.segment_cardinality(layer, segment.segment_id) == 0 {
                    continue;
                }
                segment_scan_count = segment_scan_count.saturating_add(1);
                let mut vector_bytes_read = 0u64;
                let mut candidate_metrics = SearchOutOfCoreMetrics::default();
                let score = |document: &super::SearchVectorDocument| {
                    let embedding = document.embedding.as_slice();
                    if embedding.len() != query_embedding.len() || embedding.is_empty() {
                        return Ok(());
                    }
                    if scored_document_ids.contains(&document.id) {
                        return Err(HawDBError::Storage(format!(
                            "search out-of-core segment set has duplicate document {}",
                            document.id
                        )));
                    }
                    if scored_document_ids.len() == max_scored_documents {
                        return Err(ResourceBudgetError {
                            resource: ResourceBudgetKind::MetadataEntries,
                            scope: ResourceBudgetScope::Operator,
                            owner: "search vector uniqueness check".into(),
                            memory_class: None,
                            requested: 1,
                            used: max_scored_documents as u64,
                            budget: max_scored_documents as u64,
                            budget_option: entries_option,
                            message: format!(
                                "search vector uniqueness check requires more than {max_scored_documents} document ids"
                            ),
                            retryable: false,
                        }
                        .into());
                    }
                    if let Some(memory) = &mut id_memory {
                        memory.grow(add(ID_SET_ENTRY_BYTES, document.id.len())?)?;
                    }
                    scored_document_ids.insert(document.id.clone());
                    vector_document_count = vector_document_count.saturating_add(1);
                    vector_bytes_read = vector_bytes_read.saturating_add(
                        (embedding.len() as u64).saturating_mul(std::mem::size_of::<f32>() as u64),
                    );
                    if let Some(score) = query_scorer.score(embedding)
                        && score > 0.0
                    {
                        if context.is_some() {
                            collector.push_borrowed(&document.id, score)?;
                        } else {
                            collector.push(document.id.clone(), score)?;
                        }
                    }
                    Ok(())
                };
                self.visit_vector_segment_by_id(
                    artifact,
                    segment,
                    metrics,
                    context,
                    |_, id| {
                        Ok(!overlay.is_some_and(|overlay| overlay.is_superseded(id))
                            && self.visibility.is_visible(artifact.content_segment_id, id)
                            && candidate_set.contains(id, &mut candidate_metrics)?)
                    },
                    score,
                )?;
                metrics.vector_bytes_read =
                    metrics.vector_bytes_read.saturating_add(vector_bytes_read);
                metrics.candidate_block_reads = metrics
                    .candidate_block_reads
                    .saturating_add(candidate_metrics.candidate_block_reads);
                metrics.candidate_bytes_read = metrics
                    .candidate_bytes_read
                    .saturating_add(candidate_metrics.candidate_bytes_read);
            }
        }
        if let Some(overlay) = overlay {
            overlay.score_vectors_into(
                query_embedding,
                metric,
                self.vector_scoring(),
                predicates,
                typed_predicates,
                allowed_overlay_ids,
                &mut collector,
                &mut vector_document_count,
                task_context,
            )?;
        }
        let matching_count = collector.matching_count;
        let scores = collector.finish()?;
        Ok(VectorScoreScan {
            scores: scores.values,
            _memory: scores.memory,
            matching_count,
            vector_document_count,
            segment_scan_count,
            generated_candidate_count: matching_count,
            candidate_scan_segment_count: segment_scan_count,
            candidate_scan_scanned_segment_count: segment_scan_count,
            candidate_scan_scored_document_count: matching_count,
            candidate_scan_payload_bytes_read: metrics.vector_bytes_read,
            ..VectorScoreScan::default()
        })
    }

    #[cfg(feature = "vector-search")]
    fn scan_rabitq_vector_scores(
        &self,
        query_embedding: &[f32],
        candidate_set: &CandidateSet<'_>,
        retained_limit: Option<usize>,
        vector_execution_options: super::VectorSearchExecutionOptions<'_>,
        metrics: &mut SearchOutOfCoreMetrics,
        policy: RerankPolicy<'_>,
    ) -> RabitqResult<VectorScoreScan> {
        self.require_compatible_rabitq_projections()?;
        struct ReleaseGuard<'a> {
            reader: &'a SearchOutOfCoreReader,
            enabled: bool,
        }
        impl Drop for ReleaseGuard<'_> {
            fn drop(&mut self) {
                if !self.enabled {
                    return;
                }
                for artifact in &self.reader.segments {
                    if let Some(projection) = artifact.rabitq_projection.as_ref() {
                        projection.release_pages();
                    }
                }
            }
        }
        let _release_guard = ReleaseGuard {
            reader: self,
            enabled: self.config.release_mapped_pages_after_search
                || vector_execution_options.releases_mapped_pages(),
        };
        let task_context = vector_execution_options.task_context;
        checkpoint_vector_task(task_context)?;
        let minimum_candidates = retained_limit.unwrap_or(1).max(1);
        if minimum_candidates > self.config.max_vector_candidates.get() {
            return Err(RabitqScanError::Budget(
                hawdb_core::ResourceBudgetError {
                    resource: hawdb_core::ResourceBudgetKind::MetadataEntries,
                    scope: hawdb_core::ResourceBudgetScope::Operator,
                    owner: "RaBitQ candidate window".into(),
                    memory_class: None,
                    requested: minimum_candidates as u64,
                    used: 0,
                    budget: self.config.max_vector_candidates.get() as u64,
                    budget_option:
                        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxVectorCandidates,
                    message: "vector rank window exceeds the candidate limit".into(),
                    retryable: false,
                }
                .into(),
            ));
        }
        if let Some(window) = vector_execution_options
            .candidate_window()
            .filter(|window| *window > self.config.max_vector_candidates.get())
        {
            return Err(RabitqScanError::Budget(
                hawdb_core::ResourceBudgetError {
                    resource: hawdb_core::ResourceBudgetKind::MetadataEntries,
                    scope: hawdb_core::ResourceBudgetScope::Operator,
                    owner: "vector candidate window".into(),
                    memory_class: None,
                    requested: window as u64,
                    used: 0,
                    budget: self.config.max_vector_candidates.get() as u64,
                    budget_option:
                        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxVectorCandidates,
                    message: format!(
                        "per-query vector candidate window {window} exceeds \
                         SearchOutOfCoreConfig.max_vector_candidates {}",
                        self.config.max_vector_candidates
                    ),
                    retryable: false,
                }
                .into(),
            ));
        }
        let candidate_limit = policy.candidate_limit;
        if candidate_limit < minimum_candidates
            || candidate_limit > self.config.max_vector_candidates.get()
        {
            return Err(HawDBError::Semantic(
                "vector candidate limit must cover top-k and fit the configured candidate limit"
                    .into(),
            )
            .into());
        }
        let total_working_bytes = self
            .config
            .max_vector_search_working_bytes
            .get()
            .min(vector_execution_options.max_working_bytes);
        let working_budget_option = vector_working_bytes_option(
            self.config.max_vector_search_working_bytes.get(),
            vector_execution_options.max_working_bytes,
        );
        // The projection can return one local top-k while the global heap is
        // retained. Sorting the heap also transiently materializes a second
        // layered vector, so reserve both representations before dispatch.
        let selected_candidate_bytes = candidate_working_bytes(candidate_limit)?;
        let _candidate_memory = policy
            .query
            .map(|query| query.memory.reserve(selected_candidate_bytes))
            .transpose()?;
        let scan_working_bytes = total_working_bytes
            .checked_sub(selected_candidate_bytes)
            .ok_or_else(|| {
                RabitqScanError::working_budget(selected_candidate_bytes as u64, total_working_bytes as u64, working_budget_option, format!(
                    "search RaBitQ retained candidates require {selected_candidate_bytes} bytes, exceeding {total_working_bytes}"
                ))
            })?;
        let mut selected = BoundedLayeredProjectionHits::new(candidate_limit, scan_working_bytes);
        selected.id_memory = policy
            .query
            .map(|query| query.memory.reserve(0))
            .transpose()?;
        // The minimum candidate count is admitted above; more than one graph is
        // needed before a bound can help, and an unlimited result has none.
        let mut result_distances = retained_limit
            .filter(|limit| *limit != 0 && self.segments.len() > 1)
            // A pure RaBitQ generation never contributes a distance. Mixed
            // generations still pass the bound to their DiskANN layers.
            .filter(|_| {
                self.segments.iter().any(|artifact| {
                    artifact
                        .rabitq_projection
                        .as_ref()
                        .is_some_and(|projection| projection.is_diskann())
                })
            })
            .map(|limit| {
                NearestDistances::new(
                    limit
                        .saturating_add(
                            policy
                                .overlay
                                .map_or(0, SearchOutOfCoreDeltaOverlay::superseded_disk_count),
                        )
                        .min(self.config.max_vector_candidates.get().max(limit)),
                )
            });
        let mut vector_document_count = 0usize;
        let mut generated_candidate_count = 0usize;
        let mut candidate_scan_worker_count = 0usize;
        let mut candidate_scan_segment_count = 0usize;
        let mut candidate_scan_scanned_segment_count = 0usize;
        let mut candidate_scan_scored_document_count = 0usize;
        let mut candidate_scan_filtered_document_count = 0usize;
        let mut candidate_scan_scanned_block_count = 0usize;
        let mut candidate_scan_skipped_block_count = 0usize;
        let mut candidate_scan_adaptive_exact_scan_count = 0usize;
        let mut candidate_scan_payload_bytes_read = 0u64;
        let mut candidate_scan_admitted_working_bytes = 0usize;
        let mut candidate_scan_kernel = None;
        let mut diskann_scratch = self.diskann_scratch_pool.take();
        let mut diskann_scratch_memory = None;
        let mut diskann_pool_cap: Option<usize> = None;

        // An unfiltered candidate set over a generation with retractions was
        // chosen because every layer's graph can exclude them itself.
        let hidden = (candidate_set.is_unfiltered() && !self.visibility.is_empty())
            .then(|| self.hidden_vectors(metrics, policy.query))
            .transpose()?;

        for (layer, artifact) in self.segments.iter().enumerate() {
            checkpoint_vector_task(task_context)?;
            if !Self::layer_has_vectors(artifact) {
                continue;
            }
            let projection = artifact.rabitq_projection.as_ref().ok_or_else(|| {
                HawDBError::Storage(format!(
                    "search out-of-core layer {layer} has no RaBitQ projection"
                ))
            })?;
            let layer_working_bytes = scan_working_bytes
                .checked_sub(selected.logical_id_bytes)
                .ok_or_else(|| {
                    HawDBError::Storage(
                        "search RaBitQ logical candidate ID budget underflow".into(),
                    )
                })?;
            let allowlist_required = candidate_set.vector_allowlist_working_bytes(layer)?;
            if allowlist_required > layer_working_bytes as u64 {
                return Err(RabitqScanError::working_budget(
                    allowlist_required,
                    layer_working_bytes as u64,
                    working_budget_option,
                    format!("search vector candidate allowlist and block require {allowlist_required} bytes, exceeding {layer_working_bytes}"),
                ));
            }
            let _allowlist_memory = policy
                .query
                .map(|query| {
                    query
                        .memory
                        .reserve(usize::try_from(allowlist_required).map_err(|_| {
                            HawDBError::Execution("vector allowlist admission overflows".into())
                        })?)
                })
                .transpose()?;
            let allowlist = candidate_set.vector_ordinals_for_layer(
                layer,
                layer_working_bytes as u64,
                working_budget_option,
                task_context,
                metrics,
            )?;
            let allowlist_bytes = allowlist.as_ref().map_or(0usize, |ids| {
                ids.capacity().saturating_mul(std::mem::size_of::<u64>())
            });
            let projection_working_bytes = layer_working_bytes
                .checked_sub(allowlist_bytes)
                .ok_or_else(|| {
                    RabitqScanError::working_budget(allowlist_bytes as u64, layer_working_bytes as u64, working_budget_option, format!(
                        "search vector layer {layer} allowlist requires {allowlist_bytes} bytes, exceeding {scan_working_bytes}"
                    ))
                })?;
            let projection_working_bytes = policy.query.map_or(projection_working_bytes, |query| {
                projection_working_bytes.min(query.memory.available_bytes())
            });
            if projection_working_bytes == 0 {
                return Err(RabitqScanError::budget(
                    1,
                    0,
                    "search RaBitQ scan has no remaining working budget".into(),
                ));
            }
            let max_parallelism = if self.manifest.vector_quantization.is_default() {
                self.config
                    .max_vector_search_parallelism
                    .get()
                    .min(vector_execution_options.max_parallelism.get())
            } else {
                1
            };
            let mut search_options = hawdb_vector_projection::ProjectionSearchOptions::new()
                .with_max_parallelism(
                    NonZeroUsize::new(max_parallelism)
                        .expect("out-of-core vector parallelism is non-zero"),
                )
                .with_max_working_bytes(projection_working_bytes)
                .with_kernel(vector_execution_options.kernel.projection_preference());
            if let Some(allowlist) = allowlist.as_deref() {
                search_options = search_options.with_allowed_ids(allowlist);
            }
            if let Some(task_context) = task_context {
                search_options = search_options.with_task_context(task_context);
            }
            if diskann_scratch.allocated_bytes() > projection_working_bytes {
                diskann_scratch.release();
                drop(diskann_scratch_memory.take());
            }
            drop(diskann_scratch_memory.take());
            let projection_memory = policy
                .query
                .map(|query| query.memory.reserve(projection_working_bytes))
                .transpose()?;
            let output = projection
                .search(
                    query_embedding,
                    candidate_limit.min(projection.manifest().document_count.max(1)),
                    search_options,
                    GraphWalk {
                        navigation_beam: vector_execution_options.navigation_beam(
                            candidate_limit.min(projection.manifest().document_count.max(1)),
                        ),
                        result_bound: {
                            let bound = result_distances.as_ref().and_then(NearestDistances::bound);
                            #[cfg(test)]
                            RESULT_BOUNDS.with_borrow_mut(|bounds| bounds.push((layer, bound)));
                            bound
                        },
                        retracted: hidden.and_then(|hidden| hidden.retracted(layer)),
                    },
                    &mut diskann_scratch,
                )
                .map_err(RabitqScanError::projection)?;
            let has_later_vector_layer = self.segments[layer + 1..]
                .iter()
                .any(Self::layer_has_vectors);
            if projection.is_diskann() && diskann_scratch.allocated_bytes() > 0 {
                diskann_pool_cap =
                    Some(diskann_pool_cap.map_or(projection_working_bytes, |prev| {
                        prev.min(projection_working_bytes)
                    }));
            }
            if has_later_vector_layer && diskann_scratch.allocated_bytes() > 0 {
                let retain_bytes = diskann_scratch.allocated_bytes();
                diskann_scratch_memory = match policy.query {
                    Some(query) => match query.memory.reserve(retain_bytes) {
                        Ok(lease) => Some(lease),
                        Err(_) => {
                            diskann_scratch.release();
                            diskann_pool_cap = None;
                            None
                        }
                    },
                    None => None,
                };
            } else if !has_later_vector_layer
                && diskann_scratch.allocated_bytes()
                    > MAX_POOLED_SCRATCH_BYTES.min(projection_working_bytes)
            {
                diskann_scratch.release();
                diskann_pool_cap = None;
            }
            // Returned hits are covered by the separately retained candidate
            // envelope; scratch is released before metadata/raw hydration.
            drop(projection_memory);
            let projection_report = output.report;
            metrics.rabitq_payload_bytes_read = metrics
                .rabitq_payload_bytes_read
                .saturating_add(projection_report.payload_bytes_read);
            vector_document_count =
                vector_document_count.saturating_add(allowlist.as_ref().map_or_else(
                    || {
                        projection
                            .manifest()
                            .document_count
                            .saturating_sub(hidden.map_or(0, |hidden| hidden.hidden(layer)))
                    },
                    |ids| ids.len(),
                ));
            generated_candidate_count =
                generated_candidate_count.saturating_add(projection_report.candidate_count);
            candidate_scan_worker_count =
                candidate_scan_worker_count.saturating_add(projection_report.worker_count);
            candidate_scan_segment_count =
                candidate_scan_segment_count.saturating_add(projection_report.segment_count);
            candidate_scan_scanned_segment_count = candidate_scan_scanned_segment_count
                .saturating_add(projection_report.scanned_segment_count);
            candidate_scan_scored_document_count = candidate_scan_scored_document_count
                .saturating_add(projection_report.scored_document_count);
            candidate_scan_filtered_document_count = candidate_scan_filtered_document_count
                .saturating_add(projection_report.filtered_document_count);
            candidate_scan_scanned_block_count = candidate_scan_scanned_block_count
                .saturating_add(projection_report.scanned_block_count);
            candidate_scan_skipped_block_count = candidate_scan_skipped_block_count
                .saturating_add(projection_report.skipped_block_count);
            candidate_scan_adaptive_exact_scan_count = candidate_scan_adaptive_exact_scan_count
                .saturating_add(projection_report.adaptive_exact_scan_count);
            candidate_scan_payload_bytes_read = candidate_scan_payload_bytes_read
                .saturating_add(projection_report.payload_bytes_read);
            candidate_scan_admitted_working_bytes = candidate_scan_admitted_working_bytes.max(
                projection_report
                    .admitted_working_bytes
                    .saturating_add(allowlist_bytes)
                    .saturating_add(selected.logical_id_bytes),
            );
            candidate_scan_kernel
                .get_or_insert_with(|| projection_report.kernel.as_str().to_string());
            drop(allowlist);
            let mut hits = output.hits;
            if self.visibility.is_empty() {
                for hit in &hits {
                    selected.push(LayeredProjectionHit {
                        layer,
                        ordinal: hit.id,
                        score: hit.score,
                        logical_id: OptionalLogicalId::None,
                    })?;
                }
            } else {
                self.retain_logical_projection_hits(
                    layer,
                    &mut hits,
                    &mut selected,
                    task_context,
                    metrics,
                    policy.query,
                )?;
                candidate_scan_admitted_working_bytes =
                    candidate_scan_admitted_working_bytes.max(selected.logical_id_bytes);
            }
            // Only visible results may bound later layers: a superseded or
            // deleted version is closer than nothing. The layer's allowlist
            // already excludes hidden ordinals, and the mapping above refuses
            // any hidden hit before its distance is kept here.
            if let Some(distances) = &mut result_distances
                && projection.is_diskann()
                && !projection.is_diskann_float16()
            {
                distances.extend(
                    hits.iter()
                        .map(|hit| projection.distance_from_score(hit.score)),
                );
            }
        }

        // Finishing materializes the representation whose reservation these used.
        // Return the bounded scratch to the reader-wide single-slot pool only
        // after every layer completes cleanly (errors/cancellations drop it).
        drop(diskann_scratch_memory);
        if let Some(pool_cap) = diskann_pool_cap {
            self.diskann_scratch_pool
                .put_bounded(diskann_scratch, pool_cap);
        } else {
            drop(diskann_scratch);
        }
        drop(result_distances);
        let (mut selected, mut selected_id_memory) = selected.into_unsorted_vec();
        let all_diskann = self.vector_layers_use_diskann();
        let drops_raw = self.manifest.vector_quantization.drops_raw_vectors();
        if !all_diskann && !drops_raw {
            // Logical IDs were needed at the approximate top-k boundary. Release
            // them before raw rerank, whose own collector retains document IDs.
            for hit in &mut selected {
                hit.logical_id.take();
            }
            drop(selected_id_memory.take());
        }
        // Score order is discarded here and recomputed by `collector`, and any
        // duplicate `(layer, ordinal)` pair is rejected immediately below, so
        // an unstable sort avoids `driftsort_main` temp allocations while
        // preserving exact output bytes.
        selected.sort_unstable_by(|left, right| {
            left.layer
                .cmp(&right.layer)
                .then_with(|| left.ordinal.cmp(&right.ordinal))
        });
        if selected
            .windows(2)
            .any(|pair| pair[0].layer == pair[1].layer && pair[0].ordinal == pair[1].ordinal)
        {
            return Err(HawDBError::Storage(
                "search RaBitQ projections returned duplicate layer ordinals".to_string(),
            )
            .into());
        }

        let mut collector = BoundedScoreCollector::with_context(
            retained_limit,
            admitted_score_entries(self.config.max_score_entries.get(), scan_working_bytes),
            admitted_score_entries_option(self.config.max_score_entries.get(), scan_working_bytes),
            policy.query,
        )?;
        let query_scorer = if selected.is_empty() {
            VectorRelevanceQuery::unprepared(query_embedding, policy.metric)
        } else {
            VectorRelevanceQuery::with_work(query_embedding, policy.metric, || {
                policy.query.map_or_else(
                    || checkpoint_vector_task(task_context),
                    |query| query.checkpoint(),
                )
            })?
        }
        .with_scoring(self.vector_scoring());
        let mut raw_segment_scan_count = 0usize;
        let mut reranked_candidate_count = 0usize;
        let mut skipped_superseded_count = 0usize;
        let mut diskann_embedding = Vec::new();
        let mut selected_start = 0usize;
        while selected_start < selected.len() {
            let layer = selected[selected_start].layer;
            let selected_end = selected[selected_start..]
                .partition_point(|candidate| candidate.layer == layer)
                .saturating_add(selected_start);
            let artifact = self.segments.get(layer).ok_or_else(|| {
                HawDBError::Storage(format!(
                    "search RaBitQ candidate references unknown layer {layer}"
                ))
            })?;
            if artifact.vector_quantization.drops_raw_vectors() {
                let selected_layer = &mut selected[selected_start..selected_end];
                if selected_layer
                    .iter()
                    .all(|candidate| candidate.logical_id.is_some())
                {
                    for candidate in selected_layer.iter_mut() {
                        checkpoint_vector_task(task_context)?;
                        let logical_id = candidate.logical_id.take();
                        let id_str = logical_id
                            .as_deref()
                            .expect("checked logical_id is present");
                        if let Some(lease) = &mut selected_id_memory {
                            lease.shrink(id_str.len());
                        }
                        if policy
                            .overlay
                            .is_some_and(|overlay| overlay.is_superseded(id_str))
                        {
                            skipped_superseded_count = skipped_superseded_count.saturating_add(1);
                            continue;
                        }
                        reranked_candidate_count = reranked_candidate_count.saturating_add(1);
                        if let Some(score) = quantized_projection_score(
                            self.vector_scoring(),
                            policy.metric,
                            candidate.score,
                            policy.score,
                        ) {
                            match logical_id {
                                OptionalLogicalId::None => {
                                    unreachable!("checked logical_id is present")
                                }
                                OptionalLogicalId::Inline { .. } => {
                                    collector.push_borrowed(
                                        logical_id.as_deref().expect("inline ID"),
                                        score,
                                    )?;
                                }
                                OptionalLogicalId::Heap(id) => {
                                    collector.push(*id, score)?;
                                }
                            }
                        }
                    }
                    selected_start = selected_end;
                    continue;
                }
                for (layout, segment) in artifact
                    .layout
                    .segments
                    .iter()
                    .zip(&artifact.descriptor.segments)
                {
                    checkpoint_vector_task(task_context)?;
                    let end = layout
                        .vector_ordinal_base
                        .saturating_add(layout.vectors.entry_count as u64);
                    let start_index = selected_layer.partition_point(|candidate| {
                        candidate.ordinal < layout.vector_ordinal_base
                    });
                    let end_index =
                        selected_layer.partition_point(|candidate| candidate.ordinal < end);
                    if start_index == end_index {
                        continue;
                    }
                    let selected_segment = &selected_layer[start_index..end_index];
                    self.visit_vector_segment_selected_ids(
                        artifact,
                        segment,
                        metrics,
                        policy.query,
                        selected_segment.iter().map(|candidate| candidate.ordinal),
                        |ordinal, id| {
                            if policy
                                .overlay
                                .is_some_and(|overlay| overlay.is_superseded(id))
                            {
                                skipped_superseded_count =
                                    skipped_superseded_count.saturating_add(1);
                                return Ok(());
                            }
                            let idx = selected_segment
                                .binary_search_by_key(&ordinal, |candidate| candidate.ordinal)
                                .map_err(|_| {
                                    HawDBError::Storage(format!(
                                        "search quantized candidate ordinal {ordinal} missing in slice"
                                    ))
                                })?;
                            reranked_candidate_count = reranked_candidate_count.saturating_add(1);
                            if let Some(score) = quantized_projection_score(
                                self.vector_scoring(),
                                policy.metric,
                                selected_segment[idx].score,
                                policy.score,
                            ) {
                                collector.push_borrowed(id, score)?;
                            }
                            Ok(())
                        },
                    )?;
                }
                selected_start = selected_end;
                continue;
            }
            if let Some(projection) = artifact
                .rabitq_projection
                .as_ref()
                .filter(|projection| projection.is_diskann())
            {
                let selected_layer = &mut selected[selected_start..selected_end];
                if selected_layer
                    .iter()
                    .all(|candidate| candidate.logical_id.is_some())
                {
                    // Logical IDs were already resolved and visibility-checked
                    // during `retain_logical_projection_hits`; score directly
                    // from DiskANN's verified mmap without re-reading sidecars.
                    for candidate in selected_layer.iter_mut() {
                        checkpoint_vector_task(task_context)?;
                        let logical_id = candidate.logical_id.take();
                        let id_str = logical_id
                            .as_deref()
                            .expect("checked logical_id is present");
                        if let Some(lease) = &mut selected_id_memory {
                            lease.shrink(id_str.len());
                        }
                        if policy
                            .overlay
                            .is_some_and(|overlay| overlay.is_superseded(id_str))
                        {
                            skipped_superseded_count = skipped_superseded_count.saturating_add(1);
                            continue;
                        }
                        let found = projection
                            .read_diskann_embedding(
                                candidate.ordinal,
                                &mut diskann_embedding,
                                task_context,
                            )
                            .expect("checked DiskANN projection")
                            .map_err(RabitqScanError::projection)?;
                        if !found {
                            return Err(HawDBError::Storage(format!(
                                "search DiskANN candidate ordinal {} was not found in graph artifact",
                                candidate.ordinal
                            ))
                            .into());
                        }
                        reranked_candidate_count = reranked_candidate_count.saturating_add(1);
                        metrics.vector_bytes_read = metrics.vector_bytes_read.saturating_add(
                            (diskann_embedding.len() as u64)
                                .saturating_mul(std::mem::size_of::<f32>() as u64),
                        );
                        let score =
                            rerank_score(&query_scorer, &diskann_embedding, policy.score, || {
                                policy.query.map_or_else(
                                    || checkpoint_vector_task(task_context),
                                    |query| query.checkpoint(),
                                )
                            })?;
                        if let Some(score) = score {
                            match logical_id {
                                OptionalLogicalId::None => {
                                    unreachable!("checked logical_id is present")
                                }
                                OptionalLogicalId::Inline { .. } => {
                                    collector.push_borrowed(
                                        logical_id.as_deref().expect("inline ID"),
                                        score,
                                    )?;
                                }
                                OptionalLogicalId::Heap(id) => {
                                    collector.push(*id, score)?;
                                }
                            }
                        }
                    }
                    selected_start = selected_end;
                    continue;
                }
                // Visibility is empty so only segment headers are needed to map
                // ordinals to logical IDs; raw embeddings come straight from
                // DiskANN's verified mmap without reading raw vector sidecar rows.
                let selected_layer = &selected[selected_start..selected_end];
                for (layout, segment) in artifact
                    .layout
                    .segments
                    .iter()
                    .zip(&artifact.descriptor.segments)
                {
                    checkpoint_vector_task(task_context)?;
                    let end = layout
                        .vector_ordinal_base
                        .saturating_add(layout.vectors.entry_count as u64);
                    let start_index = selected_layer.partition_point(|candidate| {
                        candidate.ordinal < layout.vector_ordinal_base
                    });
                    let end_index =
                        selected_layer.partition_point(|candidate| candidate.ordinal < end);
                    if start_index == end_index {
                        continue;
                    }
                    raw_segment_scan_count = raw_segment_scan_count.saturating_add(1);
                    let selected_segment = &selected_layer[start_index..end_index];
                    let mut vector_bytes = 0u64;
                    self.visit_vector_segment_selected_ids(
                        artifact,
                        segment,
                        metrics,
                        policy.query,
                        selected_segment.iter().map(|candidate| candidate.ordinal),
                        |ordinal, id| {
                            if policy
                                .overlay
                                .is_some_and(|overlay| overlay.is_superseded(id))
                            {
                                skipped_superseded_count =
                                    skipped_superseded_count.saturating_add(1);
                                return Ok(());
                            }
                            let found = projection
                                .read_diskann_embedding(ordinal, &mut diskann_embedding, task_context)
                                .expect("checked DiskANN projection")
                                .map_err(vector_projection_error)?;
                            if !found {
                                return Err(HawDBError::Storage(format!(
                                    "search DiskANN candidate ordinal {ordinal} was not found in graph artifact"
                                )));
                            }
                            reranked_candidate_count = reranked_candidate_count.saturating_add(1);
                            vector_bytes = vector_bytes.saturating_add(
                                (diskann_embedding.len() as u64)
                                    .saturating_mul(std::mem::size_of::<f32>() as u64),
                            );
                            if let Some(score) = rerank_score(
                                &query_scorer,
                                &diskann_embedding,
                                policy.score,
                                || {
                                    policy.query.map_or_else(
                                        || checkpoint_vector_task(task_context),
                                        |query| query.checkpoint(),
                                    )
                                },
                            )? {
                                collector.push_borrowed(id, score)?;
                            }
                            Ok(())
                        },
                    )?;
                    metrics.vector_bytes_read =
                        metrics.vector_bytes_read.saturating_add(vector_bytes);
                }
                selected_start = selected_end;
                continue;
            }
            let selected_layer = &selected[selected_start..selected_end];
            for (layout, segment) in artifact
                .layout
                .segments
                .iter()
                .zip(&artifact.descriptor.segments)
            {
                checkpoint_vector_task(task_context)?;
                let end = layout
                    .vector_ordinal_base
                    .saturating_add(layout.vectors.entry_count as u64);
                let start_index = selected_layer
                    .partition_point(|candidate| candidate.ordinal < layout.vector_ordinal_base);
                let end_index = selected_layer.partition_point(|candidate| candidate.ordinal < end);
                if start_index == end_index {
                    continue;
                }
                raw_segment_scan_count = raw_segment_scan_count.saturating_add(1);
                let selected_segment = &selected_layer[start_index..end_index];
                if let Some(query) = policy.query {
                    let mut vector_bytes = 0u64;
                    self.visit_query_vector_segment(
                        artifact,
                        segment,
                        metrics,
                        query,
                        |ordinal| {
                            selected_segment
                                .binary_search_by_key(&ordinal, |candidate| candidate.ordinal)
                                .is_ok()
                        },
                        |document| {
                            reranked_candidate_count += 1;
                            if policy
                                .overlay
                                .is_some_and(|overlay| overlay.is_superseded(&document.id))
                            {
                                return Ok(());
                            }
                            vector_bytes = vector_bytes.saturating_add(
                                (document.embedding.len() as u64).saturating_mul(4),
                            );
                            if let Some(score) = rerank_score(
                                &query_scorer,
                                &document.embedding,
                                policy.score,
                                || query.checkpoint(),
                            )? {
                                collector.push_borrowed(&document.id, score)?;
                            }
                            Ok(())
                        },
                    )?;
                    metrics.vector_bytes_read =
                        metrics.vector_bytes_read.saturating_add(vector_bytes);
                    continue;
                }
                let documents = if selected_segment.len() == layout.vectors.entry_count {
                    // Unique ordinals within this range cover the whole segment.
                    self.read_vector_segment(artifact, segment, metrics)?
                } else {
                    self.read_vector_segment_selected(
                        artifact,
                        segment,
                        metrics,
                        selected_segment.len(),
                        |ordinal| {
                            selected_segment
                                .binary_search_by_key(&ordinal, |candidate| candidate.ordinal)
                                .is_ok()
                        },
                    )?
                };
                for document in documents {
                    metrics.vector_bytes_read = metrics.vector_bytes_read.saturating_add(
                        (document.embedding.len() as u64)
                            .saturating_mul(std::mem::size_of::<f32>() as u64),
                    );
                    reranked_candidate_count = reranked_candidate_count.saturating_add(1);
                    if policy
                        .overlay
                        .is_some_and(|overlay| overlay.is_superseded(&document.id))
                    {
                        continue;
                    }
                    if let Some(score) =
                        rerank_score(&query_scorer, &document.embedding, policy.score, || {
                            checkpoint_vector_task(task_context)
                        })?
                    {
                        collector.push(document.id, score)?;
                    }
                }
            }
            selected_start = selected_end;
        }
        if reranked_candidate_count.saturating_add(skipped_superseded_count) != selected.len() {
            return Err(HawDBError::Storage(format!(
                "search RaBitQ raw rerank hydrated {reranked_candidate_count} of {} candidates",
                selected.len()
            ))
            .into());
        }
        if let Some(overlay) = policy.overlay {
            let empty_predicates = SearchPredicateSet::default();
            let empty_typed = hawdb_optimizer_predicate::TypedSearchPredicateSet::empty();
            let predicates = policy.predicates.unwrap_or(&empty_predicates);
            let typed_predicates = policy.typed_predicates.unwrap_or(&empty_typed);
            overlay.score_vectors_into(
                query_embedding,
                policy.metric,
                self.vector_scoring(),
                predicates,
                typed_predicates,
                policy.allowed_overlay_ids,
                &mut collector,
                &mut vector_document_count,
                task_context,
            )?;
        }
        let diskann = self
            .segments
            .iter()
            .find_map(|artifact| artifact.rabitq_projection.as_ref())
            .is_some_and(|projection| projection.manifest().algorithm == "diskann");
        let matching_count = collector.matching_count;
        let scores = collector.finish()?;
        Ok(VectorScoreScan {
            scores: scores.values,
            _memory: scores.memory,
            matching_count,
            vector_document_count,
            segment_scan_count: raw_segment_scan_count,
            backend: if diskann {
                "hawdb_diskann_out_of_core_candidate_graph"
            } else {
                "hawdb_rabitq_out_of_core_candidate_projection"
            }
            .to_string(),
            candidate_score_source: if diskann {
                "graph_distance"
            } else {
                "quantized_projection"
            }
            .to_string(),
            generated_candidate_count,
            candidate_scan_rounds: 1,
            reranked_candidate_count,
            candidate_scan_kernel,
            candidate_scan_worker_count,
            candidate_scan_segment_count,
            candidate_scan_scanned_segment_count,
            candidate_scan_scored_document_count,
            candidate_scan_filtered_document_count,
            candidate_scan_scanned_block_count,
            candidate_scan_skipped_block_count,
            candidate_scan_adaptive_exact_scan_count,
            candidate_scan_payload_bytes_read,
            candidate_scan_admitted_working_bytes: candidate_scan_admitted_working_bytes
                .saturating_add(selected_candidate_bytes),
            fallback_reason_codes: Vec::new(),
            fallback_reasons: Vec::new(),
            hybrid_plan_decision: None,
        })
    }

    /// Executes the vector-first batched membership strategy (#2963): runs
    /// unfiltered DiskANN in escalating candidate batches, resolves logical IDs
    /// for new ordinals, tests batched membership against `candidate_set` in
    /// sorted ID order, and raw-reranks surviving eligible hits.
    #[cfg(feature = "vector-search")]
    fn scan_vector_first_batched_membership(
        &self,
        query_embedding: &[f32],
        candidate_set: &CandidateSet<'_>,
        retained_limit: Option<usize>,
        decision: &crate::HybridVectorPlanDecision,
        options: &ScanOptions<'_>,
        metrics: &mut SearchOutOfCoreMetrics,
    ) -> RabitqResult<VectorScoreScan> {
        let vector_execution_options = options.execution;
        let task_context = vector_execution_options.task_context;
        checkpoint_vector_task(task_context)?;
        let metric = self.vector_metric()?;
        let target_hits = retained_limit.unwrap_or(1).max(1);
        let max_candidates = self.config.max_vector_candidates.get();
        if target_hits > max_candidates {
            return Err(RabitqScanError::Budget(
                hawdb_core::ResourceBudgetError {
                    resource: hawdb_core::ResourceBudgetKind::MetadataEntries,
                    scope: hawdb_core::ResourceBudgetScope::Operator,
                    owner: "vector-first candidate window".into(),
                    memory_class: None,
                    requested: target_hits as u64,
                    used: 0,
                    budget: max_candidates as u64,
                    budget_option:
                        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxVectorCandidates,
                    message: "vector rank window exceeds the candidate limit".into(),
                    retryable: false,
                }
                .into(),
            ));
        }
        let scan_working_bytes = self
            .config
            .max_vector_search_working_bytes
            .get()
            .min(vector_execution_options.max_working_bytes);
        let working_budget_option = vector_working_bytes_option(
            self.config.max_vector_search_working_bytes.get(),
            vector_execution_options.max_working_bytes,
        );
        let max_parallelism = if self.manifest.vector_quantization.is_default() {
            self.config
                .max_vector_search_parallelism
                .get()
                .min(vector_execution_options.max_parallelism.get())
        } else {
            1
        };
        let pass_rate = decision.estimated_pass_rate.clamp(0.05, 1.0);
        let mut batch_window = ((target_hits as f64 / pass_rate).ceil() as usize)
            .max(target_hits.saturating_mul(2))
            .max(64)
            .min(max_candidates);

        const SEEN_ORDINAL_ENTRY_BYTES: usize = std::mem::size_of::<(usize, u64)>() + 32;
        const ROUND_BATCH_ENTRY_BYTES: usize = std::mem::size_of::<(String, usize, u64)>();
        const SURVIVING_ENTRY_BYTES: usize = std::mem::size_of::<(usize, u64, String)>();

        struct VectorFirstBudget {
            cap: usize,
            used: usize,
            peak: usize,
            option: hawdb_core::ResourceBudgetOption,
            lease: Option<QueryMemoryLease>,
        }

        impl VectorFirstBudget {
            fn new(
                cap: usize,
                option: hawdb_core::ResourceBudgetOption,
                query: Option<QueryContext<'_>>,
            ) -> RabitqResult<Self> {
                let lease = query.map(|query| query.memory.reserve(0)).transpose()?;
                Ok(Self {
                    cap,
                    used: 0,
                    peak: 0,
                    option,
                    lease,
                })
            }

            fn remaining(&self) -> usize {
                self.cap.saturating_sub(self.used)
            }

            fn try_grow(&mut self, bytes: usize, label: &str) -> RabitqResult<()> {
                if bytes == 0 {
                    return Ok(());
                }
                let required = self.used.checked_add(bytes).ok_or_else(|| {
                    HawDBError::Storage(format!("vector-first {label} byte count overflow"))
                })?;
                if required > self.cap {
                    return Err(RabitqScanError::working_budget(
                        required as u64,
                        self.cap as u64,
                        self.option,
                        format!(
                            "vector-first {label} requires {required} bytes, exceeding working budget {}",
                            self.cap
                        ),
                    ));
                }
                if let Some(lease) = &mut self.lease {
                    lease.grow(bytes)?;
                }
                self.used = required;
                self.peak = self.peak.max(self.used);
                Ok(())
            }

            fn shrink(&mut self, bytes: usize) {
                let release = bytes.min(self.used);
                if release == 0 {
                    return;
                }
                self.used -= release;
                if let Some(lease) = &mut self.lease {
                    lease.shrink(release);
                }
            }
        }

        let mut working_budget =
            VectorFirstBudget::new(scan_working_bytes, working_budget_option, options.query)?;
        let mut seen_ordinals: BTreeSet<(usize, u64)> = BTreeSet::new();
        let mut seen_ordinals_bytes = 0usize;
        let mut surviving: Vec<(usize, u64, String)> = Vec::new();
        let mut surviving_bytes = 0usize;
        let mut diskann_scratch = hawdb_vector_projection::diskann::DiskAnnSearchScratch::default();
        let mut rounds = 0usize;
        let mut generated_candidate_count = 0usize;
        let mut candidate_scan_worker_count = 0usize;
        let mut candidate_scan_segment_count = 0usize;
        let mut candidate_scan_scanned_segment_count = 0usize;
        let mut candidate_scan_scored_document_count = 0usize;
        let mut candidate_scan_filtered_document_count = 0usize;
        let mut candidate_scan_scanned_block_count = 0usize;
        let mut candidate_scan_skipped_block_count = 0usize;
        let mut candidate_scan_adaptive_exact_scan_count = 0usize;
        let mut candidate_scan_payload_bytes_read = 0u64;
        let mut candidate_scan_admitted_working_bytes = 0usize;
        let mut candidate_scan_kernel = None;

        const MAX_VECTOR_FIRST_REFILL_ROUNDS: usize = 8;
        while rounds < MAX_VECTOR_FIRST_REFILL_ROUNDS {
            checkpoint_vector_task(task_context)?;
            rounds = rounds.saturating_add(1);
            let mut all_layers_exhausted = true;
            let mut round_batch: Vec<(String, usize, u64)> = Vec::new();
            let mut round_batch_bytes = 0usize;

            for (layer, artifact) in self.segments.iter().enumerate() {
                if !Self::layer_has_vectors(artifact) || candidate_set.layer_cardinality(layer) == 0
                {
                    continue;
                }
                let projection = artifact.rabitq_projection.as_ref().ok_or_else(|| {
                    HawDBError::Storage(format!(
                        "search out-of-core layer {layer} has no DiskANN projection"
                    ))
                })?;
                let layer_docs = projection.manifest().document_count;
                if layer_docs == 0 {
                    continue;
                }
                let layer_window = batch_window.min(layer_docs);
                if layer_window < layer_docs {
                    all_layers_exhausted = false;
                }
                let remaining_operator = working_budget.remaining();
                let projection_working_bytes = options.query.map_or(remaining_operator, |query| {
                    remaining_operator.min(query.memory.available_bytes())
                });
                if projection_working_bytes == 0 {
                    return Err(RabitqScanError::working_budget(
                        working_budget.used.saturating_add(1) as u64,
                        scan_working_bytes as u64,
                        working_budget_option,
                        "vector-first batched search has no remaining working budget".into(),
                    ));
                }
                let mut search_options = hawdb_vector_projection::ProjectionSearchOptions::new()
                    .with_max_parallelism(
                        NonZeroUsize::new(max_parallelism)
                            .expect("out-of-core vector parallelism is non-zero"),
                    )
                    .with_max_working_bytes(projection_working_bytes)
                    .with_kernel(vector_execution_options.kernel.projection_preference());
                if let Some(task_context) = task_context {
                    search_options = search_options.with_task_context(task_context);
                }
                if diskann_scratch.allocated_bytes() > projection_working_bytes {
                    diskann_scratch.release();
                }
                let projection_memory = options
                    .query
                    .map(|query| query.memory.reserve(projection_working_bytes))
                    .transpose()?;
                let output = projection
                    .search(
                        query_embedding,
                        layer_window,
                        search_options,
                        GraphWalk {
                            navigation_beam: vector_execution_options.navigation_beam(layer_window),
                            result_bound: None,
                            retracted: None,
                        },
                        &mut diskann_scratch,
                    )
                    .map_err(RabitqScanError::projection)?;
                drop(projection_memory);
                let report = output.report;
                metrics.rabitq_payload_bytes_read = metrics
                    .rabitq_payload_bytes_read
                    .saturating_add(report.payload_bytes_read);
                generated_candidate_count =
                    generated_candidate_count.saturating_add(report.candidate_count);
                candidate_scan_worker_count =
                    candidate_scan_worker_count.saturating_add(report.worker_count);
                candidate_scan_segment_count =
                    candidate_scan_segment_count.saturating_add(report.segment_count);
                candidate_scan_scanned_segment_count = candidate_scan_scanned_segment_count
                    .saturating_add(report.scanned_segment_count);
                candidate_scan_scored_document_count = candidate_scan_scored_document_count
                    .saturating_add(report.scored_document_count);
                candidate_scan_filtered_document_count = candidate_scan_filtered_document_count
                    .saturating_add(report.filtered_document_count);
                candidate_scan_scanned_block_count =
                    candidate_scan_scanned_block_count.saturating_add(report.scanned_block_count);
                candidate_scan_skipped_block_count =
                    candidate_scan_skipped_block_count.saturating_add(report.skipped_block_count);
                candidate_scan_adaptive_exact_scan_count = candidate_scan_adaptive_exact_scan_count
                    .saturating_add(report.adaptive_exact_scan_count);
                candidate_scan_payload_bytes_read =
                    candidate_scan_payload_bytes_read.saturating_add(report.payload_bytes_read);
                candidate_scan_admitted_working_bytes = candidate_scan_admitted_working_bytes.max(
                    working_budget
                        .used
                        .saturating_add(report.admitted_working_bytes),
                );
                candidate_scan_kernel.get_or_insert_with(|| report.kernel.as_str().to_string());

                let mut new_ordinals: Vec<u64> = Vec::new();
                let mut new_ordinals_bytes = 0usize;
                for hit in &output.hits {
                    if seen_ordinals.contains(&(layer, hit.id)) {
                        continue;
                    }
                    let step_bytes =
                        SEEN_ORDINAL_ENTRY_BYTES.saturating_add(std::mem::size_of::<u64>());
                    working_budget.try_grow(step_bytes, "seen-ordinal state")?;
                    seen_ordinals.insert((layer, hit.id));
                    seen_ordinals_bytes =
                        seen_ordinals_bytes.saturating_add(SEEN_ORDINAL_ENTRY_BYTES);
                    new_ordinals.push(hit.id);
                    new_ordinals_bytes =
                        new_ordinals_bytes.saturating_add(std::mem::size_of::<u64>());
                }
                if new_ordinals.is_empty() {
                    continue;
                }
                new_ordinals.sort_unstable();
                for (layout, segment) in artifact
                    .layout
                    .segments
                    .iter()
                    .zip(&artifact.descriptor.segments)
                {
                    let end = layout
                        .vector_ordinal_base
                        .saturating_add(layout.vectors.entry_count as u64);
                    let start_idx =
                        new_ordinals.partition_point(|&ord| ord < layout.vector_ordinal_base);
                    let end_idx = new_ordinals.partition_point(|&ord| ord < end);
                    if start_idx == end_idx {
                        continue;
                    }
                    self.visit_vector_segment_selected_ids(
                        artifact,
                        segment,
                        metrics,
                        options.query,
                        new_ordinals[start_idx..end_idx].iter().copied(),
                        |ordinal, id| {
                            let entry_bytes = ROUND_BATCH_ENTRY_BYTES.saturating_add(id.len());
                            working_budget
                                .try_grow(entry_bytes, "round ID batch")
                                .map_err(RabitqScanError::into_error)?;
                            round_batch_bytes = round_batch_bytes.saturating_add(entry_bytes);
                            round_batch.push((id.to_string(), layer, ordinal));
                            Ok(())
                        },
                    )?;
                }
                drop(new_ordinals);
                working_budget.shrink(new_ordinals_bytes);
            }

            // Sort batch by logical ID so `SpilledCandidateSet::contains` hits
            // candidate blocks sequentially.
            round_batch.sort_by(|left, right| left.0.cmp(&right.0));
            for (id, layer, ordinal) in round_batch {
                let batch_entry_bytes = ROUND_BATCH_ENTRY_BYTES.saturating_add(id.len());
                let artifact = &self.segments[layer];
                let keep = !options
                    .overlay
                    .is_some_and(|overlay| overlay.is_superseded(&id))
                    && self.visibility.is_visible(artifact.content_segment_id, &id)
                    && candidate_set.contains(&id, metrics)?;
                if keep {
                    let surviving_entry_bytes = SURVIVING_ENTRY_BYTES.saturating_add(id.len());
                    if surviving_entry_bytes > batch_entry_bytes {
                        working_budget.try_grow(
                            surviving_entry_bytes - batch_entry_bytes,
                            "surviving candidate IDs",
                        )?;
                    } else {
                        working_budget.shrink(batch_entry_bytes - surviving_entry_bytes);
                    }
                    round_batch_bytes = round_batch_bytes.saturating_sub(batch_entry_bytes);
                    surviving_bytes = surviving_bytes.saturating_add(surviving_entry_bytes);
                    surviving.push((layer, ordinal, id));
                } else {
                    drop(id);
                    round_batch_bytes = round_batch_bytes.saturating_sub(batch_entry_bytes);
                    working_budget.shrink(batch_entry_bytes);
                }
            }
            if round_batch_bytes > 0 {
                working_budget.shrink(round_batch_bytes);
            }

            if surviving.len() >= target_hits
                || all_layers_exhausted
                || batch_window >= max_candidates
            {
                break;
            }
            batch_window = batch_window.saturating_mul(2).min(max_candidates);
        }
        drop(diskann_scratch);
        drop(seen_ordinals);
        working_budget.shrink(seen_ordinals_bytes);
        candidate_scan_admitted_working_bytes =
            candidate_scan_admitted_working_bytes.max(working_budget.peak);

        let mut collector = BoundedScoreCollector::with_context(
            retained_limit,
            admitted_score_entries(self.config.max_score_entries.get(), scan_working_bytes),
            admitted_score_entries_option(self.config.max_score_entries.get(), scan_working_bytes),
            options.query,
        )?;
        let query_scorer = if surviving.is_empty() {
            VectorRelevanceQuery::unprepared(query_embedding, metric)
        } else {
            VectorRelevanceQuery::with_work(query_embedding, metric, || {
                options.query.map_or_else(
                    || checkpoint_vector_task(task_context),
                    |query| query.checkpoint(),
                )
            })?
        }
        .with_scoring(self.vector_scoring());
        let embedding_buffer_bytes = query_embedding
            .len()
            .saturating_mul(std::mem::size_of::<f32>());
        working_budget.try_grow(embedding_buffer_bytes, "rerank embedding buffer")?;
        let mut diskann_embedding = Vec::with_capacity(query_embedding.len());
        let mut reranked_candidate_count = 0usize;
        let mut vector_document_count = 0usize;
        for (layer, ordinal, id) in surviving {
            let entry_bytes = SURVIVING_ENTRY_BYTES.saturating_add(id.len());
            checkpoint_vector_task(task_context)?;
            let artifact = &self.segments[layer];
            let projection = artifact
                .rabitq_projection
                .as_ref()
                .expect("checked DiskANN projection");
            let found = projection
                .read_diskann_embedding(ordinal, &mut diskann_embedding, task_context)
                .expect("checked DiskANN projection")
                .map_err(RabitqScanError::projection)?;
            if !found {
                return Err(HawDBError::Storage(format!(
                    "search vector-first candidate ordinal {ordinal} was not found in graph artifact"
                ))
                .into());
            }
            reranked_candidate_count = reranked_candidate_count.saturating_add(1);
            vector_document_count = vector_document_count.saturating_add(1);
            metrics.vector_bytes_read = metrics.vector_bytes_read.saturating_add(
                (diskann_embedding.len() as u64).saturating_mul(std::mem::size_of::<f32>() as u64),
            );
            if let Some(score) = rerank_score(
                &query_scorer,
                &diskann_embedding,
                RerankScore::Relevance,
                || {
                    options.query.map_or_else(
                        || checkpoint_vector_task(task_context),
                        |query| query.checkpoint(),
                    )
                },
            )? {
                collector.push(id, score)?;
            }
            surviving_bytes = surviving_bytes.saturating_sub(entry_bytes);
            working_budget.shrink(entry_bytes);
        }
        drop(diskann_embedding);
        working_budget.shrink(embedding_buffer_bytes.saturating_add(surviving_bytes));
        candidate_scan_admitted_working_bytes =
            candidate_scan_admitted_working_bytes.max(working_budget.peak);
        drop(working_budget);
        if let Some(overlay) = options.overlay {
            overlay.score_vectors_into(
                query_embedding,
                metric,
                self.vector_scoring(),
                options.predicates,
                options.typed_predicates,
                options.allowed_overlay_ids,
                &mut collector,
                &mut vector_document_count,
                task_context,
            )?;
        }
        let matching_count = collector.matching_count;
        let scores = collector.finish()?;
        Ok(VectorScoreScan {
            scores: scores.values,
            _memory: scores.memory,
            matching_count,
            vector_document_count,
            segment_scan_count: 0,
            backend: "hawdb_diskann_vector_first_batched_membership".to_string(),
            candidate_score_source: "graph_distance".to_string(),
            generated_candidate_count,
            candidate_scan_rounds: rounds,
            reranked_candidate_count,
            candidate_scan_kernel,
            candidate_scan_worker_count,
            candidate_scan_segment_count,
            candidate_scan_scanned_segment_count,
            candidate_scan_scored_document_count,
            candidate_scan_filtered_document_count,
            candidate_scan_scanned_block_count,
            candidate_scan_skipped_block_count,
            candidate_scan_adaptive_exact_scan_count,
            candidate_scan_payload_bytes_read,
            candidate_scan_admitted_working_bytes,
            fallback_reason_codes: Vec::new(),
            fallback_reasons: Vec::new(),
            hybrid_plan_decision: None,
        })
    }

    #[cfg(feature = "vector-search")]
    fn retain_logical_projection_hits(
        &self,
        layer: usize,
        hits: &mut [hawdb_vector_projection::ProjectionHit],
        selected: &mut BoundedLayeredProjectionHits,
        task_context: Option<&crate::RuntimeTaskContext>,
        metrics: &mut SearchOutOfCoreMetrics,
        query: Option<QueryContext<'_>>,
    ) -> RabitqResult<()> {
        hits.sort_by_key(|hit| hit.id);
        if hits.windows(2).any(|pair| pair[0].id == pair[1].id) {
            return Err(HawDBError::Storage(
                "search RaBitQ projection returned duplicate ordinals".into(),
            )
            .into());
        }
        let artifact = &self.segments[layer];
        let mut mapped = 0usize;
        let mut previous = None;
        for (layout, segment) in artifact
            .layout
            .segments
            .iter()
            .zip(&artifact.descriptor.segments)
        {
            checkpoint_vector_task(task_context)?;
            let end = layout
                .vector_ordinal_base
                .checked_add(layout.vectors.entry_count as u64)
                .ok_or_else(|| {
                    HawDBError::Storage("search vector ordinal range overflow".into())
                })?;
            let start_index = hits.partition_point(|hit| hit.id < layout.vector_ordinal_base);
            let end_index = hits.partition_point(|hit| hit.id < end);
            if start_index == end_index {
                continue;
            }
            let candidates = &hits[start_index..end_index];
            let mut candidate_index = 0usize;
            let visit = |ordinal: u64, id: &str| -> Result<()> {
                let candidate = &candidates[candidate_index];
                debug_assert_eq!(candidate.id, ordinal);
                candidate_index += 1;
                if previous.is_some_and(|prior| prior >= ordinal)
                    || !self.visibility.is_visible(artifact.content_segment_id, id)
                {
                    return Err(HawDBError::Storage(
                        "search RaBitQ candidate mapping is duplicated, unordered or hidden".into(),
                    ));
                }
                previous = Some(ordinal);
                mapped += 1;
                if !selected.would_admit(layer, ordinal, candidate.score, id) {
                    return Ok(());
                }
                selected
                    .push_borrowed_id(layer, ordinal, candidate.score, id, query)
                    .map_err(RabitqScanError::into_error)?;
                Ok(())
            };
            self.visit_vector_segment_selected_ids(
                artifact,
                segment,
                metrics,
                query,
                candidates.iter().map(|hit| hit.id),
                visit,
            )?;
        }
        if mapped != hits.len() {
            return Err(HawDBError::Storage(format!(
                "search RaBitQ logical mapping resolved {mapped} of {} candidates",
                hits.len()
            ))
            .into());
        }
        Ok(())
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn layer_has_vectors(artifact: &super::SearchOutOfCoreSegmentReader) -> bool {
        artifact
            .layout
            .segments
            .iter()
            .any(|segment| segment.vectors.entry_count != 0)
    }

    /// The metric every ordinary Search score uses. Opened artifacts record it
    /// (validated against any binding at open); layers without a candidate
    /// artifact defer to the sealed binding, and unbound projections are
    /// cosine by construction.
    pub(super) fn vector_metric(&self) -> Result<hawdb_core::VectorDistance> {
        #[cfg(feature = "vector-search")]
        {
            let mut recorded = None;
            for artifact in &self.segments {
                let Some(projection) = artifact.rabitq_projection.as_ref() else {
                    continue;
                };
                let metric = projection.metric();
                if recorded.is_some_and(|recorded| recorded != metric) {
                    return Err(HawDBError::StorageIntegrity(
                        "search vector projections disagree on their distance metric".into(),
                    ));
                }
                recorded = Some(metric);
            }
            if let Some(metric) = recorded {
                return Ok(metric);
            }
        }
        Ok(self
            .vector_scoring()
            .metric(self.vector_index_descriptor()?.as_ref()))
    }

    /// Whether the store is configured for DiskANN yet a persisted vector
    /// layer has no graph. A bound vector index declares its backend; an
    /// unbound store has no recorded choice, so only a layer that lacks a
    /// graph beside layers that have one is a missing graph. An all-RaBitQ
    /// unbound store is indistinguishable from an explicit RaBitQ choice, so
    /// its exact default scan is not reported here;
    /// `SearchIndex::vector_graph_repair_needed` sees the explicit choice.
    #[cfg(feature = "vector-search")]
    fn diskann_configured_but_graph_missing(&self) -> bool {
        let mut with_graph = 0usize;
        let mut without_graph = 0usize;
        for artifact in &self.segments {
            if !Self::layer_has_vectors(artifact) {
                continue;
            }
            if artifact
                .rabitq_projection
                .as_ref()
                .is_some_and(|value| value.is_diskann())
            {
                with_graph += 1;
            } else {
                without_graph += 1;
            }
        }
        if without_graph == 0 {
            return false;
        }
        let bound_diskann = self
            .manifest
            .vector_index_binding
            .as_deref()
            .and_then(|binding| crate::vector_index::decode(binding).ok())
            .is_some_and(|definition| {
                matches!(
                    definition.backend(),
                    hawdb_core::VectorIndexBackend::DiskAnn { .. }
                )
            });
        bound_diskann || with_graph > 0
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn vector_layers_use_diskann(&self) -> bool {
        let mut found = false;
        for artifact in &self.segments {
            if Self::layer_has_vectors(artifact) {
                if !artifact
                    .rabitq_projection
                    .as_ref()
                    .is_some_and(|value| value.is_diskann())
                {
                    return false;
                }
                found = true;
            }
        }
        found
    }

    #[cfg(feature = "vector-search")]
    fn require_compatible_rabitq_projections(&self) -> Result<()> {
        let mut reference: Option<&super::vector_reader::Projection> = None;
        for (layer, artifact) in self.segments.iter().enumerate() {
            if !Self::layer_has_vectors(artifact) {
                continue;
            }
            let projection = artifact.rabitq_projection.as_ref().ok_or_else(|| {
                HawDBError::Storage(format!(
                    "search out-of-core layer {layer} has no RaBitQ projection"
                ))
            })?;
            if let Some(reference) = reference
                && !reference.compatible(projection)
            {
                return Err(HawDBError::Storage(
                    "search multi-segment candidate projections require matching backend parameters"
                        .to_string(),
                ));
            }
            reference = Some(projection);
        }
        Ok(())
    }
}

#[cfg(feature = "vector-search")]
pub(super) fn quantized_projection_score(
    scoring: crate::SearchVectorScoring,
    metric: hawdb_core::VectorDistance,
    raw_projection_score: f64,
    score_kind: RerankScore,
) -> Option<f64> {
    if !raw_projection_score.is_finite() {
        return None;
    }
    match score_kind {
        RerankScore::NegatedDistance => match metric {
            hawdb_core::VectorDistance::Cosine => Some(raw_projection_score - 1.0),
            hawdb_core::VectorDistance::Euclidean => Some(raw_projection_score),
        },
        RerankScore::Relevance => match (scoring, metric) {
            (crate::SearchVectorScoring::LinearSquaredL2, _) => {
                let squared_distance = ((-raw_projection_score).max(0.0)) as f32;
                if !squared_distance.is_finite() || squared_distance < 0.0 {
                    return None;
                }
                Some(f64::from((1_u32 << 31) - squared_distance.to_bits()) / f64::from(1_u32 << 31))
            }
            (crate::SearchVectorScoring::ProjectionMetric, hawdb_core::VectorDistance::Cosine) => {
                (raw_projection_score > 0.0).then_some(raw_projection_score)
            }
            (
                crate::SearchVectorScoring::ProjectionMetric,
                hawdb_core::VectorDistance::Euclidean,
            ) => {
                let dist = (-raw_projection_score).max(0.0).sqrt();
                Some(1.0 / (1.0 + dist))
            }
        },
    }
}

#[cfg(feature = "vector-search")]
fn rerank_score(
    query: &VectorRelevanceQuery<'_>,
    embedding: &[f32],
    score: RerankScore,
    checkpoint: impl FnMut() -> Result<()>,
) -> Result<Option<f64>> {
    match score {
        // The shared collector maximizes scores. Only this internal value is
        // negated; the indexed-distance result exposes the mathematical distance.
        RerankScore::NegatedDistance => query
            .distance_with_work(embedding, checkpoint)
            .map(|distance| Some(-distance)),
        // Both metrics map onto positive relevance; only nonpositive cosine
        // similarity is excluded, as in the exact scalar path.
        RerankScore::Relevance => Ok(query.score(embedding).filter(|score| *score > 0.0)),
    }
}

fn checkpoint_vector_task(task_context: Option<&crate::RuntimeTaskContext>) -> Result<()> {
    task_context.map_or(Ok(()), |task_context| {
        task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)
    })
}

#[cfg(feature = "vector-search")]
pub(super) fn vector_projection_error(
    error: hawdb_vector_projection::ProjectionError,
) -> HawDBError {
    crate::rabitq_projection::map_projection_error(error, "search RaBitQ projection")
}

#[cfg(all(test, feature = "vector-search"))]
mod tests {
    use super::{BoundedLayeredProjectionHits, LayeredProjectionHit, OptionalLogicalId};

    #[test]
    fn projection_fallback_requires_a_typed_resource_error() {
        use super::RabitqScanError;
        use hawdb_vector_projection::ProjectionError;

        assert!(matches!(
            RabitqScanError::projection(ProjectionError::ResourceBudgetExceeded {
                required: 2,
                available: 1,
            }),
            RabitqScanError::Budget(crate::HawDBError::ResourceBudgetExceeded(error))
                if error.requested == 2 && error.used == 0 && error.budget == 1
        ));
        for resource in [
            hawdb_core::error::FileDescriptorError::BudgetExceeded {
                requested: 1,
                available: 0,
                limit: 4,
            },
            hawdb_core::error::FileDescriptorError::OsLimit {
                requested: 1,
                os_code: None,
                soft: None,
                hard: None,
            },
        ] {
            assert!(matches!(
                RabitqScanError::projection(ProjectionError::Io(std::io::Error::other(
                    resource.clone()
                ))),
                RabitqScanError::Budget(crate::HawDBError::FileDescriptors(actual)) if actual == resource
            ));
        }
        for error in [
            ProjectionError::CorruptArtifact("resource budget exceeded".into()),
            ProjectionError::InvalidVector("resource budget exceeded".into()),
            ProjectionError::UnsupportedKernel("resource budget exceeded"),
            ProjectionError::Io(std::io::Error::other("resource budget exceeded")),
        ] {
            assert!(matches!(
                RabitqScanError::projection(error),
                RabitqScanError::Failure(_)
            ));
        }
    }

    #[test]
    fn layered_projection_hits_evict_the_lower_scored_layer() {
        let mut hits = BoundedLayeredProjectionHits::new(1, 0);
        hits.push(LayeredProjectionHit {
            layer: 0,
            ordinal: 0,
            score: 1.0,
            logical_id: OptionalLogicalId::None,
        })
        .unwrap();
        hits.push(LayeredProjectionHit {
            layer: 1,
            ordinal: 0,
            score: 2.0,
            logical_id: OptionalLogicalId::None,
        })
        .unwrap();

        let (hits, _) = hits.finish();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].layer, 1);
        assert_eq!(hits[0].ordinal, 0);
    }

    #[test]
    fn logical_candidate_ties_ignore_layer_order_and_reject_over_budget_atomically() {
        let mut hits = BoundedLayeredProjectionHits::new(1, 2);
        let candidate = |layer, id: &str, score| LayeredProjectionHit {
            layer,
            ordinal: 0,
            score,
            logical_id: OptionalLogicalId::from_str(id),
        };
        hits.push(candidate(0, "z", 1.0)).unwrap();
        hits.push(candidate(1, "a", 1.0)).unwrap();
        assert_eq!(hits.logical_id_bytes, 1);
        assert!(hits.push(candidate(2, "long", 2.0)).is_err());
        assert_eq!(hits.logical_id_bytes, 1);
        hits.push(candidate(2, "long", 0.0)).unwrap();
        let (result, _) = hits.finish();
        assert_eq!(result[0].logical_id.as_deref(), Some("a"));
    }

    #[test]
    fn would_admit_matches_push_ordering_and_skips_worse_candidates() {
        let empty = BoundedLayeredProjectionHits::new(0, 0);
        assert!(!empty.would_admit(0, 0, 10.0, "a"));

        let mut hits = BoundedLayeredProjectionHits::new(1, 2);
        assert!(hits.would_admit(0, 0, 1.0, "m"));
        hits.push(LayeredProjectionHit {
            layer: 1,
            ordinal: 5,
            score: 1.0,
            logical_id: OptionalLogicalId::from_str("m"),
        })
        .unwrap();

        // Worse score, worse id tie, worse layer tie, worse ordinal tie, exact tie.
        assert!(!hits.would_admit(0, 0, 0.5, "a"));
        assert!(!hits.would_admit(0, 0, 1.0, "z"));
        assert!(!hits.would_admit(2, 0, 1.0, "m"));
        assert!(!hits.would_admit(1, 6, 1.0, "m"));
        assert!(!hits.would_admit(1, 5, 1.0, "m"));

        // Strictly better score, id tie, layer tie, and ordinal tie.
        assert!(hits.would_admit(9, 9, 1.1, "z"));
        assert!(hits.would_admit(9, 9, 1.0, "a"));
        assert!(hits.would_admit(0, 9, 1.0, "m"));
        assert!(hits.would_admit(1, 4, 1.0, "m"));
    }

    #[test]
    fn push_borrowed_id_reuses_evicted_buffer_and_enforces_growth_budget() {
        let mut hits = BoundedLayeredProjectionHits::new(1, 4);
        hits.push_borrowed_id(0, 1, 1.0, "abcd", None).unwrap();
        let ptr_before = hits
            .heap
            .peek()
            .unwrap()
            .0
            .logical_id
            .as_deref()
            .unwrap()
            .as_ptr();
        // Better score with same-or-shorter inline ID reuses the inline slot
        // and shrinks tracked bytes to the new length (no heap buffer to retain).
        hits.push_borrowed_id(0, 2, 2.0, "xy", None).unwrap();
        let ptr_after = hits
            .heap
            .peek()
            .unwrap()
            .0
            .logical_id
            .as_deref()
            .unwrap()
            .as_ptr();
        assert_eq!(ptr_before, ptr_after);
        assert_eq!(hits.logical_id_bytes, 2);
        // Oversized replacement fails closed without losing the existing entry.
        assert!(hits.push_borrowed_id(0, 3, 3.0, "toolong", None).is_err());
        assert_eq!(
            hits.heap.peek().unwrap().0.logical_id.as_deref(),
            Some("xy")
        );
        assert_eq!(hits.logical_id_bytes, 2);

        // Multi-entry heap re-sifts cleanly on PeekMut drop and tracks growth
        // identically across `logical_id_bytes` and `id_memory`.
        let ledger =
            hawdb_executor::QueryMemoryLedger::new(std::num::NonZeroUsize::new(64).unwrap());
        let account = ledger.account(
            hawdb_executor::QueryMemoryClass::ExternalRead,
            "test-id-reuse",
            std::num::NonZeroUsize::new(64).unwrap(),
        );
        let mut multi = BoundedLayeredProjectionHits::new(2, 16);
        multi.id_memory = Some(account.reserve(0).unwrap());
        multi.push_borrowed_id(0, 1, 1.0, "aa", None).unwrap();
        multi.push_borrowed_id(0, 2, 2.0, "bb", None).unwrap();
        assert_eq!(multi.logical_id_bytes, 4);
        assert_eq!(ledger.snapshot().used_bytes, 4);
        // Replace worst (1.0, "aa") with a higher score (3.0) and longer ID ("cccccc").
        multi.push_borrowed_id(0, 3, 3.0, "cccccc", None).unwrap();
        assert_eq!(multi.logical_id_bytes, 8);
        assert_eq!(ledger.snapshot().used_bytes, 8);
        // Replace worst (2.0, "bb") with higher score (4.0) and same-length ID ("dd").
        multi.push_borrowed_id(0, 4, 4.0, "dd", None).unwrap();
        assert_eq!(multi.logical_id_bytes, 8);
        assert_eq!(ledger.snapshot().used_bytes, 8);
        // Replace worst (3.0, "cccccc") with shorter inline ID ("z") and verify
        // both logical_id_bytes and id_memory shrink accurately.
        multi.push_borrowed_id(0, 5, 5.0, "z", None).unwrap();
        assert_eq!(multi.logical_id_bytes, 3);
        assert_eq!(ledger.snapshot().used_bytes, 3);
        // Replace worst (4.0, "dd") with longer inline ID ("wwww") and verify exact growth.
        multi.push_borrowed_id(0, 6, 6.0, "wwww", None).unwrap();
        assert_eq!(multi.logical_id_bytes, 5);
        assert_eq!(ledger.snapshot().used_bytes, 5);
        let (ordered, lease) = multi.finish();
        drop(lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(
            ordered
                .iter()
                .map(|hit| (hit.score, hit.logical_id.as_deref()))
                .collect::<Vec<_>>(),
            vec![(6.0, Some("wwww")), (5.0, Some("z"))]
        );

        // Heap OptionalLogicalId (> 22 B) also reuses its buffer and tracks exact capacity.
        let long_a = "a".repeat(30);
        let long_b = "b".repeat(26);
        let mut heap_hits = BoundedLayeredProjectionHits::new(1, 32);
        heap_hits
            .push_borrowed_id(0, 1, 1.0, &long_a, None)
            .unwrap();
        assert!(matches!(
            heap_hits.heap.peek().unwrap().0.logical_id,
            OptionalLogicalId::Heap(_)
        ));
        let h_before = heap_hits
            .heap
            .peek()
            .unwrap()
            .0
            .logical_id
            .as_deref()
            .unwrap()
            .as_ptr();
        heap_hits
            .push_borrowed_id(0, 2, 2.0, &long_b, None)
            .unwrap();
        let h_after = heap_hits
            .heap
            .peek()
            .unwrap()
            .0
            .logical_id
            .as_deref()
            .unwrap()
            .as_ptr();
        assert_eq!(h_before, h_after);
        assert_eq!(heap_hits.logical_id_bytes, 30);
        assert_eq!(
            heap_hits.heap.peek().unwrap().0.logical_id.as_deref(),
            Some(long_b.as_str())
        );
    }

    #[test]
    fn vector_first_multi_layer_long_ids_enforces_tight_ledger_and_restores_on_refusal_and_cancellation(
    ) {
        use crate::out_of_core::query_memory::Predicates;
        use crate::out_of_core::vector_serving::{QueryContext, ScanOptions};
        use crate::out_of_core::{
            SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
            SearchOutOfCoreReader, SearchOutOfCoreStorageFormat,
        };
        use crate::{
            CompressedVectorSearchMode, HybridVectorPlanKind, HybridVectorPlanOverride,
            SearchOutOfCoreMetrics, SearchProjectionDelta, SearchProjectionKind,
            SearchProjectionRow, TypedSearchPredicateSet, VectorSearchExecutionOptions,
        };
        use hawdb_core::{HawDBError, RuntimeCancellationToken, RuntimeTaskContext};
        use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
        use std::collections::BTreeMap;
        use std::num::NonZeroUsize;

        let dir = std::env::temp_dir().join(format!(
            "hawdb-vf-budget-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());

        let make_row = |layer_tag: &str, idx: usize| {
            let mut emb = vec![0.0_f32; 16];
            emb[0] = 1.0 - (idx as f32) * 0.005;
            emb[1 + (idx % 15)] = 0.25;
            let mut metadata = BTreeMap::new();
            metadata.insert(
                "space_id".to_string(),
                if !idx.is_multiple_of(4) { "s1" } else { "s2" }.to_string(),
            );
            let long_ext = format!("{layer_tag}_{}_{idx:04}", "x".repeat(480));
            SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: long_ext,
                title: String::new(),
                body: format!("doc {layer_tag} {idx}"),
                embedding: Some(emb),
                source_id: None,
                metadata,
            }
        };

        // Layer 0 (80 docs with long IDs).
        let mut layer0_docs: Vec<_> = (0..80).map(|i| make_row("L0", i).into_document()).collect();
        layer0_docs.sort_by(|a, b| a.id.cmp(&b.id));
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &dir,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap()
        .with_storage_format(SearchOutOfCoreStorageFormat::default());
        for doc in layer0_docs {
            writer.push(doc).unwrap();
        }
        writer.finish().unwrap();

        // Layer 1 (80 more docs with long IDs via incremental append).
        let base_reader = SearchOutOfCoreReader::open(&dir).unwrap();
        let update = SearchOutOfCoreGenerationWriter::prepare_delta(
            &base_reader,
            SearchProjectionDelta {
                upserts: (0..80).map(|i| make_row("L1", i)).collect(),
                source_graph_commit_epoch: Some(2),
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap();
        update.finish().unwrap();

        let reader = SearchOutOfCoreReader::open(&dir).unwrap();
        assert_eq!(
            reader.segments.len(),
            2,
            "expected 2 physical vector layers"
        );

        let mut query_vec = vec![0.0_f32; 16];
        query_vec[0] = 1.0;
        let mut filters = BTreeMap::new();
        filters.insert("space_id".to_string(), "s1".to_string());
        let preds = Predicates::new(&filters, None).unwrap();
        let typed = TypedSearchPredicateSet::empty();
        let mut typed_report = crate::TypedSearchPredicateReport::default();
        let mut metrics = SearchOutOfCoreMetrics::default();
        let candidate_set = reader
            .build_candidate_set_typed(
                crate::out_of_core::candidate_set::CandidateFilter {
                    predicates: &preds.predicates,
                    typed_predicates: Some(&typed),
                    eligible: None,
                    overlay: None,
                },
                &mut preds.report.clone(),
                &mut typed_report,
                &mut metrics,
                None,
                None,
                crate::out_of_core::query_output::Memory(None),
            )
            .unwrap();

        let governor = crate::build_memory::read::tests::governor();
        let wide_cap = 8 * 1024 * 1024;
        let permit = governor
            .try_admit(
                hawdb_qos::RuntimeWorkRequest::background_maintenance(wide_cap as u64)
                    .with_io_wave_slots(1),
            )
            .unwrap();

        // 1. Tight ledger (48 KiB): 2 layers x 64 candidates x ~520B IDs exceeds the cap
        //    once DiskANN projection + seen_ordinals + round_batch are charged.
        let tight_cap = 48 * 1024;
        let tight_ledger = QueryMemoryLedger::new(NonZeroUsize::new(tight_cap).unwrap());
        let tight_account = tight_ledger.account(
            QueryMemoryClass::ExternalRead,
            "vector-first-tight",
            NonZeroUsize::new(tight_cap).unwrap(),
        );
        let task = permit.bind_task_context(RuntimeTaskContext::default());
        let query_ctx = QueryContext {
            memory: &tight_account,
            task: &task,
            execution: Some(&permit),
            io_scope: None,
        };
        let exec_tight = VectorSearchExecutionOptions::admitted(tight_cap, &task)
            .with_hybrid_plan_override(HybridVectorPlanOverride::Force(
                HybridVectorPlanKind::VectorFirstBatchedMembership,
            ));
        let tight_res = reader.scan_vector_scores(
            &query_vec,
            &candidate_set,
            Some(10),
            ScanOptions {
                compressed: CompressedVectorSearchMode::Disabled,
                execution: exec_tight,
                candidate_window: None,
                query: Some(query_ctx),
                overlay: None,
                allowed_overlay_ids: None,
                predicates: &preds.predicates,
                typed_predicates: &typed,
            },
            &mut metrics,
        );
        assert!(
            matches!(tight_res, Err(HawDBError::ResourceBudgetExceeded(_))),
            "expected typed ResourceBudgetExceeded refusal under tight multi-layer long-ID ledger, got {tight_res:?}"
        );
        assert!(
            tight_ledger.snapshot().peak_bytes <= tight_cap,
            "peak_bytes {} exceeded cap {tight_cap}",
            tight_ledger.snapshot().peak_bytes
        );
        assert_eq!(
            tight_ledger.snapshot().used_bytes,
            0,
            "ledger must return to 0 after refusal"
        );

        // 2. Cancellation restores ledger cleanly to 0.
        let cancel_ledger = QueryMemoryLedger::new(NonZeroUsize::new(wide_cap).unwrap());
        let cancel_account = cancel_ledger.account(
            QueryMemoryClass::ExternalRead,
            "vector-first-cancel",
            NonZeroUsize::new(wide_cap).unwrap(),
        );
        let cancel_token = RuntimeCancellationToken::new();
        cancel_token.cancel();
        let cancelled_task =
            permit.bind_task_context(RuntimeTaskContext::without_deadline(cancel_token));
        let cancel_ctx = QueryContext {
            memory: &cancel_account,
            task: &cancelled_task,
            execution: Some(&permit),
            io_scope: None,
        };
        let exec_cancel = VectorSearchExecutionOptions::admitted(wide_cap, &cancelled_task)
            .with_hybrid_plan_override(HybridVectorPlanOverride::Force(
                HybridVectorPlanKind::VectorFirstBatchedMembership,
            ));
        let cancel_res = reader.scan_vector_scores(
            &query_vec,
            &candidate_set,
            Some(10),
            ScanOptions {
                compressed: CompressedVectorSearchMode::Disabled,
                execution: exec_cancel,
                candidate_window: None,
                query: Some(cancel_ctx),
                overlay: None,
                allowed_overlay_ids: None,
                predicates: &preds.predicates,
                typed_predicates: &typed,
            },
            &mut metrics,
        );
        assert!(
            matches!(cancel_res, Err(HawDBError::RuntimeTaskStopped(_))),
            "expected RuntimeTaskStopped on cancellation, got {cancel_res:?}"
        );
        assert_eq!(
            cancel_ledger.snapshot().used_bytes,
            0,
            "ledger must return to 0 after cancellation"
        );

        // 3. Adequate ledger succeeds within cap and releases every byte on return.
        let ok_ledger = QueryMemoryLedger::new(NonZeroUsize::new(wide_cap).unwrap());
        let ok_account = ok_ledger.account(
            QueryMemoryClass::ExternalRead,
            "vector-first-ok",
            NonZeroUsize::new(wide_cap).unwrap(),
        );
        let ok_ctx = QueryContext {
            memory: &ok_account,
            task: &task,
            execution: Some(&permit),
            io_scope: None,
        };
        let exec_ok = VectorSearchExecutionOptions::admitted(wide_cap, &task)
            .with_hybrid_plan_override(HybridVectorPlanOverride::Force(
                HybridVectorPlanKind::VectorFirstBatchedMembership,
            ));
        let ok_scan = reader
            .scan_vector_scores(
                &query_vec,
                &candidate_set,
                Some(10),
                ScanOptions {
                    compressed: CompressedVectorSearchMode::Disabled,
                    execution: exec_ok,
                    candidate_window: None,
                    query: Some(ok_ctx),
                    overlay: None,
                    allowed_overlay_ids: None,
                    predicates: &preds.predicates,
                    typed_predicates: &typed,
                },
                &mut metrics,
            )
            .expect("forced vector-first with adequate budget must succeed");
        assert_eq!(ok_scan.scores.len(), 10);
        drop(ok_scan);
        assert!(ok_ledger.snapshot().peak_bytes > 0);
        assert!(ok_ledger.snapshot().peak_bytes <= wide_cap);
        assert_eq!(
            ok_ledger.snapshot().used_bytes,
            0,
            "ledger must return to 0 after normal completion"
        );
    }

    #[test]
    fn into_unsorted_vec_preserves_hits_lease_and_duplicate_detection() {
        let ledger =
            hawdb_executor::QueryMemoryLedger::new(std::num::NonZeroUsize::new(64).unwrap());
        let account = ledger.account(
            hawdb_executor::QueryMemoryClass::ExternalRead,
            "test-unsorted-finish",
            std::num::NonZeroUsize::new(64).unwrap(),
        );
        let mut hits = BoundedLayeredProjectionHits::new(4, 32);
        hits.id_memory = Some(account.reserve(0).unwrap());
        hits.push_borrowed_id(1, 3, 2.0, "d13", None).unwrap();
        hits.push_borrowed_id(0, 7, 5.0, "d07", None).unwrap();
        hits.push_borrowed_id(1, 1, 3.0, "d11", None).unwrap();
        hits.push_borrowed_id(0, 2, 1.0, "d02", None).unwrap();
        assert_eq!(ledger.snapshot().used_bytes, 12);

        let (mut unsorted, lease) = hits.into_unsorted_vec();
        assert_eq!(ledger.snapshot().used_bytes, 12);
        drop(lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        unsorted.sort_unstable_by(|left, right| {
            left.layer
                .cmp(&right.layer)
                .then_with(|| left.ordinal.cmp(&right.ordinal))
        });
        assert_eq!(
            unsorted
                .iter()
                .map(|hit| (hit.layer, hit.ordinal, hit.logical_id.as_deref()))
                .collect::<Vec<_>>(),
            vec![
                (0, 2, Some("d02")),
                (0, 7, Some("d07")),
                (1, 1, Some("d11")),
                (1, 3, Some("d13")),
            ]
        );
        assert!(!unsorted
            .windows(2)
            .any(|pair| pair[0].layer == pair[1].layer && pair[0].ordinal == pair[1].ordinal));

        // Duplicate `(layer, ordinal)` with distinct scores stays adjacent after unstable sort.
        unsorted.push(LayeredProjectionHit {
            layer: 0,
            ordinal: 7,
            score: 9.0,
            logical_id: OptionalLogicalId::from_str("dup"),
        });
        unsorted.sort_unstable_by(|left, right| {
            left.layer
                .cmp(&right.layer)
                .then_with(|| left.ordinal.cmp(&right.ordinal))
        });
        assert!(unsorted
            .windows(2)
            .any(|pair| pair[0].layer == pair[1].layer && pair[0].ordinal == pair[1].ordinal));
    }

    #[test]
    fn diskann_scratch_pool_reuses_within_cap_and_releases_on_oversize_or_tight_budget() {
        use super::{DiskAnnScratchPool, MAX_POOLED_SCRATCH_BYTES};
        use crate::{
            SearchDocument, SearchEmbeddingManifest, SearchHitHydration, SearchMode,
            SearchOutOfCoreExecutionContext, SearchOutOfCoreGenerationBuildOptions,
            SearchOutOfCoreGenerationWriter, SearchOutOfCoreReader, SearchQueryOptions,
        };
        use hawdb_core::VectorIndexBackend;
        use std::collections::BTreeMap;

        let dir = std::env::temp_dir().join(format!(
            "hawdb_ooc_scratch_pool_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let dim = 16usize;
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &dir,
            SearchOutOfCoreGenerationBuildOptions {
                embedding_manifest: Some(SearchEmbeddingManifest {
                    model: "pool-test".into(),
                    version: Some("v1".into()),
                    dimension: dim,
                }),
                vector_backend: Some(VectorIndexBackend::default()),
                ..Default::default()
            },
        )
        .unwrap();
        for id in 0..32usize {
            let mut embedding = vec![0.0f32; dim];
            embedding[id % dim] = 1.0;
            embedding[(id + 3) % dim] = 0.5;
            writer
                .push(SearchDocument {
                    id: format!("doc-{id:03}"),
                    title: format!("title {id}"),
                    content: format!("body {id}"),
                    embedding: Some(embedding),
                    metadata: BTreeMap::new(),
                })
                .unwrap();
        }
        writer.finish().unwrap();

        let reader = SearchOutOfCoreReader::open(&dir).unwrap();
        assert_eq!(reader.diskann_scratch_pool.pooled_bytes(), 0);
        let mut query = vec![0.0f32; dim];
        query[0] = 1.0;
        let opts = SearchQueryOptions {
            limit: 5,
            offset: 0,
            rank_window: None,
            fusion_weights: Default::default(),
            metadata_filters: BTreeMap::new(),
            policy_epoch: None,
        };

        let first = reader
            .search_with_hydration(
                "",
                Some(&query),
                SearchMode::Vector,
                opts.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Documents,
            )
            .unwrap();
        let first_bytes = reader.diskann_scratch_pool.pooled_bytes();
        assert!(first_bytes > 0 && first_bytes <= MAX_POOLED_SCRATCH_BYTES);

        // Second query reuses the pooled scratch and produces identical ranked IDs and scores.
        let second = reader
            .search_with_hydration(
                "",
                Some(&query),
                SearchMode::Vector,
                opts.clone(),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Documents,
            )
            .unwrap();
        assert_eq!(
            first
                .result
                .hits
                .iter()
                .map(|h| (h.id.as_str(), h.score.to_bits(), h.vector_score.to_bits()))
                .collect::<Vec<_>>(),
            second
                .result
                .hits
                .iter()
                .map(|h| (h.id.as_str(), h.score.to_bits(), h.vector_score.to_bits()))
                .collect::<Vec<_>>()
        );
        assert_eq!(reader.diskann_scratch_pool.pooled_bytes(), first_bytes);

        // Tight per-query budget failing before `take()` leaves the healthy pooled scratch intact.
        let pre_take_tight = SearchOutOfCoreExecutionContext {
            access_control: None,
            compressed_vector_search_mode: crate::CompressedVectorSearchMode::Disabled,
            vector_execution_options: crate::VectorSearchExecutionOptions {
                max_working_bytes: 1,
                ..Default::default()
            },
        };
        assert!(reader
            .search_with_hydration(
                "",
                Some(&query),
                SearchMode::Vector,
                opts.clone(),
                pre_take_tight,
                SearchHitHydration::Documents,
            )
            .is_err());
        assert_eq!(reader.diskann_scratch_pool.pooled_bytes(), first_bytes);

        // Tight budget that enters `scan_rabitq_vector_scores`, borrows the pooled
        // scratch, releases it before searching, and fails inside projection admission
        // must drop the scratch so `pooled_bytes() == 0`.
        let in_scan_tight = SearchOutOfCoreExecutionContext {
            access_control: None,
            compressed_vector_search_mode: crate::CompressedVectorSearchMode::Disabled,
            vector_execution_options: crate::VectorSearchExecutionOptions {
                max_working_bytes: super::candidate_working_bytes(128).unwrap() + 32,
                ..Default::default()
            },
        };
        assert!(reader
            .search_with_hydration(
                "",
                Some(&query),
                SearchMode::Vector,
                opts.clone(),
                in_scan_tight,
                SearchHitHydration::Documents,
            )
            .is_err());
        assert_eq!(reader.diskann_scratch_pool.pooled_bytes(), 0);

        // Refill the pool and verify `put_bounded` drops a non-empty scratch
        // when its allocated bytes exceed `max_working_bytes` or the slot is full.
        let _ = reader
            .search_with_hydration(
                "",
                Some(&query),
                SearchMode::Vector,
                opts,
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Documents,
            )
            .unwrap();
        let populated = reader.diskann_scratch_pool.take();
        let allocated = populated.allocated_bytes();
        assert!(allocated > 0);
        let pool = DiskAnnScratchPool::default();
        pool.put_bounded(populated, allocated - 1);
        assert_eq!(pool.pooled_bytes(), 0);

        drop(reader);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Rows nearest the query are deleted in one generation, then searched with
    /// a window far smaller than the graph.
    #[test]
    fn retracted_rows_are_dropped_from_the_window_only_while_it_can_answer() {
        use super::super::candidate_set::CandidateSet;
        use super::super::vector_reader::{
            RETRACTED_EXCLUSION_SEARCHES, RETRACTED_PASS_COMPARISONS, RETRACTED_WINDOW_ANSWERS,
        };
        use super::{RerankPolicy, RerankScore};
        use crate::{
            SearchDocument, SearchEmbeddingManifest, SearchOutOfCoreGenerationBuildOptions,
            SearchOutOfCoreGenerationWriter, SearchOutOfCoreMetrics, SearchOutOfCoreReader,
            SearchProjectionDelta, VectorSearchExecutionOptions,
        };
        use hawdb_core::{VectorDistance, VectorIndexBackend};
        use std::num::NonZeroUsize;

        const ROWS: usize = 600;
        const DIMENSION: usize = 16;
        let embedding = |seed: usize| -> Vec<f32> {
            let mut state = (seed as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            (0..DIMENSION)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (state % 2001) as f32 / 1000.0 - 1.0
                })
                .collect()
        };
        let query = embedding(10_000);
        let distance = |row: usize| {
            VectorDistance::Cosine
                .distance_slices_with_work(&query, &embedding(row), || Ok(()))
                .unwrap()
        };
        let mut nearest: Vec<usize> = (0..ROWS).collect();
        nearest.sort_by(|&left, &right| distance(left).total_cmp(&distance(right)));

        // (rows deleted around the query, candidate count, window searched,
        // answered by window). The last case asks for as many candidates as the
        // window holds, so even one deleted row leaves it short.
        for (deleted, candidates, searched, answered) in [
            (20, 10, true, true),
            (50, 10, true, false),
            (1, 64, false, false),
        ] {
            let dir = std::env::temp_dir().join(format!(
                "hawdb_ooc_retracted_{deleted}_{}",
                hawdb_core::generate_uuidv7().unwrap()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let mut writer = SearchOutOfCoreGenerationWriter::create(
                &dir,
                SearchOutOfCoreGenerationBuildOptions {
                    embedding_manifest: Some(SearchEmbeddingManifest {
                        model: "retraction-test".into(),
                        version: Some("v1".into()),
                        dimension: DIMENSION,
                    }),
                    vector_backend: Some(VectorIndexBackend::default()),
                    ..Default::default()
                },
            )
            .unwrap();
            for row in 0..ROWS {
                writer
                    .push(SearchDocument {
                        id: format!("doc-{row:04}"),
                        title: String::new(),
                        content: String::new(),
                        embedding: Some(embedding(row)),
                        metadata: Default::default(),
                    })
                    .unwrap();
            }
            writer.finish().unwrap();
            let base = SearchOutOfCoreReader::open(&dir).unwrap();
            SearchOutOfCoreGenerationWriter::prepare_delta(
                &base,
                SearchProjectionDelta {
                    deletes: nearest[..deleted]
                        .iter()
                        .map(|row| format!("doc-{row:04}"))
                        .collect(),
                    source_graph_commit_epoch: Some(2),
                    ..Default::default()
                },
                Default::default(),
            )
            .unwrap()
            .finish()
            .unwrap();
            let reader = SearchOutOfCoreReader::open(&dir).unwrap();
            assert!(reader.hidden_vectors_apply().unwrap());

            RETRACTED_WINDOW_ANSWERS.with(|count| count.set(0));
            RETRACTED_EXCLUSION_SEARCHES.with(|count| count.set(0));
            RETRACTED_PASS_COMPARISONS.with(|passes| passes.set((0, 0)));
            let scan = reader
                .scan_rabitq_vector_scores(
                    &query,
                    &CandidateSet::All(ROWS - deleted),
                    Some(10),
                    VectorSearchExecutionOptions::default()
                        .with_navigation_beam(NonZeroUsize::new(64).unwrap()),
                    &mut SearchOutOfCoreMetrics::default(),
                    RerankPolicy {
                        candidate_limit: candidates,
                        metric: VectorDistance::Cosine,
                        score: RerankScore::NegatedDistance,
                        query: None,
                        overlay: None,
                        allowed_overlay_ids: None,
                        predicates: None,
                        typed_predicates: None,
                    },
                )
                .unwrap_or_else(|_| panic!("scan with {deleted} deleted"));
            let taken = (
                RETRACTED_WINDOW_ANSWERS.with(|count| count.get()),
                RETRACTED_EXCLUSION_SEARCHES.with(|count| count.get()),
            );
            assert_eq!(
                taken,
                if answered { (1, 0) } else { (0, 1) },
                "{deleted} deleted, {candidates} candidates"
            );
            let (window, walk) = RETRACTED_PASS_COMPARISONS.with(|passes| passes.get());
            assert_eq!(
                window > 0,
                searched,
                "window pass with {deleted} deleted, {candidates} candidates"
            );
            assert_eq!(walk > 0, !answered);
            // A window that could not answer is still work the query did.
            assert_eq!(
                scan.candidate_scan_scored_document_count,
                window + walk,
                "reported work with {deleted} deleted, {candidates} candidates"
            );
            let live: Vec<String> = nearest[deleted..deleted + 10]
                .iter()
                .map(|row| format!("doc-{row:04}"))
                .collect();
            let found = scan
                .scores
                .iter()
                .filter(|(id, _)| live.contains(id))
                .count();
            assert_eq!(scan.scores.len(), 10);
            assert!(found >= 9, "recall {found}/10 with {deleted} deleted");
            drop(reader);
            drop(base);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }
}
