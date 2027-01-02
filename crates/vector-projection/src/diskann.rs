// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Immutable Vamana graphs and filter-aware traversal over a pinned provider.
//!
//! Providers own persistence and snapshot identity. A query never edits graph
//! links; replacements must publish a new graph with the canonical source epoch.

use crate::{CandidateSet, ProjectionError, Result};
use hawdb_core::{RuntimeTaskContext, VectorDistance};

mod artifact;
#[cfg(test)]
mod benchmark;
mod bound;
#[cfg(test)]
mod bound_tests;
mod build;
mod exact;
mod feedback;
#[cfg(test)]
mod in_degree_tests;
#[cfg(test)]
mod incremental_tests;
#[cfg(test)]
mod parallel_build_tests;
mod resumable;
#[cfg(test)]
mod tests;

pub use artifact::{
    DiskAnnArtifactIdentity, DiskAnnArtifactMetadata, DiskAnnBaseSource, DiskAnnRaBitQView,
    DiskAnnScalarType, FileDiskAnn,
};
pub use build::{DiskAnnBuildConfig, DiskAnnIndex, LsgBuildConfig, MappedVectors};
pub use resumable::{
    DiskAnnCursorBatch, DiskAnnCursorBatchStatus, DiskAnnResumableCursor,
    DiskAnnResumableCursorOptions, DiskAnnResumableCursorStats,
};

/// Reusable per-query scratch for providers that decode coordinates on read
/// (such as Float16 artifacts). Starts empty and allocates lazily on first use.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct DiskAnnDistanceScratch {
    bytes: Vec<u8>,
    floats: Vec<f32>,
}

impl DiskAnnDistanceScratch {
    fn buffers_mut(&mut self, float_len: usize) -> (&mut Vec<u8>, &mut [f32]) {
        if self.floats.len() < float_len {
            self.floats.resize(float_len, 0.0);
        }
        (&mut self.bytes, &mut self.floats[..float_len])
    }

    fn allocated_bytes(&self) -> usize {
        self.bytes.capacity() + self.floats.capacity() * size_of::<f32>()
    }
}

/// Reusable per-query DiskANN traversal scratch for callers that search
/// multiple immutable graph segments in one query. Starts empty (zero heap
/// allocations) and must be dropped when the query completes.
#[doc(hidden)]
#[derive(Default)]
pub struct DiskAnnSearchScratch {
    scratch: Option<Scratch>,
    distance: DiskAnnDistanceScratch,
}

impl std::fmt::Debug for DiskAnnSearchScratch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskAnnSearchScratch")
            .field("allocated_bytes", &self.allocated_bytes())
            .finish()
    }
}

impl DiskAnnSearchScratch {
    pub fn allocated_bytes(&self) -> usize {
        self.scratch.as_ref().map_or(0, Scratch::allocated_bytes) + self.distance.allocated_bytes()
    }

    pub fn release(&mut self) {
        self.scratch = None;
        self.distance = DiskAnnDistanceScratch::default();
    }

    #[cfg(test)]
    fn beam_capacity(&self) -> usize {
        self.scratch.as_ref().map_or(0, |s| s.beam.capacity())
    }
}

/// A single immutable graph. Ordinals and links must belong to this same view.
/// Implementations validate links, dimensions and vector payloads before serving.
/// No method may acquire a newer root during a query.
pub trait DiskAnnRead {
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn dimension(&self) -> usize;
    fn max_degree(&self) -> usize;
    fn metric(&self) -> VectorDistance;
    fn entry_point(&self) -> Option<u32>;
    /// Whether IDs increase strictly with ordinal in this validated view.
    /// This permits bounded lookup of eligible entry points without vector reads.
    fn ids_are_sorted(&self) -> bool {
        false
    }
    fn id(&self, ordinal: u32) -> Result<u64>;
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>>;
    fn distance(
        &self,
        query: &[f32],
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64>;
    /// Reuses validated query state. Providers with native raw vectors can avoid
    /// recomputing its norm; existing providers retain their distance contract.
    fn distance_prepared(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        self.distance(query.coordinates(), ordinal, task)
    }
    /// Four `distance_prepared` results with the same bits. Providers with a
    /// batched kernel override this.
    fn distances_prepared(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinals: [u32; 4],
        task: Option<&RuntimeTaskContext>,
    ) -> Result<[f64; 4]> {
        let mut distances = [0.0; 4];
        for (distance, ordinal) in distances.iter_mut().zip(ordinals) {
            checkpoint(task)?;
            *distance = self.distance_prepared(query, ordinal, task)?;
        }
        Ok(distances)
    }
    /// Like [`Self::distance_prepared`], allowing providers that decode rows
    /// (such as Float16 artifacts) to reuse per-query scratch buffers.
    fn distance_prepared_with_scratch(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinal: u32,
        _scratch: &mut DiskAnnDistanceScratch,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        self.distance_prepared(query, ordinal, task)
    }
    /// Like [`Self::distances_prepared`], allowing providers that decode rows
    /// to reuse per-query scratch buffers across batches.
    fn distances_prepared_with_scratch(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinals: [u32; 4],
        _scratch: &mut DiskAnnDistanceScratch,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<[f64; 4]> {
        self.distances_prepared(query, ordinals, task)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct DiskAnnSearchOptions<'a> {
    /// Maximum retained navigation candidates, independent of the output k.
    pub beam_width: usize,
    /// Bound unique visits, ID lookup steps and eligible-entry selection steps.
    /// Refuse rather than return partial results when this work bound is hit.
    pub max_visited: usize,
    pub max_working_bytes: usize,
    pub task: Option<&'a RuntimeTaskContext>,
    /// Raw distance of the worst result the caller already holds from other
    /// graphs, once it holds as many as it returns. A complete graph search may
    /// then end before its beam is expanded: hits worse than this distance are
    /// complete only up to the shortened traversal. Filtered traversal ignores it.
    pub result_bound: Option<f64>,
}

impl Default for DiskAnnSearchOptions<'_> {
    fn default() -> Self {
        Self {
            beam_width: 128,
            max_visited: 1_000_000,
            max_working_bytes: 64 << 20,
            task: None,
            result_bound: None,
        }
    }
}

impl DiskAnnSearchOptions<'_> {
    /// Complete navigation and result workspace, before any query allocation.
    pub fn working_memory_bound(self, node_count: usize, top_k: usize) -> Result<usize> {
        if node_count > u32::MAX as usize {
            return Err(corrupt("DiskANN provider count exceeds ordinal space"));
        }
        if self.beam_width == 0 || top_k > self.beam_width || self.max_visited == 0 {
            return Err(configuration(
                "DiskANN requires a positive beam/work bound and top-k <= beam width",
            ));
        }
        if node_count == 0 || top_k == 0 {
            return Ok(0);
        }
        scratch_bytes(
            node_count,
            self.beam_width.min(node_count),
            self.max_visited,
        )?
        .checked_add(
            top_k
                .min(node_count)
                .saturating_mul(size_of::<DiskAnnHit>()),
        )
        .ok_or_else(|| configuration("DiskANN query memory bound overflow"))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DiskAnnHit {
    pub id: u64,
    /// Raw metric distance, never the locally scaled construction distance.
    pub distance: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiskAnnSearchReport {
    pub neighbor_reads: usize,
    pub visited_nodes: usize,
    pub distance_comparisons: usize,
    pub expanded_nodes: usize,
    pub predicate_checks: usize,
    pub bridge_nodes: usize,
    pub id_lookup_steps: usize,
    pub seed_steps: usize,
    /// Traversal switched once to complete evaluation of the eligible domain.
    pub adaptive_exact_scan: bool,
    /// Traversal ended early at `DiskAnnSearchOptions::result_bound`.
    pub stopped_at_result_bound: bool,
}

#[derive(Debug)]
pub struct DiskAnnSearchOutput {
    pub hits: Vec<DiskAnnHit>,
    pub report: DiskAnnSearchReport,
}

/// Restrict scoring and the ANN window to an exact, same-generation allowlist.
/// Rejected vertices remain navigation bridges without reading their vectors.
/// This is multi-hop filtering rather than post-filtering an unfiltered window.
pub fn search_diskann(
    graph: &impl DiskAnnRead,
    query: &[f32],
    top_k: usize,
    candidates: Option<CandidateSet<'_>>,
    options: DiskAnnSearchOptions<'_>,
) -> Result<DiskAnnSearchOutput> {
    search_diskann_inner(graph, query, top_k, candidates, None, options, None)
        .map(|(output, _, _)| output)
}

/// Like [`search_diskann`], reusing a caller-owned per-query scratch across
/// multiple immutable graph segments to avoid reallocating `Seen`, `Bridges`,
/// `beam`, and coordinate-decode buffers on every layer.
#[doc(hidden)]
pub fn search_diskann_with_scratch(
    graph: &impl DiskAnnRead,
    query: &[f32],
    top_k: usize,
    candidates: Option<CandidateSet<'_>>,
    options: DiskAnnSearchOptions<'_>,
    scratch: &mut DiskAnnSearchScratch,
) -> Result<DiskAnnSearchOutput> {
    search_diskann_inner(
        graph,
        query,
        top_k,
        candidates,
        None,
        options,
        Some(scratch),
    )
    .map(|(output, _, _)| output)
}

/// Graph ordinals retracted from results, as one flag or one bit per vertex.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub enum ExcludedOrdinals<'a> {
    Flags(&'a [bool]),
    /// Bit `n % 64` of `words[n / 64]` retracts ordinal `n` of `len`.
    Bits {
        words: &'a [u64],
        len: usize,
    },
}

impl ExcludedOrdinals<'_> {
    fn len(self) -> usize {
        match self {
            Self::Flags(flags) => flags.len(),
            Self::Bits { len, .. } => len,
        }
    }

    /// Whether `ordinal`, which must be below the graph's length, is retracted.
    #[inline]
    pub fn contains(self, ordinal: usize) -> bool {
        match self {
            Self::Flags(flags) => flags[ordinal],
            Self::Bits { words, .. } => words[ordinal / 64] & (1 << (ordinal % 64)) != 0,
        }
    }
}

/// Like [`search_diskann_with_scratch`], retracting graph ordinals marked
/// in `excluded` without materializing a sorted allowlist. Retracted vertices
/// still act as traversal bridges so graph connectivity is preserved.
#[doc(hidden)]
pub fn search_diskann_with_scratch_and_excluded(
    graph: &impl DiskAnnRead,
    query: &[f32],
    top_k: usize,
    excluded: ExcludedOrdinals<'_>,
    options: DiskAnnSearchOptions<'_>,
    scratch: &mut DiskAnnSearchScratch,
) -> Result<DiskAnnSearchOutput> {
    search_diskann_inner(
        graph,
        query,
        top_k,
        None,
        Some(excluded),
        options,
        Some(scratch),
    )
    .map(|(output, _, _)| output)
}

#[cfg(test)]
pub(super) fn search_diskann_with_scratch_stats(
    graph: &impl DiskAnnRead,
    query: &[f32],
    top_k: usize,
    candidates: Option<CandidateSet<'_>>,
    options: DiskAnnSearchOptions<'_>,
) -> Result<(DiskAnnSearchOutput, usize, bool)> {
    search_diskann_inner(graph, query, top_k, candidates, None, options, None)
}

fn search_diskann_inner(
    graph: &impl DiskAnnRead,
    query: &[f32],
    top_k: usize,
    candidates: Option<CandidateSet<'_>>,
    excluded: Option<ExcludedOrdinals<'_>>,
    options: DiskAnnSearchOptions<'_>,
    reusable: Option<&mut DiskAnnSearchScratch>,
) -> Result<(DiskAnnSearchOutput, usize, bool)> {
    checkpoint(options.task)?;
    if graph.len() > u32::MAX as usize {
        return Err(corrupt("DiskANN provider count exceeds ordinal space"));
    }
    let query = validate_query(graph.dimension(), graph.metric(), query, options.task)?;
    if options.beam_width == 0 || top_k > options.beam_width || options.max_visited == 0 {
        return Err(configuration(
            "DiskANN requires a positive beam/work bound and top-k <= beam width",
        ));
    }
    if options
        .result_bound
        .is_some_and(|bound| !bound.is_finite() || bound < 0.0)
    {
        return Err(configuration(
            "DiskANN result bound must be a finite distance",
        ));
    }
    if let Some(candidates) = candidates {
        if !candidates.exact {
            return Err(configuration("DiskANN requires an exact eligible domain"));
        }
        let mut previous = None;
        for chunk in candidates.ids.chunks(4096) {
            checkpoint(options.task)?;
            if previous.is_some_and(|last| last >= chunk[0])
                || chunk.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(configuration("DiskANN allowlist must be sorted and unique"));
            }
            previous = chunk.last().copied();
        }
    }
    if candidates.is_some() && excluded.is_some() {
        return Err(configuration(
            "DiskANN cannot combine an allowlist and an exclusion mask",
        ));
    }
    let mut excluded_count = 0usize;
    if let Some(excluded) = excluded {
        if excluded.len() != graph.len() {
            return Err(configuration(
                "DiskANN exclusion mask length must match graph node count",
            ));
        }
        if let ExcludedOrdinals::Bits { words, len } = excluded
            && words.len() != len.div_ceil(64)
        {
            return Err(configuration("DiskANN exclusion bitmap has the wrong size"));
        }
        for ordinal in 0..excluded.len() {
            if ordinal % 4096 == 0 {
                checkpoint(options.task)?;
            }
            excluded_count += usize::from(excluded.contains(ordinal));
        }
    }
    let eligible_count = graph.len().saturating_sub(excluded_count);
    if top_k == 0
        || graph.is_empty()
        || eligible_count == 0
        || candidates.is_some_and(|set| set.ids.is_empty())
    {
        return Ok((
            DiskAnnSearchOutput {
                hits: Vec::new(),
                report: DiskAnnSearchReport::default(),
            },
            0,
            false,
        ));
    }
    let beam_width = options.beam_width.min(graph.len());
    let required = options.working_memory_bound(graph.len(), top_k)?;
    require_memory(required, options.max_working_bytes)?;
    let initial_beam = candidates
        .filter(|set| graph.ids_are_sorted() && set.ids.len() <= beam_width)
        .map_or(beam_width, |set| set.ids.len().max(top_k))
        .min(beam_width);
    let mut local_scratch;
    let mut local_distance;
    let (scratch, distance_scratch) = match reusable {
        Some(holder) => {
            if holder.allocated_bytes() > options.max_working_bytes {
                // Release retained scratch + distance buffers before allocating
                // a replacement so old and new buffers never overlap in memory.
                holder.release();
            } else {
                let needs_replace = match holder.scratch.as_mut() {
                    Some(existing) => !existing.prepare_for(
                        graph.len(),
                        initial_beam,
                        beam_width,
                        options.max_visited,
                        options.task,
                    )?,
                    None => false,
                };
                if needs_replace {
                    holder.scratch = None;
                }
            }
            if holder.scratch.is_none() {
                holder.scratch = Some(Scratch::new_with_initial_beam(
                    graph.len(),
                    initial_beam,
                    options.max_visited,
                )?);
            }
            (
                holder.scratch.as_mut().expect("initialized scratch"),
                &mut holder.distance,
            )
        }
        None => {
            local_scratch =
                Scratch::new_with_initial_beam(graph.len(), initial_beam, options.max_visited)?;
            local_distance = DiskAnnDistanceScratch::default();
            (&mut local_scratch, &mut local_distance)
        }
    };
    let report = if let Some(candidates) = candidates.filter(|_| graph.ids_are_sorted()) {
        traverse_filtered(
            graph,
            &query,
            top_k,
            candidates,
            scratch,
            distance_scratch,
            options,
        )?
    } else {
        let filter = candidates.map_or(CandidateFilter::All, |set| {
            CandidateFilter::from_candidates(set, false)
        });
        let probe = candidates
            .is_none()
            .then(|| {
                exact::SpreadProbe::new(graph, eligible_count, 0, options).map(|probe| {
                    if excluded.is_some() {
                        probe.with_excluded(graph.len())
                    } else {
                        probe
                    }
                })
            })
            .flatten();
        let allows_bound = candidates.is_none()
            && (excluded.is_none()
                || (graph.ids_are_sorted()
                    && bound::allows_filtered_domain(eligible_count, graph.len())));
        let bound = allows_bound
            .then(|| bound::ResultBound::new(graph, top_k, options))
            .flatten();
        let mut report = traverse_with_policy(
            graph,
            scratch,
            options,
            probe,
            bound,
            VisitPolicy {
                allowed: |id| Ok(filter.contains(id)),
                excluded,
                score: QueryScorer {
                    graph,
                    query: &query,
                    scratch: distance_scratch,
                    task: options.task,
                },
                expand_rejected: true,
            },
        )?;
        if report.adaptive_exact_scan {
            exact::complete(
                graph,
                &query,
                top_k,
                None,
                excluded,
                scratch,
                distance_scratch,
                options,
                &mut report,
            )?;
        }
        report
    };
    let mut hits = Vec::with_capacity(top_k.min(scratch.beam.len()));
    for neighbor in scratch.beam.iter().take(top_k) {
        checkpoint(options.task)?;
        hits.push(DiskAnnHit {
            id: neighbor.id,
            distance: neighbor.distance,
        });
    }
    #[cfg(test)]
    let (peak_scratch_bytes, final_is_dense) =
        (scratch.peak_allocated_bytes(), scratch.seen.is_dense());
    #[cfg(not(test))]
    let (peak_scratch_bytes, final_is_dense) = (0usize, false);
    Ok((
        DiskAnnSearchOutput { hits, report },
        peak_scratch_bytes,
        final_is_dense,
    ))
}

#[derive(Debug, Clone, Copy)]
struct Neighbor {
    ordinal: u32,
    id: u64,
    distance: f64,
    expanded: bool,
}

impl PartialEq for Neighbor {
    fn eq(&self, other: &Self) -> bool {
        self.compare(other).is_eq()
    }
}
impl Eq for Neighbor {}
impl PartialOrd for Neighbor {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Neighbor {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.compare(other)
    }
}

impl Neighbor {
    fn compare(&self, other: &Self) -> std::cmp::Ordering {
        self.distance
            .total_cmp(&other.distance)
            .then_with(|| self.id.cmp(&other.id))
    }
}

/// Inline geometric bridge chunks (`64, 128, 256, ...`) cover up to `u32::MAX`
/// ordinals in 27 slots with zero heap chunk-header overhead and zero data
/// reallocations, preserving the exact `count.min(max_visited) * 4` bound.
const INITIAL_BRIDGE_CHUNK: usize = 64;
const BRIDGE_CHUNK_SLOTS: usize = 27;

struct Bridges {
    chunks: [Vec<u32>; BRIDGE_CHUNK_SLOTS],
    active: usize,
    max_bridges: usize,
    allocated: usize,
}

impl Bridges {
    fn new(max_bridges: usize) -> Self {
        Self {
            chunks: std::array::from_fn(|_| Vec::new()),
            active: 0,
            max_bridges,
            allocated: 0,
        }
    }

    #[inline]
    fn push(&mut self, ordinal: u32) {
        if self.active > 0 {
            let chunk = &mut self.chunks[self.active - 1];
            if chunk.len() < chunk.capacity() {
                chunk.push(ordinal);
                return;
            }
        }
        self.push_new_chunk(ordinal);
    }

    #[cold]
    fn push_new_chunk(&mut self, ordinal: u32) {
        let slot = self.active;
        let chunk = &mut self.chunks[slot];
        if chunk.capacity() == 0 {
            let remaining = self.max_bridges.saturating_sub(self.allocated);
            let step = INITIAL_BRIDGE_CHUNK
                .checked_shl(slot as u32)
                .unwrap_or(remaining);
            let cap = remaining.min(step).max(1);
            chunk.reserve_exact(cap);
            self.allocated += chunk.capacity();
        }
        chunk.push(ordinal);
        self.active += 1;
    }

    #[inline]
    fn pop(&mut self) -> Option<u32> {
        while self.active > 0 {
            let slot = self.active - 1;
            if let Some(ordinal) = self.chunks[slot].pop() {
                return Some(ordinal);
            }
            if slot == 0 {
                return None;
            }
            self.active -= 1;
        }
        None
    }

    fn clear(&mut self) {
        if self.allocated == 0 {
            return;
        }
        for slot in (1..self.chunks.len()).rev() {
            if self.chunks[slot].capacity() > 0 {
                let empty = std::mem::take(&mut self.chunks[slot]);
                self.allocated = self.allocated.saturating_sub(empty.capacity());
            }
        }
        self.chunks[0].clear();
        self.active = usize::from(self.chunks[0].capacity() > 0);
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.chunks[..self.active].iter().all(Vec::is_empty)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.chunks[..self.active].iter().map(Vec::len).sum()
    }

    fn capacity(&self) -> usize {
        self.chunks.iter().map(Vec::capacity).sum()
    }

    fn allocated_bytes(&self) -> usize {
        self.capacity() * size_of::<u32>()
    }

    #[cfg(test)]
    fn to_vec(&self) -> Vec<u32> {
        let mut items = Vec::with_capacity(self.len());
        for chunk in &self.chunks[..self.active] {
            items.extend_from_slice(chunk);
        }
        items
    }
}

#[cfg(test)]
impl<const N: usize> PartialEq<[u32; N]> for Bridges {
    fn eq(&self, other: &[u32; N]) -> bool {
        self.to_vec().as_slice() == other.as_slice()
    }
}

#[cfg(test)]
impl std::fmt::Debug for Bridges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.to_vec().fmt(f)
    }
}

struct Scratch {
    seen: Seen,
    bridges: Bridges,
    beam: Vec<Neighbor>,
    /// Lower bound on the first unexpanded entry in `beam` during `walk`.
    next_unexpanded: usize,
    /// Construction needs all visited candidates, not just the final beam.
    visited: Vec<u32>,
    collect_visited: bool,
    #[cfg(test)]
    peak_allocated_bytes: usize,
}

impl Scratch {
    #[cfg(test)]
    fn new(count: usize, beam: usize, max_visited: usize) -> Result<Self> {
        Self::new_with_initial_beam(count, beam, max_visited)
    }

    fn new_with_initial_beam(
        count: usize,
        initial_beam: usize,
        max_visited: usize,
    ) -> Result<Self> {
        let scratch = Self {
            seen: Seen::new(count, initial_beam, max_visited)?,
            bridges: Bridges::new(count.min(max_visited)),
            beam: Vec::with_capacity(initial_beam),
            next_unexpanded: 0,
            visited: Vec::new(),
            collect_visited: false,
            #[cfg(test)]
            peak_allocated_bytes: 0,
        };
        #[cfg(test)]
        let mut scratch = scratch;
        #[cfg(test)]
        {
            scratch.peak_allocated_bytes = scratch.allocated_bytes();
        }
        Ok(scratch)
    }

    fn prepare_for(
        &mut self,
        count: usize,
        initial_beam: usize,
        beam_width: usize,
        max_visited: usize,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<bool> {
        if !self
            .seen
            .prepare_for(count, beam_width, max_visited, task)?
        {
            return Ok(false);
        }
        self.bridges.clear();
        self.bridges.max_bridges = count.min(max_visited);
        self.beam.clear();
        if self.beam.capacity() < initial_beam {
            self.beam.reserve_exact(initial_beam);
        }
        self.next_unexpanded = 0;
        self.visited.clear();
        self.collect_visited = false;
        #[cfg(test)]
        {
            self.peak_allocated_bytes = self.peak_allocated_bytes.max(self.allocated_bytes());
        }
        Ok(true)
    }

    fn new_for_build(count: usize, beam: usize) -> Self {
        let scratch = Self {
            seen: Seen::new_dense(count),
            bridges: Bridges::new(count),
            beam: Vec::with_capacity(beam),
            next_unexpanded: 0,
            visited: Vec::with_capacity(count),
            collect_visited: true,
            #[cfg(test)]
            peak_allocated_bytes: 0,
        };
        #[cfg(test)]
        let mut scratch = scratch;
        #[cfg(test)]
        {
            scratch.peak_allocated_bytes = scratch.allocated_bytes();
        }
        scratch
    }

    #[inline(always)]
    fn set_seen(
        &mut self,
        ordinal: u32,
        state: u8,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        let transient = self.seen.set(ordinal, state, task).map_err(|err| *err)?;
        #[cfg(test)]
        {
            let peak = self.allocated_bytes().saturating_add(transient);
            self.peak_allocated_bytes = self.peak_allocated_bytes.max(peak);
        }
        #[cfg(not(test))]
        let _ = transient;
        Ok(())
    }

    #[inline(always)]
    fn insert_unseen(
        &mut self,
        ordinal: u32,
        lookup: SeenLookup,
        state: u8,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        let transient = self
            .seen
            .insert_unseen(ordinal, lookup, state, task)
            .map_err(|err| *err)?;
        #[cfg(test)]
        {
            let peak = self.allocated_bytes().saturating_add(transient);
            self.peak_allocated_bytes = self.peak_allocated_bytes.max(peak);
        }
        #[cfg(not(test))]
        let _ = transient;
        Ok(())
    }

    fn push_bridge(&mut self, ordinal: u32) {
        self.bridges.push(ordinal);
        #[cfg(test)]
        {
            self.peak_allocated_bytes = self.peak_allocated_bytes.max(self.allocated_bytes());
        }
    }

    fn reset(&mut self, task: Option<&RuntimeTaskContext>) -> Result<()> {
        self.seen.reset(task)?;
        self.bridges.clear();
        self.beam.clear();
        self.next_unexpanded = 0;
        self.visited.clear();
        Ok(())
    }

    fn allocated_bytes(&self) -> usize {
        self.seen.allocated_bytes()
            + self.bridges.allocated_bytes()
            + self.beam.capacity() * size_of::<Neighbor>()
            + self.visited.capacity() * size_of::<u32>()
    }

    #[cfg(test)]
    fn peak_allocated_bytes(&self) -> usize {
        self.peak_allocated_bytes
    }
}

/// `Seen::Dense` stores plain `0..=3` states (with `dirty` skipping `reset` on
/// fresh single-query scratches) so every dense lookup is a single byte load.
const INITIAL_MIN_SPARSE_SLOTS: usize = 1024;
/// Up to 128 KiB (L1/L2 cache resident), direct dense indexing avoids sparse
/// hashing overhead on bounded-degree Vamana traversals while lazy `Bridges`
/// and clean-state resets still remove the 4x bridge allocation and double fill.
const DENSE_DIRECT_THRESHOLD: usize = 131_072;
/// Wider beams (such as the default `beam = 128`) routinely cross 2,000+ visits
/// on medium graphs and would otherwise always promote mid-query; scale the
/// direct-dense threshold up to 256 KiB (still L2-resident, while graphs above
/// 256 KiB stay in `Sparse32` up to 8,192 visits before promoting).
const MAX_BEAM_DENSE_THRESHOLD: usize = 262_144;
/// Ordinals `< 2^30` fit with a non-zero 2-bit state (`1..=3`) inside one `u32`,
/// leaving `0` as the empty sentinel and keeping `Sparse32` rehash peaks strictly
/// below the `sparse_slots(max_visited) * size_of::<u64>()` budget.
const MAX_SPARSE32_COUNT: usize = 1 << 30;

#[derive(Clone, Copy)]
enum SeenLookup {
    Seen(u8),
    EmptyDense,
    EmptySparse32(usize),
    EmptySparse64(usize),
}

enum Seen {
    Dense {
        values: Vec<u8>,
        dirty: bool,
    },
    Sparse32 {
        values: Vec<u32>,
        len: usize,
        count: usize,
        max_slots: usize,
        promote_to_dense: bool,
    },
    /// Used only for graphs exceeding `2^30` ordinals where `u32` cannot pack
    /// both ordinal and state; pre-sized to `sparse_slots(max_visited)` so it
    /// never incurs a transient rehash peak above `scratch_bytes`.
    Sparse64 {
        values: Vec<u64>,
        len: usize,
    },
}

impl Seen {
    fn new_dense(count: usize) -> Self {
        Self::Dense {
            values: vec![0; count],
            dirty: false,
        }
    }

    fn new(count: usize, beam: usize, max_visited: usize) -> Result<Self> {
        if count == 0 {
            return Ok(Self::new_dense(0));
        }
        if count <= max_visited {
            let direct_dense_limit = DENSE_DIRECT_THRESHOLD
                .max(beam.saturating_mul(2_048).min(MAX_BEAM_DENSE_THRESHOLD));
            if count > MAX_SPARSE32_COUNT || count <= direct_dense_limit {
                return Ok(Self::new_dense(count));
            }
            let initial_slots = initial_sparse_slots_for_dense(beam, count);
            if count <= initial_slots.saturating_mul(size_of::<u32>()) {
                return Ok(Self::new_dense(count));
            }
            return Ok(Self::Sparse32 {
                values: vec![0; initial_slots],
                len: 0,
                count,
                max_slots: usize::MAX,
                promote_to_dense: true,
            });
        }
        let max_slots = sparse_slots(max_visited)?;
        if count > MAX_SPARSE32_COUNT {
            return Ok(Self::Sparse64 {
                values: vec![u64::MAX; max_slots],
                len: 0,
            });
        }
        let initial_slots = initial_sparse_slots_capped(beam, max_slots);
        Ok(Self::Sparse32 {
            values: vec![0; initial_slots],
            len: 0,
            count,
            max_slots,
            promote_to_dense: false,
        })
    }

    fn reset(&mut self, task: Option<&RuntimeTaskContext>) -> Result<()> {
        checkpoint(task)?;
        match self {
            Self::Dense { values, dirty } => {
                if !*dirty {
                    return Ok(());
                }
                for chunk in values.chunks_mut(16_384) {
                    checkpoint(task)?;
                    chunk.fill(0);
                }
                *dirty = false;
            }
            Self::Sparse32 { values, len, .. } => {
                if *len == 0 {
                    return Ok(());
                }
                for chunk in values.chunks_mut(8192) {
                    checkpoint(task)?;
                    chunk.fill(0);
                }
                *len = 0;
            }
            Self::Sparse64 { values, len } => {
                if *len == 0 {
                    return Ok(());
                }
                for chunk in values.chunks_mut(4096) {
                    checkpoint(task)?;
                    chunk.fill(u64::MAX);
                }
                *len = 0;
            }
        }
        Ok(())
    }

    #[inline]
    fn hash32(ordinal: u32) -> usize {
        // Bijective 32-bit mix folds high bits into low bits so strided
        // ordinals (e.g. `i * 65_536`) spread across buckets in 3 ALU ops.
        let mixed = (ordinal ^ (ordinal >> 16)).wrapping_mul(0x9e37_79b1);
        (mixed ^ (mixed >> 16)) as usize
    }

    #[inline]
    fn slot32(values: &[u32], ordinal: u32) -> usize {
        let mask = values.len() - 1;
        let mut position = Self::hash32(ordinal) & mask;
        while values[position] != 0 && (values[position] >> 2) != ordinal {
            position = (position + 1) & mask;
        }
        position
    }

    #[inline]
    fn slot64(values: &[u64], ordinal: u32) -> usize {
        let mask = values.len() - 1;
        let mut position = Self::hash32(ordinal) & mask;
        while values[position] != u64::MAX && values[position] as u32 != ordinal {
            position = (position + 1) & mask;
        }
        position
    }

    #[inline(always)]
    fn lookup(&self, ordinal: u32) -> SeenLookup {
        match self {
            Self::Dense { values, .. } => {
                let state = values[ordinal as usize];
                if state != 0 {
                    SeenLookup::Seen(state)
                } else {
                    SeenLookup::EmptyDense
                }
            }
            Self::Sparse32 { values, .. } => {
                let position = Self::slot32(values, ordinal);
                let value = values[position];
                if value == 0 {
                    SeenLookup::EmptySparse32(position)
                } else {
                    SeenLookup::Seen((value & 0x03) as u8)
                }
            }
            Self::Sparse64 { values, .. } => {
                let position = Self::slot64(values, ordinal);
                let value = values[position];
                if value == u64::MAX {
                    SeenLookup::EmptySparse64(position)
                } else {
                    SeenLookup::Seen((value >> 32) as u8)
                }
            }
        }
    }

    #[inline(always)]
    fn state(&self, ordinal: u32) -> u8 {
        match self {
            Self::Dense { values, .. } => values[ordinal as usize],
            Self::Sparse32 { values, .. } => {
                let value = values[Self::slot32(values, ordinal)];
                if value == 0 {
                    0
                } else {
                    (value & 0x03) as u8
                }
            }
            Self::Sparse64 { values, .. } => {
                let value = values[Self::slot64(values, ordinal)];
                if value == u64::MAX {
                    0
                } else {
                    (value >> 32) as u8
                }
            }
        }
    }

    /// Inserts a newly admitted unseen `ordinal` with `state` (`1..=3`), reusing
    /// the slot position from `lookup` to avoid a second hash probe.
    #[inline(always)]
    fn insert_unseen(
        &mut self,
        ordinal: u32,
        lookup: SeenLookup,
        state: u8,
        task: Option<&RuntimeTaskContext>,
    ) -> std::result::Result<usize, Box<ProjectionError>> {
        debug_assert!((1..=3).contains(&state));
        let masked = state & 0x03;
        match (self, lookup) {
            (Self::Dense { values, dirty }, SeenLookup::EmptyDense) => {
                values[ordinal as usize] = masked;
                *dirty = true;
                Ok(0)
            }
            (Self::Sparse32 { values, len, .. }, SeenLookup::EmptySparse32(position))
                if (*len + 1).saturating_mul(2) <= values.len() =>
            {
                debug_assert!((ordinal as usize) < MAX_SPARSE32_COUNT);
                values[position] = (ordinal << 2) | u32::from(masked);
                *len += 1;
                Ok(0)
            }
            (this @ Self::Sparse32 { .. }, SeenLookup::EmptySparse32(_)) => this
                .grow_sparse32_and_insert(ordinal, masked, task)
                .map_err(Box::new),
            (Self::Sparse64 { values, len }, SeenLookup::EmptySparse64(position)) => {
                values[position] = u64::from(ordinal) | (u64::from(masked) << 32);
                *len += 1;
                Ok(0)
            }
            (this, _) => this.set(ordinal, masked, task),
        }
    }

    /// Grows `Sparse32` by 4x (capped at `max_slots`) or promotes to `Self::Dense`
    /// when `promote_to_dense` holds and `next_slots * 16 > count`. Checks task
    /// cancellation/deadline in bounded chunks during initialization and migration.
    #[cold]
    fn grow_sparse32_and_insert(
        &mut self,
        ordinal: u32,
        state: u8,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<usize> {
        if task.is_some() {
            return self.grow_sparse32_with_checkpoint(ordinal, state, || checkpoint(task));
        }
        let Self::Sparse32 {
            values,
            len,
            count,
            max_slots,
            promote_to_dense,
        } = self
        else {
            unreachable!("grow_sparse32_and_insert called on non-Sparse32 Seen");
        };
        debug_assert!((ordinal as usize) < MAX_SPARSE32_COUNT);
        let old_bytes = values.capacity() * size_of::<u32>();
        let next_slots = values.len().saturating_mul(4).min(*max_slots);
        if *promote_to_dense && next_slots.saturating_mul(16) > *count {
            let mut dense = vec![0u8; *count];
            for &entry in values.iter() {
                if entry != 0 {
                    dense[(entry >> 2) as usize] = (entry & 0x03) as u8;
                }
            }
            dense[ordinal as usize] = state & 0x03;
            *self = Self::Dense {
                values: dense,
                dirty: true,
            };
            return Ok(old_bytes);
        }
        let mut grown = vec![0u32; next_slots];
        let mask = next_slots - 1;
        for &entry in values.iter() {
            if entry == 0 {
                continue;
            }
            let mut target = Self::hash32(entry >> 2) & mask;
            while grown[target] != 0 {
                target = (target + 1) & mask;
            }
            grown[target] = entry;
        }
        let mut position = Self::hash32(ordinal) & mask;
        while grown[position] != 0 {
            position = (position + 1) & mask;
        }
        grown[position] = (ordinal << 2) | u32::from(state & 0x03);
        *values = grown;
        *len += 1;
        Ok(old_bytes)
    }

    #[cold]
    fn grow_sparse32_with_checkpoint(
        &mut self,
        ordinal: u32,
        state: u8,
        mut on_chunk: impl FnMut() -> Result<()>,
    ) -> Result<usize> {
        on_chunk()?;
        let Self::Sparse32 {
            values,
            len,
            count,
            max_slots,
            promote_to_dense,
        } = self
        else {
            unreachable!("grow_sparse32_with_checkpoint called on non-Sparse32 Seen");
        };
        debug_assert!((ordinal as usize) < MAX_SPARSE32_COUNT);
        let old_bytes = values.capacity() * size_of::<u32>();
        let next_slots = values.len().saturating_mul(4).min(*max_slots);
        if *promote_to_dense && next_slots.saturating_mul(16) > *count {
            let mut dense = Vec::with_capacity(*count);
            while dense.len() < *count {
                on_chunk()?;
                let end = dense.len().saturating_add(16_384).min(*count);
                dense.resize(end, 0);
            }
            for chunk in values.chunks(4_096) {
                on_chunk()?;
                for &entry in chunk {
                    if entry != 0 {
                        let existing_ordinal = (entry >> 2) as usize;
                        let existing_state = (entry & 0x03) as u8;
                        dense[existing_ordinal] = existing_state;
                    }
                }
            }
            dense[ordinal as usize] = state & 0x03;
            *self = Self::Dense {
                values: dense,
                dirty: true,
            };
            return Ok(old_bytes);
        }
        let mut grown = Vec::with_capacity(next_slots);
        while grown.len() < next_slots {
            on_chunk()?;
            let end = grown.len().saturating_add(4_096).min(next_slots);
            grown.resize(end, 0);
        }
        let mask = next_slots - 1;
        let mut work = 0usize;
        for &entry in values.iter() {
            work += 1;
            if work >= 4_096 {
                on_chunk()?;
                work = 0;
            }
            if entry == 0 {
                continue;
            }
            let existing_ordinal = entry >> 2;
            let mut target = Self::hash32(existing_ordinal) & mask;
            if grown[target] != 0 {
                loop {
                    target = (target + 1) & mask;
                    work += 1;
                    if work >= 4_096 {
                        on_chunk()?;
                        work = 0;
                    }
                    if grown[target] == 0 {
                        break;
                    }
                }
            }
            grown[target] = entry;
        }
        let mut position = Self::hash32(ordinal) & mask;
        while grown[position] != 0 {
            position = (position + 1) & mask;
            work += 1;
            if work >= 4_096 {
                on_chunk()?;
                work = 0;
            }
        }
        grown[position] = (ordinal << 2) | u32::from(state & 0x03);
        *values = grown;
        *len += 1;
        Ok(old_bytes)
    }

    /// Sets `ordinal`'s state (`1..=3`) and returns the byte size of any old
    /// table held live alongside a newly allocated replacement during growth.
    #[inline(always)]
    fn set(
        &mut self,
        ordinal: u32,
        state: u8,
        task: Option<&RuntimeTaskContext>,
    ) -> std::result::Result<usize, Box<ProjectionError>> {
        debug_assert!((1..=3).contains(&state));
        match self {
            Self::Dense { values, dirty } => {
                values[ordinal as usize] = state & 0x03;
                *dirty = true;
                Ok(0)
            }
            Self::Sparse32 { values, len, .. } => {
                debug_assert!((ordinal as usize) < MAX_SPARSE32_COUNT);
                let encoded = (ordinal << 2) | u32::from(state & 0x03);
                let position = Self::slot32(values, ordinal);
                if values[position] != 0 {
                    values[position] = encoded;
                    return Ok(0);
                }
                if (*len + 1).saturating_mul(2) > values.len() {
                    return self
                        .grow_sparse32_and_insert(ordinal, state, task)
                        .map_err(Box::new);
                }
                values[position] = encoded;
                *len += 1;
                Ok(0)
            }
            Self::Sparse64 { values, len } => {
                let position = Self::slot64(values, ordinal);
                if values[position] == u64::MAX {
                    *len += 1;
                }
                values[position] = u64::from(ordinal) | (u64::from(state) << 32);
                Ok(0)
            }
        }
    }

    fn prepare_for(
        &mut self,
        count: usize,
        beam: usize,
        max_visited: usize,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<bool> {
        if count == 0 {
            self.reset(task)?;
            return Ok(true);
        }
        match self {
            Self::Dense { values, dirty } if count <= max_visited && values.capacity() >= count => {
                if *dirty {
                    for chunk in values.chunks_mut(16_384) {
                        checkpoint(task)?;
                        chunk.fill(0);
                    }
                    *dirty = false;
                }
                if values.len() < count {
                    values.resize(count, 0);
                } else {
                    values.truncate(count);
                }
                Ok(true)
            }
            Self::Sparse32 {
                values,
                len,
                count: existing_count,
                max_slots: existing_max,
                promote_to_dense,
            } if count > max_visited && count <= MAX_SPARSE32_COUNT => {
                let target_max_slots = sparse_slots(max_visited)?;
                let target_initial = initial_sparse_slots_capped(beam, target_max_slots);
                if values.capacity() < target_initial || values.capacity() > target_max_slots {
                    return Ok(false);
                }
                if *len != 0 {
                    for chunk in values.chunks_mut(8192) {
                        checkpoint(task)?;
                        chunk.fill(0);
                    }
                    *len = 0;
                }
                *existing_count = count;
                *existing_max = target_max_slots;
                *promote_to_dense = false;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn allocated_bytes(&self) -> usize {
        match self {
            Self::Dense { values, .. } => values.capacity() * size_of::<u8>(),
            Self::Sparse32 { values, .. } => values.capacity() * size_of::<u32>(),
            Self::Sparse64 { values, .. } => values.capacity() * size_of::<u64>(),
        }
    }

    #[cfg(test)]
    fn is_dense(&self) -> bool {
        matches!(self, Self::Dense { .. })
    }
}

fn traverse(
    graph: &impl DiskAnnRead,
    scratch: &mut Scratch,
    options: DiskAnnSearchOptions<'_>,
    probe: Option<exact::SpreadProbe>,
    bound: Option<bound::ResultBound>,
    allowed: impl FnMut(u64) -> Result<bool>,
    score: impl Scorer,
) -> Result<DiskAnnSearchReport> {
    traverse_with_policy(
        graph,
        scratch,
        options,
        probe,
        bound,
        VisitPolicy {
            allowed,
            excluded: None,
            score,
            expand_rejected: true,
        },
    )
}

fn traverse_with_policy<'a>(
    graph: &impl DiskAnnRead,
    scratch: &mut Scratch,
    options: DiskAnnSearchOptions<'_>,
    probe: Option<exact::SpreadProbe>,
    bound: Option<bound::ResultBound>,
    mut policy: VisitPolicy<'a, impl FnMut(u64) -> Result<bool>, impl Scorer>,
) -> Result<DiskAnnSearchReport> {
    scratch.reset(options.task)?;
    let mut report = DiskAnnSearchReport::default();
    let Some(entry) = graph.entry_point() else {
        if !graph.is_empty() {
            return Err(corrupt("nonempty DiskANN graph has no entry point"));
        }
        return Ok(report);
    };
    discover(graph, entry, scratch, options, &mut report, &mut policy)?;
    let decisions = Decisions {
        feedback: None,
        probe,
        bound,
    };
    walk(graph, scratch, options, report, policy, decisions)
}

fn traverse_filtered(
    graph: &impl DiskAnnRead,
    query: &hawdb_core::vector::PreparedVectorQuery<'_>,
    top_k: usize,
    candidates: CandidateSet<'_>,
    scratch: &mut Scratch,
    distance_scratch: &mut DiskAnnDistanceScratch,
    options: DiskAnnSearchOptions<'_>,
) -> Result<DiskAnnSearchReport> {
    scratch.reset(options.task)?;
    let mut report = DiskAnnSearchReport::default();
    let ordinal_ids = lookup_id(graph, 0, options, &mut report)? == 0
        && lookup_id(graph, (graph.len() - 1) as u32, options, &mut report)?
            == (graph.len() - 1) as u64;
    let complete_domain = ordinal_ids
        && candidates.ids.len() == graph.len()
        && candidates.ids.first() == Some(&0)
        && candidates.ids.last() == Some(&((graph.len() - 1) as u64));
    let filter = CandidateFilter::from_candidates(candidates, complete_domain);
    let mut policy = VisitPolicy {
        allowed: |id| Ok(filter.contains(id)),
        excluded: None,
        score: QueryScorer {
            graph,
            query,
            scratch: distance_scratch,
            task: options.task,
        },
        expand_rejected: true,
    };
    if !complete_domain {
        let samples = candidates.ids.len().min(options.beam_width);
        let mut pending = Pending::default();
        for index in 0..samples {
            charge_query_work(options, &report)?;
            report.seed_steps += 1;
            let id = candidates.ids[seed_position(index, samples, candidates.ids.len())];
            let ordinal = if ordinal_ids {
                (id < graph.len() as u64).then_some(id as u32)
            } else {
                find_id(graph, id, options, &mut report)?
            };
            if let Some(ordinal) = ordinal
                && let Some(id) = admit(graph, ordinal, scratch, options, &mut report, &mut policy)?
            {
                pending.push(ordinal, id);
                if pending.len == 4 {
                    score_pending(
                        graph,
                        &mut pending,
                        scratch,
                        options,
                        &mut report,
                        &mut policy,
                    )?;
                }
            }
        }
        score_pending(
            graph,
            &mut pending,
            scratch,
            options,
            &mut report,
            &mut policy,
        )?;
        // Every eligible ID has been looked up. Link traversal cannot add a hit.
        if candidates.ids.len() <= options.beam_width {
            return Ok(report);
        }
    }
    let probe = exact::SpreadProbe::new(
        graph,
        candidates.ids.len(),
        report.distance_comparisons,
        options,
    )
    .map(|probe| {
        if complete_domain {
            probe
        } else {
            probe.with_filter(graph.len(), ordinal_ids)
        }
    });
    let entry = graph
        .entry_point()
        .ok_or_else(|| corrupt("nonempty DiskANN graph has no entry point"))?;
    discover(graph, entry, scratch, options, &mut report, &mut policy)?;
    let feedback = (!complete_domain).then(|| {
        feedback::FilteredFeedback::new(graph.len(), candidates.ids.len(), ordinal_ids, &report)
    });
    let in_graph_eligible = if ordinal_ids {
        candidates
            .ids
            .partition_point(|&id| id < graph.len() as u64)
    } else {
        0
    };
    let allows_bound = complete_domain
        || (ordinal_ids && bound::allows_filtered_domain(in_graph_eligible, graph.len()));
    let bound = allows_bound
        .then(|| bound::ResultBound::new(graph, top_k, options))
        .flatten();
    let decisions = Decisions {
        feedback,
        probe,
        bound,
    };
    let mut report = walk(graph, scratch, options, report, policy, decisions)?;
    if report.adaptive_exact_scan {
        // No results have escaped. Reuse the admitted workspace and cumulative
        // work counters; already scored eligible nodes need no second distance.
        let domain = (!complete_domain).then_some((candidates, ordinal_ids));
        exact::complete(
            graph,
            query,
            top_k,
            domain,
            None,
            scratch,
            distance_scratch,
            options,
            &mut report,
        )?;
    }
    Ok(report)
}

// One independently mixed entry from each disjoint ID-list bucket. Stratifying
// avoids duplicate seeds and requires no allocation or retry loop.
fn seed_position(index: usize, samples: usize, count: usize) -> usize {
    let start = (index as u128 * count as u128 / samples as u128) as usize;
    let end = ((index as u128 + 1) * count as u128 / samples as u128) as usize;
    let mut mixed = (index as u64) ^ (count as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    start + ((mixed ^ (mixed >> 31)) % (end - start) as u64) as usize
}

fn lookup_id(
    graph: &impl DiskAnnRead,
    ordinal: u32,
    options: DiskAnnSearchOptions<'_>,
    report: &mut DiskAnnSearchReport,
) -> Result<u64> {
    charge_query_work(options, report)?;
    report.id_lookup_steps += 1;
    graph.id(ordinal)
}

fn find_id(
    graph: &impl DiskAnnRead,
    id: u64,
    options: DiskAnnSearchOptions<'_>,
    report: &mut DiskAnnSearchReport,
) -> Result<Option<u32>> {
    let (mut left, mut right) = (0, graph.len());
    while left < right {
        let middle = left + (right - left) / 2;
        match lookup_id(graph, middle as u32, options, report)?.cmp(&id) {
            std::cmp::Ordering::Less => left = middle + 1,
            std::cmp::Ordering::Greater => right = middle,
            std::cmp::Ordering::Equal => return Ok(Some(middle as u32)),
        }
    }
    Ok(None)
}

/// When traversal may end before its beam is expanded.
struct Decisions {
    feedback: Option<feedback::FilteredFeedback>,
    probe: Option<exact::SpreadProbe>,
    bound: Option<bound::ResultBound>,
}

fn walk(
    graph: &impl DiskAnnRead,
    scratch: &mut Scratch,
    options: DiskAnnSearchOptions<'_>,
    mut report: DiskAnnSearchReport,
    mut policy: VisitPolicy<impl FnMut(u64) -> Result<bool>, impl Scorer>,
    decisions: Decisions,
) -> Result<DiskAnnSearchReport> {
    let Decisions {
        feedback,
        probe,
        bound,
    } = decisions;
    let mut eligible_expansions = 0;
    loop {
        checkpoint(options.task)?;
        let (ordinal, bridge) = if let Some(bridge) = scratch.bridges.pop() {
            (bridge, true)
        } else if let Some(offset) = scratch.beam[scratch.next_unexpanded..]
            .iter()
            .position(|value| !value.expanded)
        {
            let rank = scratch.next_unexpanded + offset;
            if probe
                .as_ref()
                .is_some_and(|probe| probe.should_scan(eligible_expansions, &report, options))
            {
                report.adaptive_exact_scan = true;
                return Ok(report);
            }
            if bound
                .as_ref()
                .is_some_and(|bound| bound.should_stop(rank, &scratch.beam))
            {
                report.stopped_at_result_bound = true;
                return Ok(report);
            }
            eligible_expansions += 1;
            let neighbor = &mut scratch.beam[rank];
            neighbor.expanded = true;
            scratch.next_unexpanded = rank + 1;
            (neighbor.ordinal, false)
        } else {
            break;
        };
        policy.expand_rejected = feedback.is_none() || !bridge;
        report.expanded_nodes += 1;
        // Feedback may stop after any neighbor only while its necessary
        // conditions remain reachable within this vertex's degree bound;
        // otherwise score in 4-way batches with bit-identical decisions.
        let batch = if feedback.as_ref().is_some_and(|feedback| {
            feedback.can_fire_within_degree(
                &report,
                graph.max_degree(),
                options.max_visited,
                options.task,
            )
        }) {
            1
        } else {
            4
        };
        let mut pending = Pending::default();
        for (index, neighbor) in graph.neighbors(ordinal)?.enumerate() {
            report.neighbor_reads += 1;
            if index >= graph.max_degree() {
                return Err(corrupt("DiskANN degree exceeds the provider bound"));
            }
            if let Some(id) = admit(graph, neighbor, scratch, options, &mut report, &mut policy)? {
                pending.push(neighbor, id);
            }
            if pending.len == batch {
                score_pending(
                    graph,
                    &mut pending,
                    scratch,
                    options,
                    &mut report,
                    &mut policy,
                )?;
            }
            if feedback.as_ref().is_some_and(|feedback| {
                feedback.should_scan(&report, options.max_visited, options.task)
            }) {
                report.adaptive_exact_scan = true;
                return Ok(report);
            }
        }
        score_pending(
            graph,
            &mut pending,
            scratch,
            options,
            &mut report,
            &mut policy,
        )?;
    }
    Ok(report)
}

/// Discovered vertices whose distances are not yet known.
#[derive(Default)]
struct Pending {
    ordinals: [u32; 4],
    ids: [u64; 4],
    len: usize,
}

impl Pending {
    fn push(&mut self, ordinal: u32, id: u64) {
        self.ordinals[self.len] = ordinal;
        self.ids[self.len] = id;
        self.len += 1;
    }
}

/// Distances of one or four vertices. Four at once must equal four single ones.
trait Scorer {
    fn one(&mut self, ordinal: u32) -> Result<f64>;
    fn four(&mut self, ordinals: [u32; 4]) -> Result<[f64; 4]> {
        let mut distances = [0.0; 4];
        for (distance, ordinal) in distances.iter_mut().zip(ordinals) {
            *distance = self.one(ordinal)?;
        }
        Ok(distances)
    }
}

impl<F: FnMut(u32) -> Result<f64>> Scorer for F {
    fn one(&mut self, ordinal: u32) -> Result<f64> {
        self(ordinal)
    }
}

struct QueryScorer<'a, 'q, G> {
    graph: &'a G,
    query: &'a hawdb_core::vector::PreparedVectorQuery<'q>,
    scratch: &'a mut DiskAnnDistanceScratch,
    task: Option<&'a RuntimeTaskContext>,
}

impl<G: DiskAnnRead> Scorer for QueryScorer<'_, '_, G> {
    fn one(&mut self, ordinal: u32) -> Result<f64> {
        self.graph
            .distance_prepared_with_scratch(self.query, ordinal, self.scratch, self.task)
    }
    fn four(&mut self, ordinals: [u32; 4]) -> Result<[f64; 4]> {
        self.graph
            .distances_prepared_with_scratch(self.query, ordinals, self.scratch, self.task)
    }
}

#[derive(Clone, Copy)]
enum CandidateFilter<'a> {
    /// Complete domain or unfiltered query: every valid vertex is allowed.
    All,
    /// Non-empty contiguous inclusive ID range `[first, last]`.
    Range { first: u64, last: u64 },
    /// Strictly increasing, unique ID slice bounded by `[first, last]`.
    SortedSlice {
        ids: &'a [u64],
        first: u64,
        last: u64,
    },
}

impl<'a> CandidateFilter<'a> {
    fn from_candidates(candidates: CandidateSet<'a>, complete_domain: bool) -> Self {
        if complete_domain {
            return Self::All;
        }
        let Some((&first, &last)) = candidates.ids.first().zip(candidates.ids.last()) else {
            return Self::SortedSlice {
                ids: candidates.ids,
                first: 1,
                last: 0,
            };
        };
        if last
            .checked_sub(first)
            .is_some_and(|span| span == (candidates.ids.len() as u64).saturating_sub(1))
        {
            Self::Range { first, last }
        } else {
            Self::SortedSlice {
                ids: candidates.ids,
                first,
                last,
            }
        }
    }

    #[inline]
    fn contains(self, id: u64) -> bool {
        match self {
            Self::All => true,
            Self::Range { first, last } => id >= first && id <= last,
            Self::SortedSlice { ids, first, last } => {
                id >= first && id <= last && ids.binary_search(&id).is_ok()
            }
        }
    }
}

struct VisitPolicy<'a, F, S> {
    allowed: F,
    excluded: Option<ExcludedOrdinals<'a>>,
    score: S,
    expand_rejected: bool,
}

/// Marks and charges a new vertex and returns its ID when it must be scored.
fn admit(
    graph: &impl DiskAnnRead,
    ordinal: u32,
    scratch: &mut Scratch,
    options: DiskAnnSearchOptions<'_>,
    report: &mut DiskAnnSearchReport,
    policy: &mut VisitPolicy<impl FnMut(u64) -> Result<bool>, impl Scorer>,
) -> Result<Option<u64>> {
    checkpoint(options.task)?;
    if ordinal as usize >= graph.len() {
        return Err(corrupt("DiskANN link is outside its pinned graph"));
    }
    if let Seen::Dense { values, dirty } = &mut scratch.seen {
        let slot = &mut values[ordinal as usize];
        let state = *slot;
        if state != 0 {
            // A rejected second-hop vertex can later be a first-hop neighbor of an
            // eligible vertex. Promote it once without another predicate/vector read.
            if state == 2 && policy.expand_rejected {
                *slot = 3;
                *dirty = true;
                scratch.push_bridge(ordinal);
            }
            return Ok(None);
        }
        charge_query_work_after_checkpoint(options, report)?;
        let id = graph.id(ordinal)?;
        let allowed = match policy.excluded {
            Some(excluded) => !excluded.contains(ordinal as usize),
            None => (policy.allowed)(id)?,
        };
        *slot = if allowed {
            1
        } else if policy.expand_rejected {
            3
        } else {
            2
        };
        *dirty = true;
        report.visited_nodes += 1;
        report.predicate_checks += 1;
        if !allowed {
            if policy.expand_rejected {
                scratch.push_bridge(ordinal);
            }
            report.bridge_nodes += 1;
            return Ok(None);
        }
        return Ok(Some(id));
    }
    let lookup = scratch.seen.lookup(ordinal);
    if let SeenLookup::Seen(state) = lookup {
        // A rejected second-hop vertex can later be a first-hop neighbor of an
        // eligible vertex. Promote it once without another predicate/vector read.
        if state == 2 && policy.expand_rejected {
            scratch.set_seen(ordinal, 3, options.task)?;
            scratch.push_bridge(ordinal);
        }
        return Ok(None);
    }
    charge_query_work_after_checkpoint(options, report)?;
    let id = graph.id(ordinal)?;
    let allowed = match policy.excluded {
        Some(excluded) => !excluded.contains(ordinal as usize),
        None => (policy.allowed)(id)?,
    };
    let initial_state = if allowed {
        1
    } else if policy.expand_rejected {
        3
    } else {
        2
    };
    scratch.insert_unseen(ordinal, lookup, initial_state, options.task)?;
    report.visited_nodes += 1;
    report.predicate_checks += 1;
    if !allowed {
        if policy.expand_rejected {
            scratch.push_bridge(ordinal);
        }
        report.bridge_nodes += 1;
        return Ok(None);
    }
    Ok(Some(id))
}

fn discover(
    graph: &impl DiskAnnRead,
    ordinal: u32,
    scratch: &mut Scratch,
    options: DiskAnnSearchOptions<'_>,
    report: &mut DiskAnnSearchReport,
    policy: &mut VisitPolicy<impl FnMut(u64) -> Result<bool>, impl Scorer>,
) -> Result<()> {
    let mut pending = Pending::default();
    if let Some(id) = admit(graph, ordinal, scratch, options, report, policy)? {
        pending.push(ordinal, id);
    }
    score_pending(graph, &mut pending, scratch, options, report, policy)
}

/// Scores admitted vertices in order. Retention depends only on distance and ID.
fn score_pending(
    graph: &impl DiskAnnRead,
    pending: &mut Pending,
    scratch: &mut Scratch,
    options: DiskAnnSearchOptions<'_>,
    report: &mut DiskAnnSearchReport,
    policy: &mut VisitPolicy<impl FnMut(u64) -> Result<bool>, impl Scorer>,
) -> Result<()> {
    if pending.len == 4 {
        let distances = policy.score.four(pending.ordinals)?;
        for (slot, distance) in distances.into_iter().enumerate() {
            let (ordinal, id) = (pending.ordinals[slot], pending.ids[slot]);
            retain(graph, ordinal, id, distance, scratch, options, report)?;
        }
    } else {
        for slot in 0..pending.len {
            let (ordinal, id) = (pending.ordinals[slot], pending.ids[slot]);
            checkpoint(options.task)?;
            let distance = policy.score.one(ordinal)?;
            retain(graph, ordinal, id, distance, scratch, options, report)?;
        }
    }
    pending.len = 0;
    Ok(())
}

fn retain(
    graph: &impl DiskAnnRead,
    ordinal: u32,
    id: u64,
    distance: f64,
    scratch: &mut Scratch,
    options: DiskAnnSearchOptions<'_>,
    report: &mut DiskAnnSearchReport,
) -> Result<()> {
    let distance = checked_distance(distance)?;
    report.distance_comparisons += 1;
    if scratch.collect_visited {
        scratch.visited.push(ordinal);
    }
    let neighbor = Neighbor {
        ordinal,
        id,
        distance,
        expanded: false,
    };
    let position = scratch
        .beam
        .partition_point(|existing| existing.compare(&neighbor).is_lt());
    let capacity = options.beam_width.min(graph.len());
    if position < capacity {
        // Pop before insertion so the allocated beam never exceeds admission.
        if scratch.beam.len() == capacity {
            scratch.beam.pop();
        }
        scratch.beam.insert(position, neighbor);
        if position < scratch.next_unexpanded {
            scratch.next_unexpanded = position;
        }
    }
    Ok(())
}

fn checked_distance(distance: f64) -> Result<f64> {
    if !distance.is_finite() || distance < 0.0 {
        return Err(corrupt("DiskANN provider returned an invalid distance"));
    }
    Ok(distance)
}

fn charge_query_work(
    options: DiskAnnSearchOptions<'_>,
    report: &DiskAnnSearchReport,
) -> Result<()> {
    checkpoint(options.task)?;
    charge_query_work_after_checkpoint(options, report)
}

fn charge_query_work_after_checkpoint(
    options: DiskAnnSearchOptions<'_>,
    report: &DiskAnnSearchReport,
) -> Result<()> {
    let used = report.visited_nodes + report.id_lookup_steps + report.seed_steps;
    if used >= options.max_visited {
        return Err(ProjectionError::Admission(
            hawdb_core::ResourceBudgetError {
                resource: hawdb_core::ResourceBudgetKind::WorkUnits,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "DiskANN traversal".into(),
                memory_class: None,
                requested: 1,
                used: used as u64,
                budget: options.max_visited as u64,
                budget_option: hawdb_core::ResourceBudgetOption::DiskAnnSearchOptionsMaxVisited,
                message: "DiskANN traversal work budget exhausted".into(),
                retryable: false,
            }
            .into(),
        ));
    }
    if let Some(task) = options.task {
        task.charge_work(1).map_err(ProjectionError::Admission)?;
    }
    Ok(())
}

fn validate_query<'a>(
    dimension: usize,
    metric: VectorDistance,
    vector: &'a [f32],
    task: Option<&RuntimeTaskContext>,
) -> Result<hawdb_core::vector::PreparedVectorQuery<'a>> {
    if vector.len() != dimension {
        return Err(ProjectionError::InvalidVector(
            "DiskANN vector dimension differs from its graph".into(),
        ));
    }
    with_distance_work(task, |checkpoint| {
        hawdb_core::vector::PreparedVectorQuery::for_distance(metric, vector, checkpoint)
    })
}

fn distance(
    metric: VectorDistance,
    left: &[f32],
    right: &[f32],
    task: Option<&RuntimeTaskContext>,
) -> Result<f64> {
    with_distance_work(task, |checkpoint| {
        metric.distance_slices_with_work(left, right, checkpoint)
    })
}

fn with_distance_work<T>(
    task: Option<&RuntimeTaskContext>,
    operation: impl FnOnce(&mut dyn FnMut() -> hawdb_core::Result<()>) -> hawdb_core::Result<T>,
) -> Result<T> {
    let mut cancellation = None;
    let result = operation(&mut || {
        if let Some(task) = task
            && let Err(reason) = task.checkpoint()
        {
            cancellation = Some(reason);
            return Err(hawdb_core::HawDBError::RuntimeTaskStopped(reason));
        }
        Ok(())
    });
    if let Some(reason) = cancellation {
        return Err(ProjectionError::Cancelled(reason));
    }
    result.map_err(|error| ProjectionError::InvalidVector(error.to_string()))
}

fn sparse_slots(max_visited: usize) -> Result<usize> {
    max_visited
        .checked_mul(2)
        .and_then(usize::checked_next_power_of_two)
        .ok_or_else(|| configuration("DiskANN visited-set capacity overflow"))
}

fn initial_sparse_slots_capped(beam: usize, max_slots: usize) -> usize {
    let target = beam
        .saturating_mul(4)
        .max(INITIAL_MIN_SPARSE_SLOTS)
        .checked_next_power_of_two()
        .unwrap_or(max_slots);
    target.min(max_slots).max(2)
}

fn initial_sparse_slots_for_dense(beam: usize, count: usize) -> usize {
    let max_slots = count
        .saturating_mul(2)
        .checked_next_power_of_two()
        .unwrap_or(1usize << (usize::BITS - 1));
    initial_sparse_slots_capped(beam, max_slots)
}

fn scratch_bytes(count: usize, beam: usize, max_visited: usize) -> Result<usize> {
    let seen_bytes = if count <= max_visited {
        count
    } else {
        sparse_slots(max_visited)?
            .checked_mul(size_of::<u64>())
            .ok_or_else(|| configuration("DiskANN visited-set memory overflow"))?
    };
    count
        .min(max_visited)
        .checked_mul(size_of::<u32>())
        .and_then(|bytes| bytes.checked_add(seen_bytes))
        .and_then(|bytes| bytes.checked_add(beam.checked_mul(size_of::<Neighbor>())?))
        .ok_or_else(|| configuration("DiskANN scratch memory bound overflow"))
}

fn require_memory(required: usize, available: usize) -> Result<()> {
    if required > available {
        return Err(ProjectionError::ResourceBudgetExceeded {
            required,
            available,
        });
    }
    Ok(())
}

fn checkpoint(task: Option<&RuntimeTaskContext>) -> Result<()> {
    if let Some(task) = task {
        task.checkpoint()?;
    }
    Ok(())
}

fn yield_checkpoint(task: Option<&RuntimeTaskContext>) -> Result<()> {
    if let Some(task) = task {
        match task.yield_checkpoint() {
            Ok(()) => {}
            Err(hawdb_core::HawDBError::RuntimeTaskStopped(reason)) => {
                return Err(ProjectionError::Cancelled(reason));
            }
            Err(other) => return Err(ProjectionError::Admission(other)),
        }
    }
    Ok(())
}

fn configuration(reason: &str) -> ProjectionError {
    ProjectionError::InvalidConfiguration(reason.into())
}

fn corrupt(reason: &str) -> ProjectionError {
    ProjectionError::CorruptArtifact(reason.into())
}
