// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Pull-based resumable best-first DiskANN graph cursor retaining frontier,
//! visited/emitted bitsets, and snapshot identity within query memory bounds (#2965).

use super::{
    checkpoint, configuration, corrupt, require_memory, validate_query, DiskAnnDistanceScratch,
    DiskAnnHit, DiskAnnRead,
};
use crate::Result;
use hawdb_core::{RuntimeTaskContext, VectorDistance};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::sync::Arc;

/// Configuration and bounds for [`DiskAnnResumableCursor`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DiskAnnResumableCursorOptions {
    /// Minimum buffered frontier/ready beam kept ahead of emission to preserve
    /// approximate recall quality while resuming across batches.
    pub initial_beam_width: usize,
    /// Hard cap on unique graph nodes visited across all resumed batches.
    pub max_visited: usize,
    /// Hard cap on retained unexpanded frontier entries.
    pub max_frontier_entries: usize,
    /// Hard cap on working memory retained by the cursor across batches.
    pub max_working_bytes: usize,
    /// Opaque pinned snapshot identity checked on every `next_batch` call.
    pub snapshot_identity: String,
}

impl Default for DiskAnnResumableCursorOptions {
    fn default() -> Self {
        Self {
            initial_beam_width: 64,
            max_visited: 1_000_000,
            max_frontier_entries: 65_536,
            max_working_bytes: 64 << 20,
            snapshot_identity: String::new(),
        }
    }
}

/// Terminal or continuation state returned after pulling a cursor batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DiskAnnCursorBatchStatus {
    /// Additional unvisited or buffered candidates remain in the graph cursor.
    MoreAvailable,
    /// The reachable graph domain was genuinely exhausted.
    Exhausted,
    /// Stopped because `max_visited` or `max_working_bytes` was reached before
    /// the graph was exhausted. Distinct from [`Self::Exhausted`].
    BudgetStopped,
}

/// Cumulative work and memory telemetry for a [`DiskAnnResumableCursor`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct DiskAnnResumableCursorStats {
    pub batches_pulled: usize,
    pub visited_nodes: usize,
    pub expanded_nodes: usize,
    pub distance_comparisons: usize,
    pub neighbor_reads: usize,
    pub emitted_count: usize,
    pub peak_working_bytes: usize,
    pub exhausted: bool,
    pub budget_stopped: bool,
}

/// One batch of approximate candidates pulled from [`DiskAnnResumableCursor`].
///
/// Approximate graph batches are best-first heuristics and do not certify
/// globally exact top-k ordering.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct DiskAnnCursorBatch {
    pub hits: Vec<DiskAnnHit>,
    pub status: DiskAnnCursorBatchStatus,
    pub stats: DiskAnnResumableCursorStats,
}

#[derive(Debug, Clone, Copy)]
struct CursorNode {
    ordinal: u32,
    id: u64,
    distance: f64,
}

impl PartialEq for CursorNode {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for CursorNode {}

impl PartialOrd for CursorNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CursorNode {
    fn cmp(&self, other: &Self) -> Ordering {
        self.distance
            .total_cmp(&other.distance)
            .then_with(|| self.id.cmp(&other.id))
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }
}

/// Pull-based resumable DiskANN traversal cursor (#2965).
///
/// Retains the active best-first expansion frontier, ready queue, visited and
/// emitted bitsets, and snapshot identity so callers evaluating residual
/// predicates can pull additional batches without restarting graph traversal
/// from the entry point.
#[derive(Debug)]
pub struct DiskAnnResumableCursor {
    query: Arc<[f32]>,
    metric: VectorDistance,
    dimension: usize,
    node_count: usize,
    options: DiskAnnResumableCursorOptions,
    visited: Vec<u64>,
    emitted: Vec<u64>,
    frontier: BinaryHeap<Reverse<CursorNode>>,
    ready: BinaryHeap<Reverse<CursorNode>>,
    allowed_ids: Option<Vec<u64>>,
    distance_scratch: DiskAnnDistanceScratch,
    stats: DiskAnnResumableCursorStats,
    terminal_status: Option<DiskAnnCursorBatchStatus>,
}

impl DiskAnnResumableCursor {
    /// Initializes a resumable cursor pinned to `graph` and `options.snapshot_identity`.
    pub fn new(
        graph: &impl DiskAnnRead,
        query: &[f32],
        allowed_ids: Option<Vec<u64>>,
        options: DiskAnnResumableCursorOptions,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        checkpoint(task)?;
        if graph.len() > u32::MAX as usize {
            return Err(corrupt("DiskANN provider count exceeds ordinal space"));
        }
        if options.initial_beam_width == 0 || options.max_visited == 0 {
            return Err(configuration(
                "resumable DiskANN cursor requires positive beam width and max_visited",
            ));
        }
        let prepared = validate_query(graph.dimension(), graph.metric(), query, task)?;
        let node_count = graph.len();
        let word_count = node_count.div_ceil(64);
        let bitset_bytes = word_count
            .saturating_mul(std::mem::size_of::<u64>())
            .saturating_mul(2);
        let allowlist_bytes = allowed_ids.as_ref().map_or(0, |ids| {
            ids.capacity().saturating_mul(std::mem::size_of::<u64>())
        });
        let query_bytes = query.len().saturating_mul(std::mem::size_of::<f32>());
        let base_bytes = bitset_bytes
            .saturating_add(allowlist_bytes)
            .saturating_add(query_bytes);
        require_memory(base_bytes, options.max_working_bytes)?;

        if let Some(ids) = allowed_ids.as_ref()
            && ids.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(configuration(
                "resumable DiskANN allowlist must be strictly sorted and unique",
            ));
        }

        let mut cursor = Self {
            query: Arc::from(query),
            metric: graph.metric(),
            dimension: graph.dimension(),
            node_count,
            options,
            visited: vec![0u64; word_count],
            emitted: vec![0u64; word_count],
            frontier: BinaryHeap::new(),
            ready: BinaryHeap::new(),
            allowed_ids,
            distance_scratch: DiskAnnDistanceScratch::default(),
            stats: DiskAnnResumableCursorStats {
                peak_working_bytes: base_bytes,
                ..DiskAnnResumableCursorStats::default()
            },
            terminal_status: None,
        };

        if node_count == 0 || cursor.allowed_ids.as_ref().is_some_and(Vec::is_empty) {
            cursor.terminal_status = Some(DiskAnnCursorBatchStatus::Exhausted);
            cursor.stats.exhausted = true;
            return Ok(cursor);
        }

        let mut seed_budget_stopped = false;
        if let Some(entry) = graph.entry_point() {
            if cursor.can_admit_visit() {
                cursor.visit_node(graph, &prepared, entry, task)?;
            } else {
                seed_budget_stopped = true;
            }
        }
        // When an allowlist is supplied on a sorted-ID graph, also seed a small
        // deterministic sample of eligible ordinals using a fixed stack buffer
        // (avoiding a full temporary clone of `allowed_ids`) so disconnected
        // filtered regions remain reachable even if the entry point lies far away.
        if !seed_budget_stopped
            && graph.ids_are_sorted()
            && let Some(allowed) = cursor.allowed_ids.as_deref()
        {
            let seed_budget = 8usize.min(allowed.len());
            let stride = (allowed.len() / seed_budget).max(1);
            let mut seeds = [0u64; 8];
            let mut seed_count = 0usize;
            let mut idx = 0usize;
            while idx < allowed.len() && seed_count < seed_budget {
                seeds[seed_count] = allowed[idx];
                seed_count += 1;
                idx = idx.saturating_add(stride);
            }
            for &target_id in &seeds[..seed_count] {
                if cursor.stats.visited_nodes >= cursor.options.max_visited {
                    break;
                }
                if !cursor.can_admit_visit() {
                    seed_budget_stopped = true;
                    break;
                }
                checkpoint(task)?;
                if let Some(ord) = binary_search_ordinal_by_id(graph, target_id)? {
                    cursor.visit_node(graph, &prepared, ord, task)?;
                }
            }
        }
        cursor.record_peak_bytes();
        if seed_budget_stopped && cursor.ready.is_empty() && cursor.frontier.is_empty() {
            cursor.stats.budget_stopped = true;
            cursor.terminal_status = Some(DiskAnnCursorBatchStatus::BudgetStopped);
        }
        Ok(cursor)
    }

    /// Updates the effective working-memory cap for subsequent advances so
    /// multi-layer coordinators can enforce a shared aggregate budget across
    /// concurrently open layer cursors (#2965).
    pub fn set_max_working_bytes(&mut self, max_working_bytes: usize) {
        self.options.max_working_bytes = max_working_bytes;
    }

    fn projected_heap_growth_bytes(len: usize, cap: usize) -> usize {
        if len < cap {
            0
        } else {
            let next_cap = if cap == 0 { 4 } else { cap.saturating_mul(2) };
            next_cap
                .saturating_sub(cap)
                .saturating_mul(std::mem::size_of::<Reverse<CursorNode>>())
        }
    }

    fn can_admit_visit(&self) -> bool {
        let frontier_growth = if self.frontier.len() < self.options.max_frontier_entries {
            Self::projected_heap_growth_bytes(self.frontier.len(), self.frontier.capacity())
        } else {
            0
        };
        let ready_growth =
            Self::projected_heap_growth_bytes(self.ready.len(), self.ready.capacity());
        // Reserve room for lazy distance scratch allocation before the first
        // distance comparison; once a comparison has run, `allocated_bytes()`
        // reflects the provider's actual scratch footprint (0 for f32).
        let scratch_growth = if self.stats.distance_comparisons == 0
            && self.distance_scratch.allocated_bytes() == 0
        {
            self.dimension.saturating_mul(
                std::mem::size_of::<f32>().saturating_add(std::mem::size_of::<u32>()),
            )
        } else {
            0
        };
        self.current_working_bytes()
            .saturating_add(frontier_growth)
            .saturating_add(ready_growth)
            .saturating_add(scratch_growth)
            <= self.options.max_working_bytes
    }

    pub fn snapshot_identity(&self) -> &str {
        &self.options.snapshot_identity
    }

    pub fn stats(&self) -> &DiskAnnResumableCursorStats {
        &self.stats
    }

    pub fn current_working_bytes(&self) -> usize {
        let bitsets = (self.visited.capacity() + self.emitted.capacity())
            .saturating_mul(std::mem::size_of::<u64>());
        let heaps = (self.frontier.capacity() + self.ready.capacity())
            .saturating_mul(std::mem::size_of::<Reverse<CursorNode>>());
        let allowlist = self.allowed_ids.as_ref().map_or(0, |ids| {
            ids.capacity().saturating_mul(std::mem::size_of::<u64>())
        });
        let query = self.query.len().saturating_mul(std::mem::size_of::<f32>());
        bitsets
            .saturating_add(heaps)
            .saturating_add(allowlist)
            .saturating_add(query)
            .saturating_add(self.distance_scratch.allocated_bytes())
    }

    /// Pulls up to `batch_size` unseen approximate candidates without restarting
    /// traversal from the entry point.
    pub fn next_batch(
        &mut self,
        graph: &impl DiskAnnRead,
        expected_snapshot_identity: &str,
        batch_size: usize,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<DiskAnnCursorBatch> {
        checkpoint(task)?;
        if self.options.snapshot_identity != expected_snapshot_identity {
            return Err(configuration(
                "resumable DiskANN cursor snapshot identity mismatch",
            ));
        }
        if graph.len() != self.node_count
            || graph.dimension() != self.dimension
            || graph.metric() != self.metric
        {
            return Err(configuration(
                "resumable DiskANN cursor graph view changed across batches",
            ));
        }
        if let Some(terminal) = self.terminal_status {
            return Ok(DiskAnnCursorBatch {
                hits: Vec::new(),
                status: terminal,
                stats: self.stats.clone(),
            });
        }
        if batch_size == 0 {
            return Ok(DiskAnnCursorBatch {
                hits: Vec::new(),
                status: DiskAnnCursorBatchStatus::MoreAvailable,
                stats: self.stats.clone(),
            });
        }

        let query_arc = Arc::clone(&self.query);
        let prepared = validate_query(self.dimension, self.metric, &query_arc, task)?;
        let target_ready_buffer = self.options.initial_beam_width.max(batch_size);
        let mut hits = Vec::with_capacity(batch_size);
        let mut hit_budget_stop = false;

        while hits.len() < batch_size {
            checkpoint(task)?;
            // Expand the best-first frontier until `ready` holds a healthy
            // lookahead buffer (or until the frontier exhausts / hits budget).
            while self.ready.len() < target_ready_buffer && !self.frontier.is_empty() {
                checkpoint(task)?;
                if self.stats.visited_nodes >= self.options.max_visited || !self.can_admit_visit() {
                    hit_budget_stop = true;
                    break;
                }
                let Some(Reverse(current)) = self.frontier.pop() else {
                    break;
                };
                self.stats.expanded_nodes = self.stats.expanded_nodes.saturating_add(1);
                let neighbors: Vec<u32> = graph.neighbors(current.ordinal)?.collect();
                self.stats.neighbor_reads =
                    self.stats.neighbor_reads.saturating_add(neighbors.len());
                for neighbor_ord in neighbors {
                    checkpoint(task)?;
                    if (neighbor_ord as usize) >= self.node_count {
                        return Err(corrupt("DiskANN neighbor ordinal exceeds graph length"));
                    }
                    if self.is_visited(neighbor_ord) {
                        continue;
                    }
                    if self.stats.visited_nodes >= self.options.max_visited
                        || !self.can_admit_visit()
                    {
                        hit_budget_stop = true;
                        break;
                    }
                    self.visit_node(graph, &prepared, neighbor_ord, task)?;
                }
                self.record_peak_bytes();
                if hit_budget_stop {
                    break;
                }
            }

            let mut popped_candidate = None;
            while let Some(Reverse(candidate)) = self.ready.pop() {
                if !self.is_emitted(candidate.ordinal) {
                    self.mark_emitted(candidate.ordinal);
                    popped_candidate = Some(candidate);
                    break;
                }
            }

            if let Some(candidate) = popped_candidate {
                self.stats.emitted_count = self.stats.emitted_count.saturating_add(1);
                hits.push(DiskAnnHit {
                    id: candidate.id,
                    distance: candidate.distance,
                });
            } else {
                break;
            }
        }

        self.stats.batches_pulled = self.stats.batches_pulled.saturating_add(1);
        self.record_peak_bytes();

        let status = if self.ready.is_empty() && self.frontier.is_empty() {
            if hit_budget_stop {
                self.stats.budget_stopped = true;
                self.terminal_status = Some(DiskAnnCursorBatchStatus::BudgetStopped);
                DiskAnnCursorBatchStatus::BudgetStopped
            } else {
                self.stats.exhausted = true;
                self.terminal_status = Some(DiskAnnCursorBatchStatus::Exhausted);
                DiskAnnCursorBatchStatus::Exhausted
            }
        } else if hit_budget_stop && self.ready.is_empty() {
            self.stats.budget_stopped = true;
            self.terminal_status = Some(DiskAnnCursorBatchStatus::BudgetStopped);
            DiskAnnCursorBatchStatus::BudgetStopped
        } else {
            DiskAnnCursorBatchStatus::MoreAvailable
        };

        Ok(DiskAnnCursorBatch {
            hits,
            status,
            stats: self.stats.clone(),
        })
    }

    fn visit_node(
        &mut self,
        graph: &impl DiskAnnRead,
        prepared: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        if self.is_visited(ordinal) {
            return Ok(());
        }
        self.mark_visited(ordinal);
        self.stats.visited_nodes = self.stats.visited_nodes.saturating_add(1);
        let id = graph.id(ordinal)?;
        let distance = graph.distance_prepared_with_scratch(
            prepared,
            ordinal,
            &mut self.distance_scratch,
            task,
        )?;
        self.stats.distance_comparisons = self.stats.distance_comparisons.saturating_add(1);
        let node = CursorNode {
            ordinal,
            id,
            distance,
        };
        if self.frontier.len() < self.options.max_frontier_entries {
            self.frontier.push(Reverse(node));
        }
        let eligible = self
            .allowed_ids
            .as_ref()
            .is_none_or(|allowed| allowed.binary_search(&id).is_ok());
        if eligible {
            self.ready.push(Reverse(node));
        }
        Ok(())
    }

    fn is_visited(&self, ordinal: u32) -> bool {
        let idx = ordinal as usize;
        (self.visited[idx / 64] & (1u64 << (idx % 64))) != 0
    }

    fn mark_visited(&mut self, ordinal: u32) {
        let idx = ordinal as usize;
        self.visited[idx / 64] |= 1u64 << (idx % 64);
    }

    fn is_emitted(&self, ordinal: u32) -> bool {
        let idx = ordinal as usize;
        (self.emitted[idx / 64] & (1u64 << (idx % 64))) != 0
    }

    fn mark_emitted(&mut self, ordinal: u32) {
        let idx = ordinal as usize;
        self.emitted[idx / 64] |= 1u64 << (idx % 64);
    }

    fn record_peak_bytes(&mut self) {
        let current = self.current_working_bytes();
        if current > self.stats.peak_working_bytes {
            self.stats.peak_working_bytes = current;
        }
    }
}

fn binary_search_ordinal_by_id(graph: &impl DiskAnnRead, target_id: u64) -> Result<Option<u32>> {
    let mut lo = 0usize;
    let mut hi = graph.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let id = graph.id(mid as u32)?;
        match id.cmp(&target_id) {
            Ordering::Less => lo = mid + 1,
            Ordering::Greater => hi = mid,
            Ordering::Equal => return Ok(Some(mid as u32)),
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diskann::{search_diskann, DiskAnnBuildConfig, DiskAnnIndex, DiskAnnSearchOptions};
    use std::collections::BTreeSet;

    fn build_test_graph(n: usize, dim: usize) -> (DiskAnnIndex, Vec<Vec<f32>>) {
        let mut state = 0x2965_BEEF_1234_5678u64;
        let mut next_f32 = || {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (((z ^ (z >> 31)) >> 40) as f32 / 8_388_607.5_f32) - 1.0
        };
        let mut rows = Vec::with_capacity(n);
        let mut vecs = Vec::with_capacity(n);
        for i in 0..n {
            let mut v = Vec::with_capacity(dim);
            let mut norm = 0.0f64;
            for _ in 0..dim {
                let x = next_f32();
                norm += f64::from(x) * f64::from(x);
                v.push(x);
            }
            let inv = 1.0 / norm.sqrt().max(1e-9);
            for x in &mut v {
                *x = (f64::from(*x) * inv) as f32;
            }
            vecs.push(v.clone());
            rows.push((i as u64, v));
        }
        let cfg = DiskAnnBuildConfig {
            max_degree: 24,
            build_beam: 64,
            alpha: 1.2,
            ..DiskAnnBuildConfig::default()
        };
        let index = DiskAnnIndex::build(dim, VectorDistance::Cosine, rows, cfg, None).unwrap();
        (index, vecs)
    }

    #[test]
    fn resumable_cursor_avoids_duplicates_and_outperforms_restarted_windows() {
        let (index, vecs) = build_test_graph(512, 32);
        let query = &vecs[0];

        // Reject the first 64 nearest neighbors; collect 10 surviving hits.
        let mut cursor = DiskAnnResumableCursor::new(
            &index,
            query,
            None,
            DiskAnnResumableCursorOptions {
                initial_beam_width: 64,
                snapshot_identity: "snap:1".to_string(),
                ..Default::default()
            },
            None,
        )
        .unwrap();

        let mut seen = BTreeSet::new();
        let mut skipped = 0usize;
        let mut surviving = Vec::new();
        loop {
            let batch = cursor.next_batch(&index, "snap:1", 32, None).unwrap();
            for hit in batch.hits {
                assert!(seen.insert(hit.id), "duplicate id emitted: {}", hit.id);
                if skipped < 64 {
                    skipped += 1;
                } else if surviving.len() < 10 {
                    surviving.push(hit);
                }
            }
            if surviving.len() >= 10 || batch.status != DiskAnnCursorBatchStatus::MoreAvailable {
                break;
            }
        }
        assert_eq!(surviving.len(), 10);
        let resumed_evals = cursor.stats().distance_comparisons;

        // Compare against restarted windows (64 -> 128) repeating traversal from entry point.
        let mut restarted_evals = 0usize;
        for w in [64usize, 128] {
            let out = search_diskann(
                &index,
                query,
                w,
                None,
                DiskAnnSearchOptions {
                    beam_width: w.max(64),
                    ..Default::default()
                },
            )
            .unwrap();
            restarted_evals += out.report.distance_comparisons;
        }
        assert!(
            resumed_evals < restarted_evals,
            "resumed cursor ({resumed_evals} evals) must do less work than restarted windows ({restarted_evals} evals)"
        );
    }

    #[test]
    fn resumable_cursor_distinguishes_exhausted_budget_stopped_and_snapshot_mismatch() {
        let (index, vecs) = build_test_graph(64, 16);
        let query = &vecs[0];

        // 1. Genuinely exhausted domain
        let mut cursor = DiskAnnResumableCursor::new(
            &index,
            query,
            None,
            DiskAnnResumableCursorOptions {
                initial_beam_width: 32,
                snapshot_identity: "snap:1".to_string(),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let mut total = 0usize;
        let final_status;
        loop {
            let batch = cursor.next_batch(&index, "snap:1", 32, None).unwrap();
            total += batch.hits.len();
            if batch.status != DiskAnnCursorBatchStatus::MoreAvailable {
                final_status = batch.status;
                break;
            }
        }
        assert_eq!(final_status, DiskAnnCursorBatchStatus::Exhausted);
        assert!(total > 0 && total <= 64);

        // 2. Budget stop distinct from exhaustion
        let mut tight = DiskAnnResumableCursor::new(
            &index,
            query,
            None,
            DiskAnnResumableCursorOptions {
                initial_beam_width: 16,
                max_visited: 12,
                snapshot_identity: "snap:1".to_string(),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let mut tight_status = DiskAnnCursorBatchStatus::MoreAvailable;
        for _ in 0..8 {
            let batch = tight.next_batch(&index, "snap:1", 16, None).unwrap();
            tight_status = batch.status;
            if tight_status != DiskAnnCursorBatchStatus::MoreAvailable {
                break;
            }
        }
        assert_eq!(tight_status, DiskAnnCursorBatchStatus::BudgetStopped);
        assert!(tight.stats().budget_stopped);
        assert!(!tight.stats().exhausted);

        // 3. Snapshot mismatch fails closed
        let err = tight.next_batch(&index, "snap:2", 8, None).unwrap_err();
        assert!(err.to_string().contains("snapshot identity mismatch"));
    }
}
