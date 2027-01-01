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

//! Repeated, bounded adjacency reads. Edges remain in the pinned source; a
//! contraction retains only original-node membership, never another edge set.

use super::*;
use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::sync::Arc;

/// Internal seam for an immutable, repeatable adjacency view. Each row contains
/// sorted, unique indexes into `nodes()`. Implementations must not retain edges
/// between calls. The caller admits a row buffer of at most `nodes().len()`.
#[doc(hidden)]
pub trait GraphAdjacency {
    fn nodes(&self) -> &[NodeId];
    fn read_neighbors(&self, index: usize, neighbors: &mut Vec<usize>) -> Result<()>;

    /// Weighted undirected row. Self-loop weights include both degree ends.
    fn read_weighted_neighbors(
        &self,
        index: usize,
        neighbors: &mut Vec<usize>,
        weights: &mut Vec<f64>,
    ) -> Result<()> {
        self.read_neighbors(index, neighbors)?;
        weights.clear();
        weights.extend(
            neighbors
                .iter()
                .map(|&target| if target == index { 2.0 } else { 1.0 }),
        );
        Ok(())
    }
}

/// A pinned storage reader supplies endpoints one at a time, including incoming
/// endpoints for an undirected request. No complete adjacency list is required.
#[doc(hidden)]
pub trait AnalyticsEdgeSource {
    fn visit_neighbors(
        &self,
        node: NodeId,
        undirected: bool,
        visitor: &mut dyn FnMut(NodeId) -> Result<()>,
    ) -> Result<()>;
}

const MAX_DENSE_LOOKUP_SLOTS: usize = 1 << 20;

/// Maps sorted unique `NodeId`s to dense `0..originals.len()` indexes in `O(1)`
/// for contiguous or bounded-span ID sets, falling back to binary search for
/// sparse or extreme `NodeId` spans without allocating large tables.
#[derive(Clone)]
enum OriginalIndex {
    Contiguous { base: u64, len: usize },
    Dense { base: u64, slots: Arc<[usize]> },
    BinarySearch,
}

impl OriginalIndex {
    fn from_nodes(nodes: &[NodeId]) -> Self {
        let Some((&first, &last)) = nodes.first().zip(nodes.last()) else {
            return Self::Contiguous { base: 0, len: 0 };
        };
        let count = nodes.len();
        let Some(span_u64) = last.0.checked_sub(first.0).and_then(|d| d.checked_add(1)) else {
            return Self::BinarySearch;
        };
        let Ok(span) = usize::try_from(span_u64) else {
            return Self::BinarySearch;
        };
        if span == count {
            return Self::Contiguous {
                base: first.0,
                len: count,
            };
        }
        let max_slots = count.saturating_mul(2).clamp(64, MAX_DENSE_LOOKUP_SLOTS);
        if span <= max_slots {
            let mut slots = vec![usize::MAX; span];
            for (index, node) in nodes.iter().enumerate() {
                slots[(node.0 - first.0) as usize] = index;
            }
            return Self::Dense {
                base: first.0,
                slots: Arc::from(slots),
            };
        }
        Self::BinarySearch
    }

    #[inline]
    fn get(&self, originals: &[NodeId], node: NodeId) -> Option<usize> {
        match self {
            Self::Contiguous { base, len } => {
                let offset = usize::try_from(node.0.checked_sub(*base)?).ok()?;
                (offset < *len).then_some(offset)
            }
            Self::Dense { base, slots } => {
                let offset = usize::try_from(node.0.checked_sub(*base)?).ok()?;
                let index = *slots.get(offset)?;
                (index != usize::MAX).then_some(index)
            }
            Self::BinarySearch => originals.binary_search(&node).ok(),
        }
    }
}

/// Node-resident analytics over a repeatable external edge source.
#[doc(hidden)]
pub struct StreamingGraph<'a, S: AnalyticsEdgeSource + ?Sized> {
    source: &'a S,
    originals: Arc<[NodeId]>,
    original_index: OriginalIndex,
    nodes: Vec<NodeId>,
    group_offsets: Vec<usize>,
    group_members: Vec<usize>,
    original_to_current: Vec<usize>,
    undirected: bool,
    contracted: bool,
    marks: RefCell<Vec<usize>>,
    generation: Cell<usize>,
    original_marks: RefCell<Vec<usize>>,
    original_generation: Cell<usize>,
    accumulated_weights: RefCell<Vec<f64>>,
}

impl<'a, S: AnalyticsEdgeSource + ?Sized> StreamingGraph<'a, S> {
    /// IDs must be strictly increasing, as in the canonical graph scan.
    pub fn new(source: &'a S, nodes: Vec<NodeId>, undirected: bool) -> Result<Self> {
        if nodes.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(HawDBError::Execution(
                "streaming analytics requires strictly ordered unique node IDs".into(),
            ));
        }
        let count = nodes.len();
        let original_index = OriginalIndex::from_nodes(&nodes);
        Ok(Self {
            source,
            originals: Arc::from(nodes.as_slice()),
            original_index,
            group_offsets: (0..=count).collect(),
            group_members: (0..count).collect(),
            original_to_current: (0..count).collect(),
            original_marks: RefCell::new(vec![0; count]),
            original_generation: Cell::new(0),
            accumulated_weights: RefCell::new(vec![0.0; count]),
            marks: RefCell::new(vec![0; count]),
            nodes,
            undirected,
            contracted: false,
            generation: Cell::new(0),
        })
    }

    #[inline]
    fn group(&self, index: usize) -> &[usize] {
        &self.group_members[self.group_offsets[index]..self.group_offsets[index + 1]]
    }

    pub fn page_rank(
        &self,
        options: PageRankOptions,
        context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<PageRankScore>> {
        page_rank(self, PageRankConfig::legacy(options), context)
    }

    pub fn page_rank_procedure(
        &self,
        options: PageRankProcedureOptions,
        context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<PageRankScore>> {
        options.validate()?;
        page_rank(self, PageRankConfig::procedure(options), context)
    }

    pub fn hierarchical_louvain(
        self,
        options: LouvainOptions,
        context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<HierarchicalCommunityAssignment>> {
        self.louvain(options.into(), false, context)
    }

    pub fn louvain_procedure(
        self,
        options: LouvainProcedureOptions,
        context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<HierarchicalCommunityAssignment>> {
        options.validate()?;
        self.louvain(options, true, context)
    }

    fn louvain(
        self,
        options: LouvainProcedureOptions,
        weighted: bool,
        context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<HierarchicalCommunityAssignment>> {
        algorithm_checkpoint(context)?;
        let mut graph = self;
        let mut output: Vec<HierarchicalCommunityAssignment> = Vec::new();
        for level in 0..options.max_levels.max(1) {
            let (assignments, next_nodes, node_to_next) =
                single_level_louvain_internal(&graph, options, weighted, context)?;
            if assignments.is_empty() {
                break;
            }
            // A stationary phase adds no information to the hierarchy.
            if weighted
                && level != 0
                && graph
                    .original_to_current
                    .iter()
                    .enumerate()
                    .all(|(original, current)| {
                        output[output.len() - graph.originals.len() + original].community
                            == assignments[*current].community
                    })
            {
                break;
            }
            if !options.hierarchy {
                output.clear();
            }
            for (original, current) in graph.original_to_current.iter().copied().enumerate() {
                algorithm_checkpoint_periodically(context, original)?;
                output.push(HierarchicalCommunityAssignment {
                    level,
                    node: graph.originals[original],
                    community: assignments[current].community,
                });
            }
            if level + 1 == options.max_levels.max(1) || next_nodes.len() == graph.nodes.len() {
                break;
            }
            graph = graph.contract(next_nodes, &node_to_next, context)?;
        }
        algorithm_checkpoint(context)?;
        Ok(output)
    }

    fn contract(
        self,
        nodes: Vec<NodeId>,
        node_to_next: &[usize],
        context: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        let node_count = nodes.len();
        let mut group_offsets = self.group_offsets;
        group_offsets.clear();
        group_offsets.resize(node_count + 1, 0);
        let mut original_to_current = self.original_to_current;
        for (original, current) in original_to_current.iter_mut().enumerate() {
            algorithm_checkpoint_periodically(context, original)?;
            let target = node_to_next[*current];
            *current = target;
            group_offsets[target + 1] += 1;
        }
        prefix_sum_offsets(&mut group_offsets);
        let mut group_members = self.group_members;
        for (original, &target) in original_to_current.iter().enumerate() {
            let slot = group_offsets[target];
            group_members[slot] = original;
            group_offsets[target] = slot + 1;
        }
        group_offsets.copy_within(0..node_count, 1);
        group_offsets[0] = 0;

        let mut original_marks = self.original_marks.into_inner();
        original_marks.fill(0);
        let mut accumulated_weights = self.accumulated_weights.into_inner();
        accumulated_weights.truncate(node_count);
        accumulated_weights.fill(0.0);
        let mut marks = self.marks.into_inner();
        marks.truncate(node_count);
        marks.fill(0);
        Ok(Self {
            source: self.source,
            originals: self.originals,
            original_index: self.original_index,
            original_marks: RefCell::new(original_marks),
            original_generation: Cell::new(0),
            accumulated_weights: RefCell::new(accumulated_weights),
            marks: RefCell::new(marks),
            generation: Cell::new(0),
            nodes,
            group_offsets,
            group_members,
            original_to_current,
            undirected: self.undirected,
            contracted: true,
        })
    }
}

impl<S: AnalyticsEdgeSource + ?Sized> GraphAdjacency for StreamingGraph<'_, S> {
    fn nodes(&self) -> &[NodeId] {
        &self.nodes
    }

    fn read_neighbors(&self, index: usize, neighbors: &mut Vec<usize>) -> Result<()> {
        // Generation marks bound parallel relationships without clearing or
        // scanning all nodes on every row (which would make sparse graphs O(N²)).
        neighbors.clear();
        let mut marks = self.marks.borrow_mut();
        let generation = match self.generation.get().checked_add(1) {
            Some(generation) => generation,
            None => {
                marks.fill(0);
                1
            }
        };
        self.generation.set(generation);
        for original in self.group(index) {
            self.source.visit_neighbors(
                self.originals[*original],
                self.undirected,
                &mut |neighbor| {
                    if let Some(original) = self.original_index.get(&self.originals, neighbor) {
                        let target = self.original_to_current[original];
                        if (!self.contracted || index != target) && marks[target] != generation {
                            marks[target] = generation;
                            neighbors.push(target);
                        }
                    }
                    Ok(())
                },
            )?;
        }
        neighbors.sort_unstable();
        Ok(())
    }
    fn read_weighted_neighbors(
        &self,
        index: usize,
        neighbors: &mut Vec<usize>,
        weights: &mut Vec<f64>,
    ) -> Result<()> {
        neighbors.clear();
        weights.clear();
        let mut original_marks = self.original_marks.borrow_mut();
        let mut accumulated = self.accumulated_weights.borrow_mut();
        for &original in self.group(index) {
            let generation = match self.original_generation.get().checked_add(1) {
                Some(next) => next,
                None => {
                    original_marks.fill(0);
                    1
                }
            };
            self.original_generation.set(generation);
            let read =
                self.source
                    .visit_neighbors(self.originals[original], true, &mut |neighbor| {
                        if let Some(target_original) =
                            self.original_index.get(&self.originals, neighbor)
                            && original_marks[target_original] != generation
                        {
                            original_marks[target_original] = generation;
                            let target = self.original_to_current[target_original];
                            if accumulated[target] == 0.0 {
                                neighbors.push(target);
                            }
                            accumulated[target] += if target_original == original {
                                2.0
                            } else {
                                1.0
                            };
                        }
                        Ok(())
                    });
            if let Err(error) = read {
                for &target in neighbors.iter() {
                    accumulated[target] = 0.0;
                }
                neighbors.clear();
                return Err(error);
            }
        }
        neighbors.sort_unstable();
        for &target in neighbors.iter() {
            weights.push(accumulated[target]);
            accumulated[target] = 0.0;
        }
        Ok(())
    }
}

pub(crate) struct PageRankConfig {
    options: PageRankProcedureOptions,
    redistribute_dangling: bool,
}

impl PageRankConfig {
    pub(crate) fn legacy(options: PageRankOptions) -> Self {
        Self {
            options: PageRankProcedureOptions {
                iterations: options.iterations,
                damping: options.damping,
                tolerance: 0.0,
                normalize_initial: true,
            },
            redistribute_dangling: true,
        }
    }
    pub(crate) fn procedure(mut options: PageRankProcedureOptions) -> Self {
        options.iterations = options.iterations.saturating_sub(1);
        Self {
            options,
            redistribute_dangling: false,
        }
    }
}

pub(crate) fn page_rank(
    graph: &impl GraphAdjacency,
    config: PageRankConfig,
    context: Option<&RuntimeTaskContext>,
) -> Result<Vec<PageRankScore>> {
    algorithm_checkpoint(context)?;
    let count = graph.nodes().len();
    if count == 0 {
        return Ok(Vec::new());
    }
    // Grow lazily to the maximum row degree instead of allocating O(N) on sparse graphs.
    let mut neighbors = Vec::new();
    let mut degrees = Vec::with_capacity(count);
    for index in 0..count {
        algorithm_checkpoint_periodically(context, index)?;
        graph.read_neighbors(index, &mut neighbors)?;
        degrees.push(neighbors.len());
    }
    page_rank_with_neighbors(
        graph.nodes(),
        config,
        context,
        |index| degrees[index],
        |index, visit| {
            graph.read_neighbors(index, &mut neighbors)?;
            for &target in &neighbors {
                visit(target)?;
            }
            Ok(())
        },
    )
}

pub(crate) fn page_rank_with_neighbors(
    nodes: &[NodeId],
    config: PageRankConfig,
    context: Option<&RuntimeTaskContext>,
    degree_of: impl Fn(usize) -> usize,
    mut for_each_neighbor: impl FnMut(usize, &mut dyn FnMut(usize) -> Result<()>) -> Result<()>,
) -> Result<Vec<PageRankScore>> {
    let options = config.options;
    algorithm_checkpoint(context)?;
    let count = nodes.len();
    if count == 0 {
        return Ok(Vec::new());
    }
    let damping = options.damping.clamp(0.0, 1.0);
    let initial_rank = if options.normalize_initial {
        1.0 / count as f64
    } else {
        1.0
    };
    let base_rank = (1.0 - damping) * initial_rank;
    let mut ranks = vec![initial_rank; count];
    let mut next = Vec::new();
    for _ in 0..options.iterations {
        algorithm_checkpoint(context)?;
        if next.is_empty() {
            next.resize(count, base_rank);
        } else {
            next.fill(base_rank);
        }
        if config.redistribute_dangling {
            let mut dangling = 0.0;
            for (index, rank) in ranks.iter().enumerate() {
                algorithm_checkpoint_periodically(context, index)?;
                if degree_of(index) == 0 {
                    dangling += rank;
                }
            }
            let share = damping * dangling / count as f64;
            for score in &mut next {
                *score += share;
            }
        }
        for (source, rank) in ranks.iter().enumerate() {
            algorithm_checkpoint_periodically(context, source)?;
            let degree = degree_of(source);
            if degree == 0 {
                continue;
            }
            let contribution = damping * rank / degree as f64;
            let mut ordinal = 0usize;
            for_each_neighbor(source, &mut |target| {
                algorithm_checkpoint_periodically(context, ordinal)?;
                ordinal += 1;
                next[target] += contribution;
                Ok(())
            })?;
        }
        let difference = ranks
            .iter()
            .zip(&next)
            .map(|(current, next)| (current - next).abs())
            .sum::<f64>();
        std::mem::swap(&mut ranks, &mut next);
        if difference < options.tolerance {
            break;
        }
    }
    let mut scores: Vec<_> = nodes
        .iter()
        .copied()
        .zip(ranks)
        .map(|(node, score)| PageRankScore { node, score })
        .collect();
    scores.sort_unstable_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.node.cmp(&right.node))
    });
    algorithm_checkpoint(context)?;
    Ok(scores)
}

struct CommunityMembers<'a> {
    nodes: &'a [NodeId],
    head: Vec<usize>,
    prev: Vec<usize>,
    next: Vec<usize>,
    min_node: Vec<NodeId>,
}

impl<'a> CommunityMembers<'a> {
    fn singletons(nodes: &'a [NodeId]) -> Self {
        let count = nodes.len();
        Self {
            nodes,
            head: (0..count).collect(),
            prev: vec![usize::MAX; count],
            next: vec![usize::MAX; count],
            min_node: nodes.to_vec(),
        }
    }

    #[inline]
    fn min_node_of(&self, community: usize) -> NodeId {
        if self.head[community] == usize::MAX {
            self.nodes[community]
        } else {
            self.min_node[community]
        }
    }

    fn move_node(&mut self, node: usize, from: usize, to: usize) {
        debug_assert_ne!(from, to);
        let prev = self.prev[node];
        let next = self.next[node];
        if prev == usize::MAX {
            debug_assert_eq!(self.head[from], node);
            self.head[from] = next;
        } else {
            self.next[prev] = next;
        }
        if next != usize::MAX {
            self.prev[next] = prev;
        }

        let moved_id = self.nodes[node];
        if self.head[from] == usize::MAX {
            self.min_node[from] = self.nodes[from];
        } else if moved_id == self.min_node[from] {
            let mut cursor = self.head[from];
            let mut min_id = self.nodes[cursor];
            cursor = self.next[cursor];
            while cursor != usize::MAX {
                let id = self.nodes[cursor];
                if id < min_id {
                    min_id = id;
                }
                cursor = self.next[cursor];
            }
            self.min_node[from] = min_id;
        }

        let old_head = self.head[to];
        self.prev[node] = usize::MAX;
        self.next[node] = old_head;
        if old_head != usize::MAX {
            self.prev[old_head] = node;
        }
        self.head[to] = node;
        if old_head == usize::MAX || moved_id < self.min_node[to] {
            self.min_node[to] = moved_id;
        }
    }
}

pub(crate) fn single_level_louvain(
    graph: &impl GraphAdjacency,
    options: LouvainProcedureOptions,
    context: Option<&RuntimeTaskContext>,
) -> Result<Vec<CommunityAssignment>> {
    single_level_louvain_internal(graph, options, false, context).map(|(output, _, _)| output)
}

fn single_level_louvain_internal(
    graph: &impl GraphAdjacency,
    options: LouvainProcedureOptions,
    weighted: bool,
    context: Option<&RuntimeTaskContext>,
) -> Result<(Vec<CommunityAssignment>, Vec<NodeId>, Vec<usize>)> {
    let mut neighbors = Vec::new();
    let mut weights = Vec::new();
    single_level_louvain_with_neighbors(
        graph.nodes(),
        options,
        weighted,
        context,
        |index, visit| {
            if weighted {
                graph.read_weighted_neighbors(index, &mut neighbors, &mut weights)?;
                for (&neighbor, &weight) in neighbors.iter().zip(&weights) {
                    visit(neighbor, weight)?;
                }
            } else {
                graph.read_neighbors(index, &mut neighbors)?;
                for &neighbor in &neighbors {
                    visit(neighbor, 1.0)?;
                }
            }
            Ok(())
        },
    )
}

fn single_level_louvain_with_neighbors<F>(
    nodes: &[NodeId],
    options: LouvainProcedureOptions,
    weighted: bool,
    context: Option<&RuntimeTaskContext>,
    mut for_each_neighbor: F,
) -> Result<(Vec<CommunityAssignment>, Vec<NodeId>, Vec<usize>)>
where
    F: FnMut(usize, &mut dyn FnMut(usize, f64) -> Result<()>) -> Result<()>,
{
    algorithm_checkpoint(context)?;
    let count = nodes.len();
    if count == 0 {
        return Ok((Vec::new(), Vec::new(), Vec::new()));
    }
    let mut degrees = Vec::with_capacity(count);
    let mut max_row_len = 0usize;
    for index in 0..count {
        algorithm_checkpoint_periodically(context, index)?;
        let mut degree = 0.0;
        let mut row_len = 0usize;
        for_each_neighbor(index, &mut |_neighbor, weight| {
            degree += weight;
            row_len += 1;
            Ok(())
        })?;
        max_row_len = max_row_len.max(row_len);
        degrees.push(degree);
    }
    let total = degrees.iter().sum::<f64>();
    let mut communities: Vec<_> = (0..count).collect();
    if total != 0.0 {
        let mut community_degrees = degrees.clone();
        let mut links = vec![0.0; count];
        let mut candidates = Vec::with_capacity(max_row_len.saturating_add(1).min(count));
        let mut members = CommunityMembers::singletons(nodes);
        for _ in 0..options.max_iterations {
            algorithm_checkpoint(context)?;
            let mut changed = false;
            for node in 0..count {
                algorithm_checkpoint_periodically(context, node)?;
                let current = communities[node];
                let degree = degrees[node];
                community_degrees[current] -= degree;
                for candidate in &candidates {
                    links[*candidate] = 0.0;
                }
                candidates.clear();
                candidates.push(current);
                let mut ordinal = 0usize;
                for_each_neighbor(node, &mut |neighbor, weight| {
                    algorithm_checkpoint_periodically(context, ordinal)?;
                    ordinal += 1;
                    if weighted && neighbor == node {
                        return Ok(());
                    }
                    let community = communities[neighbor];
                    if links[community] == 0.0 && community != current {
                        candidates.push(community);
                    }
                    links[community] += weight;
                    Ok(())
                })?;
                candidates.sort_unstable();
                let mut best = current;
                let mut best_gain = 0.0;
                for (ordinal, candidate) in candidates.iter().copied().enumerate() {
                    algorithm_checkpoint_periodically(context, ordinal)?;
                    let gain = links[candidate]
                        - options.resolution * (degree * community_degrees[candidate] / total);
                    match gain.total_cmp(&best_gain) {
                        Ordering::Greater => {
                            best = candidate;
                            best_gain = gain;
                        }
                        Ordering::Equal
                            if members.min_node_of(candidate) < members.min_node_of(best) =>
                        {
                            best = candidate;
                            best_gain = gain;
                        }
                        _ => {}
                    }
                }
                community_degrees[best] += degree;
                if best != current {
                    members.move_node(node, current, best);
                    communities[node] = best;
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }
    }
    let mut representatives = vec![NodeId(u64::MAX); count];
    for (index, community) in communities.iter().copied().enumerate() {
        algorithm_checkpoint_periodically(context, index)?;
        representatives[community] = representatives[community].min(nodes[index]);
    }
    // Because `nodes` is strictly increasing, each community's first appearance
    // in `0..count` is its minimum-`NodeId` representative, so `next_nodes` is
    // strictly sorted and deduplicated in O(N) with zero sorting or binary search.
    let mut comm_to_next = vec![usize::MAX; count];
    let mut next_nodes = Vec::new();
    let mut node_to_next = Vec::with_capacity(count);
    for (index, community) in communities.iter().copied().enumerate() {
        algorithm_checkpoint_periodically(context, index)?;
        let mut target = comm_to_next[community];
        if target == usize::MAX {
            target = next_nodes.len();
            comm_to_next[community] = target;
            next_nodes.push(representatives[community]);
        }
        node_to_next.push(target);
    }
    let output = nodes
        .iter()
        .copied()
        .enumerate()
        .map(|(index, node)| CommunityAssignment {
            node,
            community: next_nodes[node_to_next[index]],
        })
        .collect();
    algorithm_checkpoint(context)?;
    Ok((output, next_nodes, node_to_next))
}

struct WeightedCsr {
    offsets: Vec<usize>,
    neighbors: Vec<usize>,
    weights: Vec<f64>,
}

fn contract_weighted_csr(
    current_len: usize,
    next_len: usize,
    node_to_next: &[usize],
    visit_row: impl Fn(usize, &mut dyn FnMut(usize, f64) -> Result<()>) -> Result<()>,
    context: Option<&RuntimeTaskContext>,
) -> Result<WeightedCsr> {
    let mut group_offsets = vec![0usize; next_len + 1];
    for (index, &target) in node_to_next.iter().enumerate() {
        algorithm_checkpoint_periodically(context, index)?;
        group_offsets[target + 1] += 1;
    }
    prefix_sum_offsets(&mut group_offsets);
    let mut group_members = vec![0usize; current_len];
    for (index, &target) in node_to_next.iter().enumerate() {
        let slot = group_offsets[target];
        group_members[slot] = index;
        group_offsets[target] = slot + 1;
    }
    group_offsets.copy_within(0..next_len, 1);
    group_offsets[0] = 0;

    let mut offsets = Vec::with_capacity(next_len + 1);
    offsets.push(0);
    let mut neighbors = Vec::new();
    let mut weights = Vec::new();
    let mut accumulated = vec![0.0; next_len];
    let mut touched = Vec::new();

    for community in 0..next_len {
        algorithm_checkpoint_periodically(context, community)?;
        let start = group_offsets[community];
        let end = group_offsets[community + 1];
        for &member in &group_members[start..end] {
            visit_row(member, &mut |neighbor, weight| {
                let target = node_to_next[neighbor];
                if accumulated[target] == 0.0 {
                    touched.push(target);
                }
                accumulated[target] += weight;
                Ok(())
            })?;
        }
        touched.sort_unstable();
        for &target in &touched {
            neighbors.push(target);
            weights.push(accumulated[target]);
            accumulated[target] = 0.0;
        }
        touched.clear();
        offsets.push(neighbors.len());
    }

    Ok(WeightedCsr {
        offsets,
        neighbors,
        weights,
    })
}

/// Runs the weighted Louvain procedure directly over a resident flat
/// undirected CSR without `StreamingGraph` indirection, per-node `Vec` groups,
/// binary searches, or redundant level-0 sorting.
pub(crate) fn resident_louvain_procedure(
    originals: &[NodeId],
    level0_offsets: &[usize],
    level0_neighbors: &[usize],
    options: LouvainProcedureOptions,
    context: Option<&RuntimeTaskContext>,
) -> Result<Vec<HierarchicalCommunityAssignment>> {
    algorithm_checkpoint(context)?;
    let original_count = originals.len();
    if original_count == 0 {
        return Ok(Vec::new());
    }
    let max_levels = options.max_levels.max(1);
    let mut output: Vec<HierarchicalCommunityAssignment> = Vec::new();
    let mut current_nodes: Option<Vec<NodeId>> = None;
    let mut contracted: Option<WeightedCsr> = None;
    let mut original_to_current: Option<Vec<usize>> = None;

    for level in 0..max_levels {
        let (assignments, next_nodes, node_to_next) = match &contracted {
            None => single_level_louvain_with_neighbors(
                originals,
                options,
                true,
                context,
                |index, visit| {
                    let row = &level0_neighbors[level0_offsets[index]..level0_offsets[index + 1]];
                    for &neighbor in row {
                        let weight = if neighbor == index { 2.0 } else { 1.0 };
                        visit(neighbor, weight)?;
                    }
                    Ok(())
                },
            )?,
            Some(csr) => single_level_louvain_with_neighbors(
                current_nodes.as_deref().expect("contracted nodes present"),
                options,
                true,
                context,
                |index, visit| {
                    let start = csr.offsets[index];
                    let end = csr.offsets[index + 1];
                    for (&neighbor, &weight) in csr.neighbors[start..end]
                        .iter()
                        .zip(&csr.weights[start..end])
                    {
                        visit(neighbor, weight)?;
                    }
                    Ok(())
                },
            )?,
        };
        if assignments.is_empty() {
            break;
        }
        if level != 0 {
            let map = original_to_current
                .as_deref()
                .expect("contracted mapping present");
            if map.iter().enumerate().all(|(original, &current)| {
                output[output.len() - original_count + original].community
                    == assignments[current].community
            }) {
                break;
            }
        }
        if !options.hierarchy {
            output.clear();
        }
        match original_to_current.as_deref() {
            None => {
                for (original, row) in assignments.iter().enumerate() {
                    algorithm_checkpoint_periodically(context, original)?;
                    output.push(HierarchicalCommunityAssignment {
                        level,
                        node: originals[original],
                        community: row.community,
                    });
                }
            }
            Some(map) => {
                for (original, &current) in map.iter().enumerate() {
                    algorithm_checkpoint_periodically(context, original)?;
                    output.push(HierarchicalCommunityAssignment {
                        level,
                        node: originals[original],
                        community: assignments[current].community,
                    });
                }
            }
        }
        if level + 1 == max_levels || next_nodes.len() == assignments.len() {
            break;
        }
        let next_csr = match &contracted {
            None => contract_weighted_csr(
                assignments.len(),
                next_nodes.len(),
                &node_to_next,
                |index, visit| {
                    let row = &level0_neighbors[level0_offsets[index]..level0_offsets[index + 1]];
                    for &neighbor in row {
                        let weight = if neighbor == index { 2.0 } else { 1.0 };
                        visit(neighbor, weight)?;
                    }
                    Ok(())
                },
                context,
            )?,
            Some(csr) => contract_weighted_csr(
                assignments.len(),
                next_nodes.len(),
                &node_to_next,
                |index, visit| {
                    let start = csr.offsets[index];
                    let end = csr.offsets[index + 1];
                    for (&neighbor, &weight) in csr.neighbors[start..end]
                        .iter()
                        .zip(&csr.weights[start..end])
                    {
                        visit(neighbor, weight)?;
                    }
                    Ok(())
                },
                context,
            )?,
        };
        match &mut original_to_current {
            None => {
                original_to_current = Some(node_to_next);
            }
            Some(map) => {
                for slot in map.iter_mut() {
                    *slot = node_to_next[*slot];
                }
            }
        }
        current_nodes = Some(next_nodes);
        contracted = Some(next_csr);
    }
    algorithm_checkpoint(context)?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Edges(Vec<(u64, u64)>);
    impl AnalyticsEdgeSource for Edges {
        fn visit_neighbors(
            &self,
            node: NodeId,
            undirected: bool,
            visitor: &mut dyn FnMut(NodeId) -> Result<()>,
        ) -> Result<()> {
            for &(from, to) in &self.0 {
                if from == node.0 {
                    visitor(NodeId(to))?;
                }
                if undirected && to == node.0 {
                    visitor(NodeId(from))?;
                }
            }
            Ok(())
        }
    }

    #[test]
    fn weighted_contraction_preserves_internal_edges_and_total_degree() {
        let source = Edges(vec![
            (0, 1),
            (1, 2),
            (2, 0),
            (3, 4),
            (4, 5),
            (5, 3),
            (6, 7),
            (7, 8),
            (8, 6),
            (2, 3),
            (5, 6),
        ]);
        let graph = StreamingGraph::new(&source, (0..9).map(NodeId).collect(), true).unwrap();
        let contracted = graph
            .contract(
                vec![NodeId(0), NodeId(3), NodeId(6)],
                &[0, 0, 0, 1, 1, 1, 2, 2, 2],
                None,
            )
            .unwrap();
        let mut neighbors = Vec::new();
        let mut weights = Vec::new();
        for (index, expected) in [
            (0, vec![(0, 6.0), (1, 1.0)]),
            (1, vec![(0, 1.0), (1, 6.0), (2, 1.0)]),
            (2, vec![(1, 1.0), (2, 6.0)]),
        ] {
            contracted
                .read_weighted_neighbors(index, &mut neighbors, &mut weights)
                .unwrap();
            assert_eq!(
                neighbors
                    .iter()
                    .copied()
                    .zip(weights.iter().copied())
                    .collect::<Vec<_>>(),
                expected
            );
        }
        let joined = contracted
            .contract(vec![NodeId(0)], &[0, 0, 0], None)
            .unwrap();
        joined
            .read_weighted_neighbors(0, &mut neighbors, &mut weights)
            .unwrap();
        assert_eq!(neighbors, [0]);
        assert_eq!(weights, [22.0]); // Exactly twice the 11 original edges.
    }

    #[test]
    fn weighted_louvain_keeps_three_triangles_at_mem_resolution() {
        let source = Edges(vec![
            (0, 1),
            (1, 2),
            (2, 0),
            (3, 4),
            (4, 5),
            (5, 3),
            (6, 7),
            (7, 8),
            (8, 6),
            (2, 3),
            (5, 6),
        ]);
        let run = |hierarchy| {
            StreamingGraph::new(&source, (0..9).map(NodeId).collect(), true)
                .unwrap()
                .louvain_procedure(
                    LouvainProcedureOptions {
                        resolution: 0.8,
                        hierarchy,
                        ..LouvainProcedureOptions::default()
                    },
                    None,
                )
                .unwrap()
        };
        let rows = run(false);
        assert_eq!(rows.len(), 9);
        for row in &rows {
            assert_eq!(row.community, NodeId(row.node.0 / 3 * 3));
        }
        // Once contracted, the stationary partition is not repeated as another
        // hierarchy level. The partition's independent Q_gamma is positive.
        assert_eq!(run(true), rows);
        let modularity = 9.0 / 11.0
            - 0.8 * (7.0_f64.powi(2) + 8.0_f64.powi(2) + 7.0_f64.powi(2)) / 22.0_f64.powi(2);
        assert!(
            modularity > 1.0 - 0.8,
            "collapsing all nodes decreases modularity"
        );
    }

    #[test]
    fn community_members_matches_btreeset_on_min_removal_empty_and_repopulate() {
        let nodes = [NodeId(10), NodeId(20), NodeId(30), NodeId(40), NodeId(50)];
        let mut fast = CommunityMembers::singletons(&nodes);
        let mut oracle: Vec<BTreeSet<NodeId>> =
            nodes.iter().copied().map(|n| BTreeSet::from([n])).collect();
        let assert_all = |fast: &CommunityMembers<'_>, oracle: &[BTreeSet<NodeId>]| {
            for (community, set) in oracle.iter().enumerate() {
                let expected = set.first().copied().unwrap_or(nodes[community]);
                assert_eq!(fast.min_node_of(community), expected);
            }
        };
        let moves = [
            // Merge 1 (20) and 2 (30) into 0 (10), emptying 1 and 2.
            (1, 1, 0),
            (2, 2, 0),
            // Remove current minimum (10) from community 0 -> recompute to 20.
            (0, 0, 1),
            // Move larger node (50) into emptied community 2 (fallback was 30!)
            // -> min must become 50, not remain 30.
            (4, 4, 2),
            // Move 30 into 2 -> min drops from 50 to 30.
            (2, 0, 2),
            // Move 20 out of 0 -> community 0 becomes empty (fallback 10).
            (1, 0, 3),
            // Move 50 out of 2 -> min stays 30.
            (4, 2, 3),
            // Move 30 out of 2 -> community 2 becomes empty (fallback 30).
            (2, 2, 0),
            // Re-insert 40 (> 10) into emptied community 0 -> min must be 40.
            (3, 3, 0),
        ];
        for (node, from, to) in moves {
            fast.move_node(node, from, to);
            assert!(oracle[from].remove(&nodes[node]));
            assert!(oracle[to].insert(nodes[node]));
            assert_all(&fast, &oracle);
        }
    }

    #[test]
    fn louvain_equal_gain_tie_break_matches_btreeset_oracle() {
        // Two symmetric cliques connected equally to a bridge node so the
        // bridge sees equal modularity gain and must pick the smallest NodeId.
        let source = Edges(vec![
            (10, 20),
            (20, 30),
            (30, 10),
            (40, 50),
            (50, 60),
            (60, 40),
            (25, 10),
            (25, 40),
        ]);
        let nodes = vec![10, 20, 25, 30, 40, 50, 60]
            .into_iter()
            .map(NodeId)
            .collect::<Vec<_>>();
        let graph = StreamingGraph::new(&source, nodes.clone(), true).unwrap();
        let reference = |weighted: bool, options: LouvainProcedureOptions| {
            let count = graph.nodes().len();
            let mut neighbors = Vec::new();
            let mut weights = Vec::new();
            let mut degrees = Vec::with_capacity(count);
            for index in 0..count {
                if weighted {
                    graph
                        .read_weighted_neighbors(index, &mut neighbors, &mut weights)
                        .unwrap();
                    degrees.push(weights.iter().sum());
                } else {
                    graph.read_neighbors(index, &mut neighbors).unwrap();
                    degrees.push(neighbors.len() as f64);
                }
            }
            let total = degrees.iter().sum::<f64>();
            let mut communities: Vec<_> = (0..count).collect();
            let mut community_degrees = degrees.clone();
            let mut links = vec![0.0; count];
            let mut candidates = Vec::new();
            let mut members: Vec<_> = graph
                .nodes()
                .iter()
                .copied()
                .map(|n| BTreeSet::from([n]))
                .collect();
            for _ in 0..options.max_iterations {
                let mut changed = false;
                for node in 0..count {
                    let current = communities[node];
                    let degree = degrees[node];
                    community_degrees[current] -= degree;
                    if weighted {
                        graph
                            .read_weighted_neighbors(node, &mut neighbors, &mut weights)
                            .unwrap();
                    } else {
                        graph.read_neighbors(node, &mut neighbors).unwrap();
                    }
                    for candidate in &candidates {
                        links[*candidate] = 0.0;
                    }
                    candidates.clear();
                    candidates.push(current);
                    for (ordinal, neighbor) in neighbors.iter().copied().enumerate() {
                        if weighted && neighbor == node {
                            continue;
                        }
                        let community = communities[neighbor];
                        if links[community] == 0.0 && community != current {
                            candidates.push(community);
                        }
                        links[community] += if weighted { weights[ordinal] } else { 1.0 };
                    }
                    candidates.sort_unstable();
                    let mut best = current;
                    let mut best_gain = 0.0;
                    for candidate in candidates.iter().copied() {
                        let gain = links[candidate]
                            - options.resolution * (degree * community_degrees[candidate] / total);
                        match gain.total_cmp(&best_gain) {
                            Ordering::Greater => {
                                best = candidate;
                                best_gain = gain;
                            }
                            Ordering::Equal => {
                                let cid = members[candidate]
                                    .first()
                                    .copied()
                                    .unwrap_or(graph.nodes()[candidate]);
                                let bid = members[best]
                                    .first()
                                    .copied()
                                    .unwrap_or(graph.nodes()[best]);
                                if cid < bid {
                                    best = candidate;
                                    best_gain = gain;
                                }
                            }
                            _ => {}
                        }
                    }
                    community_degrees[best] += degree;
                    if best != current {
                        members[current].remove(&graph.nodes()[node]);
                        members[best].insert(graph.nodes()[node]);
                        communities[node] = best;
                        changed = true;
                    }
                }
                if !changed {
                    break;
                }
            }
            let mut reps = vec![NodeId(u64::MAX); count];
            for (index, community) in communities.iter().copied().enumerate() {
                reps[community] = reps[community].min(graph.nodes()[index]);
            }
            graph
                .nodes()
                .iter()
                .copied()
                .enumerate()
                .map(|(index, node)| CommunityAssignment {
                    node,
                    community: reps[communities[index]],
                })
                .collect::<Vec<_>>()
        };
        for weighted in [false, true] {
            for resolution in [0.5, 1.0, 1.5] {
                let options = LouvainProcedureOptions {
                    resolution,
                    ..LouvainProcedureOptions::default()
                };
                let (got, next_nodes, node_to_next) =
                    single_level_louvain_internal(&graph, options, weighted, None).unwrap();
                let expected = reference(weighted, options);
                assert_eq!(got, expected);
                let mut expected_next: Vec<_> = expected.iter().map(|r| r.community).collect();
                expected_next.sort_unstable();
                expected_next.dedup();
                assert_eq!(next_nodes, expected_next);
                for (i, row) in expected.iter().enumerate() {
                    assert_eq!(next_nodes[node_to_next[i]], row.community);
                }
            }
        }
    }

    #[test]
    fn page_rank_double_buffer_is_bit_exact_and_handles_zero_iterations() {
        let source = Edges(vec![(0, 1), (1, 2), (2, 0), (2, 3), (3, 4)]);
        let nodes: Vec<_> = (0..6).map(NodeId).collect(); // node 5 isolated, node 4 sink
        let graph = StreamingGraph::new(&source, nodes, false).unwrap();
        let reference = |config: &PageRankConfig| {
            let options = config.options;
            let count = graph.nodes().len();
            let mut neighbors = Vec::new();
            let mut degrees = Vec::with_capacity(count);
            for index in 0..count {
                graph.read_neighbors(index, &mut neighbors).unwrap();
                degrees.push(neighbors.len());
            }
            let damping = options.damping.clamp(0.0, 1.0);
            let initial_rank = if options.normalize_initial {
                1.0 / count as f64
            } else {
                1.0
            };
            let mut ranks = vec![initial_rank; count];
            for _ in 0..options.iterations {
                let mut dangling = 0.0;
                for (index, rank) in ranks.iter().enumerate() {
                    if config.redistribute_dangling && degrees[index] == 0 {
                        dangling += rank;
                    }
                }
                let mut next = vec![(1.0 - damping) * initial_rank; count];
                let share = damping * dangling / count as f64;
                for score in &mut next {
                    *score += share;
                }
                for (source, rank) in ranks.iter().enumerate() {
                    if degrees[source] == 0 {
                        continue;
                    }
                    let contribution = damping * rank / degrees[source] as f64;
                    graph.read_neighbors(source, &mut neighbors).unwrap();
                    for target in neighbors.iter().copied() {
                        next[target] += contribution;
                    }
                }
                let difference = ranks
                    .iter()
                    .zip(&next)
                    .map(|(current, next)| (current - next).abs())
                    .sum::<f64>();
                ranks = next;
                if difference < options.tolerance {
                    break;
                }
            }
            let mut scores: Vec<_> = graph
                .nodes()
                .iter()
                .copied()
                .zip(ranks)
                .map(|(node, score)| PageRankScore { node, score })
                .collect();
            scores.sort_unstable_by(|left, right| {
                right
                    .score
                    .total_cmp(&left.score)
                    .then_with(|| left.node.cmp(&right.node))
            });
            scores
        };
        for iterations in [0, 1, 20] {
            for redistribute_dangling in [false, true] {
                for normalize_initial in [false, true] {
                    let config = PageRankConfig {
                        options: PageRankProcedureOptions {
                            iterations,
                            damping: 0.85,
                            tolerance: 0.0,
                            normalize_initial,
                        },
                        redistribute_dangling,
                    };
                    let got = page_rank(
                        &graph,
                        PageRankConfig {
                            options: config.options,
                            redistribute_dangling: config.redistribute_dangling,
                        },
                        None,
                    )
                    .unwrap();
                    let expected = reference(&config);
                    assert_eq!(got.len(), expected.len());
                    for (a, b) in got.iter().zip(&expected) {
                        assert_eq!(a.node, b.node);
                        assert_eq!(a.score.to_bits(), b.score.to_bits());
                    }
                }
            }
        }
    }

    #[test]
    fn original_index_handles_empty_contiguous_dense_and_extreme_sparse_ids() {
        // Empty
        let empty = OriginalIndex::from_nodes(&[]);
        assert!(matches!(
            empty,
            OriginalIndex::Contiguous { base: 0, len: 0 }
        ));
        assert_eq!(empty.get(&[], NodeId(0)), None);

        // Contiguous with non-zero base
        let contig: Vec<_> = (100..110).map(NodeId).collect();
        let idx = OriginalIndex::from_nodes(&contig);
        assert!(matches!(
            idx,
            OriginalIndex::Contiguous { base: 100, len: 10 }
        ));
        assert_eq!(idx.get(&contig, NodeId(99)), None);
        assert_eq!(idx.get(&contig, NodeId(110)), None);
        for (i, &id) in contig.iter().enumerate() {
            assert_eq!(idx.get(&contig, id), Some(i));
        }

        // Dense with small gaps
        let dense = vec![NodeId(10), NodeId(12), NodeId(15), NodeId(20)];
        let idx = OriginalIndex::from_nodes(&dense);
        assert!(matches!(idx, OriginalIndex::Dense { base: 10, .. }));
        assert_eq!(idx.get(&dense, NodeId(10)), Some(0));
        assert_eq!(idx.get(&dense, NodeId(11)), None);
        assert_eq!(idx.get(&dense, NodeId(15)), Some(2));
        assert_eq!(idx.get(&dense, NodeId(20)), Some(3));
        assert_eq!(idx.get(&dense, NodeId(21)), None);

        // Extreme sparse IDs must fall back cleanly to BinarySearch without allocation
        let extreme = vec![NodeId(0), NodeId(u64::MAX - 1), NodeId(u64::MAX)];
        let idx = OriginalIndex::from_nodes(&extreme);
        assert!(matches!(idx, OriginalIndex::BinarySearch));
        assert_eq!(idx.get(&extreme, NodeId(0)), Some(0));
        assert_eq!(idx.get(&extreme, NodeId(1)), None);
        assert_eq!(idx.get(&extreme, NodeId(u64::MAX - 1)), Some(1));
        assert_eq!(idx.get(&extreme, NodeId(u64::MAX)), Some(2));

        // Full u64 span overflow safety: [0, u64::MAX]
        let full_span = vec![NodeId(0), NodeId(u64::MAX)];
        let idx = OriginalIndex::from_nodes(&full_span);
        assert!(matches!(idx, OriginalIndex::BinarySearch));
        assert_eq!(idx.get(&full_span, NodeId(0)), Some(0));
        assert_eq!(idx.get(&full_span, NodeId(u64::MAX)), Some(1));
        assert_eq!(idx.get(&full_span, NodeId(42)), None);
    }

    #[test]
    fn streaming_louvain_handles_self_loops_parallel_edges_isolated_sparse_and_cancel() {
        let edges = Edges(vec![
            (0, 0), // self-loop
            (0, 1),
            (0, 1), // parallel edge
            (1, 2),
            (2, 0),
            (u64::MAX - 2, u64::MAX - 1), // sparse component
            (u64::MAX - 1, u64::MAX),
            (u64::MAX, u64::MAX - 2),
        ]);
        let nodes = vec![
            NodeId(0),
            NodeId(1),
            NodeId(2),
            NodeId(u64::MAX / 2), // isolated node
            NodeId(u64::MAX - 2),
            NodeId(u64::MAX - 1),
            NodeId(u64::MAX),
        ];
        let graph = StreamingGraph::new(&edges, nodes.clone(), true).unwrap();
        assert!(matches!(graph.original_index, OriginalIndex::BinarySearch));
        let res = graph
            .louvain_procedure(
                LouvainProcedureOptions {
                    max_levels: 5,
                    max_iterations: 20,
                    resolution: 1.0,
                    hierarchy: true,
                },
                None,
            )
            .unwrap();
        assert!(!res.is_empty());
        // Isolated node stays in its own singleton community at every level.
        for row in &res {
            if row.node == NodeId(u64::MAX / 2) {
                assert_eq!(row.community, NodeId(u64::MAX / 2));
            }
        }
        // Empty graph returns empty output.
        let empty = StreamingGraph::new(&edges, Vec::new(), true).unwrap();
        assert!(empty
            .louvain_procedure(LouvainProcedureOptions::default(), None)
            .unwrap()
            .is_empty());
        // Cancellation propagates RuntimeTaskStopped.
        let token = hawdb_core::RuntimeCancellationToken::new();
        token.cancel();
        let ctx = RuntimeTaskContext::new(token, None);
        let graph = StreamingGraph::new(&edges, nodes, true).unwrap();
        let err = graph
            .louvain_procedure(LouvainProcedureOptions::default(), Some(&ctx))
            .unwrap_err();
        assert!(matches!(err, HawDBError::RuntimeTaskStopped(_)));
    }
}
