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

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

use hawdb_core::ids::{NodeId, NodeRecord, RelRecord};
use hawdb_core::{HawDBError, LabelId, RelTypeId, Result, RuntimeTaskContext};
#[cfg(debug_assertions)]
use std::collections::BTreeMap;
use std::collections::BTreeSet;

mod streaming;
pub use streaming::{AnalyticsEdgeSource, GraphAdjacency, StreamingGraph};

const ALGORITHM_CHECKPOINT_INTERVAL: usize = 1024;
const LOUVAIN_NODE_STATE_BYTES: usize = 384;
const BTREE_ENTRY_ESTIMATED_BYTES: usize = 64;

pub use hawdb_core::projection::{ProjectionScanControl, ProjectionSource};

/// Internal execution seam used by the embedded executor to attach
/// cancellation without moving runtime orchestration into this crate.
pub trait ProjectedGraphExecution {
    fn page_rank_with_context(
        &self,
        options: PageRankOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<PageRankScore>>;

    fn hierarchical_louvain_communities_with_context(
        &self,
        options: LouvainOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<HierarchicalCommunityAssignment>>;
}

pub use hawdb_core::projection::{
    CommunityAssignment, GraphAlgorithmMemoryEstimate, HierarchicalCommunityAssignment,
    LouvainOptions, PageRankOptions, PageRankScore, ProjectionLayout,
    ProjectionMemoryAdmissionError, ProjectionMemoryBudget, ProjectionMemoryEstimate,
};

/// Cypher PageRank contract: the cap includes the initial state and dangling
/// rank is not redistributed. Legacy `PageRankOptions` helpers keep their
/// original update count and mass-conserving behavior.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PageRankProcedureOptions {
    pub iterations: usize,
    pub damping: f64,
    pub tolerance: f64,
    pub normalize_initial: bool,
}

impl PageRankProcedureOptions {
    pub fn validate(self) -> Result<()> {
        if !self.damping.is_finite() || !(0.0..1.0).contains(&self.damping) {
            return Err(HawDBError::Semantic(
                "PageRank damping must be finite and in [0, 1)".into(),
            ));
        }
        if !self.tolerance.is_finite() || self.tolerance < 0.0 {
            return Err(HawDBError::Semantic(
                "PageRank tolerance must be finite and non-negative".into(),
            ));
        }
        Ok(())
    }
}

impl Default for PageRankProcedureOptions {
    fn default() -> Self {
        Self {
            iterations: 20,
            damping: 0.85,
            tolerance: 0.0000001,
            normalize_initial: true,
        }
    }
}

/// Procedure-only resolution and output policy, without changing the legacy
/// `LouvainOptions` struct literal contract. Final output retains at most one
/// assignment per original node throughout execution.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LouvainProcedureOptions {
    pub max_iterations: usize,
    pub max_levels: usize,
    pub resolution: f64,
    pub hierarchy: bool,
}

impl LouvainProcedureOptions {
    pub fn validate(self) -> Result<()> {
        if !self.resolution.is_finite() || self.resolution <= 0.0 {
            return Err(HawDBError::Semantic(
                "Louvain resolution must be finite and greater than 0".into(),
            ));
        }
        Ok(())
    }
}

impl Default for LouvainProcedureOptions {
    fn default() -> Self {
        Self {
            max_iterations: 20,
            max_levels: 20,
            resolution: 1.0,
            hierarchy: false,
        }
    }
}

impl From<LouvainOptions> for LouvainProcedureOptions {
    fn from(options: LouvainOptions) -> Self {
        Self {
            max_iterations: options.max_iterations,
            max_levels: options.max_levels,
            resolution: 1.0,
            hierarchy: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProjectedGraph {
    nodes: Vec<NodeId>,
    nodes_sorted: bool,
    offsets: Vec<usize>,
    targets: Vec<usize>,
    incoming_offsets: Option<Vec<usize>>,
    incoming_sources: Option<Vec<usize>>,
    layout: ProjectionLayout,
    edge_count: usize,
    memory_estimate: ProjectionMemoryEstimate,
}

fn is_strictly_sorted_nodes(nodes: &[NodeId]) -> bool {
    nodes.windows(2).all(|pair| pair[0] < pair[1])
}

fn lookup_node_index(nodes: &[NodeId], nodes_sorted: bool, node: NodeId) -> Option<usize> {
    if nodes_sorted {
        nodes.binary_search(&node).ok()
    } else {
        nodes.iter().position(|candidate| *candidate == node)
    }
}

struct NodeIndexLookup<'a> {
    nodes: &'a [NodeId],
    nodes_sorted: bool,
    /// Transient sorted `(NodeId, first_index)` table used only while building
    /// CSR buffers from unsorted `nodes`, keeping caller `nodes()` order intact
    /// and avoiding `O(V * E)` linear scans (#2333).
    unsorted_index: Option<Vec<(NodeId, usize)>>,
}

impl<'a> NodeIndexLookup<'a> {
    fn new(nodes: &'a [NodeId], nodes_sorted: bool, budget: ProjectionMemoryBudget) -> Self {
        let unsorted_index = if nodes_sorted || nodes.len() < 16 {
            None
        } else {
            let entry_bytes = nodes
                .len()
                .checked_mul(std::mem::size_of::<(NodeId, usize)>());
            let base_bytes = nodes.len().checked_mul(std::mem::size_of::<NodeId>());
            let fits_budget = match (entry_bytes, base_bytes, budget.max_bytes()) {
                (Some(entries), Some(base), Some(max)) => base.saturating_add(entries) <= max,
                (Some(_), Some(_), None) => true,
                _ => false,
            };
            if !fits_budget {
                None
            } else {
                let mut pairs = Vec::new();
                if pairs.try_reserve_exact(nodes.len()).is_ok() {
                    pairs.extend(nodes.iter().copied().enumerate().map(|(idx, id)| (id, idx)));
                    // Stable sort + dedup preserves the first occurrence, matching
                    // `iter().position()` bit-for-bit on duplicate NodeIds.
                    pairs.sort_by_key(|(id, _)| *id);
                    pairs.dedup_by_key(|(id, _)| *id);
                    Some(pairs)
                } else {
                    None
                }
            }
        };
        Self {
            nodes,
            nodes_sorted,
            unsorted_index,
        }
    }

    fn get(&self, node: NodeId) -> Option<usize> {
        if self.nodes_sorted {
            self.nodes.binary_search(&node).ok()
        } else if let Some(index) = self.unsorted_index.as_deref() {
            index
                .binary_search_by_key(&node, |(id, _)| *id)
                .ok()
                .map(|pos| index[pos].1)
        } else {
            self.nodes.iter().position(|candidate| *candidate == node)
        }
    }
}

struct UndirectedCsr {
    offsets: Vec<usize>,
    neighbors: Vec<usize>,
}

impl UndirectedCsr {
    #[inline]
    fn row(&self, index: usize) -> &[usize] {
        &self.neighbors[self.offsets[index]..self.offsets[index + 1]]
    }
}

impl ProjectedGraph {
    pub fn empty() -> Self {
        Self::from_nodes_without_edges(Vec::new(), ProjectionLayout::Bidirectional)
    }

    pub fn from_parts(
        nodes: Vec<NodeId>,
        offsets: Vec<usize>,
        targets: Vec<usize>,
        incoming_offsets: Vec<usize>,
        incoming_sources: Vec<usize>,
    ) -> std::result::Result<Self, String> {
        validate_offsets("csr_offsets", nodes.len(), &offsets, targets.len())?;
        validate_offsets(
            "csc_offsets",
            nodes.len(),
            &incoming_offsets,
            incoming_sources.len(),
        )?;
        validate_indexes("csr_targets", nodes.len(), &targets)?;
        validate_indexes("csc_sources", nodes.len(), &incoming_sources)?;
        let relationship_count = targets.len();
        let memory_estimate = projection_memory_estimate(
            ProjectionLayout::Bidirectional,
            nodes.len(),
            relationship_count,
        );
        let nodes_sorted = is_strictly_sorted_nodes(&nodes);
        Ok(Self {
            nodes,
            nodes_sorted,
            offsets,
            targets,
            incoming_offsets: Some(incoming_offsets),
            incoming_sources: Some(incoming_sources),
            layout: ProjectionLayout::Bidirectional,
            edge_count: relationship_count,
            memory_estimate,
        })
    }

    pub fn from_store<S>(store: &S, rel_type: Option<RelTypeId>) -> Self
    where
        S: ProjectionSource + ?Sized,
    {
        Self::from_store_with_node_filter(store, rel_type, |_| true)
    }

    pub fn from_store_with_node_filter<S>(
        store: &S,
        rel_type: Option<RelTypeId>,
        include_node: impl Fn(&NodeRecord) -> bool,
    ) -> Self
    where
        S: ProjectionSource + ?Sized,
    {
        Self::try_from_store_with_node_filter_and_layout(
            store,
            rel_type,
            include_node,
            ProjectionLayout::Bidirectional,
            ProjectionMemoryBudget::unlimited(),
        )
        .expect("unlimited analytics projection is admitted")
    }

    pub fn try_from_store_with_node_filter_and_layout<S>(
        store: &S,
        rel_type: Option<RelTypeId>,
        include_node: impl Fn(&NodeRecord) -> bool,
        layout: ProjectionLayout,
        budget: ProjectionMemoryBudget,
    ) -> std::result::Result<Self, ProjectionMemoryAdmissionError>
    where
        S: ProjectionSource + ?Sized,
    {
        let nodes = collect_projected_node_ids(store, layout, budget, include_node)?;
        Self::try_from_nodes_and_relationships(
            store,
            nodes,
            move |relationship| {
                rel_type
                    .map(|rel_type| relationship.rel_type == rel_type)
                    .unwrap_or(true)
            },
            layout,
            budget,
        )
    }

    pub fn from_store_labels_and_rel_types<S>(
        store: &S,
        labels: &[LabelId],
        rel_types: &[RelTypeId],
    ) -> Self
    where
        S: ProjectionSource + ?Sized,
    {
        Self::from_store_labels_and_rel_types_with_node_filter(store, labels, rel_types, |_| true)
    }

    pub fn from_store_labels_and_rel_types_with_node_filter<S>(
        store: &S,
        labels: &[LabelId],
        rel_types: &[RelTypeId],
        include_node: impl Fn(&NodeRecord) -> bool,
    ) -> Self
    where
        S: ProjectionSource + ?Sized,
    {
        Self::try_from_store_labels_and_rel_types_with_node_filter_and_layout(
            store,
            labels,
            rel_types,
            include_node,
            ProjectionLayout::Bidirectional,
            ProjectionMemoryBudget::unlimited(),
        )
        .expect("unlimited analytics projection is admitted")
    }

    pub fn try_from_store_labels_and_rel_types_with_node_filter_and_layout<S>(
        store: &S,
        labels: &[LabelId],
        rel_types: &[RelTypeId],
        include_node: impl Fn(&NodeRecord) -> bool,
        layout: ProjectionLayout,
        budget: ProjectionMemoryBudget,
    ) -> std::result::Result<Self, ProjectionMemoryAdmissionError>
    where
        S: ProjectionSource + ?Sized,
    {
        Self::try_from_store_labels_and_rel_types_with_filters_and_layout(
            store,
            labels,
            rel_types,
            include_node,
            |_| true,
            layout,
            budget,
        )
    }

    pub fn try_from_store_labels_and_rel_types_with_filters_and_layout<S>(
        store: &S,
        labels: &[LabelId],
        rel_types: &[RelTypeId],
        include_node: impl Fn(&NodeRecord) -> bool,
        include_relationship: impl Fn(&RelRecord) -> bool,
        layout: ProjectionLayout,
        budget: ProjectionMemoryBudget,
    ) -> std::result::Result<Self, ProjectionMemoryAdmissionError>
    where
        S: ProjectionSource + ?Sized,
    {
        let labels = labels.iter().copied().collect::<BTreeSet<_>>();
        let nodes = collect_projected_node_ids(store, layout, budget, |node| {
            (labels.is_empty() || node.labels.iter().any(|label| labels.contains(label)))
                && include_node(node)
        })?;
        let rel_types = rel_types.iter().copied().collect::<BTreeSet<_>>();
        Self::try_from_nodes_and_relationships(
            store,
            nodes,
            move |relationship| {
                (rel_types.is_empty() || rel_types.contains(&relationship.rel_type))
                    && include_relationship(relationship)
            },
            layout,
            budget,
        )
    }

    pub fn from_store_without_edges<S>(store: &S) -> Self
    where
        S: ProjectionSource + ?Sized,
    {
        Self::from_store_without_edges_with_node_filter(store, |_| true)
    }

    pub fn from_store_without_edges_with_node_filter<S>(
        store: &S,
        include_node: impl Fn(&NodeRecord) -> bool,
    ) -> Self
    where
        S: ProjectionSource + ?Sized,
    {
        Self::try_from_store_without_edges_with_node_filter_and_layout(
            store,
            include_node,
            ProjectionLayout::Bidirectional,
            ProjectionMemoryBudget::unlimited(),
        )
        .expect("unlimited analytics projection is admitted")
    }

    pub fn try_from_store_without_edges_with_node_filter_and_layout<S>(
        store: &S,
        include_node: impl Fn(&NodeRecord) -> bool,
        layout: ProjectionLayout,
        budget: ProjectionMemoryBudget,
    ) -> std::result::Result<Self, ProjectionMemoryAdmissionError>
    where
        S: ProjectionSource + ?Sized,
    {
        let nodes = collect_projected_node_ids(store, layout, budget, include_node)?;
        Self::try_from_admitted_nodes_without_edges(store, nodes, layout, budget)
    }

    pub fn from_store_labels_without_edges<S>(store: &S, labels: &[LabelId]) -> Self
    where
        S: ProjectionSource + ?Sized,
    {
        Self::from_store_labels_without_edges_with_node_filter(store, labels, |_| true)
    }

    pub fn from_store_labels_without_edges_with_node_filter<S>(
        store: &S,
        labels: &[LabelId],
        include_node: impl Fn(&NodeRecord) -> bool,
    ) -> Self
    where
        S: ProjectionSource + ?Sized,
    {
        Self::try_from_store_labels_without_edges_with_node_filter_and_layout(
            store,
            labels,
            include_node,
            ProjectionLayout::Bidirectional,
            ProjectionMemoryBudget::unlimited(),
        )
        .expect("unlimited analytics projection is admitted")
    }

    pub fn try_from_store_labels_without_edges_with_node_filter_and_layout<S>(
        store: &S,
        labels: &[LabelId],
        include_node: impl Fn(&NodeRecord) -> bool,
        layout: ProjectionLayout,
        budget: ProjectionMemoryBudget,
    ) -> std::result::Result<Self, ProjectionMemoryAdmissionError>
    where
        S: ProjectionSource + ?Sized,
    {
        let labels = labels.iter().copied().collect::<BTreeSet<_>>();
        let nodes = collect_projected_node_ids(store, layout, budget, |node| {
            node.labels.iter().any(|label| labels.contains(label)) && include_node(node)
        })?;
        Self::try_from_admitted_nodes_without_edges(store, nodes, layout, budget)
    }

    fn try_from_admitted_nodes_without_edges<S>(
        store: &S,
        nodes: Vec<NodeId>,
        layout: ProjectionLayout,
        budget: ProjectionMemoryBudget,
    ) -> std::result::Result<Self, ProjectionMemoryAdmissionError>
    where
        S: ProjectionSource + ?Sized,
    {
        let estimate = projection_memory_estimate(layout, nodes.len(), 0);
        admit_projection(estimate, budget)?;
        // Empty projections still own the offsets sentinel. Reserve it before
        // allocation even when no node callback ran during collection.
        store
            .admit_projection_memory(estimate.estimated_bytes)
            .map_err(ProjectionMemoryAdmissionError::storage)?;
        Self::try_from_nodes_without_edges(nodes, layout, budget)
    }

    fn from_nodes_without_edges(nodes: Vec<NodeId>, layout: ProjectionLayout) -> Self {
        Self::try_from_nodes_without_edges(nodes, layout, ProjectionMemoryBudget::unlimited())
            .expect("unlimited analytics projection is admitted")
    }

    fn try_from_nodes_without_edges(
        nodes: Vec<NodeId>,
        layout: ProjectionLayout,
        budget: ProjectionMemoryBudget,
    ) -> std::result::Result<Self, ProjectionMemoryAdmissionError> {
        let memory_estimate = projection_memory_estimate(layout, nodes.len(), 0);
        admit_projection(memory_estimate, budget)?;
        let offsets = vec![0; nodes.len() + 1];
        let incoming_offsets = layout.stores_incoming().then(|| offsets.clone());
        let nodes_sorted = is_strictly_sorted_nodes(&nodes);
        Ok(Self {
            nodes,
            nodes_sorted,
            offsets,
            targets: Vec::new(),
            incoming_offsets,
            incoming_sources: layout.stores_incoming().then(Vec::new),
            layout,
            edge_count: 0,
            memory_estimate,
        })
    }

    fn try_from_nodes_and_relationships<S>(
        store: &S,
        nodes: Vec<NodeId>,
        include_relationship: impl Fn(&RelRecord) -> bool,
        layout: ProjectionLayout,
        budget: ProjectionMemoryBudget,
    ) -> std::result::Result<Self, ProjectionMemoryAdmissionError>
    where
        S: ProjectionSource + ?Sized,
    {
        let nodes_sorted = is_strictly_sorted_nodes(&nodes);
        let node_lookup = NodeIndexLookup::new(&nodes, nodes_sorted, budget);
        let mut relationship_count = 0usize;
        let mut outgoing_counts = layout.stores_outgoing().then(|| vec![0usize; nodes.len()]);
        let mut incoming_counts = layout.stores_incoming().then(|| vec![0usize; nodes.len()]);
        store
            .visit_projection_relationships(&mut |relationship| {
                if !include_relationship(&relationship) {
                    return ProjectionScanControl::Continue;
                }
                let Some(source) = node_lookup.get(relationship.source) else {
                    return ProjectionScanControl::Continue;
                };
                let Some(target) = node_lookup.get(relationship.target) else {
                    return ProjectionScanControl::Continue;
                };
                relationship_count = relationship_count.saturating_add(1);
                if let Some(counts) = outgoing_counts.as_mut() {
                    counts[source] += 1;
                    if layout == ProjectionLayout::Undirected && source != target {
                        counts[target] += 1;
                    }
                }
                if let Some(counts) = incoming_counts.as_mut() {
                    counts[target] += 1;
                }
                ProjectionScanControl::Continue
            })
            .map_err(ProjectionMemoryAdmissionError::storage)?;
        let memory_estimate = projection_memory_estimate(layout, nodes.len(), relationship_count);
        admit_projection(memory_estimate, budget)?;
        store
            .admit_projection_memory(memory_estimate.estimated_bytes)
            .map_err(ProjectionMemoryAdmissionError::storage)?;

        let mut outgoing = outgoing_counts.map(prepare_csr_buffers);
        let mut incoming = incoming_counts.map(prepare_csr_buffers);

        store
            .visit_projection_relationships(&mut |relationship| {
                if !include_relationship(&relationship) {
                    return ProjectionScanControl::Continue;
                }
                let Some(source) = node_lookup.get(relationship.source) else {
                    return ProjectionScanControl::Continue;
                };
                let Some(target) = node_lookup.get(relationship.target) else {
                    return ProjectionScanControl::Continue;
                };
                if let Some((ref mut offsets, ref mut targets)) = outgoing {
                    let slot = offsets[source];
                    targets[slot] = target;
                    offsets[source] = slot + 1;
                    if layout == ProjectionLayout::Undirected && source != target {
                        let slot = offsets[target];
                        targets[slot] = source;
                        offsets[target] = slot + 1;
                    }
                }
                if let Some((ref mut offsets, ref mut sources)) = incoming {
                    let slot = offsets[target];
                    sources[slot] = source;
                    offsets[target] = slot + 1;
                }
                ProjectionScanControl::Continue
            })
            .map_err(ProjectionMemoryAdmissionError::storage)?;
        drop(node_lookup);

        let (offsets, targets) = outgoing
            .map(|(mut offsets, mut targets)| {
                finalize_csr(nodes.len(), &mut offsets, &mut targets);
                (offsets, targets)
            })
            .unwrap_or_else(|| (vec![0; nodes.len() + 1], Vec::new()));
        let (incoming_offsets, incoming_sources) = incoming
            .map(|(mut offsets, mut sources)| {
                finalize_csr(nodes.len(), &mut offsets, &mut sources);
                (Some(offsets), Some(sources))
            })
            .unwrap_or((None, None));
        let edge_count = match layout {
            ProjectionLayout::Incoming => incoming_sources
                .as_deref()
                .map_or(0, |sources| sources.len()),
            ProjectionLayout::Undirected => (0..nodes.len())
                .map(|source| {
                    targets[offsets[source]..offsets[source + 1]]
                        .iter()
                        .filter(|target| source <= **target)
                        .count()
                })
                .sum(),
            ProjectionLayout::Outgoing | ProjectionLayout::Bidirectional => targets.len(),
        };

        Ok(Self {
            nodes,
            nodes_sorted,
            offsets,
            targets,
            incoming_offsets,
            incoming_sources,
            layout,
            edge_count,
            memory_estimate,
        })
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn edge_count(&self) -> usize {
        self.edge_count
    }

    pub fn layout(&self) -> ProjectionLayout {
        self.layout
    }

    pub fn memory_estimate(&self) -> ProjectionMemoryEstimate {
        self.memory_estimate
    }

    pub fn nodes(&self) -> &[NodeId] {
        &self.nodes
    }

    pub fn csr_offsets(&self) -> &[usize] {
        &self.offsets
    }

    pub fn csr_targets(&self) -> &[usize] {
        &self.targets
    }

    pub fn csc_offsets(&self) -> &[usize] {
        self.incoming_offsets.as_deref().unwrap_or(&[])
    }

    pub fn csc_sources(&self) -> &[usize] {
        self.incoming_sources.as_deref().unwrap_or(&[])
    }

    pub fn outgoing_targets(&self, node: NodeId) -> Option<impl Iterator<Item = NodeId> + '_> {
        if !self.layout.stores_outgoing() {
            return None;
        }
        let index = lookup_node_index(&self.nodes, self.nodes_sorted, node)?;
        Some(
            self.outgoing_target_indexes(index)
                .map(|target| self.nodes[target]),
        )
    }

    pub fn incoming_sources(&self, node: NodeId) -> Option<impl Iterator<Item = NodeId> + '_> {
        if !self.layout.stores_incoming() {
            return None;
        }
        let index = lookup_node_index(&self.nodes, self.nodes_sorted, node)?;
        Some(
            self.incoming_source_indexes(index)
                .map(|source| self.nodes[source]),
        )
    }

    pub fn page_rank_memory_estimate(&self) -> GraphAlgorithmMemoryEstimate {
        let node_count = self.nodes.len();
        let rank_bytes = node_count.saturating_mul(std::mem::size_of::<f64>());
        let result_bytes = estimated_vec_bytes::<PageRankScore>(node_count);
        let algorithm_peak_bytes = rank_bytes
            .saturating_add(estimated_vec_bytes::<usize>(node_count))
            .saturating_add(result_bytes);
        GraphAlgorithmMemoryEstimate {
            projection_bytes: self.memory_estimate.estimated_bytes,
            algorithm_peak_bytes,
            result_bytes,
            total_peak_bytes: self
                .memory_estimate
                .estimated_bytes
                .saturating_add(algorithm_peak_bytes),
        }
    }

    pub fn louvain_memory_estimate(&self, options: LouvainOptions) -> GraphAlgorithmMemoryEstimate {
        let node_count = self.nodes.len();
        let max_levels = options.max_levels.max(1);
        let result_count = node_count.saturating_mul(max_levels);
        let result_bytes = estimated_vec_bytes::<HierarchicalCommunityAssignment>(result_count);
        let contracted_graph_bytes = self.memory_estimate.estimated_bytes.saturating_mul(2);
        let node_state_bytes = node_count.saturating_mul(LOUVAIN_NODE_STATE_BYTES);
        let candidate_count =
            node_count.min(self.memory_estimate.projected_edge_count.saturating_add(1));
        let candidate_bytes = candidate_count.saturating_mul(BTREE_ENTRY_ESTIMATED_BYTES);
        let materialized_undirected_bytes = if self.layout != ProjectionLayout::Undirected {
            self.memory_estimate
                .projected_edge_count
                .saturating_mul(2)
                .saturating_mul(BTREE_ENTRY_ESTIMATED_BYTES)
                .saturating_add(node_count.saturating_mul(std::mem::size_of::<BTreeSet<usize>>()))
        } else {
            0
        };
        let algorithm_peak_bytes = contracted_graph_bytes
            .saturating_add(node_state_bytes)
            .saturating_add(candidate_bytes)
            .saturating_add(materialized_undirected_bytes)
            .saturating_add(result_bytes);
        GraphAlgorithmMemoryEstimate {
            projection_bytes: self.memory_estimate.estimated_bytes,
            algorithm_peak_bytes,
            result_bytes,
            total_peak_bytes: self
                .memory_estimate
                .estimated_bytes
                .saturating_add(algorithm_peak_bytes),
        }
    }

    pub fn page_rank(&self, options: PageRankOptions) -> Vec<PageRankScore> {
        self.page_rank_with_context_internal(options, None)
            .expect("page rank without runtime cancellation cannot fail")
    }

    fn page_rank_with_context_internal(
        &self,
        options: PageRankOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<PageRankScore>> {
        if !self.layout.stores_outgoing() {
            algorithm_checkpoint(task_context)?;
            return Ok(Vec::new());
        }
        streaming::page_rank_with_neighbors(
            &self.nodes,
            streaming::PageRankConfig::legacy(options),
            task_context,
            |index| self.offsets[index + 1] - self.offsets[index],
            |index, visit| {
                for &target in &self.targets[self.offsets[index]..self.offsets[index + 1]] {
                    visit(target)?;
                }
                Ok(())
            },
        )
    }

    /// Executes the bounded Cypher procedure contract over this projection.
    pub fn page_rank_procedure_with_context(
        &self,
        options: PageRankProcedureOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<PageRankScore>> {
        options.validate()?;
        streaming::page_rank_with_neighbors(
            &self.nodes,
            streaming::PageRankConfig::procedure(options),
            task_context,
            |index| self.offsets[index + 1] - self.offsets[index],
            |index, visit| {
                for &target in &self.targets[self.offsets[index]..self.offsets[index + 1]] {
                    visit(target)?;
                }
                Ok(())
            },
        )
    }

    pub fn louvain_procedure_with_context(
        &self,
        options: LouvainProcedureOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<HierarchicalCommunityAssignment>> {
        options.validate()?;
        if !self.nodes_sorted {
            return Err(HawDBError::Execution(
                "streaming analytics requires strictly ordered unique node IDs".into(),
            ));
        }
        let materialized = if self.layout == ProjectionLayout::Undirected {
            None
        } else {
            Some(self.undirected_adjacency(task_context)?)
        };
        let (offsets, neighbors) = match &materialized {
            Some(csr) => (csr.offsets.as_slice(), csr.neighbors.as_slice()),
            None => (self.offsets.as_slice(), self.targets.as_slice()),
        };
        streaming::resident_louvain_procedure(
            &self.nodes,
            offsets,
            neighbors,
            options,
            task_context,
        )
    }

    pub fn louvain_procedure_memory_estimate(
        &self,
        options: LouvainProcedureOptions,
    ) -> GraphAlgorithmMemoryEstimate {
        let mut estimate = self.louvain_memory_estimate(LouvainOptions {
            max_iterations: options.max_iterations,
            max_levels: if options.hierarchy {
                options.max_levels
            } else {
                1
            },
        });
        // The procedure contracts by re-reading original edges and retains only
        // node membership. The legacy estimate is conservative for that state.
        estimate.result_bytes = estimated_vec_bytes::<HierarchicalCommunityAssignment>(
            self.nodes.len().saturating_mul(if options.hierarchy {
                options.max_levels.max(1)
            } else {
                1
            }),
        );
        estimate
    }

    pub fn louvain_communities(&self, options: LouvainOptions) -> Vec<CommunityAssignment> {
        self.single_level_louvain(options, None)
            .expect("Louvain without runtime cancellation cannot fail")
    }

    pub fn hierarchical_louvain_communities(
        &self,
        options: LouvainOptions,
    ) -> Vec<HierarchicalCommunityAssignment> {
        self.hierarchical_louvain_communities_with_context_internal(options, None)
            .expect("Louvain without runtime cancellation cannot fail")
    }

    fn hierarchical_louvain_communities_with_context_internal(
        &self,
        options: LouvainOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<HierarchicalCommunityAssignment>> {
        algorithm_checkpoint(task_context)?;
        let max_levels = options.max_levels.max(1);
        let mut contracted_graph: Option<ProjectedGraph> = None;
        let mut original_to_current = (0..self.nodes.len()).collect::<Vec<_>>();
        let mut output = Vec::new();

        for level in 0..max_levels {
            algorithm_checkpoint(task_context)?;
            let graph = contracted_graph.as_ref().unwrap_or(self);
            let assignments = graph.single_level_louvain(
                LouvainOptions {
                    max_levels: 1,
                    ..options
                },
                task_context,
            )?;
            if assignments.is_empty() {
                break;
            }
            for (original_index, current_index) in original_to_current.iter().copied().enumerate() {
                algorithm_checkpoint_periodically(task_context, original_index)?;
                let community = assignments[current_index].community;
                output.push(HierarchicalCommunityAssignment {
                    level,
                    node: self.nodes[original_index],
                    community,
                });
            }
            if level + 1 == max_levels {
                break;
            }
            let Some((contracted, assignment_positions)) =
                graph.contract_by_communities(&assignments, task_context)?
            else {
                break;
            };
            for (ordinal, slot) in original_to_current.iter_mut().enumerate() {
                algorithm_checkpoint_periodically(task_context, ordinal)?;
                *slot = assignment_positions[*slot];
            }
            contracted_graph = Some(contracted);
        }

        algorithm_checkpoint(task_context)?;
        Ok(output)
    }

    fn single_level_louvain(
        &self,
        options: LouvainOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<CommunityAssignment>> {
        algorithm_checkpoint(task_context)?;
        let materialized = if self.layout != ProjectionLayout::Undirected {
            Some(self.undirected_adjacency(task_context)?)
        } else {
            None
        };
        streaming::single_level_louvain(
            &ResidentAdjacency {
                graph: self,
                materialized,
                undirected: true,
            },
            options.into(),
            task_context,
        )
    }

    fn contract_by_communities(
        &self,
        assignments: &[CommunityAssignment],
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Option<(Self, Vec<usize>)>> {
        algorithm_checkpoint(task_context)?;
        #[cfg(debug_assertions)]
        {
            let original_positions = self
                .nodes
                .iter()
                .enumerate()
                .map(|(index, node)| (*node, index))
                .collect::<BTreeMap<_, _>>();
            for assignment in assignments {
                debug_assert!(original_positions.contains_key(&assignment.node));
            }
        }
        let Some((nodes, assignment_positions)) =
            compact_community_assignments(assignments, self.nodes.len())
        else {
            return Ok(None);
        };

        let node_count = nodes.len();
        let store_incoming = self.layout.stores_incoming();
        let mut offsets = vec![0usize; node_count + 1];
        let mut incoming_offsets = store_incoming.then(|| vec![0usize; node_count + 1]);

        let mut count_edge = |source: usize, target: usize| {
            let source_position = assignment_positions[source];
            let target_position = assignment_positions[target];
            if source_position == target_position {
                return;
            }
            offsets[source_position + 1] += 1;
            if let Some(in_offsets) = incoming_offsets.as_mut() {
                in_offsets[target_position + 1] += 1;
            }
        };
        if self.layout == ProjectionLayout::Incoming {
            for target in 0..self.nodes.len() {
                algorithm_checkpoint_periodically(task_context, target)?;
                for (edge_ordinal, source) in self.incoming_source_indexes(target).enumerate() {
                    algorithm_checkpoint_periodically(task_context, edge_ordinal)?;
                    count_edge(source, target);
                }
            }
        } else {
            for source in 0..self.nodes.len() {
                algorithm_checkpoint_periodically(task_context, source)?;
                for (edge_ordinal, target) in self.outgoing_target_indexes(source).enumerate() {
                    algorithm_checkpoint_periodically(task_context, edge_ordinal)?;
                    count_edge(source, target);
                }
            }
        }

        let target_count = prefix_sum_offsets(&mut offsets);
        let mut targets = vec![0usize; target_count];
        let mut incoming_sources = incoming_offsets
            .as_mut()
            .map(|in_offsets| vec![0usize; prefix_sum_offsets(in_offsets)]);

        let mut fill_edge = |source: usize, target: usize| {
            let source_position = assignment_positions[source];
            let target_position = assignment_positions[target];
            if source_position == target_position {
                return;
            }
            let out_slot = offsets[source_position];
            targets[out_slot] = target_position;
            offsets[source_position] = out_slot + 1;
            if let (Some(in_offsets), Some(in_sources)) =
                (incoming_offsets.as_mut(), incoming_sources.as_mut())
            {
                let in_slot = in_offsets[target_position];
                in_sources[in_slot] = source_position;
                in_offsets[target_position] = in_slot + 1;
            }
        };
        if self.layout == ProjectionLayout::Incoming {
            for target in 0..self.nodes.len() {
                algorithm_checkpoint_periodically(task_context, target)?;
                for (edge_ordinal, source) in self.incoming_source_indexes(target).enumerate() {
                    algorithm_checkpoint_periodically(task_context, edge_ordinal)?;
                    fill_edge(source, target);
                }
            }
        } else {
            for source in 0..self.nodes.len() {
                algorithm_checkpoint_periodically(task_context, source)?;
                for (edge_ordinal, target) in self.outgoing_target_indexes(source).enumerate() {
                    algorithm_checkpoint_periodically(task_context, edge_ordinal)?;
                    fill_edge(source, target);
                }
            }
        }

        finalize_csr(node_count, &mut offsets, &mut targets);
        if let (Some(in_offsets), Some(in_sources)) =
            (incoming_offsets.as_mut(), incoming_sources.as_mut())
        {
            finalize_csr(node_count, in_offsets, in_sources);
        }
        let edge_count = if self.layout == ProjectionLayout::Undirected {
            let mut edge_count = 0usize;
            for source in 0..nodes.len() {
                algorithm_checkpoint_periodically(task_context, source)?;
                for (edge_ordinal, target) in targets[offsets[source]..offsets[source + 1]]
                    .iter()
                    .enumerate()
                {
                    algorithm_checkpoint_periodically(task_context, edge_ordinal)?;
                    edge_count = edge_count.saturating_add(usize::from(source <= *target));
                }
            }
            edge_count
        } else {
            targets.len()
        };
        let memory_estimate = projection_memory_estimate(self.layout, nodes.len(), edge_count);
        algorithm_checkpoint(task_context)?;
        let nodes_sorted = is_strictly_sorted_nodes(&nodes);
        Ok(Some((
            Self {
                nodes,
                nodes_sorted,
                offsets,
                targets,
                incoming_offsets,
                incoming_sources,
                layout: self.layout,
                edge_count,
                memory_estimate,
            },
            assignment_positions,
        )))
    }

    fn outgoing_target_indexes(&self, index: usize) -> impl Iterator<Item = usize> + '_ {
        self.targets[self.offsets[index]..self.offsets[index + 1]]
            .iter()
            .copied()
    }

    fn incoming_source_indexes(&self, index: usize) -> impl Iterator<Item = usize> + '_ {
        let offsets = self
            .incoming_offsets
            .as_deref()
            .expect("incoming indexes require an incoming projection");
        self.incoming_sources
            .as_deref()
            .expect("incoming indexes require an incoming projection")
            [offsets[index]..offsets[index + 1]]
            .iter()
            .copied()
    }

    fn undirected_adjacency(
        &self,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<UndirectedCsr> {
        let node_count = self.nodes.len();
        let mut offsets = vec![0usize; node_count + 1];
        if self.layout == ProjectionLayout::Incoming {
            for target in 0..node_count {
                algorithm_checkpoint_periodically(task_context, target)?;
                for (edge_ordinal, source) in self.incoming_source_indexes(target).enumerate() {
                    algorithm_checkpoint_periodically(task_context, edge_ordinal)?;
                    if source == target {
                        continue;
                    }
                    offsets[source + 1] += 1;
                    offsets[target + 1] += 1;
                }
            }
        } else {
            for source in 0..node_count {
                algorithm_checkpoint_periodically(task_context, source)?;
                for (edge_ordinal, target) in self.outgoing_target_indexes(source).enumerate() {
                    algorithm_checkpoint_periodically(task_context, edge_ordinal)?;
                    if source == target {
                        continue;
                    }
                    offsets[source + 1] += 1;
                    offsets[target + 1] += 1;
                }
            }
        }
        let total = prefix_sum_offsets(&mut offsets);
        let mut neighbors = vec![0usize; total];
        if self.layout == ProjectionLayout::Incoming {
            for target in 0..node_count {
                algorithm_checkpoint_periodically(task_context, target)?;
                for (edge_ordinal, source) in self.incoming_source_indexes(target).enumerate() {
                    algorithm_checkpoint_periodically(task_context, edge_ordinal)?;
                    if source == target {
                        continue;
                    }
                    let source_slot = offsets[source];
                    neighbors[source_slot] = target;
                    offsets[source] = source_slot + 1;
                    let target_slot = offsets[target];
                    neighbors[target_slot] = source;
                    offsets[target] = target_slot + 1;
                }
            }
        } else {
            for source in 0..node_count {
                algorithm_checkpoint_periodically(task_context, source)?;
                for (edge_ordinal, target) in self.outgoing_target_indexes(source).enumerate() {
                    algorithm_checkpoint_periodically(task_context, edge_ordinal)?;
                    if source == target {
                        continue;
                    }
                    let source_slot = offsets[source];
                    neighbors[source_slot] = target;
                    offsets[source] = source_slot + 1;
                    let target_slot = offsets[target];
                    neighbors[target_slot] = source;
                    offsets[target] = target_slot + 1;
                }
            }
        }
        finalize_csr(node_count, &mut offsets, &mut neighbors);
        Ok(UndirectedCsr { offsets, neighbors })
    }

    #[inline]
    fn undirected_neighbor_indexes<'a>(
        &'a self,
        index: usize,
        materialized: Option<&'a UndirectedCsr>,
    ) -> &'a [usize] {
        if self.layout == ProjectionLayout::Undirected {
            return &self.targets[self.offsets[index]..self.offsets[index + 1]];
        }
        materialized
            .expect("directed projection requires an undirected view")
            .row(index)
    }
}

struct ResidentAdjacency<'a> {
    graph: &'a ProjectedGraph,
    materialized: Option<UndirectedCsr>,
    undirected: bool,
}

impl GraphAdjacency for ResidentAdjacency<'_> {
    fn nodes(&self) -> &[NodeId] {
        &self.graph.nodes
    }

    fn read_neighbors(&self, index: usize, neighbors: &mut Vec<usize>) -> Result<()> {
        neighbors.clear();
        if self.undirected {
            neighbors.extend_from_slice(
                self.graph
                    .undirected_neighbor_indexes(index, self.materialized.as_ref()),
            );
        } else {
            neighbors.extend_from_slice(
                &self.graph.targets[self.graph.offsets[index]..self.graph.offsets[index + 1]],
            );
        }
        Ok(())
    }
}

impl ProjectedGraphExecution for ProjectedGraph {
    fn page_rank_with_context(
        &self,
        options: PageRankOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<PageRankScore>> {
        self.page_rank_with_context_internal(options, task_context)
    }

    fn hierarchical_louvain_communities_with_context(
        &self,
        options: LouvainOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<HierarchicalCommunityAssignment>> {
        self.hierarchical_louvain_communities_with_context_internal(options, task_context)
    }
}

fn estimated_vec_bytes<T>(item_count: usize) -> usize {
    item_count
        .saturating_mul(std::mem::size_of::<T>())
        .saturating_mul(2)
}

fn algorithm_checkpoint(task_context: Option<&RuntimeTaskContext>) -> Result<()> {
    match task_context {
        Some(task_context) => task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped),
        None => Ok(()),
    }
}

#[inline]
fn algorithm_checkpoint_periodically(
    task_context: Option<&RuntimeTaskContext>,
    ordinal: usize,
) -> Result<()> {
    if let Some(task_context) = task_context
        && ordinal.is_multiple_of(ALGORITHM_CHECKPOINT_INTERVAL)
    {
        task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
    }
    Ok(())
}

fn collect_projected_node_ids<S>(
    store: &S,
    layout: ProjectionLayout,
    budget: ProjectionMemoryBudget,
    include_node: impl Fn(&NodeRecord) -> bool,
) -> std::result::Result<Vec<NodeId>, ProjectionMemoryAdmissionError>
where
    S: ProjectionSource + ?Sized,
{
    let mut nodes = Vec::new();
    let mut admission_error = None;
    store
        .visit_projection_nodes(&mut |node| {
            if !include_node(&node) {
                return ProjectionScanControl::Continue;
            }
            let estimate = projection_memory_estimate(layout, nodes.len().saturating_add(1), 0);
            if let Err(error) = admit_projection(estimate, budget) {
                admission_error = Some(error);
                return ProjectionScanControl::Stop;
            }
            if let Err(error) = store.admit_projection_memory(estimate.estimated_bytes) {
                admission_error = Some(ProjectionMemoryAdmissionError::storage(error));
                return ProjectionScanControl::Stop;
            }
            if nodes.len() == nodes.capacity()
                && let Err(error) = nodes.try_reserve(1)
            {
                admission_error = Some(ProjectionMemoryAdmissionError::storage(error.to_string()));
                return ProjectionScanControl::Stop;
            }
            nodes.push(node.id);
            ProjectionScanControl::Continue
        })
        .map_err(ProjectionMemoryAdmissionError::storage)?;
    if let Some(error) = admission_error {
        return Err(error);
    }
    Ok(nodes)
}

fn projection_memory_estimate(
    layout: ProjectionLayout,
    node_count: usize,
    relationship_count: usize,
) -> ProjectionMemoryEstimate {
    let outgoing_edge_count = match layout {
        ProjectionLayout::Incoming => 0,
        ProjectionLayout::Undirected => relationship_count.saturating_mul(2),
        ProjectionLayout::Outgoing | ProjectionLayout::Bidirectional => relationship_count,
    };
    let incoming_edge_count = if layout.stores_incoming() {
        relationship_count
    } else {
        0
    };
    let projected_edge_count = outgoing_edge_count.saturating_add(incoming_edge_count);
    let direction_count =
        usize::from(layout.stores_outgoing()).saturating_add(usize::from(layout.stores_incoming()));
    let offset_direction_count = 1usize.saturating_add(usize::from(layout.stores_incoming()));
    let node_bytes = node_count.saturating_mul(std::mem::size_of::<NodeId>());
    let outer_adjacency_bytes = node_count
        .saturating_mul(std::mem::size_of::<Vec<usize>>())
        .saturating_mul(direction_count);
    let offset_bytes = node_count
        .saturating_add(1)
        .saturating_mul(std::mem::size_of::<usize>())
        .saturating_mul(offset_direction_count);
    // Building compressed adjacency temporarily overlaps the per-node vectors
    // and their final compressed neighbor array, so account for both copies.
    let edge_bytes = projected_edge_count
        .saturating_mul(std::mem::size_of::<usize>())
        .saturating_mul(2);
    ProjectionMemoryEstimate {
        layout,
        node_count,
        relationship_count,
        projected_edge_count,
        estimated_bytes: node_bytes
            .saturating_add(outer_adjacency_bytes)
            .saturating_add(offset_bytes)
            .saturating_add(edge_bytes),
    }
}

fn admit_projection(
    estimate: ProjectionMemoryEstimate,
    budget: ProjectionMemoryBudget,
) -> std::result::Result<(), ProjectionMemoryAdmissionError> {
    if let Some(budget_bytes) = budget.max_bytes()
        && estimate.estimated_bytes > budget_bytes
    {
        return Err(ProjectionMemoryAdmissionError {
            estimate,
            budget_bytes,
            storage_error: None,
        });
    }
    Ok(())
}

fn prepare_csr_buffers(counts: Vec<usize>) -> (Vec<usize>, Vec<usize>) {
    let mut offsets = Vec::with_capacity(counts.len() + 1);
    let mut total = 0usize;
    for degree in counts {
        offsets.push(total);
        total += degree;
    }
    offsets.push(total);
    let neighbors = vec![0usize; total];
    (offsets, neighbors)
}

fn compact_csr_adjacency(offsets: &mut [usize], neighbors: &mut Vec<usize>) {
    let node_count = offsets.len().saturating_sub(1);
    let mut write_pos = 0usize;
    let mut read_start = 0usize;
    for node in 0..node_count {
        let read_end = offsets[node + 1];
        let slice = &mut neighbors[read_start..read_end];
        slice.sort_unstable();
        let mut prev: Option<usize> = None;
        let mut unique_len = 0usize;
        for index in 0..slice.len() {
            let value = slice[index];
            if prev != Some(value) {
                slice[unique_len] = value;
                unique_len += 1;
                prev = Some(value);
            }
        }
        if write_pos != read_start && unique_len > 0 {
            neighbors.copy_within(read_start..read_start + unique_len, write_pos);
        }
        write_pos += unique_len;
        offsets[node + 1] = write_pos;
        read_start = read_end;
    }
    neighbors.truncate(write_pos);
}

fn compact_community_assignments(
    assignments: &[CommunityAssignment],
    current_node_count: usize,
) -> Option<(Vec<NodeId>, Vec<usize>)> {
    if assignments.is_empty() {
        return (current_node_count != 0).then(|| (Vec::new(), Vec::new()));
    }

    const DENSE_MIN_SPAN: usize = 64;
    const DENSE_MAX_SPAN: usize = 1 << 20;

    let dense_limit = assignments
        .len()
        .saturating_mul(2)
        .clamp(DENSE_MIN_SPAN, DENSE_MAX_SPAN);
    let dense_limit_u64 = u64::try_from(dense_limit).expect("dense limit fits in u64");

    let mut min_community = assignments[0].community.0;
    let mut max_community = min_community;
    let mut within_dense_limit = true;
    for assignment in &assignments[1..] {
        let value = assignment.community.0;
        if value < min_community {
            min_community = value;
            if max_community - min_community >= dense_limit_u64 {
                within_dense_limit = false;
                break;
            }
        } else if value > max_community {
            max_community = value;
            if max_community - min_community >= dense_limit_u64 {
                within_dense_limit = false;
                break;
            }
        }
    }

    let dense_span = within_dense_limit
        .then(|| max_community - min_community + 1)
        .and_then(|span| usize::try_from(span).ok());

    if let Some(span) = dense_span {
        // Safe: span <= DENSE_MAX_SPAN (1 << 20) fits in both u32 and usize on wasm32+.
        let mut stack_slots = [u32::MAX; DENSE_MIN_SPAN];
        let mut heap_slots = Vec::new();
        let slot_map: &mut [u32] = if span <= DENSE_MIN_SPAN {
            &mut stack_slots[..span]
        } else {
            heap_slots.resize(span, u32::MAX);
            &mut heap_slots[..]
        };
        let mut node_count = 0usize;
        for assignment in assignments {
            let offset = (assignment.community.0 - min_community) as usize;
            if slot_map[offset] == u32::MAX {
                slot_map[offset] = 0;
                node_count += 1;
            }
        }
        if node_count == current_node_count {
            return None;
        }
        let mut nodes = Vec::with_capacity(node_count);
        let mut next_position = 0u32;
        for (offset, slot) in slot_map.iter_mut().enumerate() {
            if *slot != u32::MAX {
                *slot = next_position;
                next_position += 1;
                nodes.push(NodeId(min_community + offset as u64));
            }
        }
        debug_assert_eq!(nodes.len(), node_count);
        let mut assignment_positions = Vec::with_capacity(assignments.len());
        for assignment in assignments {
            let offset = (assignment.community.0 - min_community) as usize;
            assignment_positions.push(slot_map[offset] as usize);
        }
        return Some((nodes, assignment_positions));
    }

    // Sparse fallback: keep the compact 8-byte NodeId sort + dedup + binary_search
    // path so non-contracting and small sparse inputs incur zero regression.
    let mut nodes: Vec<_> = assignments
        .iter()
        .map(|assignment| assignment.community)
        .collect();
    nodes.sort_unstable();
    nodes.dedup();
    if nodes.len() == current_node_count {
        return None;
    }
    let assignment_positions: Vec<usize> = assignments
        .iter()
        .map(|assignment| {
            nodes
                .binary_search(&assignment.community)
                .expect("community present in deduplicated nodes")
        })
        .collect();
    Some((nodes, assignment_positions))
}

fn prefix_sum_offsets(offsets: &mut [usize]) -> usize {
    for index in 0..offsets.len().saturating_sub(1) {
        offsets[index + 1] += offsets[index];
    }
    offsets.last().copied().unwrap_or(0)
}

/// Restores CSR row boundaries after cursor-based filling, then sorts and
/// deduplicates each row in place.
fn finalize_csr(node_count: usize, offsets: &mut [usize], neighbors: &mut Vec<usize>) {
    offsets.copy_within(0..node_count, 1);
    offsets[0] = 0;
    compact_csr_adjacency(offsets, neighbors);
}

fn validate_offsets(
    name: &str,
    node_count: usize,
    offsets: &[usize],
    edge_count: usize,
) -> std::result::Result<(), String> {
    if offsets.len() != node_count + 1 {
        return Err(format!(
            "{name} length {} does not match node count {node_count}",
            offsets.len()
        ));
    }
    if offsets.first() != Some(&0) {
        return Err(format!("{name} must start at 0"));
    }
    if offsets.last() != Some(&edge_count) {
        return Err(format!("{name} must end at edge count {edge_count}"));
    }
    if offsets.windows(2).any(|window| window[0] > window[1]) {
        return Err(format!("{name} must be monotonic"));
    }
    Ok(())
}

fn validate_indexes(
    name: &str,
    node_count: usize,
    indexes: &[usize],
) -> std::result::Result<(), String> {
    if let Some(index) = indexes.iter().find(|index| **index >= node_count) {
        return Err(format!("{name} contains out-of-range index {index}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        projection_memory_estimate, LouvainOptions, LouvainProcedureOptions, PageRankOptions,
        PageRankProcedureOptions, PageRankScore, ProjectedGraph, ProjectedGraphExecution,
        ProjectionLayout, ProjectionMemoryBudget, ProjectionScanControl, ProjectionSource,
    };
    use hawdb_core::ids::{NodeId, NodeRecord, RelId, RelRecord};
    use hawdb_core::{Catalog, Value};
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::NonZeroUsize;

    #[derive(Default)]
    struct GraphStore {
        nodes: Vec<NodeRecord>,
        relationships: Vec<RelRecord>,
    }

    impl GraphStore {
        fn in_memory() -> Self {
            Self::default()
        }

        fn create_node(
            &mut self,
            catalog: &mut Catalog,
            label: &str,
            properties: BTreeMap<String, Value>,
        ) -> Result<NodeId, String> {
            let id = NodeId(self.nodes.len() as u64 + 1);
            self.nodes.push(NodeRecord {
                id,
                labels: BTreeSet::from([catalog.get_or_create_label(label)]),
                properties,
            });
            Ok(id)
        }

        fn create_relationship(
            &mut self,
            catalog: &mut Catalog,
            source: NodeId,
            target: NodeId,
            rel_type: &str,
            properties: BTreeMap<String, Value>,
        ) -> Result<RelId, String> {
            let id = RelId(self.relationships.len() as u64 + 1);
            self.relationships.push(RelRecord {
                id,
                source,
                target,
                rel_type: catalog.get_or_create_rel_type(rel_type),
                properties,
            });
            Ok(id)
        }
    }

    impl ProjectionSource for GraphStore {
        fn visit_projection_nodes(
            &self,
            visitor: &mut dyn FnMut(NodeRecord) -> ProjectionScanControl,
        ) -> Result<ProjectionScanControl, String> {
            for node in self.nodes.iter().cloned() {
                if visitor(node) == ProjectionScanControl::Stop {
                    return Ok(ProjectionScanControl::Stop);
                }
            }
            Ok(ProjectionScanControl::Continue)
        }

        fn visit_projection_relationships(
            &self,
            visitor: &mut dyn FnMut(RelRecord) -> ProjectionScanControl,
        ) -> Result<ProjectionScanControl, String> {
            for relationship in self.relationships.iter().cloned() {
                if visitor(relationship) == ProjectionScanControl::Stop {
                    return Ok(ProjectionScanControl::Stop);
                }
            }
            Ok(ProjectionScanControl::Continue)
        }
    }

    #[test]
    fn algorithm_layouts_only_materialize_required_directions() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let source = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 1)]))
            .unwrap();
        let target = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 2)]))
            .unwrap();
        store
            .create_relationship(&mut catalog, source, target, "MENTIONS", BTreeMap::new())
            .unwrap();
        let rel_type = catalog.rel_type_id("MENTIONS");

        let page_rank = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &store,
            rel_type,
            |_| true,
            ProjectionLayout::Outgoing,
            ProjectionMemoryBudget::unlimited(),
        )
        .unwrap();
        assert_eq!(page_rank.layout(), ProjectionLayout::Outgoing);
        assert_eq!(page_rank.edge_count(), 1);
        assert_eq!(page_rank.csr_targets().len(), 1);
        assert!(page_rank.csc_offsets().is_empty());
        assert!(page_rank.incoming_sources(target).is_none());

        let louvain = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &store,
            rel_type,
            |_| true,
            ProjectionLayout::Undirected,
            ProjectionMemoryBudget::unlimited(),
        )
        .unwrap();
        assert_eq!(louvain.layout(), ProjectionLayout::Undirected);
        assert_eq!(louvain.edge_count(), 1);
        assert_eq!(louvain.csr_targets().len(), 2);
        assert!(louvain.csc_offsets().is_empty());
        assert_eq!(
            louvain.louvain_communities(LouvainOptions::default()).len(),
            2
        );

        let bidirectional = ProjectedGraph::from_store(&store, rel_type);
        assert!(
            page_rank.memory_estimate().estimated_bytes
                < bidirectional.memory_estimate().estimated_bytes
        );
        assert!(
            louvain.memory_estimate().estimated_bytes
                < bidirectional.memory_estimate().estimated_bytes
        );
    }

    #[test]
    fn projection_memory_admission_fails_before_adjacency_allocation() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let source = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 1)]))
            .unwrap();
        let target = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 2)]))
            .unwrap();
        store
            .create_relationship(&mut catalog, source, target, "MENTIONS", BTreeMap::new())
            .unwrap();

        let error = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &store,
            catalog.rel_type_id("MENTIONS"),
            |_| true,
            ProjectionLayout::Outgoing,
            ProjectionMemoryBudget::new(
                NonZeroUsize::new(
                    projection_memory_estimate(ProjectionLayout::Outgoing, 2, 0).estimated_bytes,
                )
                .unwrap(),
            ),
        )
        .unwrap_err();

        assert_eq!(error.estimate.layout, ProjectionLayout::Outgoing);
        assert_eq!(error.estimate.node_count, 2);
        assert_eq!(error.estimate.relationship_count, 1);
        assert!(error.estimate.estimated_bytes > error.budget_bytes);
    }

    #[test]
    fn projection_memory_admission_stops_node_scan_at_the_budget_boundary() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        for id in 0..100 {
            store
                .create_node(&mut catalog, "Memory", properties(&[("id", id)]))
                .unwrap();
        }
        let visited = std::cell::Cell::new(0usize);
        let error = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &store,
            None,
            |_| {
                visited.set(visited.get().saturating_add(1));
                true
            },
            ProjectionLayout::Outgoing,
            ProjectionMemoryBudget::new(NonZeroUsize::new(1).unwrap()),
        )
        .unwrap_err();

        assert_eq!(visited.get(), 1);
        assert_eq!(error.estimate.node_count, 1);
        assert_eq!(error.estimate.relationship_count, 0);
    }

    #[test]
    fn projects_relationships_into_csr() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let source = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 1)]))
            .unwrap();
        let target = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 2)]))
            .unwrap();
        store
            .create_relationship(&mut catalog, source, target, "MENTIONS", BTreeMap::new())
            .unwrap();
        store
            .create_relationship(&mut catalog, target, source, "RELATED", BTreeMap::new())
            .unwrap();

        let mentions = ProjectedGraph::from_store(&store, catalog.rel_type_id("MENTIONS"));

        assert_eq!(mentions.node_count(), 2);
        assert_eq!(mentions.edge_count(), 1);
        assert_eq!(
            mentions
                .outgoing_targets(source)
                .unwrap()
                .collect::<Vec<_>>(),
            vec![target]
        );
        assert_eq!(
            mentions
                .incoming_sources(target)
                .unwrap()
                .collect::<Vec<_>>(),
            vec![source]
        );
        assert!(mentions
            .incoming_sources(source)
            .unwrap()
            .collect::<Vec<_>>()
            .is_empty());
    }

    #[test]
    fn page_rank_orders_sink_higher_than_source() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let a = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 1)]))
            .unwrap();
        let b = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 2)]))
            .unwrap();
        let c = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 3)]))
            .unwrap();
        store
            .create_relationship(&mut catalog, a, b, "MENTIONS", BTreeMap::new())
            .unwrap();
        store
            .create_relationship(&mut catalog, a, c, "MENTIONS", BTreeMap::new())
            .unwrap();
        store
            .create_relationship(&mut catalog, b, c, "MENTIONS", BTreeMap::new())
            .unwrap();

        let graph = ProjectedGraph::from_store(&store, catalog.rel_type_id("MENTIONS"));
        let scores = graph.page_rank(PageRankOptions::default());
        let score_for = |node: NodeId| {
            scores
                .iter()
                .find(|score| score.node == node)
                .map(|score| score.score)
                .unwrap()
        };

        assert!(score_for(c) > score_for(b));
        assert!(score_for(b) > score_for(a));
    }

    #[test]
    fn page_rank_honors_initial_normalization_and_tolerance() {
        let graph = ProjectedGraph::from_parts(
            vec![NodeId(0), NodeId(1)],
            vec![0, 1, 1],
            vec![1],
            vec![0, 0, 1],
            vec![0],
        )
        .unwrap();
        let run = |options| {
            graph
                .page_rank_procedure_with_context(options, None)
                .unwrap()
        };
        let normalized = run(PageRankProcedureOptions {
            iterations: 1,
            ..PageRankProcedureOptions::default()
        });
        let unnormalized = run(PageRankProcedureOptions {
            iterations: 1,
            normalize_initial: false,
            ..PageRankProcedureOptions::default()
        });
        assert!(normalized.iter().all(|row| row.score == 0.5));
        assert!(unnormalized.iter().all(|row| row.score == 1.0));
        let early = run(PageRankProcedureOptions {
            tolerance: f64::MAX,
            ..PageRankProcedureOptions::default()
        });
        let converged = run(PageRankProcedureOptions {
            tolerance: 0.0,
            ..PageRankProcedureOptions::default()
        });
        let source =
            |rows: &[PageRankScore]| rows.iter().find(|row| row.node == NodeId(0)).unwrap().score;
        assert!((source(&early) - 0.075).abs() < 1e-12);
        assert_ne!(early, converged);
        // Literal syntax and old mass-conserving, one-update behavior survive.
        let legacy = graph.page_rank(PageRankOptions {
            iterations: 1,
            damping: 0.85,
        });
        assert!((source(&legacy) - 0.2875).abs() < 1e-12);
        assert_eq!(
            graph.page_rank(PageRankOptions {
                iterations: 1,
                damping: 2.0
            }),
            graph.page_rank(PageRankOptions {
                iterations: 1,
                damping: 1.0
            })
        );
    }

    #[test]
    fn louvain_groups_disconnected_pairs_deterministically() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let a = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 1)]))
            .unwrap();
        let b = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 2)]))
            .unwrap();
        let c = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 3)]))
            .unwrap();
        let d = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 4)]))
            .unwrap();
        store
            .create_relationship(&mut catalog, a, b, "MENTIONS", BTreeMap::new())
            .unwrap();
        store
            .create_relationship(&mut catalog, c, d, "MENTIONS", BTreeMap::new())
            .unwrap();

        let graph = ProjectedGraph::from_store(&store, catalog.rel_type_id("MENTIONS"));
        let communities = graph
            .louvain_communities(LouvainOptions::default())
            .into_iter()
            .map(|assignment| (assignment.node, assignment.community))
            .collect::<BTreeMap<_, _>>();

        assert_eq!(communities[&a], a);
        assert_eq!(communities[&b], a);
        assert_eq!(communities[&c], c);
        assert_eq!(communities[&d], c);
        assert_ne!(communities[&a], communities[&c]);
    }

    #[test]
    fn louvain_honors_resolution() {
        let graph = ProjectedGraph::from_parts(
            vec![NodeId(0), NodeId(1)],
            vec![0, 1, 1],
            vec![1],
            vec![0, 0, 1],
            vec![0],
        )
        .unwrap();
        let communities = |resolution| {
            graph
                .louvain_procedure_with_context(
                    LouvainProcedureOptions {
                        max_iterations: 20,
                        max_levels: 1,
                        resolution,
                        hierarchy: false,
                    },
                    None,
                )
                .unwrap()
                .into_iter()
                .map(|assignment| (assignment.node, assignment.community))
                .collect::<BTreeMap<_, _>>()
        };

        let default_resolution = communities(1.0);
        assert_eq!(
            default_resolution[&NodeId(0)],
            default_resolution[&NodeId(1)]
        );
        let high_resolution = communities(3.0);
        assert_ne!(high_resolution[&NodeId(0)], high_resolution[&NodeId(1)]);
    }

    #[test]
    fn louvain_keeps_edgeless_nodes_in_singleton_communities() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let a = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 1)]))
            .unwrap();
        let b = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 2)]))
            .unwrap();

        let graph = ProjectedGraph::from_store_without_edges(&store);
        let communities = graph.louvain_communities(LouvainOptions::default());

        assert_eq!(
            communities,
            vec![
                super::CommunityAssignment {
                    node: a,
                    community: a,
                },
                super::CommunityAssignment {
                    node: b,
                    community: b,
                },
            ]
        );
    }

    #[test]
    fn hierarchical_louvain_emits_stable_levels() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let a = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 1)]))
            .unwrap();
        let b = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 2)]))
            .unwrap();
        let c = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 3)]))
            .unwrap();
        let d = store
            .create_node(&mut catalog, "Memory", properties(&[("id", 4)]))
            .unwrap();
        store
            .create_relationship(&mut catalog, a, b, "MENTIONS", BTreeMap::new())
            .unwrap();
        store
            .create_relationship(&mut catalog, c, d, "MENTIONS", BTreeMap::new())
            .unwrap();

        let graph = ProjectedGraph::from_store(&store, catalog.rel_type_id("MENTIONS"));
        let assignments = graph.hierarchical_louvain_communities(LouvainOptions {
            max_iterations: 20,
            max_levels: 2,
        });

        assert_eq!(assignments.len(), 8);
        assert!(assignments.iter().any(|assignment| assignment.level == 0
            && assignment.node == b
            && assignment.community == a));
        assert!(assignments.iter().any(|assignment| assignment.level == 1
            && assignment.node == d
            && assignment.community == c));
    }

    #[test]
    fn graph_algorithm_memory_estimates_include_projection_scratch_and_results() {
        let graph = ProjectedGraph::from_parts(
            vec![NodeId(1), NodeId(2)],
            vec![0, 1, 1],
            vec![1],
            vec![0, 0, 1],
            vec![0],
        )
        .unwrap();

        let page_rank = graph.page_rank_memory_estimate();
        let louvain_one_level = graph.louvain_memory_estimate(LouvainOptions {
            max_iterations: 2,
            max_levels: 1,
        });
        let louvain_two_levels = graph.louvain_memory_estimate(LouvainOptions {
            max_iterations: 2,
            max_levels: 2,
        });

        assert_eq!(
            page_rank.projection_bytes,
            graph.memory_estimate().estimated_bytes
        );
        assert!(page_rank.result_bytes > 0);
        assert_eq!(
            page_rank.total_peak_bytes,
            page_rank
                .projection_bytes
                .saturating_add(page_rank.algorithm_peak_bytes)
        );
        assert!(louvain_one_level.algorithm_peak_bytes > page_rank.algorithm_peak_bytes);
        assert!(louvain_two_levels.result_bytes > louvain_one_level.result_bytes);
        assert!(louvain_two_levels.total_peak_bytes > louvain_one_level.total_peak_bytes);
    }

    #[test]
    fn graph_algorithms_observe_runtime_cancellation() {
        let graph = ProjectedGraph::from_parts(
            vec![NodeId(1)],
            vec![0, 0],
            Vec::new(),
            vec![0, 0],
            Vec::new(),
        )
        .unwrap();
        let cancellation = hawdb_core::RuntimeCancellationToken::new();
        cancellation.cancel();
        let context = hawdb_core::RuntimeTaskContext::without_deadline(cancellation);

        let page_rank_error = graph
            .page_rank_with_context(PageRankOptions::default(), Some(&context))
            .unwrap_err();
        let louvain_error = graph
            .hierarchical_louvain_communities_with_context(
                LouvainOptions::default(),
                Some(&context),
            )
            .unwrap_err();

        assert!(page_rank_error
            .to_string()
            .contains("runtime task stopped: cancelled"));
        assert!(louvain_error
            .to_string()
            .contains("runtime task stopped: cancelled"));
    }

    #[test]
    fn unordered_projection_source_preserves_node_order_and_bidirectional_lookups() {
        struct UnorderedSource {
            nodes: Vec<NodeId>,
            edges: Vec<(NodeId, NodeId)>,
        }

        impl ProjectionSource for UnorderedSource {
            fn visit_projection_nodes(
                &self,
                visitor: &mut dyn FnMut(NodeRecord) -> ProjectionScanControl,
            ) -> std::result::Result<ProjectionScanControl, String> {
                for &id in &self.nodes {
                    if visitor(NodeRecord {
                        id,
                        labels: BTreeSet::new(),
                        properties: BTreeMap::new(),
                    }) == ProjectionScanControl::Stop
                    {
                        return Ok(ProjectionScanControl::Stop);
                    }
                }
                Ok(ProjectionScanControl::Continue)
            }

            fn visit_projection_relationships(
                &self,
                visitor: &mut dyn FnMut(RelRecord) -> ProjectionScanControl,
            ) -> std::result::Result<ProjectionScanControl, String> {
                for (index, &(source, target)) in self.edges.iter().enumerate() {
                    if visitor(RelRecord {
                        id: RelId(index as u64 + 1),
                        source,
                        target,
                        rel_type: super::RelTypeId(1),
                        properties: BTreeMap::new(),
                    }) == ProjectionScanControl::Stop
                    {
                        return Ok(ProjectionScanControl::Stop);
                    }
                }
                Ok(ProjectionScanControl::Continue)
            }
        }

        let order = vec![NodeId(3), NodeId(1), NodeId(2)];

        // 1. No-edge projection from an unordered source retains `nodes()` order
        //    and returns `Some(empty)` for every present node in both directions.
        let no_edges_source = UnorderedSource {
            nodes: order.clone(),
            edges: Vec::new(),
        };
        let no_edges = ProjectedGraph::from_store_without_edges(&no_edges_source);
        assert_eq!(no_edges.nodes(), order.as_slice());
        for &node in &order {
            assert_eq!(
                no_edges
                    .outgoing_targets(node)
                    .map(Iterator::collect::<Vec<_>>),
                Some(Vec::new()),
                "missing outgoing_targets for {node:?}"
            );
            assert_eq!(
                no_edges
                    .incoming_sources(node)
                    .map(Iterator::collect::<Vec<_>>),
                Some(Vec::new()),
                "missing incoming_sources for {node:?}"
            );
        }
        assert!(no_edges.outgoing_targets(NodeId(99)).is_none());
        assert!(no_edges.incoming_sources(NodeId(99)).is_none());

        // 2. Projection with edges from an unordered source preserves `nodes()`
        //    order and builds accurate bidirectional adjacency.
        let with_edges_source = UnorderedSource {
            nodes: order.clone(),
            edges: vec![(NodeId(3), NodeId(1)), (NodeId(2), NodeId(3))],
        };
        let with_edges = ProjectedGraph::from_store(&with_edges_source, None);
        assert_eq!(with_edges.nodes(), order.as_slice());
        assert_eq!(
            with_edges
                .outgoing_targets(NodeId(3))
                .map(Iterator::collect::<Vec<_>>),
            Some(vec![NodeId(1)])
        );
        assert_eq!(
            with_edges
                .incoming_sources(NodeId(3))
                .map(Iterator::collect::<Vec<_>>),
            Some(vec![NodeId(2)])
        );
        assert_eq!(
            with_edges
                .outgoing_targets(NodeId(1))
                .map(Iterator::collect::<Vec<_>>),
            Some(Vec::new())
        );
        assert_eq!(
            with_edges
                .incoming_sources(NodeId(1))
                .map(Iterator::collect::<Vec<_>>),
            Some(vec![NodeId(3)])
        );

        // 3. `from_parts` with unordered `nodes` also resolves both directions.
        let from_parts = ProjectedGraph::from_parts(
            order.clone(),
            vec![0, 1, 1, 2],
            vec![1, 0],
            vec![0, 1, 2, 2],
            vec![2, 0],
        )
        .unwrap();
        assert_eq!(from_parts.nodes(), order.as_slice());
        assert_eq!(
            from_parts
                .outgoing_targets(NodeId(3))
                .map(Iterator::collect::<Vec<_>>),
            Some(vec![NodeId(1)])
        );
        assert_eq!(
            from_parts
                .incoming_sources(NodeId(3))
                .map(Iterator::collect::<Vec<_>>),
            Some(vec![NodeId(2)])
        );
    }

    #[test]
    fn unsorted_node_index_lookup_matches_linear_and_avoids_quadratic_scan() {
        use crate::{lookup_node_index, NodeIndexLookup};
        let mut nodes: Vec<NodeId> = (0u64..8_000).rev().map(NodeId).collect();
        // Inject a duplicate to confirm first-occurrence parity with `position()`.
        nodes.push(NodeId(42));
        let lookup = NodeIndexLookup::new(&nodes, false, ProjectionMemoryBudget::unlimited());
        assert!(lookup.unsorted_index.is_some());
        for probe in [0u64, 1, 42, 3_999, 7_999, 99_999] {
            let expected = lookup_node_index(&nodes, false, NodeId(probe));
            assert_eq!(lookup.get(NodeId(probe)), expected, "probe={probe}");
        }

        // Tight budget falls back cleanly without failing.
        let tight = NodeIndexLookup::new(
            &nodes,
            false,
            ProjectionMemoryBudget::new(std::num::NonZeroUsize::new(1024).unwrap()),
        );
        assert!(tight.unsorted_index.is_none());
        assert_eq!(
            tight.get(NodeId(42)),
            lookup_node_index(&nodes, false, NodeId(42))
        );

        // Verify exact parity against `lookup_node_index` over 2 passes of 16,000 edges
        // on 8,000 reversed nodes (64,000 endpoint lookups total).
        let endpoints: Vec<(NodeId, NodeId)> = (0u64..16_000)
            .map(|i| (NodeId(i % 8_000), NodeId((i * 7 + 3) % 8_000)))
            .collect();
        let mut sum_linear = 0usize;
        for _ in 0..2 {
            for &(s, t) in &endpoints {
                sum_linear = sum_linear
                    .wrapping_add(lookup_node_index(&nodes, false, s).unwrap())
                    .wrapping_add(lookup_node_index(&nodes, false, t).unwrap());
            }
        }
        let fresh = NodeIndexLookup::new(&nodes, false, ProjectionMemoryBudget::unlimited());
        assert!(fresh.unsorted_index.is_some());
        let mut sum_indexed = 0usize;
        for _ in 0..2 {
            for &(s, t) in &endpoints {
                sum_indexed = sum_indexed
                    .wrapping_add(fresh.get(s).unwrap())
                    .wrapping_add(fresh.get(t).unwrap());
            }
        }
        assert_eq!(sum_linear, sum_indexed);
    }

    #[test]
    fn flat_undirected_csr_and_contraction_match_reference_across_layouts() {
        use hawdb_core::projection::CommunityAssignment;
        use hawdb_core::RelTypeId;

        struct TestSource {
            nodes: Vec<NodeRecord>,
            relationships: Vec<RelRecord>,
        }
        impl ProjectionSource for TestSource {
            fn visit_projection_nodes(
                &self,
                visitor: &mut dyn FnMut(NodeRecord) -> ProjectionScanControl,
            ) -> std::result::Result<ProjectionScanControl, String> {
                for node in &self.nodes {
                    if visitor(node.clone()) == ProjectionScanControl::Stop {
                        return Ok(ProjectionScanControl::Stop);
                    }
                }
                Ok(ProjectionScanControl::Continue)
            }
            fn visit_projection_relationships(
                &self,
                visitor: &mut dyn FnMut(RelRecord) -> ProjectionScanControl,
            ) -> std::result::Result<ProjectionScanControl, String> {
                for rel in &self.relationships {
                    if visitor(rel.clone()) == ProjectionScanControl::Stop {
                        return Ok(ProjectionScanControl::Stop);
                    }
                }
                Ok(ProjectionScanControl::Continue)
            }
        }

        let nodes = [NodeId(10), NodeId(20), NodeId(30), NodeId(40), NodeId(50)];
        let raw_edges = [
            (0usize, 1usize),
            (0, 1), // parallel edge
            (1, 0), // reverse edge
            (1, 1), // self-loop
            (1, 2),
            (2, 3),
            (3, 4),
            (4, 2),
            (4, 4), // self-loop
        ];
        let source = TestSource {
            nodes: nodes
                .iter()
                .map(|&id| NodeRecord {
                    id,
                    labels: BTreeSet::new(),
                    properties: BTreeMap::new(),
                })
                .collect(),
            relationships: raw_edges
                .iter()
                .enumerate()
                .map(|(i, &(s, t))| RelRecord {
                    id: RelId(i as u64),
                    rel_type: RelTypeId(1),
                    source: nodes[s],
                    target: nodes[t],
                    properties: BTreeMap::new(),
                })
                .collect(),
        };
        let mut expected_undir = vec![BTreeSet::new(); nodes.len()];
        for &(s, t) in &raw_edges {
            if s != t {
                expected_undir[s].insert(t);
                expected_undir[t].insert(s);
            }
        }
        let assignments = vec![
            CommunityAssignment {
                node: nodes[0],
                community: nodes[0],
            },
            CommunityAssignment {
                node: nodes[1],
                community: nodes[0],
            },
            CommunityAssignment {
                node: nodes[2],
                community: nodes[2],
            },
            CommunityAssignment {
                node: nodes[3],
                community: nodes[2],
            },
            CommunityAssignment {
                node: nodes[4],
                community: nodes[4],
            },
        ];
        for layout in [
            ProjectionLayout::Bidirectional,
            ProjectionLayout::Outgoing,
            ProjectionLayout::Incoming,
            ProjectionLayout::Undirected,
        ] {
            let graph = ProjectedGraph::try_from_store_with_node_filter_and_layout(
                &source,
                None,
                |_| true,
                layout,
                ProjectionMemoryBudget::unlimited(),
            )
            .unwrap();
            if layout != ProjectionLayout::Undirected {
                let csr = graph.undirected_adjacency(None).unwrap();
                for (index, expected) in expected_undir.iter().enumerate() {
                    let expected_vec: Vec<usize> = expected.iter().copied().collect();
                    assert_eq!(csr.row(index), expected_vec.as_slice());
                }
            }
            let (contracted, assignment_positions) = graph
                .contract_by_communities(&assignments, None)
                .unwrap()
                .expect("expected non-trivial contraction");
            assert_eq!(assignment_positions, vec![0, 0, 1, 1, 2]);
            assert_eq!(contracted.nodes(), &[nodes[0], nodes[2], nodes[4]]);
            // Verify contracted edges between supernodes (0={0,1}, 1={2,3}, 2={4}).
            if layout == ProjectionLayout::Undirected {
                // Undirected super-edges: (0, 1) and (1, 2) (3-4 and 4-2 collapse).
                assert_eq!(contracted.edge_count(), 2);
                assert_eq!(
                    contracted.csr_targets()
                        [contracted.csr_offsets()[0]..contracted.csr_offsets()[1]],
                    [1]
                );
                assert_eq!(
                    contracted.csr_targets()
                        [contracted.csr_offsets()[1]..contracted.csr_offsets()[2]],
                    [0, 2]
                );
                assert_eq!(
                    contracted.csr_targets()
                        [contracted.csr_offsets()[2]..contracted.csr_offsets()[3]],
                    [1]
                );
            } else {
                // Directed super-edges: 0->1 (from 1->2), 1->2 (from 3->4), 2->1 (from 4->2).
                assert_eq!(contracted.edge_count(), 3);
                assert_eq!(
                    contracted.csr_targets()
                        [contracted.csr_offsets()[0]..contracted.csr_offsets()[1]],
                    [1]
                );
                assert_eq!(
                    contracted.csr_targets()
                        [contracted.csr_offsets()[1]..contracted.csr_offsets()[2]],
                    [2]
                );
                assert_eq!(
                    contracted.csr_targets()
                        [contracted.csr_offsets()[2]..contracted.csr_offsets()[3]],
                    [1]
                );
                if layout.stores_incoming() {
                    assert_eq!(
                        contracted.csc_sources()
                            [contracted.csc_offsets()[0]..contracted.csc_offsets()[1]],
                        [] as [usize; 0]
                    );
                    assert_eq!(
                        contracted.csc_sources()
                            [contracted.csc_offsets()[1]..contracted.csc_offsets()[2]],
                        [0, 2]
                    );
                    assert_eq!(
                        contracted.csc_sources()
                            [contracted.csc_offsets()[2]..contracted.csc_offsets()[3]],
                        [1]
                    );
                }
            }
            // Empty graph contraction and undirected CSR must remain valid.
            let empty = ProjectedGraph::empty();
            assert_eq!(
                empty.undirected_adjacency(None).unwrap().neighbors,
                [] as [usize; 0]
            );
            assert!(empty.contract_by_communities(&[], None).unwrap().is_none());
        }

        // Cross-layout hierarchical Louvain equality:
        // - With self-loops, Bidirectional == Outgoing == Incoming (undirected_adjacency
        //   strips self-loops, while pre-existing Undirected projection retains them).
        let base = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &source,
            None,
            |_| true,
            ProjectionLayout::Bidirectional,
            ProjectionMemoryBudget::unlimited(),
        )
        .unwrap()
        .hierarchical_louvain_communities(LouvainOptions::default());
        for layout in [ProjectionLayout::Outgoing, ProjectionLayout::Incoming] {
            let got = ProjectedGraph::try_from_store_with_node_filter_and_layout(
                &source,
                None,
                |_| true,
                layout,
                ProjectionMemoryBudget::unlimited(),
            )
            .unwrap()
            .hierarchical_louvain_communities(LouvainOptions::default());
            assert_eq!(got, base, "layout mismatch for {layout:?}");
        }
        // - Without self-loops, all 4 layouts produce identical communities.
        let loopless_source = TestSource {
            nodes: source.nodes.clone(),
            relationships: source
                .relationships
                .iter()
                .filter(|rel| rel.source != rel.target)
                .cloned()
                .collect(),
        };
        let loopless_base = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &loopless_source,
            None,
            |_| true,
            ProjectionLayout::Bidirectional,
            ProjectionMemoryBudget::unlimited(),
        )
        .unwrap()
        .hierarchical_louvain_communities(LouvainOptions::default());
        for layout in [
            ProjectionLayout::Outgoing,
            ProjectionLayout::Incoming,
            ProjectionLayout::Undirected,
        ] {
            let got = ProjectedGraph::try_from_store_with_node_filter_and_layout(
                &loopless_source,
                None,
                |_| true,
                layout,
                ProjectionMemoryBudget::unlimited(),
            )
            .unwrap()
            .hierarchical_louvain_communities(LouvainOptions::default());
            assert_eq!(
                got, loopless_base,
                "loopless layout mismatch for {layout:?}"
            );
        }
    }

    #[test]
    fn resident_louvain_procedure_matches_streaming_graph_bit_exact() {
        struct GraphEdges<'a> {
            graph: &'a ProjectedGraph,
            undirected_csr: Option<super::UndirectedCsr>,
        }
        impl super::AnalyticsEdgeSource for GraphEdges<'_> {
            fn visit_neighbors(
                &self,
                node: NodeId,
                _undirected: bool,
                visitor: &mut dyn FnMut(NodeId) -> Result<(), hawdb_core::HawDBError>,
            ) -> Result<(), hawdb_core::HawDBError> {
                let idx = self.graph.nodes.binary_search(&node).unwrap();
                for &target in self
                    .graph
                    .undirected_neighbor_indexes(idx, self.undirected_csr.as_ref())
                {
                    visitor(self.graph.nodes[target])?;
                }
                Ok(())
            }
        }

        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let mut ids = Vec::new();
        // 15 nodes: two cliques connected by bridges, a self-loop, plus two isolated nodes.
        for i in 0..15_i64 {
            ids.push(
                store
                    .create_node(&mut catalog, "N", properties(&[("id", i)]))
                    .unwrap(),
            );
        }
        let edges = [
            (0, 1),
            (1, 2),
            (2, 0),
            (2, 3),
            (3, 4),
            (4, 5),
            (5, 3),
            (5, 6),
            (6, 7),
            (7, 8),
            (8, 6),
            (0, 0), // self-loop (weight 2.0 on Undirected layout)
            (9, 10),
            (10, 11),
            (11, 9),
            (11, 12), // disconnected component; 13 & 14 isolated
        ];
        for (a, b) in edges {
            store
                .create_relationship(&mut catalog, ids[a], ids[b], "R", BTreeMap::new())
                .unwrap();
        }
        for layout in [
            ProjectionLayout::Undirected,
            ProjectionLayout::Outgoing,
            ProjectionLayout::Bidirectional,
            ProjectionLayout::Incoming,
        ] {
            let graph = ProjectedGraph::try_from_store_with_node_filter_and_layout(
                &store,
                None,
                |_| true,
                layout,
                ProjectionMemoryBudget::unlimited(),
            )
            .unwrap();
            let oracle_source = GraphEdges {
                graph: &graph,
                undirected_csr: (layout != ProjectionLayout::Undirected)
                    .then(|| graph.undirected_adjacency(None).unwrap()),
            };
            for hierarchy in [false, true] {
                for resolution in [0.5, 0.8, 1.0, 1.5] {
                    let options = LouvainProcedureOptions {
                        max_iterations: 10,
                        max_levels: 5,
                        resolution,
                        hierarchy,
                    };
                    let got = graph.louvain_procedure_with_context(options, None).unwrap();
                    let expected =
                        super::StreamingGraph::new(&oracle_source, graph.nodes.clone(), true)
                            .unwrap()
                            .louvain_procedure(options, None)
                            .unwrap();
                    assert_eq!(
                        got, expected,
                        "mismatch for layout={layout:?} hierarchy={hierarchy} resolution={resolution}"
                    );
                }
            }
        }
        // Unsorted nodes must still return the exact same error as StreamingGraph::new.
        let unsorted = ProjectedGraph::from_parts(
            vec![NodeId(2), NodeId(1)],
            vec![0, 1, 2],
            vec![1, 0],
            vec![0, 1, 2],
            vec![1, 0],
        )
        .unwrap();
        let err = unsorted
            .louvain_procedure_with_context(LouvainProcedureOptions::default(), None)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("streaming analytics requires strictly ordered unique node IDs"),
            "unexpected error: {err}"
        );
        // Runtime cancellation checkpoint must still fire on the resident path.
        let cancellation = hawdb_core::RuntimeCancellationToken::new();
        cancellation.cancel();
        let context = hawdb_core::RuntimeTaskContext::new(cancellation, None);
        let graph = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &store,
            None,
            |_| true,
            ProjectionLayout::Undirected,
            ProjectionMemoryBudget::unlimited(),
        )
        .unwrap();
        let cancelled = graph
            .louvain_procedure_with_context(LouvainProcedureOptions::default(), Some(&context))
            .unwrap_err();
        assert!(
            matches!(cancelled, hawdb_core::HawDBError::RuntimeTaskStopped(_)),
            "expected RuntimeTaskStopped, got {cancelled:?}"
        );
    }

    #[test]
    fn resident_page_rank_matches_streaming_graph_bit_exact() {
        struct OutgoingGraphEdges<'a> {
            graph: &'a ProjectedGraph,
        }
        impl super::AnalyticsEdgeSource for OutgoingGraphEdges<'_> {
            fn visit_neighbors(
                &self,
                node: NodeId,
                _undirected: bool,
                visitor: &mut dyn FnMut(NodeId) -> Result<(), hawdb_core::HawDBError>,
            ) -> Result<(), hawdb_core::HawDBError> {
                let idx = self.graph.nodes.binary_search(&node).unwrap();
                for &target in
                    &self.graph.targets[self.graph.offsets[idx]..self.graph.offsets[idx + 1]]
                {
                    visitor(self.graph.nodes[target])?;
                }
                Ok(())
            }
        }
        let assert_bit_exact = |got: &[PageRankScore], expected: &[PageRankScore], ctx: &str| {
            assert_eq!(got.len(), expected.len(), "len mismatch for {ctx}");
            for (g, e) in got.iter().zip(expected) {
                assert_eq!(g.node, e.node, "node mismatch for {ctx}");
                assert_eq!(
                    g.score.to_bits(),
                    e.score.to_bits(),
                    "bit mismatch for {ctx} node={:?}: got={} expected={}",
                    g.node,
                    g.score,
                    e.score
                );
            }
        };

        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let mut ids = Vec::new();
        // Includes cycles, bridges, self-loops, dangling sinks, and isolated nodes.
        for i in 0..14_i64 {
            ids.push(
                store
                    .create_node(&mut catalog, "N", properties(&[("id", i)]))
                    .unwrap(),
            );
        }
        let edges = [
            (0, 1),
            (1, 2),
            (2, 0),
            (2, 3),
            (3, 4),
            (4, 5),
            (5, 3),
            (5, 6), // 6 is dangling
            (0, 0), // self-loop
            (7, 8),
            (8, 9),
            (9, 10), // 10 is dangling; 11, 12, 13 are isolated
        ];
        for (a, b) in edges {
            store
                .create_relationship(&mut catalog, ids[a], ids[b], "R", BTreeMap::new())
                .unwrap();
        }
        for layout in [
            ProjectionLayout::Undirected,
            ProjectionLayout::Outgoing,
            ProjectionLayout::Bidirectional,
            ProjectionLayout::Incoming,
        ] {
            let graph = ProjectedGraph::try_from_store_with_node_filter_and_layout(
                &store,
                None,
                |_| true,
                layout,
                ProjectionMemoryBudget::unlimited(),
            )
            .unwrap();
            let oracle_source = OutgoingGraphEdges { graph: &graph };
            let streaming =
                super::StreamingGraph::new(&oracle_source, graph.nodes.clone(), false).unwrap();

            for iterations in [0, 1, 20] {
                let legacy_options = PageRankOptions {
                    iterations,
                    damping: 0.85,
                };
                let got_legacy = graph.page_rank(legacy_options);
                if layout.stores_outgoing() {
                    let expected_legacy = streaming.page_rank(legacy_options, None).unwrap();
                    assert_bit_exact(
                        &got_legacy,
                        &expected_legacy,
                        &format!("legacy layout={layout:?} iterations={iterations}"),
                    );
                } else {
                    assert!(got_legacy.is_empty());
                }

                for normalize_initial in [true, false] {
                    for tolerance in [0.0, 1e-4] {
                        let proc_options = PageRankProcedureOptions {
                            iterations,
                            damping: 0.85,
                            tolerance,
                            normalize_initial,
                        };
                        let got_proc = graph
                            .page_rank_procedure_with_context(proc_options, None)
                            .unwrap();
                        let expected_proc =
                            streaming.page_rank_procedure(proc_options, None).unwrap();
                        assert_bit_exact(
                            &got_proc,
                            &expected_proc,
                            &format!(
                                "proc layout={layout:?} iters={iterations} norm={normalize_initial} tol={tolerance}"
                            ),
                        );
                    }
                }
            }
        }

        // Runtime cancellation checkpoint must still fire on the resident path.
        let cancellation = hawdb_core::RuntimeCancellationToken::new();
        cancellation.cancel();
        let context = hawdb_core::RuntimeTaskContext::new(cancellation, None);
        let graph = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &store,
            None,
            |_| true,
            ProjectionLayout::Outgoing,
            ProjectionMemoryBudget::unlimited(),
        )
        .unwrap();
        let err = graph
            .page_rank_procedure_with_context(PageRankProcedureOptions::default(), Some(&context))
            .unwrap_err();
        assert!(
            matches!(err, hawdb_core::HawDBError::RuntimeTaskStopped(_)),
            "expected RuntimeTaskStopped, got {err:?}"
        );
        let err_legacy = graph
            .page_rank_with_context_internal(PageRankOptions::default(), Some(&context))
            .unwrap_err();
        assert!(
            matches!(err_legacy, hawdb_core::HawDBError::RuntimeTaskStopped(_)),
            "expected RuntimeTaskStopped, got {err_legacy:?}"
        );
    }

    #[test]
    fn hierarchical_louvain_no_clone_and_cursor_free_csr_preserve_exact_semantics() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let nodes: Vec<_> = (0..7)
            .map(|i| {
                store
                    .create_node(&mut catalog, "N", properties(&[("id", i)]))
                    .unwrap()
            })
            .collect();
        // Multi-level graph: two triangles joined by a bridge, plus self-loop,
        // parallel edge, and isolated node (nodes[6]).
        for (a, b) in [
            (0, 1),
            (1, 2),
            (2, 0),
            (2, 0), // parallel edge
            (1, 1), // self-loop
            (2, 3),
            (3, 4),
            (4, 5),
            (5, 3),
        ] {
            store
                .create_relationship(&mut catalog, nodes[a], nodes[b], "E", BTreeMap::new())
                .unwrap();
        }
        let expected_out = [
            vec![1],
            vec![1, 2],
            vec![0, 3],
            vec![4],
            vec![5],
            vec![3],
            vec![],
        ];
        let expected_in = [
            vec![2],
            vec![0, 1],
            vec![1],
            vec![2, 5],
            vec![3],
            vec![4],
            vec![],
        ];
        let expected_undir = [
            vec![1, 2],
            vec![0, 1, 2],
            vec![0, 1, 3],
            vec![2, 4, 5],
            vec![3, 5],
            vec![3, 4],
            vec![],
        ];
        for layout in [
            ProjectionLayout::Outgoing,
            ProjectionLayout::Incoming,
            ProjectionLayout::Bidirectional,
            ProjectionLayout::Undirected,
        ] {
            let graph = ProjectedGraph::try_from_store_with_node_filter_and_layout(
                &store,
                None,
                |_| true,
                layout,
                ProjectionMemoryBudget::unlimited(),
            )
            .unwrap();
            assert_eq!(graph.node_count(), 7);
            match layout {
                ProjectionLayout::Outgoing => {
                    for (i, exp) in expected_out.iter().enumerate() {
                        assert_eq!(
                            &graph.csr_targets()
                                [graph.csr_offsets()[i]..graph.csr_offsets()[i + 1]],
                            exp.as_slice()
                        );
                    }
                    assert!(graph.csc_offsets().is_empty());
                }
                ProjectionLayout::Incoming => {
                    for (i, exp) in expected_in.iter().enumerate() {
                        assert_eq!(
                            &graph.csc_sources()
                                [graph.csc_offsets()[i]..graph.csc_offsets()[i + 1]],
                            exp.as_slice()
                        );
                    }
                    assert!(graph.csr_targets().is_empty());
                }
                ProjectionLayout::Bidirectional => {
                    for (i, exp) in expected_out.iter().enumerate() {
                        assert_eq!(
                            &graph.csr_targets()
                                [graph.csr_offsets()[i]..graph.csr_offsets()[i + 1]],
                            exp.as_slice()
                        );
                    }
                    for (i, exp) in expected_in.iter().enumerate() {
                        assert_eq!(
                            &graph.csc_sources()
                                [graph.csc_offsets()[i]..graph.csc_offsets()[i + 1]],
                            exp.as_slice()
                        );
                    }
                }
                ProjectionLayout::Undirected => {
                    for (i, exp) in expected_undir.iter().enumerate() {
                        assert_eq!(
                            &graph.csr_targets()
                                [graph.csr_offsets()[i]..graph.csr_offsets()[i + 1]],
                            exp.as_slice()
                        );
                    }
                    assert!(graph.csc_offsets().is_empty());
                }
            }

            // Empty graph with each layout.
            let empty = ProjectedGraph::try_from_store_with_node_filter_and_layout(
                &store,
                None,
                |_| false,
                layout,
                ProjectionMemoryBudget::unlimited(),
            )
            .unwrap();
            assert_eq!(empty.node_count(), 0);
            assert_eq!(empty.edge_count(), 0);

            // max_levels == 1 keeps only level 0.
            let single = graph.hierarchical_louvain_communities(LouvainOptions {
                max_levels: 1,
                ..LouvainOptions::default()
            });
            assert_eq!(single.len(), 7);
            assert!(single.iter().all(|row| row.level == 0));

            // Non-contracting (all singleton) assignments return Ok(None).
            let singletons: Vec<_> = graph
                .nodes()
                .iter()
                .copied()
                .map(|node| hawdb_core::projection::CommunityAssignment {
                    node,
                    community: node,
                })
                .collect();
            assert!(graph
                .contract_by_communities(&singletons, None)
                .unwrap()
                .is_none());

            // Multi-level Louvain produces deterministic levels including level 0.
            let multi = graph.hierarchical_louvain_communities(LouvainOptions {
                max_levels: 4,
                ..LouvainOptions::default()
            });
            assert!(multi.len() >= 7);
            assert_eq!(&multi[..7], single.as_slice());

            // Pre-cancelled context stops cleanly.
            let cancellation = hawdb_core::RuntimeCancellationToken::new();
            cancellation.cancel();
            let context = hawdb_core::RuntimeTaskContext::new(cancellation, None);
            let err = graph
                .hierarchical_louvain_communities_with_context(
                    LouvainOptions::default(),
                    Some(&context),
                )
                .unwrap_err();
            assert!(matches!(err, hawdb_core::HawDBError::RuntimeTaskStopped(_)));
        }

        // Cross-layout empty-node graph & edgeless graph sanity.
        let mut isolated_store = GraphStore::in_memory();
        let n0 = isolated_store
            .create_node(&mut catalog, "N", properties(&[("id", 0)]))
            .unwrap();
        let n1 = isolated_store
            .create_node(&mut catalog, "N", properties(&[("id", 1)]))
            .unwrap();
        let iso = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &isolated_store,
            None,
            |_| true,
            ProjectionLayout::Bidirectional,
            ProjectionMemoryBudget::unlimited(),
        )
        .unwrap();
        assert_eq!(iso.nodes(), &[n0, n1]);
        assert_eq!(iso.edge_count(), 0);
        let iso_hier = iso.hierarchical_louvain_communities(LouvainOptions {
            max_levels: 3,
            ..LouvainOptions::default()
        });
        assert_eq!(iso_hier.len(), 2);
    }

    fn properties(values: &[(&str, i64)]) -> BTreeMap<String, Value> {
        values
            .iter()
            .map(|(key, value)| ((*key).to_string(), Value::Int(*value)))
            .collect()
    }

    fn legacy_contract_by_communities(
        graph: &ProjectedGraph,
        assignments: &[super::CommunityAssignment],
    ) -> Option<(ProjectedGraph, Vec<usize>)> {
        let mut nodes: Vec<_> = assignments
            .iter()
            .map(|assignment| assignment.community)
            .collect();
        nodes.sort_unstable();
        nodes.dedup();
        let node_count = nodes.len();
        if node_count == graph.nodes.len() {
            return None;
        }
        let assignment_positions: Vec<usize> = assignments
            .iter()
            .map(|assignment| {
                nodes
                    .binary_search(&assignment.community)
                    .expect("community present in deduplicated nodes")
            })
            .collect();

        let store_incoming = graph.layout.stores_incoming();
        let mut offsets = vec![0usize; node_count + 1];
        let mut incoming_offsets = store_incoming.then(|| vec![0usize; node_count + 1]);

        let mut count_edge = |source: usize, target: usize| {
            let source_position = assignment_positions[source];
            let target_position = assignment_positions[target];
            if source_position == target_position {
                return;
            }
            offsets[source_position + 1] += 1;
            if let Some(in_offsets) = incoming_offsets.as_mut() {
                in_offsets[target_position + 1] += 1;
            }
        };
        if graph.layout == ProjectionLayout::Incoming {
            for target in 0..graph.nodes.len() {
                for source in graph.incoming_source_indexes(target) {
                    count_edge(source, target);
                }
            }
        } else {
            for source in 0..graph.nodes.len() {
                for target in graph.outgoing_target_indexes(source) {
                    count_edge(source, target);
                }
            }
        }

        let target_count = super::prefix_sum_offsets(&mut offsets);
        let mut targets = vec![0usize; target_count];
        let mut incoming_sources = incoming_offsets
            .as_mut()
            .map(|in_offsets| vec![0usize; super::prefix_sum_offsets(in_offsets)]);

        let mut fill_edge = |source: usize, target: usize| {
            let source_position = assignment_positions[source];
            let target_position = assignment_positions[target];
            if source_position == target_position {
                return;
            }
            let out_slot = offsets[source_position];
            targets[out_slot] = target_position;
            offsets[source_position] = out_slot + 1;
            if let (Some(in_offsets), Some(in_sources)) =
                (incoming_offsets.as_mut(), incoming_sources.as_mut())
            {
                let in_slot = in_offsets[target_position];
                in_sources[in_slot] = source_position;
                in_offsets[target_position] = in_slot + 1;
            }
        };
        if graph.layout == ProjectionLayout::Incoming {
            for target in 0..graph.nodes.len() {
                for source in graph.incoming_source_indexes(target) {
                    fill_edge(source, target);
                }
            }
        } else {
            for source in 0..graph.nodes.len() {
                for target in graph.outgoing_target_indexes(source) {
                    fill_edge(source, target);
                }
            }
        }

        super::finalize_csr(node_count, &mut offsets, &mut targets);
        if let (Some(in_offsets), Some(in_sources)) =
            (incoming_offsets.as_mut(), incoming_sources.as_mut())
        {
            super::finalize_csr(node_count, in_offsets, in_sources);
        }
        let edge_count = if graph.layout == ProjectionLayout::Undirected {
            let mut edge_count = 0usize;
            for source in 0..nodes.len() {
                for target in &targets[offsets[source]..offsets[source + 1]] {
                    edge_count = edge_count.saturating_add(usize::from(source <= *target));
                }
            }
            edge_count
        } else {
            targets.len()
        };
        let memory_estimate =
            super::projection_memory_estimate(graph.layout, nodes.len(), edge_count);
        let nodes_sorted = super::is_strictly_sorted_nodes(&nodes);
        Some((
            ProjectedGraph {
                nodes,
                nodes_sorted,
                offsets,
                targets,
                incoming_offsets,
                incoming_sources,
                layout: graph.layout,
                edge_count,
                memory_estimate,
            },
            assignment_positions,
        ))
    }

    fn assert_contract_parity(
        graph: &ProjectedGraph,
        assignments: &[super::CommunityAssignment],
        ctx: &str,
    ) {
        let got = graph.contract_by_communities(assignments, None).unwrap();
        let expected = legacy_contract_by_communities(graph, assignments);
        match (got, expected) {
            (None, None) => {}
            (Some((g, gp)), Some((e, ep))) => {
                assert_eq!(g.nodes, e.nodes, "nodes mismatch for {ctx}");
                assert_eq!(
                    g.nodes_sorted, e.nodes_sorted,
                    "nodes_sorted mismatch for {ctx}"
                );
                assert_eq!(g.offsets, e.offsets, "offsets mismatch for {ctx}");
                assert_eq!(g.targets, e.targets, "targets mismatch for {ctx}");
                assert_eq!(
                    g.incoming_offsets, e.incoming_offsets,
                    "incoming_offsets mismatch for {ctx}"
                );
                assert_eq!(
                    g.incoming_sources, e.incoming_sources,
                    "incoming_sources mismatch for {ctx}"
                );
                assert_eq!(g.layout, e.layout, "layout mismatch for {ctx}");
                assert_eq!(g.edge_count, e.edge_count, "edge_count mismatch for {ctx}");
                assert_eq!(
                    g.memory_estimate, e.memory_estimate,
                    "memory_estimate mismatch for {ctx}"
                );
                assert_eq!(gp, ep, "assignment_positions mismatch for {ctx}");
            }
            (got, expected) => panic!(
                "option mismatch for {ctx}: got_some={} expected_some={}",
                got.is_some(),
                expected.is_some()
            ),
        }
    }

    #[test]
    fn contract_by_communities_dense_and_sparse_match_legacy_exactly() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let ids: Vec<_> = (0..12_i64)
            .map(|i| {
                store
                    .create_node(&mut catalog, "N", properties(&[("id", i)]))
                    .unwrap()
            })
            .collect();
        for (a, b) in [
            (0, 1),
            (1, 2),
            (2, 0),
            (2, 3),
            (3, 4),
            (4, 5),
            (5, 3),
            (5, 6),
            (6, 7),
            (7, 8),
            (8, 9),
            (9, 10),
            (10, 11),
            (0, 0),
            (2, 0),
        ] {
            store
                .create_relationship(&mut catalog, ids[a], ids[b], "R", BTreeMap::new())
                .unwrap();
        }

        // Empty graph across all layouts.
        for layout in [
            ProjectionLayout::Outgoing,
            ProjectionLayout::Incoming,
            ProjectionLayout::Bidirectional,
            ProjectionLayout::Undirected,
        ] {
            let empty = ProjectedGraph::try_from_store_with_node_filter_and_layout(
                &store,
                None,
                |_| false,
                layout,
                ProjectionMemoryBudget::unlimited(),
            )
            .unwrap();
            assert_contract_parity(&empty, &[], &format!("empty layout={layout:?}"));
        }

        // Single-node graph (always non-contracting -> None).
        let single_node = ProjectedGraph::try_from_store_with_node_filter_and_layout(
            &store,
            None,
            |node| node.id == ids[0],
            ProjectionLayout::Bidirectional,
            ProjectionMemoryBudget::unlimited(),
        )
        .unwrap();
        assert_contract_parity(
            &single_node,
            &[super::CommunityAssignment {
                node: ids[0],
                community: ids[0],
            }],
            "single_node_self",
        );
        assert_contract_parity(
            &single_node,
            &[super::CommunityAssignment {
                node: ids[0],
                community: NodeId(u64::MAX),
            }],
            "single_node_u64_max",
        );

        // Non-empty 12-node graph tested across all 4 layouts and community shapes.
        let dense_limit = (ids.len() * 2).clamp(64, 1 << 20) as u64; // 64
        let dense_cases: Vec<(&str, Vec<NodeId>)> = vec![
            (
                "dense_contiguous",
                vec![
                    NodeId(2),
                    NodeId(0),
                    NodeId(2),
                    NodeId(1),
                    NodeId(1),
                    NodeId(0),
                    NodeId(3),
                    NodeId(3),
                    NodeId(2),
                    NodeId(1),
                    NodeId(0),
                    NodeId(3),
                ],
            ),
            (
                "dense_gapped",
                vec![
                    NodeId(50),
                    NodeId(10),
                    NodeId(50),
                    NodeId(25),
                    NodeId(25),
                    NodeId(10),
                    NodeId(63),
                    NodeId(63),
                    NodeId(50),
                    NodeId(0),
                    NodeId(0),
                    NodeId(63),
                ],
            ),
            ("dense_all_one_community", vec![NodeId(42); ids.len()]),
            (
                "dense_exact_limit_span",
                vec![
                    NodeId(dense_limit - 1),
                    NodeId(0),
                    NodeId(dense_limit - 1),
                    NodeId(17),
                    NodeId(17),
                    NodeId(0),
                    NodeId(31),
                    NodeId(31),
                    NodeId(17),
                    NodeId(0),
                    NodeId(31),
                    NodeId(dense_limit - 1),
                ],
            ),
            (
                "dense_all_unique_early_exit",
                (0..ids.len() as u64).rev().map(NodeId).collect(),
            ),
            (
                "sparse_limit_plus_one_span",
                vec![
                    NodeId(dense_limit),
                    NodeId(0),
                    NodeId(dense_limit),
                    NodeId(17),
                    NodeId(17),
                    NodeId(0),
                    NodeId(31),
                    NodeId(31),
                    NodeId(17),
                    NodeId(0),
                    NodeId(31),
                    NodeId(dense_limit),
                ],
            ),
            (
                "sparse_zero_and_u64_max",
                vec![
                    NodeId(u64::MAX),
                    NodeId(0),
                    NodeId(u64::MAX),
                    NodeId(1_000_000_000),
                    NodeId(1_000_000_000),
                    NodeId(0),
                    NodeId(u64::MAX - 1),
                    NodeId(u64::MAX - 1),
                    NodeId(0),
                    NodeId(u64::MAX),
                    NodeId(1_000_000_000),
                    NodeId(u64::MAX - 1),
                ],
            ),
            ("sparse_all_one_u64_max", vec![NodeId(u64::MAX); ids.len()]),
            (
                "sparse_all_unique_early_exit",
                (0..ids.len() as u64).map(|i| NodeId(i * 100_000)).collect(),
            ),
        ];

        for layout in [
            ProjectionLayout::Outgoing,
            ProjectionLayout::Incoming,
            ProjectionLayout::Bidirectional,
            ProjectionLayout::Undirected,
        ] {
            let graph = ProjectedGraph::try_from_store_with_node_filter_and_layout(
                &store,
                None,
                |_| true,
                layout,
                ProjectionMemoryBudget::unlimited(),
            )
            .unwrap();
            for (name, communities) in &dense_cases {
                let assignments: Vec<_> = graph
                    .nodes()
                    .iter()
                    .copied()
                    .zip(communities.iter().copied())
                    .map(|(node, community)| super::CommunityAssignment { node, community })
                    .collect();
                assert_contract_parity(&graph, &assignments, &format!("{name} layout={layout:?}"));
            }
        }

        // Direct boundary checks on compact_community_assignments including empty
        // assignments against non-empty graph and 0..=u64::MAX extreme span.
        assert_eq!(super::compact_community_assignments(&[], 0), None);
        assert_eq!(
            super::compact_community_assignments(&[], 3),
            Some((Vec::new(), Vec::new()))
        );
        let at_zero_max = [
            super::CommunityAssignment {
                node: NodeId(0),
                community: NodeId(u64::MAX),
            },
            super::CommunityAssignment {
                node: NodeId(1),
                community: NodeId(0),
            },
            super::CommunityAssignment {
                node: NodeId(2),
                community: NodeId(u64::MAX),
            },
        ];
        let (nodes, positions) = super::compact_community_assignments(&at_zero_max, 3).unwrap();
        assert_eq!(nodes, vec![NodeId(0), NodeId(u64::MAX)]);
        assert_eq!(positions, vec![1, 0, 1]);
    }
}
