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

use crate::{
    canonical_adjacency::CanonicalAdjacencyReadReport,
    property_projection::PersistentPropertyProjectionReadReport,
};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub enum PersistentGraphIndexClass {
    NodeEquality = 0,
    NodeRange = 1,
    NodeFullText = 2,
    NodeCompositeEquality = 3,
    RelationshipEquality = 4,
    RelationshipRange = 5,
    ForwardAdjacency = 6,
    ReverseAdjacency = 7,
}

impl PersistentGraphIndexClass {
    pub const ALL: [Self; 8] = [
        Self::NodeEquality,
        Self::NodeRange,
        Self::NodeFullText,
        Self::NodeCompositeEquality,
        Self::RelationshipEquality,
        Self::RelationshipRange,
        Self::ForwardAdjacency,
        Self::ReverseAdjacency,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NodeEquality => "node_equality",
            Self::NodeRange => "node_range",
            Self::NodeFullText => "node_full_text",
            Self::NodeCompositeEquality => "node_composite_equality",
            Self::RelationshipEquality => "relationship_equality",
            Self::RelationshipRange => "relationship_range",
            Self::ForwardAdjacency => "forward_adjacency",
            Self::ReverseAdjacency => "reverse_adjacency",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GraphIndexReadMetricsSnapshot {
    operation_counts: [u64; PersistentGraphIndexClass::ALL.len()],
    block_read_counts: [u64; PersistentGraphIndexClass::ALL.len()],
    byte_read_counts: [u64; PersistentGraphIndexClass::ALL.len()],
    cache_hit_counts: [u64; PersistentGraphIndexClass::ALL.len()],
    cache_miss_counts: [u64; PersistentGraphIndexClass::ALL.len()],
    pub property_blocks_considered: u64,
    pub property_blocks_pruned: u64,
    pub property_descriptor_pages_visited: u64,
    pub property_descriptor_page_bytes_decoded: u64,
    pub property_descriptor_storage_bytes_read: u64,
    pub property_descriptor_cache_hits: u64,
    pub property_descriptor_cache_misses: u64,
    pub property_descriptor_cache_admission_rejections: u64,
    pub property_blocks_read: u64,
    pub property_bytes_read: u64,
    pub property_entries_decoded: u64,
    pub property_candidates_returned: u64,
    pub adjacency_blocks_considered: u64,
    pub adjacency_descriptor_pages_visited: u64,
    pub adjacency_descriptor_page_bytes_decoded: u64,
    pub adjacency_descriptor_storage_bytes_read: u64,
    pub adjacency_descriptor_cache_hits: u64,
    pub adjacency_descriptor_cache_misses: u64,
    pub adjacency_descriptor_cache_admission_rejections: u64,
    pub adjacency_blocks_read: u64,
    pub adjacency_bytes_read: u64,
    pub adjacency_records_decoded: u64,
    pub adjacency_sparse_blocks_read: u64,
    pub adjacency_dense_blocks_read: u64,
    /// Adjacency reference entries resolved through a canonical relationship
    /// lookup (#2161). Reported separately from the adjacency class's
    /// `bytes_read`, `cache_hits` and `cache_misses`, which keep describing
    /// the adjacency index itself (graph-index qualification reads them).
    pub adjacency_canonical_resolves: u64,
    /// Canonical segment and descriptor bytes read by those lookups.
    pub adjacency_canonical_resolve_bytes_read: u64,
    /// Canonical segment and descriptor cache hits of those lookups.
    pub adjacency_canonical_resolve_cache_hits: u64,
    /// Canonical segment and descriptor cache misses of those lookups.
    pub adjacency_canonical_resolve_cache_misses: u64,
    /// Mutations that resolved their target nodes through a property index.
    pub mutation_target_index_seeks: u64,
    /// Mutations that resolved their target nodes by scanning a label (or all
    /// nodes) because no usable index covered their filter.
    pub mutation_target_label_scans: u64,
    /// Index hits a mutation-target seek examined (resident records and
    /// hydrated out-of-core records), whether or not they matched.
    pub mutation_target_index_candidates: u64,
    /// Mutations on an out-of-core store whose property index is not yet
    /// served by the persistent projection: they seek the resident index for
    /// delta nodes and scan the canonical base by property, as reads do,
    /// instead of scanning the label (#2019).
    pub mutation_target_property_scans: u64,
}

impl GraphIndexReadMetricsSnapshot {
    pub fn operation_count(self, class: PersistentGraphIndexClass) -> u64 {
        self.operation_counts[class as usize]
    }

    pub fn total_operation_count(self) -> u64 {
        self.operation_counts
            .into_iter()
            .fold(0, u64::saturating_add)
    }

    pub fn blocks_read(self, class: PersistentGraphIndexClass) -> u64 {
        self.block_read_counts[class as usize]
    }

    pub fn bytes_read(self, class: PersistentGraphIndexClass) -> u64 {
        self.byte_read_counts[class as usize]
    }

    pub fn cache_hits(self, class: PersistentGraphIndexClass) -> u64 {
        self.cache_hit_counts[class as usize]
    }

    pub fn cache_misses(self, class: PersistentGraphIndexClass) -> u64 {
        self.cache_miss_counts[class as usize]
    }

    pub fn delta_since(self, before: Self) -> Self {
        let mut operation_counts = [0; PersistentGraphIndexClass::ALL.len()];
        let mut block_read_counts = [0; PersistentGraphIndexClass::ALL.len()];
        let mut byte_read_counts = [0; PersistentGraphIndexClass::ALL.len()];
        let mut cache_hit_counts = [0; PersistentGraphIndexClass::ALL.len()];
        let mut cache_miss_counts = [0; PersistentGraphIndexClass::ALL.len()];
        for class in PersistentGraphIndexClass::ALL {
            operation_counts[class as usize] = self
                .operation_count(class)
                .saturating_sub(before.operation_count(class));
            block_read_counts[class as usize] = self
                .blocks_read(class)
                .saturating_sub(before.blocks_read(class));
            byte_read_counts[class as usize] = self
                .bytes_read(class)
                .saturating_sub(before.bytes_read(class));
            cache_hit_counts[class as usize] = self
                .cache_hits(class)
                .saturating_sub(before.cache_hits(class));
            cache_miss_counts[class as usize] = self
                .cache_misses(class)
                .saturating_sub(before.cache_misses(class));
        }
        Self {
            operation_counts,
            block_read_counts,
            byte_read_counts,
            cache_hit_counts,
            cache_miss_counts,
            property_blocks_considered: self
                .property_blocks_considered
                .saturating_sub(before.property_blocks_considered),
            property_blocks_pruned: self
                .property_blocks_pruned
                .saturating_sub(before.property_blocks_pruned),
            property_descriptor_pages_visited: self
                .property_descriptor_pages_visited
                .saturating_sub(before.property_descriptor_pages_visited),
            property_descriptor_page_bytes_decoded: self
                .property_descriptor_page_bytes_decoded
                .saturating_sub(before.property_descriptor_page_bytes_decoded),
            property_descriptor_storage_bytes_read: self
                .property_descriptor_storage_bytes_read
                .saturating_sub(before.property_descriptor_storage_bytes_read),
            property_descriptor_cache_hits: self
                .property_descriptor_cache_hits
                .saturating_sub(before.property_descriptor_cache_hits),
            property_descriptor_cache_misses: self
                .property_descriptor_cache_misses
                .saturating_sub(before.property_descriptor_cache_misses),
            property_descriptor_cache_admission_rejections: self
                .property_descriptor_cache_admission_rejections
                .saturating_sub(before.property_descriptor_cache_admission_rejections),
            property_blocks_read: self
                .property_blocks_read
                .saturating_sub(before.property_blocks_read),
            property_bytes_read: self
                .property_bytes_read
                .saturating_sub(before.property_bytes_read),
            property_entries_decoded: self
                .property_entries_decoded
                .saturating_sub(before.property_entries_decoded),
            property_candidates_returned: self
                .property_candidates_returned
                .saturating_sub(before.property_candidates_returned),
            adjacency_blocks_considered: self
                .adjacency_blocks_considered
                .saturating_sub(before.adjacency_blocks_considered),
            adjacency_descriptor_pages_visited: self
                .adjacency_descriptor_pages_visited
                .saturating_sub(before.adjacency_descriptor_pages_visited),
            adjacency_descriptor_page_bytes_decoded: self
                .adjacency_descriptor_page_bytes_decoded
                .saturating_sub(before.adjacency_descriptor_page_bytes_decoded),
            adjacency_descriptor_storage_bytes_read: self
                .adjacency_descriptor_storage_bytes_read
                .saturating_sub(before.adjacency_descriptor_storage_bytes_read),
            adjacency_descriptor_cache_hits: self
                .adjacency_descriptor_cache_hits
                .saturating_sub(before.adjacency_descriptor_cache_hits),
            adjacency_descriptor_cache_misses: self
                .adjacency_descriptor_cache_misses
                .saturating_sub(before.adjacency_descriptor_cache_misses),
            adjacency_descriptor_cache_admission_rejections: self
                .adjacency_descriptor_cache_admission_rejections
                .saturating_sub(before.adjacency_descriptor_cache_admission_rejections),
            adjacency_blocks_read: self
                .adjacency_blocks_read
                .saturating_sub(before.adjacency_blocks_read),
            adjacency_bytes_read: self
                .adjacency_bytes_read
                .saturating_sub(before.adjacency_bytes_read),
            adjacency_records_decoded: self
                .adjacency_records_decoded
                .saturating_sub(before.adjacency_records_decoded),
            adjacency_sparse_blocks_read: self
                .adjacency_sparse_blocks_read
                .saturating_sub(before.adjacency_sparse_blocks_read),
            adjacency_dense_blocks_read: self
                .adjacency_dense_blocks_read
                .saturating_sub(before.adjacency_dense_blocks_read),
            adjacency_canonical_resolves: self
                .adjacency_canonical_resolves
                .saturating_sub(before.adjacency_canonical_resolves),
            adjacency_canonical_resolve_bytes_read: self
                .adjacency_canonical_resolve_bytes_read
                .saturating_sub(before.adjacency_canonical_resolve_bytes_read),
            adjacency_canonical_resolve_cache_hits: self
                .adjacency_canonical_resolve_cache_hits
                .saturating_sub(before.adjacency_canonical_resolve_cache_hits),
            adjacency_canonical_resolve_cache_misses: self
                .adjacency_canonical_resolve_cache_misses
                .saturating_sub(before.adjacency_canonical_resolve_cache_misses),
            mutation_target_index_seeks: self
                .mutation_target_index_seeks
                .saturating_sub(before.mutation_target_index_seeks),
            mutation_target_label_scans: self
                .mutation_target_label_scans
                .saturating_sub(before.mutation_target_label_scans),
            mutation_target_index_candidates: self
                .mutation_target_index_candidates
                .saturating_sub(before.mutation_target_index_candidates),
            mutation_target_property_scans: self
                .mutation_target_property_scans
                .saturating_sub(before.mutation_target_property_scans),
        }
    }
}

#[derive(Debug, Default)]
pub struct GraphIndexReadMetrics {
    operation_counts: [AtomicU64; PersistentGraphIndexClass::ALL.len()],
    block_read_counts: [AtomicU64; PersistentGraphIndexClass::ALL.len()],
    byte_read_counts: [AtomicU64; PersistentGraphIndexClass::ALL.len()],
    cache_hit_counts: [AtomicU64; PersistentGraphIndexClass::ALL.len()],
    cache_miss_counts: [AtomicU64; PersistentGraphIndexClass::ALL.len()],
    property_blocks_considered: AtomicU64,
    property_blocks_pruned: AtomicU64,
    property_descriptor_pages_visited: AtomicU64,
    property_descriptor_page_bytes_decoded: AtomicU64,
    property_descriptor_storage_bytes_read: AtomicU64,
    property_descriptor_cache_hits: AtomicU64,
    property_descriptor_cache_misses: AtomicU64,
    property_descriptor_cache_admission_rejections: AtomicU64,
    property_blocks_read: AtomicU64,
    property_bytes_read: AtomicU64,
    property_entries_decoded: AtomicU64,
    property_candidates_returned: AtomicU64,
    adjacency_blocks_considered: AtomicU64,
    adjacency_descriptor_pages_visited: AtomicU64,
    adjacency_descriptor_page_bytes_decoded: AtomicU64,
    adjacency_descriptor_storage_bytes_read: AtomicU64,
    adjacency_descriptor_cache_hits: AtomicU64,
    adjacency_descriptor_cache_misses: AtomicU64,
    adjacency_descriptor_cache_admission_rejections: AtomicU64,
    adjacency_blocks_read: AtomicU64,
    adjacency_bytes_read: AtomicU64,
    adjacency_records_decoded: AtomicU64,
    adjacency_sparse_blocks_read: AtomicU64,
    adjacency_dense_blocks_read: AtomicU64,
    adjacency_canonical_resolves: AtomicU64,
    adjacency_canonical_resolve_bytes_read: AtomicU64,
    adjacency_canonical_resolve_cache_hits: AtomicU64,
    adjacency_canonical_resolve_cache_misses: AtomicU64,
    mutation_target_index_seeks: AtomicU64,
    mutation_target_label_scans: AtomicU64,
    mutation_target_index_candidates: AtomicU64,
    mutation_target_property_scans: AtomicU64,
}

impl GraphIndexReadMetrics {
    pub fn record_mutation_target_index_seek(&self) {
        self.mutation_target_index_seeks
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_mutation_target_label_scan(&self) {
        self.mutation_target_label_scans
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_mutation_target_property_scan(&self) {
        self.mutation_target_property_scans
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_mutation_target_index_candidate(&self) {
        self.mutation_target_index_candidates
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_property(
        &self,
        class: PersistentGraphIndexClass,
        report: PersistentPropertyProjectionReadReport,
    ) {
        self.operation_counts[class as usize].fetch_add(1, Ordering::Relaxed);
        self.block_read_counts[class as usize].fetch_add(report.blocks_read, Ordering::Relaxed);
        self.byte_read_counts[class as usize].fetch_add(
            report
                .bytes_read
                .saturating_add(report.descriptor_storage_bytes_read),
            Ordering::Relaxed,
        );
        self.cache_hit_counts[class as usize].fetch_add(
            report
                .cache_hits
                .saturating_add(report.descriptor_cache_hits),
            Ordering::Relaxed,
        );
        self.cache_miss_counts[class as usize].fetch_add(
            report
                .cache_misses
                .saturating_add(report.descriptor_cache_misses),
            Ordering::Relaxed,
        );
        self.property_blocks_considered
            .fetch_add(report.blocks_considered, Ordering::Relaxed);
        self.property_blocks_pruned
            .fetch_add(report.blocks_pruned, Ordering::Relaxed);
        self.property_descriptor_pages_visited
            .fetch_add(report.descriptor_pages_visited, Ordering::Relaxed);
        self.property_descriptor_page_bytes_decoded
            .fetch_add(report.descriptor_page_bytes_decoded, Ordering::Relaxed);
        self.property_descriptor_storage_bytes_read
            .fetch_add(report.descriptor_storage_bytes_read, Ordering::Relaxed);
        self.property_descriptor_cache_hits
            .fetch_add(report.descriptor_cache_hits, Ordering::Relaxed);
        self.property_descriptor_cache_misses
            .fetch_add(report.descriptor_cache_misses, Ordering::Relaxed);
        self.property_descriptor_cache_admission_rejections
            .fetch_add(
                report.descriptor_cache_admission_rejections,
                Ordering::Relaxed,
            );
        self.property_blocks_read
            .fetch_add(report.blocks_read, Ordering::Relaxed);
        self.property_bytes_read
            .fetch_add(report.bytes_read, Ordering::Relaxed);
        self.property_entries_decoded
            .fetch_add(report.entries_decoded, Ordering::Relaxed);
        self.property_candidates_returned
            .fetch_add(report.candidates_returned, Ordering::Relaxed);
    }

    pub fn record_adjacency(
        &self,
        class: PersistentGraphIndexClass,
        report: CanonicalAdjacencyReadReport,
    ) {
        self.operation_counts[class as usize].fetch_add(1, Ordering::Relaxed);
        self.block_read_counts[class as usize].fetch_add(report.blocks_read, Ordering::Relaxed);
        self.byte_read_counts[class as usize].fetch_add(
            report
                .bytes_read
                .saturating_add(report.descriptor_storage_bytes_read),
            Ordering::Relaxed,
        );
        self.cache_hit_counts[class as usize].fetch_add(
            report
                .cache_hits
                .saturating_add(report.descriptor_cache_hits),
            Ordering::Relaxed,
        );
        self.cache_miss_counts[class as usize].fetch_add(
            report
                .cache_misses
                .saturating_add(report.descriptor_cache_misses),
            Ordering::Relaxed,
        );
        self.adjacency_blocks_considered
            .fetch_add(report.blocks_considered, Ordering::Relaxed);
        self.adjacency_descriptor_pages_visited
            .fetch_add(report.descriptor_pages_visited, Ordering::Relaxed);
        self.adjacency_descriptor_page_bytes_decoded
            .fetch_add(report.descriptor_page_bytes_decoded, Ordering::Relaxed);
        self.adjacency_descriptor_storage_bytes_read
            .fetch_add(report.descriptor_storage_bytes_read, Ordering::Relaxed);
        self.adjacency_descriptor_cache_hits
            .fetch_add(report.descriptor_cache_hits, Ordering::Relaxed);
        self.adjacency_descriptor_cache_misses
            .fetch_add(report.descriptor_cache_misses, Ordering::Relaxed);
        self.adjacency_descriptor_cache_admission_rejections
            .fetch_add(
                report.descriptor_cache_admission_rejections,
                Ordering::Relaxed,
            );
        self.adjacency_blocks_read
            .fetch_add(report.blocks_read, Ordering::Relaxed);
        self.adjacency_bytes_read
            .fetch_add(report.bytes_read, Ordering::Relaxed);
        self.adjacency_records_decoded
            .fetch_add(report.records_decoded, Ordering::Relaxed);
        self.adjacency_sparse_blocks_read
            .fetch_add(report.sparse_blocks_read, Ordering::Relaxed);
        self.adjacency_dense_blocks_read
            .fetch_add(report.dense_blocks_read, Ordering::Relaxed);
        self.adjacency_canonical_resolves
            .fetch_add(report.canonical_resolves, Ordering::Relaxed);
        self.adjacency_canonical_resolve_bytes_read
            .fetch_add(report.canonical_resolve_bytes_read, Ordering::Relaxed);
        self.adjacency_canonical_resolve_cache_hits
            .fetch_add(report.canonical_resolve_cache_hits, Ordering::Relaxed);
        self.adjacency_canonical_resolve_cache_misses
            .fetch_add(report.canonical_resolve_cache_misses, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> GraphIndexReadMetricsSnapshot {
        let mut operation_counts = [0; PersistentGraphIndexClass::ALL.len()];
        let mut block_read_counts = [0; PersistentGraphIndexClass::ALL.len()];
        let mut byte_read_counts = [0; PersistentGraphIndexClass::ALL.len()];
        let mut cache_hit_counts = [0; PersistentGraphIndexClass::ALL.len()];
        let mut cache_miss_counts = [0; PersistentGraphIndexClass::ALL.len()];
        for class in PersistentGraphIndexClass::ALL {
            operation_counts[class as usize] =
                self.operation_counts[class as usize].load(Ordering::Relaxed);
            block_read_counts[class as usize] =
                self.block_read_counts[class as usize].load(Ordering::Relaxed);
            byte_read_counts[class as usize] =
                self.byte_read_counts[class as usize].load(Ordering::Relaxed);
            cache_hit_counts[class as usize] =
                self.cache_hit_counts[class as usize].load(Ordering::Relaxed);
            cache_miss_counts[class as usize] =
                self.cache_miss_counts[class as usize].load(Ordering::Relaxed);
        }
        GraphIndexReadMetricsSnapshot {
            operation_counts,
            block_read_counts,
            byte_read_counts,
            cache_hit_counts,
            cache_miss_counts,
            property_blocks_considered: self.property_blocks_considered.load(Ordering::Relaxed),
            property_blocks_pruned: self.property_blocks_pruned.load(Ordering::Relaxed),
            property_descriptor_pages_visited: self
                .property_descriptor_pages_visited
                .load(Ordering::Relaxed),
            property_descriptor_page_bytes_decoded: self
                .property_descriptor_page_bytes_decoded
                .load(Ordering::Relaxed),
            property_descriptor_storage_bytes_read: self
                .property_descriptor_storage_bytes_read
                .load(Ordering::Relaxed),
            property_descriptor_cache_hits: self
                .property_descriptor_cache_hits
                .load(Ordering::Relaxed),
            property_descriptor_cache_misses: self
                .property_descriptor_cache_misses
                .load(Ordering::Relaxed),
            property_descriptor_cache_admission_rejections: self
                .property_descriptor_cache_admission_rejections
                .load(Ordering::Relaxed),
            property_blocks_read: self.property_blocks_read.load(Ordering::Relaxed),
            property_bytes_read: self.property_bytes_read.load(Ordering::Relaxed),
            property_entries_decoded: self.property_entries_decoded.load(Ordering::Relaxed),
            property_candidates_returned: self.property_candidates_returned.load(Ordering::Relaxed),
            adjacency_blocks_considered: self.adjacency_blocks_considered.load(Ordering::Relaxed),
            adjacency_descriptor_pages_visited: self
                .adjacency_descriptor_pages_visited
                .load(Ordering::Relaxed),
            adjacency_descriptor_page_bytes_decoded: self
                .adjacency_descriptor_page_bytes_decoded
                .load(Ordering::Relaxed),
            adjacency_descriptor_storage_bytes_read: self
                .adjacency_descriptor_storage_bytes_read
                .load(Ordering::Relaxed),
            adjacency_descriptor_cache_hits: self
                .adjacency_descriptor_cache_hits
                .load(Ordering::Relaxed),
            adjacency_descriptor_cache_misses: self
                .adjacency_descriptor_cache_misses
                .load(Ordering::Relaxed),
            adjacency_descriptor_cache_admission_rejections: self
                .adjacency_descriptor_cache_admission_rejections
                .load(Ordering::Relaxed),
            adjacency_blocks_read: self.adjacency_blocks_read.load(Ordering::Relaxed),
            adjacency_bytes_read: self.adjacency_bytes_read.load(Ordering::Relaxed),
            adjacency_records_decoded: self.adjacency_records_decoded.load(Ordering::Relaxed),
            adjacency_sparse_blocks_read: self.adjacency_sparse_blocks_read.load(Ordering::Relaxed),
            adjacency_dense_blocks_read: self.adjacency_dense_blocks_read.load(Ordering::Relaxed),
            adjacency_canonical_resolves: self.adjacency_canonical_resolves.load(Ordering::Relaxed),
            adjacency_canonical_resolve_bytes_read: self
                .adjacency_canonical_resolve_bytes_read
                .load(Ordering::Relaxed),
            adjacency_canonical_resolve_cache_hits: self
                .adjacency_canonical_resolve_cache_hits
                .load(Ordering::Relaxed),
            adjacency_canonical_resolve_cache_misses: self
                .adjacency_canonical_resolve_cache_misses
                .load(Ordering::Relaxed),
            mutation_target_index_seeks: self.mutation_target_index_seeks.load(Ordering::Relaxed),
            mutation_target_label_scans: self.mutation_target_label_scans.load(Ordering::Relaxed),
            mutation_target_index_candidates: self
                .mutation_target_index_candidates
                .load(Ordering::Relaxed),
            mutation_target_property_scans: self
                .mutation_target_property_scans
                .load(Ordering::Relaxed),
        }
    }
}
