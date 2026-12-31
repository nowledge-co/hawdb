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

//! Root storage adapter for executor-owned graph read contracts.

use hawdb_core::error::Result;
use hawdb_core::schema::Catalog;
use hawdb_core::{LabelId, RelTypeId};
use hawdb_executor::store::{
    AdjacencyReadMemory, GraphExecutionRead, GraphExecutionWrite, GraphMutationOutcome,
    PrunedNodeScan, PrunedRelationshipScan, ScanControl, SourceScanCandidateRow,
    SourceScanCandidateVisit, SourceScanReadLimits,
};
use hawdb_plan_cypher::NodeProjectionAccess;
use hawdb_storage::store::{GraphScanControl, GraphStore};
use hawdb_storage::{
    adjacency::{AdjacencyDirection, OrderedAdjacencyEntry},
    mutation::{GraphMutation, MutationLimits, NodeSetAssignment, PropertyFilter},
    NodeId, NodeRecord, ProjectedNodeRecord, RelId, RelRecord,
};
use std::collections::BTreeSet;

fn to_store_control(control: ScanControl) -> GraphScanControl {
    match control {
        ScanControl::Continue => GraphScanControl::Continue,
        ScanControl::Stop => GraphScanControl::Stop,
    }
}

fn to_execution_control(control: GraphScanControl) -> ScanControl {
    match control {
        GraphScanControl::Continue => ScanControl::Continue,
        GraphScanControl::Stop => ScanControl::Stop,
    }
}

fn adapt_node_consumer(
    consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    visit: impl FnOnce(&mut dyn FnMut(NodeRecord) -> GraphScanControl) -> Result<GraphScanControl>,
) -> Result<ScanControl> {
    let mut consumer_error = None;
    let control = visit(&mut |node| match consumer(node) {
        Ok(control) => to_store_control(control),
        Err(error) => {
            consumer_error = Some(error);
            GraphScanControl::Stop
        }
    })?;
    match consumer_error {
        Some(error) => Err(error),
        None => Ok(to_execution_control(control)),
    }
}

/// Zero-cost adapter exposing `GraphStore` through `hawdb-executor`'s
/// storage-neutral read/write traits without creating a dependency from
/// `hawdb-executor` on `hawdb-storage`.
#[repr(transparent)]
#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct GraphStoreExecutionAdapter<S>(pub S);

/// Internal bridge implemented by embedded stores so `ExecutionStore` can
/// drive `hawdb-executor` without `hawdb-executor` depending on `hawdb-storage`.
pub(crate) trait GraphExecutionBridge {
    type ReadAdapter<'a>: GraphExecutionRead + 'a
    where
        Self: 'a;
    type WriteAdapter<'a>: GraphExecutionWrite + 'a
    where
        Self: 'a;

    fn as_execution_read(&self) -> Self::ReadAdapter<'_>;
    fn as_execution_write(&mut self) -> Self::WriteAdapter<'_>;
}

impl GraphExecutionBridge for GraphStore {
    type ReadAdapter<'a> = GraphStoreExecutionAdapter<&'a GraphStore>;
    type WriteAdapter<'a> = GraphStoreExecutionAdapter<&'a mut GraphStore>;

    #[inline]
    fn as_execution_read(&self) -> Self::ReadAdapter<'_> {
        GraphStoreExecutionAdapter(self)
    }

    #[inline]
    fn as_execution_write(&mut self) -> Self::WriteAdapter<'_> {
        GraphStoreExecutionAdapter(self)
    }
}

impl<S: std::ops::Deref<Target = GraphStore>> GraphExecutionRead for GraphStoreExecutionAdapter<S> {
    fn file_descriptor_context(&self) -> Option<hawdb_storage::file_descriptors::SpillIoContext> {
        GraphStore::spill_io_context(&self.0)
    }

    fn with_batch_read_scope(&self, body: &mut dyn FnMut()) {
        // Consecutive canonical point reads of this execution reuse their selected
        // segments; consecutive adjacency endpoint seeks reuse their verified
        // descriptor leaves; retained cache pins are released when dropped.
        let _point_read_scope = hawdb_storage::canonical::CanonicalPointReadScope::enter();
        let _descriptor_leaf_scope =
            hawdb_storage::graph_descriptor_tree::DescriptorLeafScope::enter();
        body();
    }

    fn is_out_of_core(&self) -> bool {
        GraphStore::is_out_of_core(&self.0)
    }

    fn supports_ordered_node_range(&self, label_id: LabelId, property: &str) -> bool {
        hawdb_storage::graph_engine::GraphReadEngine::supports_ordered_node_range(
            &*self.0, label_id, property,
        )
    }

    fn supports_projected_node_scans(&self) -> bool {
        true
    }

    fn ensure_graph_data_available(&self) -> Result<()> {
        GraphStore::ensure_graph_data_available(&self.0)
    }

    fn projected_node_owned_admitted(
        &self,
        id: NodeId,
        label_ids: Option<&[LabelId]>,
        required_properties: &BTreeSet<String>,
        admit: &mut dyn FnMut(usize) -> Result<()>,
    ) -> Result<Option<ProjectedNodeRecord>> {
        GraphStore::projected_node_for_labels_owned_admitted(
            &self.0,
            id,
            label_ids,
            required_properties,
            admit,
        )
    }

    fn visit_projected_node_properties_admitted(
        &self,
        id: NodeId,
        label_ids: Option<&[LabelId]>,
        required_properties: &BTreeSet<String>,
        admit: &mut dyn FnMut(usize) -> Result<()>,
        consumer: &mut dyn FnMut(String, hawdb_core::Value),
    ) -> Result<Option<()>> {
        GraphStore::visit_projected_node_properties_admitted(
            &self.0,
            id,
            label_ids,
            required_properties,
            admit,
            consumer,
        )
    }

    fn node_owned(&self, id: NodeId) -> Result<Option<NodeRecord>> {
        GraphStore::node_owned(&self.0, id)
    }

    fn relationship_owned(&self, id: RelId) -> Result<Option<RelRecord>> {
        GraphStore::relationship_owned(&self.0, id)
    }

    fn node_with_allocation(
        &self,
        id: NodeId,
        label_ids: Option<&[LabelId]>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
    ) -> Result<hawdb_storage::read_view::AdmittedNodeRead> {
        GraphStore::node_with_allocation(&self.0, id, label_ids, admit)
    }

    fn node_with_lease(
        &self,
        id: NodeId,
        label_ids: Option<&[LabelId]>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<hawdb_executor::store::ScopedNodeLease>>,
    ) -> Result<hawdb_executor::store::ScopedNodeRead> {
        let mut found = None;
        let continued = GraphStore::node_with_lease(
            &self.0,
            id,
            label_ids,
            task_context,
            admit,
            &mut |node, lease| found = Some((node, lease)),
        )?;
        if !continued {
            Ok(hawdb_executor::store::ScopedNodeRead::Stopped)
        } else {
            Ok(found.map_or(
                hawdb_executor::store::ScopedNodeRead::Missing,
                |(node, lease)| hawdb_executor::store::ScopedNodeRead::Node(node, lease),
            ))
        }
    }

    fn relationship_property_endpoint_candidates(
        &self,
        rel_type: RelTypeId,
        constraints: hawdb_storage::store::RelationshipSeedConstraints<'_>,
        endpoints: hawdb_storage::store::RelationshipEndpoints,
        max_relationships: usize,
        admit: &mut dyn FnMut(
            usize,
        ) -> Result<
            Option<Box<dyn hawdb_storage::read_view::GraphReadAllocation>>,
        >,
    ) -> Result<Option<hawdb_storage::store::EndpointCandidates>> {
        GraphStore::relationship_property_endpoint_candidates(
            &self.0,
            rel_type,
            constraints,
            endpoints,
            max_relationships,
            admit,
        )
    }

    fn relationship_with_allocation(
        &self,
        id: RelId,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
    ) -> Result<hawdb_storage::read_view::AdmittedRelationshipRead> {
        GraphStore::relationship_with_allocation(&self.0, id, admit)
    }

    fn projected_relationship_with_allocation(
        &self,
        id: RelId,
        required_properties: &BTreeSet<String>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
    ) -> Result<hawdb_storage::read_view::AdmittedRelationshipRead> {
        GraphStore::projected_relationship_with_allocation(&self.0, id, required_properties, admit)
    }

    fn scan_nodes_borrowed<'a>(
        &'a self,
        label_id: Option<LabelId>,
    ) -> Box<dyn Iterator<Item = &'a NodeRecord> + 'a> {
        Box::new(GraphStore::scan_nodes(&self.0, label_id))
    }

    fn scan_indexed_nodes_borrowed<'a>(
        &'a self,
        label_id: LabelId,
        property: &str,
        value: &hawdb_core::Value,
    ) -> Option<Box<dyn Iterator<Item = &'a NodeRecord> + 'a>> {
        Some(Box::new(GraphStore::seek_nodes_by_property(
            &self.0, label_id, property, value,
        )))
    }

    fn node_count_for_label(&self, label_id: Option<LabelId>) -> usize {
        GraphStore::node_count_for_label(&self.0, label_id)
    }

    fn visit_indexed_projected_nodes_by_property_admitted(
        &self,
        label_id: LabelId,
        property: &str,
        values: &[hawdb_core::Value],
        properties: &BTreeSet<String>,
        admit: &mut hawdb_storage::read_view::GraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<Option<ScanControl>> {
        GraphStore::visit_indexed_projected_nodes_by_property_admitted(
            &self.0,
            label_id,
            property,
            values,
            properties,
            admit,
            &mut |node| consumer(node).map(to_store_control),
        )
        .map(|control| control.map(to_execution_control))
    }

    fn relationship_count_for_type(&self, rel_type: Option<RelTypeId>) -> usize {
        GraphStore::relationship_count_for_type(&self.0, rel_type)
    }

    fn visit_nodes_owned(
        &self,
        label_id: Option<LabelId>,
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::try_visit_nodes_owned(&self.0, label_id, |node| {
            consumer(node).map(to_store_control)
        })
        .map(to_execution_control)
    }

    fn visit_relationships_with_allocation(
        &self,
        rel_type: Option<RelTypeId>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_relationships_with_allocation(&self.0, rel_type, admit, &mut |record| {
            consumer(record).map(to_store_control)
        })
        .map(to_execution_control)
    }

    fn visit_projected_relationships_with_lease(
        &self,
        rel_type: Option<RelTypeId>,
        required_properties: &BTreeSet<String>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<hawdb_executor::QueryMemoryLease>>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_projected_relationships_with_permit(
            &self.0,
            rel_type,
            required_properties,
            task_context,
            admit,
            &mut |record, _lease| consumer(record).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_nodes_with_allocation(
        &self,
        label_id: Option<LabelId>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage::read_view::AdmittedNodeRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_nodes_with_allocation(&self.0, label_id, admit, &mut |node| {
            consumer(node).map(to_store_control)
        })
        .map(to_execution_control)
    }

    fn visit_nodes_by_access_with_allocation(
        &self,
        label_id: LabelId,
        access: &NodeProjectionAccess,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage::read_view::AdmittedNodeRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_nodes_by_access_with_allocation(
            &self.0,
            label_id,
            access,
            admit,
            &mut |node| consumer(node).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_projected_nodes_admitted(
        &self,
        label_id: Option<LabelId>,
        properties: &BTreeSet<String>,
        admit: &mut hawdb_storage::read_view::GraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_projected_nodes_admitted(
            &self.0,
            label_id,
            properties,
            admit,
            &mut |node| consumer(node).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_projected_nodes_with_allocation(
        &self,
        label_id: Option<LabelId>,
        properties: &BTreeSet<String>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage::read_view::AdmittedProjectedNode,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_projected_nodes_with_allocation(
            &self.0,
            label_id,
            properties,
            admit,
            &mut |node| consumer(node).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_projected_nodes_with_lease(
        &self,
        label_id: Option<LabelId>,
        properties: &BTreeSet<String>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<hawdb_executor::QueryMemoryLease>>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_projected_nodes_with_permit(
            &self.0,
            label_id,
            properties,
            task_context,
            admit,
            &mut |node, _lease| consumer(node).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_projected_node_refs_with_lease(
        &self,
        label_id: Option<LabelId>,
        properties: &BTreeSet<String>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<hawdb_executor::QueryMemoryLease>>,
        consumer: &mut dyn FnMut(
            hawdb_storage::read_view::ProjectedNodeRef<'_>,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_projected_node_refs_with_permit(
            &self.0,
            label_id,
            properties,
            task_context,
            admit,
            &mut |node, _lease| consumer(node).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_projected_nodes_by_access_admitted(
        &self,
        label_id: LabelId,
        access: &NodeProjectionAccess,
        properties: &BTreeSet<String>,
        admit: &mut hawdb_storage::read_view::GraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_projected_nodes_by_access_admitted(
            &self.0,
            label_id,
            access,
            properties,
            admit,
            &mut |node| consumer(node).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_projected_nodes_by_property_admitted(
        &self,
        label_id: LabelId,
        property: &str,
        values: &[hawdb_core::Value],
        properties: &BTreeSet<String>,
        admit: &mut hawdb_storage::read_view::GraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_projected_nodes_by_property_admitted(
            &self.0,
            label_id,
            property,
            values,
            properties,
            admit,
            &mut |node| consumer(node).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_projected_nodes_owned(
        &self,
        label_id: Option<LabelId>,
        required_properties: &BTreeSet<String>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut consumer_error = None;
        let control = GraphStore::visit_projected_nodes_owned(
            &self.0,
            label_id,
            required_properties,
            |node| match consumer(node) {
                Ok(control) => to_store_control(control),
                Err(error) => {
                    consumer_error = Some(error);
                    GraphScanControl::Stop
                }
            },
        )?;
        match consumer_error {
            Some(error) => Err(error),
            None => Ok(to_execution_control(control)),
        }
    }

    fn visit_projected_nodes_by_access_owned(
        &self,
        label_id: LabelId,
        access: &NodeProjectionAccess,
        required_properties: &BTreeSet<String>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut consumer_error = None;
        let control = GraphStore::visit_projected_nodes_by_access_owned(
            &self.0,
            label_id,
            access,
            required_properties,
            |node| match consumer(node) {
                Ok(control) => to_store_control(control),
                Err(error) => {
                    consumer_error = Some(error);
                    GraphScanControl::Stop
                }
            },
        )?;
        match consumer_error {
            Some(error) => Err(error),
            None => Ok(to_execution_control(control)),
        }
    }

    fn visit_projected_nodes_by_property_owned(
        &self,
        label_id: LabelId,
        property: &str,
        values: &[hawdb_core::Value],
        required_properties: &BTreeSet<String>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut consumer_error = None;
        let control = GraphStore::visit_projected_nodes_by_property_owned(
            &self.0,
            label_id,
            property,
            values,
            required_properties,
            |node| match consumer(node) {
                Ok(control) => to_store_control(control),
                Err(error) => {
                    consumer_error = Some(error);
                    GraphScanControl::Stop
                }
            },
        )?;
        match consumer_error {
            Some(error) => Err(error),
            None => Ok(to_execution_control(control)),
        }
    }

    fn visit_nodes_by_property_owned(
        &self,
        label_id: LabelId,
        property: &str,
        values: &[hawdb_core::Value],
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        let mut consumer_error = None;
        let control = GraphStore::visit_nodes_by_property_owned(
            &self.0,
            label_id,
            property,
            values,
            |node| match consumer(node) {
                Ok(control) => to_store_control(control),
                Err(error) => {
                    consumer_error = Some(error);
                    GraphScanControl::Stop
                }
            },
        )?;
        match consumer_error {
            Some(error) => Err(error),
            None => Ok(to_execution_control(control)),
        }
    }

    fn visit_nodes_by_composite_property_owned(
        &self,
        label_id: LabelId,
        predicates: &[(String, hawdb_core::Value)],
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        adapt_node_consumer(consumer, |consumer| {
            GraphStore::visit_nodes_by_composite_property_owned(
                &self.0, label_id, predicates, consumer,
            )
        })
    }

    fn visit_nodes_by_composite_range_owned(
        &self,
        label_id: LabelId,
        seek: &hawdb_plan_cypher::CompositeRangeSeek,
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        adapt_node_consumer(consumer, |consumer| {
            GraphStore::visit_nodes_by_composite_range_owned(&self.0, label_id, seek, consumer)
        })
    }

    fn visit_nodes_by_property_range_owned(
        &self,
        label_id: LabelId,
        property: &str,
        lower: Option<&(hawdb_core::Value, bool)>,
        upper: Option<&(hawdb_core::Value, bool)>,
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        adapt_node_consumer(consumer, |consumer| {
            GraphStore::visit_nodes_by_property_range_owned(
                &self.0, label_id, property, lower, upper, consumer,
            )
        })
    }

    fn visit_nodes_by_full_text_property_owned(
        &self,
        label_id: LabelId,
        property: &str,
        query: &str,
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        adapt_node_consumer(consumer, |consumer| {
            GraphStore::visit_nodes_by_full_text_property_owned(
                &self.0, label_id, property, query, consumer,
            )
        })
    }

    fn projected_graph_definition(
        &self,
        name: &str,
    ) -> Option<hawdb_storage::projection::ProjectedGraphDefinition> {
        GraphStore::projected_graph_definition(&self.0, name).cloned()
    }

    fn visit_source_scan_candidates(
        &self,
        predicate: &hawdb_storage::scan::ScanPredicate,
        limits: SourceScanReadLimits,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        consumer: &mut dyn FnMut(SourceScanCandidateRow) -> Result<ScanControl>,
    ) -> Result<SourceScanCandidateVisit> {
        let mut consumer_error = None;
        let visit = GraphStore::visit_published_source_scan_candidates_bounded(
            &self.0,
            predicate,
            hawdb_storage::store::SourceScanCandidateLimits::bounded(
                limits.io_depth,
                limits.max_coalesced_bytes,
                limits.max_wave_bytes,
                limits.max_live_candidate_bytes,
            ),
            task_context,
            &mut |row| match consumer(SourceScanCandidateRow {
                node_id: row.node_id,
                properties: row.properties,
            }) {
                Ok(control) => Ok(to_store_control(control)),
                Err(error) => {
                    consumer_error = Some(error);
                    Ok(hawdb_storage::store::GraphScanControl::Stop)
                }
            },
        )?;
        if let Some(error) = consumer_error {
            return Err(error);
        }
        Ok(match visit {
            hawdb_storage::store::SourceScanCandidateVisit::Rows {
                graph_epoch,
                skipped_segment_count,
                report,
                candidate_count,
            } => SourceScanCandidateVisit::Rows {
                graph_epoch,
                skipped_segment_count,
                report,
                candidate_count,
            },
            hawdb_storage::store::SourceScanCandidateVisit::Fallback(reason) => {
                SourceScanCandidateVisit::Fallback(reason)
            }
        })
    }

    fn visit_adjacent_relationships_owned(
        &self,
        node_id: NodeId,
        rel_type: Option<RelTypeId>,
        direction: AdjacencyDirection,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::try_visit_adjacent_relationships_owned(
            &self.0,
            node_id,
            rel_type,
            direction,
            |relationship| consumer(relationship).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_ordered_adjacent_relationships_owned(
        &self,
        node_id: NodeId,
        rel_type: Option<RelTypeId>,
        direction: AdjacencyDirection,
        memory: AdjacencyReadMemory<'_>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphExecutionRead::visit_ordered_adjacent_relationships_with_allocation(
            self,
            node_id,
            rel_type,
            direction,
            memory,
            &mut hawdb_storage::read_view::ControlledGraphReadAllocator::new(
                &mut |bytes| memory.admit_node(bytes, 0, None).map(Some),
                None,
            ),
            &mut |relationship| {
                let (relationship, _allocation) = relationship.into_parts();
                consumer(relationship)
            },
        )
    }

    fn visit_ordered_adjacent_relationships_with_allocation(
        &self,
        node_id: NodeId,
        rel_type: Option<RelTypeId>,
        direction: AdjacencyDirection,
        memory: AdjacencyReadMemory<'_>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_ordered_adjacent_relationships_with_allocation(
            &self.0,
            node_id,
            rel_type,
            direction,
            memory.budget_bytes,
            admit,
            |relationship| consumer(relationship).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_ordered_adjacent_relationships_with_lease(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        memory: AdjacencyReadMemory<'_>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<hawdb_executor::store::ScopedNodeLease>>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        if !self
            .0
            .supports_resident_typed_relationship_permits(adjacency.1)
        {
            let mut fallback_admit = |bytes| memory.admit_node(bytes, 0, task_context).map(Some);
            let mut allocator = hawdb_storage::read_view::ControlledGraphReadAllocator::new(
                &mut fallback_admit,
                task_context,
            );
            return GraphStore::visit_ordered_adjacent_relationships_with_allocation(
                &self.0,
                adjacency.0,
                adjacency.1,
                adjacency.2,
                memory.budget_bytes,
                &mut allocator,
                |admitted| {
                    let (relationship, _allocation) = admitted.into_parts();
                    consumer(relationship).map(to_store_control)
                },
            )
            .map(to_execution_control);
        }
        GraphStore::visit_ordered_adjacent_relationships_with_permit(
            &self.0,
            adjacency,
            memory.budget_bytes,
            task_context,
            admit,
            &mut |relationship| consumer(relationship).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_filtered_ordered_relationships_with_lease(
        &self,
        read: hawdb_executor::store::FilteredOrderedRelationshipRead<'_>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<hawdb_executor::store::ScopedNodeLease>>,
        admit_retained: &mut dyn FnMut(
            usize,
        )
            -> Result<Option<hawdb_executor::store::ScopedNodeLease>>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<hawdb_storage::scan::ScanPruningReport>)> {
        if !self
            .0
            .supports_resident_typed_relationship_permits(read.adjacency.1)
        {
            let mut fallback_admit =
                |bytes| read.memory.admit_node(bytes, 0, task_context).map(Some);
            let mut allocator = hawdb_storage::read_view::ControlledGraphReadAllocator::new(
                &mut fallback_admit,
                task_context,
            );
            let emit = |admitted: hawdb_storage::read_view::AdmittedRelationshipRecord| {
                let (relationship, _allocation) = admitted.into_parts();
                consumer(relationship).map(to_store_control)
            };
            let result = if let Some(required_properties) = read.required_properties {
                GraphStore::visit_filtered_ordered_relationships_projected_with_allocation(
                    &self.0,
                    read.adjacency,
                    read.filter,
                    required_properties,
                    read.memory.budget_bytes,
                    &mut allocator,
                    emit,
                )
            } else {
                GraphStore::visit_filtered_ordered_relationships_with_allocation(
                    &self.0,
                    read.adjacency,
                    read.filter,
                    read.memory.budget_bytes,
                    &mut allocator,
                    emit,
                )
            };
            return result.map(|(control, report)| (to_execution_control(control), report));
        }
        GraphStore::visit_filtered_ordered_relationships_with_permit(
            &self.0,
            hawdb_storage::store::FilteredOrderedRelationshipRead {
                selection: read.adjacency,
                filter: read.filter,
                required_properties: read.required_properties,
                memory_budget_bytes: read.memory.budget_bytes,
            },
            task_context,
            admit,
            admit_retained,
            &mut |relationship| consumer(relationship).map(to_store_control),
        )
        .map(|(control, report)| (to_execution_control(control), report))
    }

    fn visit_ordered_projected_relationships_with_allocation(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        required_properties: &BTreeSet<String>,
        memory: AdjacencyReadMemory<'_>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_ordered_projected_relationships_with_allocation(
            &self.0,
            adjacency,
            required_properties,
            memory.budget_bytes,
            admit,
            |relationship| consumer(relationship).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_ordered_projected_relationships_with_lease(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        required_properties: &BTreeSet<String>,
        memory: AdjacencyReadMemory<'_>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<hawdb_executor::store::ScopedNodeLease>>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        if !self
            .0
            .supports_resident_typed_relationship_permits(adjacency.1)
        {
            let mut fallback_admit = |bytes| memory.admit_node(bytes, 0, task_context).map(Some);
            let mut allocator = hawdb_storage::read_view::ControlledGraphReadAllocator::new(
                &mut fallback_admit,
                task_context,
            );
            return GraphStore::visit_ordered_projected_relationships_with_allocation(
                &self.0,
                adjacency,
                required_properties,
                memory.budget_bytes,
                &mut allocator,
                |admitted| {
                    let (relationship, _allocation) = admitted.into_parts();
                    consumer(relationship).map(to_store_control)
                },
            )
            .map(to_execution_control);
        }
        GraphStore::visit_ordered_projected_relationships_with_permit(
            &self.0,
            adjacency,
            required_properties,
            memory.budget_bytes,
            task_context,
            admit,
            &mut |relationship| consumer(relationship).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_ordered_projected_relationships_filtered_with_lease(
        &self,
        read: hawdb_executor::store::OrderedProjectedRelationshipRead<'_>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<hawdb_executor::store::ScopedNodeLease>>,
        filter: &mut dyn FnMut(&RelRecord) -> Result<bool>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        if !self
            .0
            .supports_resident_typed_relationship_permits(read.adjacency.1)
        {
            let mut fallback_admit =
                |bytes| read.memory.admit_node(bytes, 0, task_context).map(Some);
            let mut allocator = hawdb_storage::read_view::ControlledGraphReadAllocator::new(
                &mut fallback_admit,
                task_context,
            );
            return GraphStore::visit_ordered_projected_relationships_with_allocation(
                &self.0,
                read.adjacency,
                read.required_properties,
                read.memory.budget_bytes,
                &mut allocator,
                |admitted| {
                    let (record, _allocation) = admitted.into_parts();
                    if !filter(&record)? {
                        return Ok(GraphScanControl::Continue);
                    }
                    consumer(record).map(to_store_control)
                },
            )
            .map(to_execution_control);
        }
        GraphStore::visit_ordered_projected_relationships_filtered_with_permit(
            &self.0,
            hawdb_storage::store::OrderedProjectedRelationshipRead {
                selection: read.adjacency,
                required_properties: read.required_properties,
                memory_budget_bytes: read.memory.budget_bytes,
            },
            task_context,
            admit,
            filter,
            &mut |relationship| consumer(relationship).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_ordered_adjacency_entries_with_allocation(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        memory: AdjacencyReadMemory<'_>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(OrderedAdjacencyEntry) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::visit_ordered_adjacency_entries_with_allocation(
            &self.0,
            adjacency,
            memory.budget_bytes,
            admit,
            |entry| consumer(entry).map(to_store_control),
        )
        .map(to_execution_control)
    }

    fn visit_filtered_ordered_relationships_with_allocation(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        filter: &PropertyFilter,
        memory: AdjacencyReadMemory<'_>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<hawdb_storage::scan::ScanPruningReport>)> {
        GraphStore::visit_filtered_ordered_relationships_with_allocation(
            &self.0,
            adjacency,
            filter,
            memory.budget_bytes,
            admit,
            |row| consumer(row).map(to_store_control),
        )
        .map(|(control, report)| (to_execution_control(control), report))
    }

    fn visit_filtered_ordered_relationships_projected_with_allocation(
        &self,
        adjacency: (NodeId, Option<RelTypeId>, AdjacencyDirection),
        filter: &PropertyFilter,
        required_properties: &BTreeSet<String>,
        memory: AdjacencyReadMemory<'_>,
        admit: &mut hawdb_storage::read_view::ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(
            hawdb_storage::read_view::AdmittedRelationshipRecord,
        ) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<hawdb_storage::scan::ScanPruningReport>)> {
        GraphStore::visit_filtered_ordered_relationships_projected_with_allocation(
            &self.0,
            adjacency,
            filter,
            required_properties,
            memory.budget_bytes,
            admit,
            |row| consumer(row).map(to_store_control),
        )
        .map(|(control, report)| (to_execution_control(control), report))
    }

    fn visit_adjacent_relationships_with_filter_owned(
        &self,
        node_id: NodeId,
        rel_type: Option<RelTypeId>,
        direction: AdjacencyDirection,
        filter: &PropertyFilter,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<hawdb_storage::scan::ScanPruningReport>)> {
        let mut consumer_error = None;
        let (control, report) = GraphStore::visit_adjacent_relationships_with_filter_owned(
            &self.0,
            node_id,
            rel_type,
            direction,
            filter,
            |relationship| match consumer(relationship) {
                Ok(control) => to_store_control(control),
                Err(error) => {
                    consumer_error = Some(error);
                    GraphScanControl::Stop
                }
            },
        )?;
        match consumer_error {
            Some(error) => Err(error),
            None => Ok((to_execution_control(control), report)),
        }
    }

    fn visit_ordered_adjacent_relationships_with_filter_owned(
        &self,
        node_id: NodeId,
        rel_type: Option<RelTypeId>,
        direction: AdjacencyDirection,
        filter: &PropertyFilter,
        memory: AdjacencyReadMemory<'_>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<hawdb_storage::scan::ScanPruningReport>)> {
        GraphStore::visit_filtered_ordered_relationships_with_allocation(
            &self.0,
            (node_id, rel_type, direction),
            filter,
            memory.budget_bytes,
            &mut hawdb_storage::read_view::ControlledGraphReadAllocator::new(
                &mut |bytes| memory.admit_node(bytes, 0, None).map(Some),
                None,
            ),
            |row| {
                let (relationship, _allocation) = row.into_parts();
                consumer(relationship).map(to_store_control)
            },
        )
        .map(|(control, report)| (to_execution_control(control), report))
    }

    fn visit_relationships_owned(
        &self,
        rel_type: Option<RelTypeId>,
        consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        GraphStore::try_visit_relationships_owned(&self.0, rel_type, |relationship| {
            consumer(relationship).map(to_store_control)
        })
        .map(to_execution_control)
    }

    fn scan_relationships_with_filter_pruning<'a>(
        &'a self,
        rel_type: Option<RelTypeId>,
        filter: Option<&PropertyFilter>,
    ) -> Result<PrunedRelationshipScan<'a>> {
        let scan = GraphStore::scan_relationships_with_filter_pruning(&self.0, rel_type, filter);
        Ok(PrunedRelationshipScan {
            relationships: Box::new(scan.relationships.into_iter().cloned()),
            report: scan.report,
        })
    }

    fn scan_nodes_with_filter_pruning<'a>(
        &'a self,
        catalog: &Catalog,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
    ) -> Result<PrunedNodeScan<'a>> {
        let scan = GraphStore::scan_nodes_with_filter_pruning(&self.0, catalog, label_id, filter);
        Ok(PrunedNodeScan {
            nodes: Box::new(scan.nodes.into_iter().map(std::borrow::Cow::Borrowed)),
            report: scan.report,
        })
    }

    fn scan_nodes_with_filter_pruning_admitted<'a>(
        &'a self,
        catalog: &Catalog,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
        admit: &mut dyn FnMut(
            usize,
        )
            -> Result<Box<dyn hawdb_storage::read_view::GraphReadAllocation>>,
    ) -> Result<PrunedNodeScan<'a>> {
        let (scan, allocation) = GraphStore::scan_nodes_with_filter_pruning_admitted(
            &self.0, catalog, label_id, filter, admit,
        )?;
        Ok(PrunedNodeScan {
            nodes: Box::new(scan.nodes.into_iter().map(move |node| {
                let _retained_allocation = &allocation;
                std::borrow::Cow::Borrowed(node)
            })),
            report: scan.report,
        })
    }

    fn scan_shared_nodes_with_filter_pruning_admitted<'a>(
        &'a self,
        catalog: &Catalog,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
        admit: &mut dyn FnMut(
            usize,
        )
            -> Result<Box<dyn hawdb_storage::read_view::GraphReadAllocation>>,
    ) -> Result<Option<hawdb_executor::store::SharedPrunedNodeScan<'a>>> {
        let (scan, allocation) = GraphStore::scan_shared_nodes_with_filter_pruning_admitted(
            &self.0, catalog, label_id, filter, admit,
        )?;
        Ok(Some(hawdb_executor::store::SharedPrunedNodeScan {
            nodes: Box::new(scan.nodes.into_iter().map(move |segment| {
                let _retained_allocation = &allocation;
                segment.to_shared_node_record()
            })),
            report: scan.report,
        }))
    }
}

impl<S: std::ops::DerefMut<Target = GraphStore>> GraphExecutionWrite
    for GraphStoreExecutionAdapter<S>
{
    fn commit_mutation_with_limits(
        &mut self,
        catalog: &mut Catalog,
        mutation: GraphMutation,
        limits: MutationLimits,
    ) -> Result<GraphMutationOutcome> {
        let summary =
            GraphStore::commit_mutation_with_limits(&mut self.0, catalog, mutation, limits)?;
        Ok(GraphMutationOutcome {
            rows: summary.rows,
            counters: summary.counters,
        })
    }

    fn commit_mutations_with_limits(
        &mut self,
        catalog: &mut Catalog,
        mutations: Vec<GraphMutation>,
        limits: MutationLimits,
    ) -> Result<GraphMutationOutcome> {
        let summary =
            GraphStore::commit_mutations_with_limits(&mut self.0, catalog, mutations, limits)?;
        Ok(GraphMutationOutcome {
            rows: summary.rows,
            counters: summary.counters,
        })
    }

    fn set_node_properties_by_ids_with_limits(
        &mut self,
        catalog: &mut Catalog,
        ids: &[NodeId],
        assignments: &[NodeSetAssignment],
        limits: MutationLimits,
    ) -> Result<hawdb_core::QueryCounters> {
        GraphStore::set_node_properties_by_ids_counted(
            &mut self.0,
            catalog,
            ids,
            assignments,
            limits,
        )
    }

    fn delete_node_ids_with_limits(
        &mut self,
        catalog: &mut Catalog,
        ids: &[NodeId],
        detach: bool,
        limits: MutationLimits,
    ) -> Result<hawdb_core::QueryCounters> {
        GraphStore::delete_node_ids_counted(&mut self.0, catalog, ids, detach, limits)
    }

    fn commit_mutations_with_output(
        &mut self,
        catalog: &mut Catalog,
        mutations: Vec<GraphMutation>,
        limits: MutationLimits,
        project: &mut hawdb_executor::store::MutationOutputProjector<'_>,
    ) -> Result<(Vec<hawdb_executor::Row>, hawdb_core::QueryCounters)> {
        let mut transaction = self.0.begin_mutation_transaction(catalog);
        let summary = transaction.stage_mutations_without_commit_rows(mutations, limits)?;
        let outcome = GraphMutationOutcome {
            rows: summary.rows,
            counters: summary.counters,
        };
        let before = GraphStoreExecutionAdapter(&*self.0);
        let after = GraphStoreExecutionAdapter(transaction.store());
        let rows = project(
            transaction.catalog(),
            hawdb_executor::store::MutationReturnStores {
                before: &before,
                after: &after,
            },
            &outcome,
        )?;
        self.0.commit_mutation_transaction_and_relational(
            catalog,
            transaction,
            hawdb_storage::relational::RelationalTransaction::default(),
            limits,
        )?;
        Ok((rows, summary.counters))
    }

    fn commit_mutation_with_output(
        &mut self,
        catalog: &mut Catalog,
        mutation: GraphMutation,
        limits: MutationLimits,
        project: &mut hawdb_executor::store::MutationOutputProjector<'_>,
    ) -> Result<(Vec<hawdb_executor::Row>, hawdb_core::QueryCounters)> {
        self.commit_mutations_with_output(catalog, vec![mutation], limits, project)
    }
}

#[cfg(test)]
mod node_lease_tests {
    use super::GraphStoreExecutionAdapter;
    use hawdb_core::schema::Catalog;
    use hawdb_core::{RelationshipDirection, Value};
    use hawdb_executor::observer::NoopExecutionObserver;
    use hawdb_executor::store::{
        AdjacencyReadMemory, GraphExecutionRead, ScanControl, ScopedNodeRead,
    };
    use hawdb_executor::traversal::{
        visit_one_hop_relationships_with_budget, OneHopRelationshipSpec,
    };
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
    use hawdb_storage::store::GraphStore;
    use std::collections::BTreeMap;
    use std::num::NonZeroUsize;

    #[test]
    fn storage_adapter_node_with_lease_holds_ledger_charge_through_consumer() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let source = store
            .create_node(
                &mut catalog,
                "Person",
                BTreeMap::from([("name".to_string(), Value::String("alice".into()))]),
            )
            .unwrap();
        let target = store
            .create_node(
                &mut catalog,
                "Person",
                BTreeMap::from([("name".to_string(), Value::String("bob".into()))]),
            )
            .unwrap();
        store
            .create_relationship(&mut catalog, source, target, "KNOWS", BTreeMap::new())
            .unwrap();
        let person_label = catalog.label_id("Person").unwrap();
        let knows_type = catalog.rel_type_id("KNOWS").unwrap();
        let adapter = GraphStoreExecutionAdapter(&store);

        // Measure the exact full-node charge for target.
        let probe_budget = NonZeroUsize::new(64 * 1024).unwrap();
        let probe_ledger = QueryMemoryLedger::new(probe_budget);
        let probe_account =
            probe_ledger.account(QueryMemoryClass::ExternalRead, "probe", probe_budget);
        let probe_mem = AdjacencyReadMemory {
            budget_bytes: probe_budget.get(),
            account: Some(&probe_account),
        };
        let mut target_bytes = 0usize;
        match adapter
            .node_with_lease(target, Some(&[person_label]), None, &mut |bytes| {
                target_bytes = bytes;
                probe_mem.admit_scoped_node_lease(bytes, 0, None).map(Some)
            })
            .unwrap()
        {
            ScopedNodeRead::Node(node, _lease) => {
                assert_eq!(node.id, target);
                assert_eq!(probe_ledger.snapshot().used_bytes, target_bytes);
            }
            other => panic!("expected target node, got {other:?}"),
        }
        assert!(target_bytes > 0);
        assert_eq!(probe_ledger.snapshot().used_bytes, 0);

        // Direct storage adapter read: tight budget leaves 16 bytes free while node is live,
        // so a nested 32-byte allocation fails closed inside the consumer on all outcomes.
        let direct_budget = NonZeroUsize::new(target_bytes + 16).unwrap();
        let ledger = QueryMemoryLedger::new(direct_budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "direct", direct_budget);
        let mem = AdjacencyReadMemory {
            budget_bytes: direct_budget.get(),
            account: Some(&account),
        };
        let consume_direct = |consumer: &mut dyn FnMut(
            hawdb_storage::NodeRecord,
        )
            -> hawdb_core::Result<ScanControl>| {
            match adapter.node_with_lease(target, Some(&[person_label]), None, &mut |bytes| {
                mem.admit_scoped_node_lease(bytes, 0, None).map(Some)
            })? {
                ScopedNodeRead::Node(node, _lease) => consumer(node),
                ScopedNodeRead::Missing => Ok(ScanControl::Continue),
                ScopedNodeRead::Stopped => Ok(ScanControl::Stop),
            }
        };

        // 1. Success
        assert_eq!(
            consume_direct(&mut |node| {
                assert_eq!(node.id, target);
                assert_eq!(ledger.snapshot().used_bytes, target_bytes);
                assert!(account.reserve(32).is_err());
                let nested = account.reserve(16).unwrap();
                assert_eq!(ledger.snapshot().used_bytes, direct_budget.get());
                drop(nested);
                Ok(ScanControl::Continue)
            })
            .unwrap(),
            ScanControl::Continue,
        );
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 2. Early stop
        assert_eq!(
            consume_direct(&mut |_| {
                assert_eq!(ledger.snapshot().used_bytes, target_bytes);
                assert!(account.reserve(32).is_err());
                Ok(ScanControl::Stop)
            })
            .unwrap(),
            ScanControl::Stop,
        );
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 3. Consumer error
        assert!(consume_direct(&mut |_| {
            assert_eq!(ledger.snapshot().used_bytes, target_bytes);
            assert!(account.reserve(32).is_err());
            Err(hawdb_core::HawDBError::Execution("consumer failed".into()))
        })
        .is_err());
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // End-to-end one-hop traversal on the storage reader (visit_one_hop_relationships_selected):
        // verify both the full-node charge and relationship charge stay live inside the consumer
        // and release cleanly to 0 after success, early stop, and consumer error.
        let mut live_in_traversal = 0usize;
        let empty_rel_props = BTreeMap::new();
        let spec = OneHopRelationshipSpec {
            source,
            rel_type_id: Some(knows_type),
            direction: RelationshipDirection::Outgoing,
            rel_properties: &empty_rel_props,
            relationship_scan_filter: None,
            target_label_ids: Some(&[person_label]),
        };
        visit_one_hop_relationships_with_budget(
            &adapter,
            spec,
            probe_mem,
            &NoopExecutionObserver,
            &mut |_rel, node| {
                assert_eq!(node.id, target);
                live_in_traversal = probe_ledger.snapshot().used_bytes;
                assert!(live_in_traversal >= target_bytes);
                Ok(ScanControl::Continue)
            },
        )
        .unwrap();
        assert_eq!(probe_ledger.snapshot().used_bytes, 0);

        let trav_budget = NonZeroUsize::new(live_in_traversal + 16).unwrap();
        let trav_ledger = QueryMemoryLedger::new(trav_budget);
        let trav_account =
            trav_ledger.account(QueryMemoryClass::ExternalRead, "traversal", trav_budget);
        let trav_mem = AdjacencyReadMemory {
            budget_bytes: probe_budget.get(),
            account: Some(&trav_account),
        };

        // 1. Traversal success
        assert_eq!(
            visit_one_hop_relationships_with_budget(
                &adapter,
                spec,
                trav_mem,
                &NoopExecutionObserver,
                &mut |_rel, node| {
                    assert_eq!(node.id, target);
                    assert_eq!(trav_ledger.snapshot().used_bytes, live_in_traversal);
                    assert!(trav_account.reserve(32).is_err());
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap(),
            ScanControl::Continue,
        );
        assert_eq!(trav_ledger.snapshot().used_bytes, 0);

        // 2. Traversal early stop
        assert_eq!(
            visit_one_hop_relationships_with_budget(
                &adapter,
                spec,
                trav_mem,
                &NoopExecutionObserver,
                &mut |_rel, _| {
                    assert_eq!(trav_ledger.snapshot().used_bytes, live_in_traversal);
                    assert!(trav_account.reserve(32).is_err());
                    Ok(ScanControl::Stop)
                },
            )
            .unwrap(),
            ScanControl::Stop,
        );
        assert_eq!(trav_ledger.snapshot().used_bytes, 0);

        // 3. Traversal consumer error
        assert!(visit_one_hop_relationships_with_budget(
            &adapter,
            spec,
            trav_mem,
            &NoopExecutionObserver,
            &mut |_rel, _| {
                assert_eq!(trav_ledger.snapshot().used_bytes, live_in_traversal);
                assert!(trav_account.reserve(32).is_err());
                Err(hawdb_core::HawDBError::Execution(
                    "traversal consumer failed".into(),
                ))
            },
        )
        .is_err());
        assert_eq!(trav_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn storage_adapter_projected_relationships_with_lease_holds_charge_and_enforces_limits() {
        use super::AdjacencyDirection;
        use hawdb_core::RuntimeTaskContext;
        use std::collections::BTreeSet;
        use std::panic::{catch_unwind, AssertUnwindSafe};

        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let source = store
            .create_node(&mut catalog, "Person", BTreeMap::new())
            .unwrap();
        let target_a = store
            .create_node(&mut catalog, "Organisation", BTreeMap::new())
            .unwrap();
        let target_b = store
            .create_node(&mut catalog, "Organisation", BTreeMap::new())
            .unwrap();
        store
            .create_relationship(
                &mut catalog,
                source,
                target_a,
                "WORK_AT",
                BTreeMap::from([
                    ("year".to_string(), Value::Int(2020)),
                    ("note".to_string(), Value::String("dropped".into())),
                ]),
            )
            .unwrap();
        store
            .create_relationship(
                &mut catalog,
                source,
                target_b,
                "WORK_AT",
                BTreeMap::from([
                    ("year".to_string(), Value::Int(2021)),
                    ("note".to_string(), Value::String("also-dropped".into())),
                ]),
            )
            .unwrap();
        let work_at = catalog.rel_type_id("WORK_AT").unwrap();
        let required = BTreeSet::from(["year".to_string()]);
        let adapter = GraphStoreExecutionAdapter(&store);

        let probe_budget = NonZeroUsize::new(64 * 1024).unwrap();
        let probe_ledger = QueryMemoryLedger::new(probe_budget);
        let probe_account =
            probe_ledger.account(QueryMemoryClass::ExternalRead, "probe", probe_budget);
        let probe_mem = AdjacencyReadMemory {
            budget_bytes: probe_budget.get(),
            account: Some(&probe_account),
        };
        let rel_bytes = std::cell::Cell::new(0usize);
        let mut seen = Vec::new();
        adapter
            .visit_ordered_projected_relationships_with_lease(
                (source, Some(work_at), AdjacencyDirection::Outgoing),
                &required,
                probe_mem,
                None,
                &mut |bytes| {
                    rel_bytes.set(bytes);
                    probe_mem.admit_scoped_node_lease(bytes, 0, None).map(Some)
                },
                &mut |record| {
                    assert_eq!(probe_ledger.snapshot().used_bytes, rel_bytes.get());
                    assert_eq!(record.properties.len(), 1);
                    assert!(record.properties.contains_key("year"));
                    seen.push(record.target);
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap();
        let rel_bytes = rel_bytes.get();
        assert_eq!(seen, vec![target_a, target_b]);
        assert!(rel_bytes > 0);
        assert_eq!(probe_ledger.snapshot().used_bytes, 0);

        let tight_budget = NonZeroUsize::new(rel_bytes + 16).unwrap();
        let ledger = QueryMemoryLedger::new(tight_budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "tight", tight_budget);
        let mem = AdjacencyReadMemory {
            budget_bytes: tight_budget.get(),
            account: Some(&account),
        };

        // 1. Continue, Stop, Err, and panic all hold the charge during consumer and release to 0.
        let mut count = 0usize;
        assert_eq!(
            adapter
                .visit_ordered_projected_relationships_with_lease(
                    (source, Some(work_at), AdjacencyDirection::Outgoing),
                    &required,
                    mem,
                    None,
                    &mut |bytes| mem.admit_scoped_node_lease(bytes, 0, None).map(Some),
                    &mut |_| {
                        count += 1;
                        assert_eq!(ledger.snapshot().used_bytes, rel_bytes);
                        assert!(account.reserve(32).is_err());
                        let nested = account.reserve(16).unwrap();
                        assert_eq!(ledger.snapshot().used_bytes, tight_budget.get());
                        drop(nested);
                        Ok(ScanControl::Continue)
                    },
                )
                .unwrap(),
            ScanControl::Continue,
        );
        assert_eq!(count, 2);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        count = 0;
        assert_eq!(
            adapter
                .visit_ordered_projected_relationships_with_lease(
                    (source, Some(work_at), AdjacencyDirection::Outgoing),
                    &required,
                    mem,
                    None,
                    &mut |bytes| mem.admit_scoped_node_lease(bytes, 0, None).map(Some),
                    &mut |_| {
                        count += 1;
                        assert_eq!(ledger.snapshot().used_bytes, rel_bytes);
                        assert!(account.reserve(32).is_err());
                        Ok(ScanControl::Stop)
                    },
                )
                .unwrap(),
            ScanControl::Stop,
        );
        assert_eq!(count, 1);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        assert!(adapter
            .visit_ordered_projected_relationships_with_lease(
                (source, Some(work_at), AdjacencyDirection::Outgoing),
                &required,
                mem,
                None,
                &mut |bytes| mem.admit_scoped_node_lease(bytes, 0, None).map(Some),
                &mut |_| {
                    assert_eq!(ledger.snapshot().used_bytes, rel_bytes);
                    assert!(account.reserve(32).is_err());
                    Err(hawdb_core::HawDBError::Execution("rel consumer err".into()))
                },
            )
            .is_err());
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = adapter.visit_ordered_projected_relationships_with_lease(
                (source, Some(work_at), AdjacencyDirection::Outgoing),
                &required,
                mem,
                None,
                &mut |bytes| mem.admit_scoped_node_lease(bytes, 0, None).map(Some),
                &mut |_| {
                    assert_eq!(ledger.snapshot().used_bytes, rel_bytes);
                    panic!("rel consumer panic");
                },
            );
        }));
        assert!(panicked.is_err());
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 2. Admission returning None stops without invoking consumer.
        let mut invoked = false;
        assert_eq!(
            adapter
                .visit_ordered_projected_relationships_with_lease(
                    (source, Some(work_at), AdjacencyDirection::Outgoing),
                    &required,
                    mem,
                    None,
                    &mut |_| Ok(None),
                    &mut |_| {
                        invoked = true;
                        Ok(ScanControl::Continue)
                    },
                )
                .unwrap(),
            ScanControl::Stop,
        );
        assert!(!invoked);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 3. Insufficient permit fails before invoking consumer.
        assert!(adapter
            .visit_ordered_projected_relationships_with_lease(
                (source, Some(work_at), AdjacencyDirection::Outgoing),
                &required,
                mem,
                None,
                &mut |bytes| mem.admit_scoped_node_lease(bytes - 1, 0, None).map(Some),
                &mut |_| {
                    invoked = true;
                    Ok(ScanControl::Continue)
                },
            )
            .is_err());
        assert!(!invoked);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 4. Work limit is charged per adjacency entry on the resident fast path.
        let limited = RuntimeTaskContext::default().with_work_limit(1);
        let mut visited_under_limit = 0usize;
        let limit_err = adapter.visit_ordered_projected_relationships_with_lease(
            (source, Some(work_at), AdjacencyDirection::Outgoing),
            &required,
            probe_mem,
            Some(&limited),
            &mut |bytes| {
                probe_mem
                    .admit_scoped_node_lease(bytes, 0, Some(&limited))
                    .map(Some)
            },
            &mut |_| {
                visited_under_limit += 1;
                Ok(ScanControl::Continue)
            },
        );
        assert!(limit_err.is_err());
        assert_eq!(visited_under_limit, 1);
        assert_eq!(probe_ledger.snapshot().used_bytes, 0);

        // 5. Untyped fallback exercises ControlledGraphReadAllocator and releases cleanly.
        let mut fallback_seen = Vec::new();
        adapter
            .visit_ordered_projected_relationships_with_lease(
                (source, None, AdjacencyDirection::Outgoing),
                &required,
                probe_mem,
                None,
                &mut |bytes| probe_mem.admit_scoped_node_lease(bytes, 0, None).map(Some),
                &mut |record| {
                    assert!(probe_ledger.snapshot().used_bytes >= rel_bytes);
                    assert_eq!(record.properties.len(), 1);
                    fallback_seen.push(record.target);
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(fallback_seen, vec![target_a, target_b]);
        assert_eq!(probe_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn storage_adapter_one_hop_relationships_with_lease_preserves_charges_reports_and_limits() {
        use std::cell::Cell;
        use std::collections::BTreeSet;

        use hawdb_executor::store::{AdjacencyReadMemory, FilteredOrderedRelationshipRead};
        use hawdb_storage::adjacency::AdjacencyDirection;
        use hawdb_storage::mutation::PropertyFilter;

        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let source = store
            .create_node(&mut catalog, "Person", BTreeMap::new())
            .unwrap();
        let target_a = store
            .create_node(&mut catalog, "Person", BTreeMap::new())
            .unwrap();
        let target_b = store
            .create_node(&mut catalog, "Person", BTreeMap::new())
            .unwrap();
        store
            .create_relationship(
                &mut catalog,
                source,
                target_a,
                "KNOWS",
                BTreeMap::from([
                    ("w".to_string(), Value::Int(5)),
                    ("tag".to_string(), Value::String("rare".into())),
                    ("extra".to_string(), Value::String("payload".into())),
                ]),
            )
            .unwrap();
        store
            .create_relationship(
                &mut catalog,
                source,
                target_b,
                "KNOWS",
                BTreeMap::from([
                    ("w".to_string(), Value::Int(12)),
                    ("tag".to_string(), Value::String("common".into())),
                    ("extra".to_string(), Value::String("payload".into())),
                ]),
            )
            .unwrap();
        let knows = catalog.rel_type_id("KNOWS").unwrap();
        let required = BTreeSet::from(["w".to_string()]);
        let adapter = GraphStoreExecutionAdapter(&store);
        let budget = NonZeroUsize::new(64 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "one-hop", budget);
        let mem = AdjacencyReadMemory {
            budget_bytes: budget.get(),
            account: Some(&account),
        };

        // 1. Unfiltered full relationship path holds primary charge and releases cleanly.
        let mut seen_full = Vec::new();
        adapter
            .visit_ordered_adjacent_relationships_with_lease(
                (source, Some(knows), AdjacencyDirection::Outgoing),
                mem,
                None,
                &mut |bytes| mem.admit_scoped_node_lease(bytes, 0, None).map(Some),
                &mut |rel| {
                    assert!(ledger.snapshot().used_bytes > 0);
                    assert!(rel.properties.contains_key("extra"));
                    seen_full.push(rel.target);
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(seen_full, vec![target_a, target_b]);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 2. Filtered + projected index-pruned path invokes retained permit callback and reports pruning.
        let eq_rare = PropertyFilter::Eq {
            property: "tag".into(),
            value: Value::String("rare".into()),
        };
        let retained_calls = Cell::new(0usize);
        let mut seen_pruned = Vec::new();
        let (ctrl, report) = adapter
            .visit_filtered_ordered_relationships_with_lease(
                FilteredOrderedRelationshipRead {
                    adjacency: (source, Some(knows), AdjacencyDirection::Outgoing),
                    filter: &eq_rare,
                    required_properties: Some(&required),
                    memory: mem,
                },
                None,
                &mut |bytes| mem.admit_scoped_node_lease(bytes, 0, None).map(Some),
                &mut |bytes| {
                    retained_calls.set(retained_calls.get() + 1);
                    mem.admit_retained_scoped_node_lease(bytes, 0, None)
                        .map(Some)
                },
                &mut |rel| {
                    assert!(ledger.snapshot().used_bytes > 0);
                    assert!(retained_calls.get() >= 2);
                    assert!(!rel.properties.contains_key("extra"));
                    seen_pruned.push(rel.target);
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(ctrl, ScanControl::Continue);
        assert_eq!(seen_pruned, vec![target_a]);
        assert!(report.is_some_and(|r| r.pruned && r.output_count == 1));
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 3. Budget refusal from admit_scoped_node_lease fails closed with 0 leaked bytes.
        let tiny_budget = NonZeroUsize::new(8).unwrap();
        let tiny_ledger = QueryMemoryLedger::new(tiny_budget);
        let tiny_account = tiny_ledger.account(QueryMemoryClass::ExternalRead, "tiny", tiny_budget);
        let tiny_mem = AdjacencyReadMemory {
            budget_bytes: tiny_budget.get(),
            account: Some(&tiny_account),
        };
        assert!(adapter
            .visit_ordered_adjacent_relationships_with_lease(
                (source, Some(knows), AdjacencyDirection::Outgoing),
                tiny_mem,
                None,
                &mut |bytes| tiny_mem.admit_scoped_node_lease(bytes, 0, None).map(Some),
                &mut |_| Ok(ScanControl::Continue),
            )
            .is_err());
        assert_eq!(tiny_ledger.snapshot().used_bytes, 0);

        // 4. Untyped fallback (rel_type = None) routes through memory.admit_node
        // and preserves ledger lifecycle without hitting ScopedNodeLease::retain_state().
        let mut admit_unused = |_: usize| -> hawdb_core::error::Result<
            Option<hawdb_executor::store::ScopedNodeLease>,
        > {
            panic!("untyped fallback must route through memory.admit_node")
        };
        let mut admit_retained_unused = |_: usize| -> hawdb_core::error::Result<
            Option<hawdb_executor::store::ScopedNodeLease>,
        > {
            panic!("untyped fallback must route through memory.admit_node")
        };
        let mut untyped_seen = Vec::new();
        adapter
            .visit_ordered_adjacent_relationships_with_lease(
                (source, None, AdjacencyDirection::Outgoing),
                mem,
                None,
                &mut admit_unused,
                &mut |rel| {
                    assert!(ledger.snapshot().used_bytes > 0);
                    untyped_seen.push(rel.target);
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(untyped_seen, vec![target_a, target_b]);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        let mut untyped_filtered_seen = Vec::new();
        adapter
            .visit_filtered_ordered_relationships_with_lease(
                FilteredOrderedRelationshipRead {
                    adjacency: (source, None, AdjacencyDirection::Outgoing),
                    filter: &eq_rare,
                    required_properties: Some(&required),
                    memory: mem,
                },
                None,
                &mut admit_unused,
                &mut admit_retained_unused,
                &mut |rel| {
                    assert!(ledger.snapshot().used_bytes > 0);
                    assert!(!rel.properties.contains_key("extra"));
                    untyped_filtered_seen.push(rel.target);
                    Ok(ScanControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(untyped_filtered_seen, vec![target_a]);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}
