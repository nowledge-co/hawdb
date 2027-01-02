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

//! Minimal in-memory `GraphExecutionRead` fixture for `hawdb-executor` benches.

use hawdb_core::{Catalog, LabelId, RelTypeId, Result, RuntimeTaskContext, Value};
use hawdb_executor::store::{
    GraphExecutionRead, PrunedNodeScan, PrunedRelationshipScan, ScanControl,
    SourceScanCandidateRow, SourceScanCandidateVisit, SourceScanReadLimits,
};
use hawdb_plan_cypher::{CompositeRangeSeek, NodeProjectionAccess};
use hawdb_storage_contracts::adjacency::AdjacencyDirection;
use hawdb_storage_contracts::mutation::PropertyFilter;
use hawdb_storage_contracts::projection::ProjectedGraphDefinition;
use hawdb_storage_contracts::read_view::{
    AdmittedNodeRead, AdmittedNodeRecord, ControlledGraphReadAllocator, GraphReadAllocator,
};
use hawdb_storage_contracts::scan::{ScanPredicate, ScanPruningReport, ScanSegmentFallback};
use hawdb_storage_contracts::{NodeId, NodeRecord, ProjectedNodeRecord, RelRecord};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub struct BenchGraphStore {
    nodes: Vec<NodeRecord>,
    int_indexes: BTreeMap<(LabelId, String), BTreeMap<i64, Vec<usize>>>,
}

impl BenchGraphStore {
    #[allow(dead_code)]
    pub fn create_property_index(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        property: &str,
    ) -> Result<()> {
        let label_id = catalog.get_or_create_label(label);
        catalog.get_or_create_property_index(label_id, property);
        self.int_indexes
            .entry((label_id, property.to_string()))
            .or_default();
        Ok(())
    }

    pub fn create_node(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        properties: BTreeMap<String, Value>,
    ) -> Result<NodeId> {
        let label_id = catalog.get_or_create_label(label);
        let id = NodeId(self.nodes.len() as u64);
        let index = self.nodes.len();
        for ((idx_label, prop), posting) in &mut self.int_indexes {
            if *idx_label == label_id
                && let Some(Value::Int(v)) = properties.get(prop)
            {
                posting.entry(*v).or_default().push(index);
            }
        }
        self.nodes.push(NodeRecord {
            id,
            labels: BTreeSet::from([label_id]),
            properties,
        });
        Ok(id)
    }
}

impl GraphExecutionRead for BenchGraphStore {
    fn is_out_of_core(&self) -> bool {
        false
    }

    fn node_owned(&self, id: NodeId) -> Result<Option<NodeRecord>> {
        Ok(self.nodes.get(id.0 as usize).cloned())
    }

    fn node_with_allocation(
        &self,
        id: NodeId,
        label_ids: Option<&[LabelId]>,
        admit: &mut ControlledGraphReadAllocator<'_>,
    ) -> Result<AdmittedNodeRead> {
        let Some(node) = self.nodes.get(id.0 as usize) else {
            return Ok(AdmittedNodeRead::Missing);
        };
        if let Some(labels) = label_ids
            && !labels.iter().any(|l| node.labels.contains(l))
        {
            return Ok(AdmittedNodeRead::Missing);
        }
        let Some(allocation) = admit.reserve(hawdb_core::ids::node_allocation_bytes(node))? else {
            return Ok(AdmittedNodeRead::Stopped);
        };
        AdmittedNodeRecord::clone_admitted(node, allocation).map(AdmittedNodeRead::Node)
    }

    fn scan_nodes_borrowed<'a>(
        &'a self,
        label_id: Option<LabelId>,
    ) -> Box<dyn Iterator<Item = &'a NodeRecord> + 'a> {
        Box::new(
            self.nodes
                .iter()
                .filter(move |node| label_id.is_none_or(|label| node.labels.contains(&label))),
        )
    }

    fn node_count_for_label(&self, label_id: Option<LabelId>) -> usize {
        self.nodes
            .iter()
            .filter(|node| label_id.is_none_or(|label| node.labels.contains(&label)))
            .count()
    }

    fn relationship_count_for_type(&self, _rel_type: Option<RelTypeId>) -> usize {
        0
    }

    fn visit_nodes_owned(
        &self,
        label_id: Option<LabelId>,
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        for node in &self.nodes {
            if label_id.is_none_or(|label| node.labels.contains(&label))
                && consumer(node.clone())? == ScanControl::Stop
            {
                return Ok(ScanControl::Stop);
            }
        }
        Ok(ScanControl::Continue)
    }

    fn visit_nodes_with_allocation(
        &self,
        label_id: Option<LabelId>,
        admit: &mut ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(AdmittedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        for node in &self.nodes {
            if !label_id.is_none_or(|label| node.labels.contains(&label)) {
                continue;
            }
            let Some(allocation) = admit.reserve(hawdb_core::ids::node_allocation_bytes(node))?
            else {
                return Ok(ScanControl::Stop);
            };
            let record = AdmittedNodeRecord::clone_admitted(node, allocation)?;
            if consumer(record)? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
        }
        Ok(ScanControl::Continue)
    }

    fn visit_nodes_by_access_with_allocation(
        &self,
        label_id: LabelId,
        access: &NodeProjectionAccess,
        admit: &mut ControlledGraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(AdmittedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        if let NodeProjectionAccess::PropertyValues { property, values } = access
            && let Some(index) = self.int_indexes.get(&(label_id, property.clone()))
        {
            let mut seen = BTreeSet::new();
            for value in values {
                if let Value::Int(v) = value
                    && let Some(positions) = index.get(v)
                {
                    for &pos in positions {
                        if !seen.insert(pos) {
                            continue;
                        }
                        let node = &self.nodes[pos];
                        let Some(allocation) =
                            admit.reserve(hawdb_core::ids::node_allocation_bytes(node))?
                        else {
                            return Ok(ScanControl::Stop);
                        };
                        let record = AdmittedNodeRecord::clone_admitted(node, allocation)?;
                        if consumer(record)? == ScanControl::Stop {
                            return Ok(ScanControl::Stop);
                        }
                    }
                }
            }
            return Ok(ScanControl::Continue);
        }
        self.visit_nodes_with_allocation(Some(label_id), admit, consumer)
    }

    fn visit_relationships_owned(
        &self,
        _rel_type: Option<RelTypeId>,
        _consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Ok(ScanControl::Continue)
    }

    fn visit_projected_nodes_admitted(
        &self,
        label_id: Option<LabelId>,
        properties: &BTreeSet<String>,
        admit: &mut GraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        for node in &self.nodes {
            if !label_id.is_none_or(|label| node.labels.contains(&label)) {
                continue;
            }
            let projected = ProjectedNodeRecord {
                id: node.id,
                labels: node.labels.clone(),
                properties: properties
                    .iter()
                    .filter_map(|p| node.properties.get(p).cloned().map(|v| (p.clone(), v)))
                    .collect(),
            };
            let _lease = admit.reserve(hawdb_core::ids::projected_node_allocation_bytes(
                node, properties,
            ))?;
            if consumer(projected)? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
        }
        Ok(ScanControl::Continue)
    }

    fn visit_projected_nodes_by_access_owned(
        &self,
        label_id: LabelId,
        access: &NodeProjectionAccess,
        required_properties: &BTreeSet<String>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        if let NodeProjectionAccess::PropertyValues { property, values } = access
            && let Some(index) = self.int_indexes.get(&(label_id, property.clone()))
        {
            let mut seen = BTreeSet::new();
            for value in values {
                if let Value::Int(v) = value
                    && let Some(positions) = index.get(v)
                {
                    for &pos in positions {
                        if !seen.insert(pos) {
                            continue;
                        }
                        let node = &self.nodes[pos];
                        let projected = ProjectedNodeRecord {
                            id: node.id,
                            labels: node.labels.clone(),
                            properties: required_properties
                                .iter()
                                .filter_map(|p| {
                                    node.properties.get(p).cloned().map(|v| (p.clone(), v))
                                })
                                .collect(),
                        };
                        if consumer(projected)? == ScanControl::Stop {
                            return Ok(ScanControl::Stop);
                        }
                    }
                }
            }
            return Ok(ScanControl::Continue);
        }
        self.visit_projected_nodes_owned(Some(label_id), required_properties, consumer)
    }

    fn visit_nodes_by_property_owned(
        &self,
        label_id: LabelId,
        property: &str,
        values: &[Value],
        consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        if let Some(index) = self.int_indexes.get(&(label_id, property.to_string())) {
            let mut seen = BTreeSet::new();
            for value in values {
                if let Value::Int(v) = value
                    && let Some(positions) = index.get(v)
                {
                    for &pos in positions {
                        if seen.insert(pos)
                            && consumer(self.nodes[pos].clone())? == ScanControl::Stop
                        {
                            return Ok(ScanControl::Stop);
                        }
                    }
                }
            }
            return Ok(ScanControl::Continue);
        }
        for node in &self.nodes {
            if node.labels.contains(&label_id)
                && node
                    .properties
                    .get(property)
                    .is_some_and(|v| values.contains(v))
                && consumer(node.clone())? == ScanControl::Stop
            {
                return Ok(ScanControl::Stop);
            }
        }
        Ok(ScanControl::Continue)
    }

    fn visit_nodes_by_composite_property_owned(
        &self,
        _label_id: LabelId,
        _predicates: &[(String, Value)],
        _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Ok(ScanControl::Continue)
    }

    fn visit_nodes_by_composite_range_owned(
        &self,
        _label_id: LabelId,
        _seek: &CompositeRangeSeek,
        _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Ok(ScanControl::Continue)
    }

    fn visit_nodes_by_property_range_owned(
        &self,
        _label_id: LabelId,
        _property: &str,
        _lower: Option<&(Value, bool)>,
        _upper: Option<&(Value, bool)>,
        _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Ok(ScanControl::Continue)
    }

    fn visit_nodes_by_full_text_property_owned(
        &self,
        _label_id: LabelId,
        _property: &str,
        _query: &str,
        _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Ok(ScanControl::Continue)
    }

    fn projected_graph_definition(&self, _name: &str) -> Option<ProjectedGraphDefinition> {
        None
    }

    fn visit_source_scan_candidates(
        &self,
        _predicate: &ScanPredicate,
        _limits: SourceScanReadLimits,
        _task_context: Option<&RuntimeTaskContext>,
        _consumer: &mut dyn FnMut(SourceScanCandidateRow) -> Result<ScanControl>,
    ) -> Result<SourceScanCandidateVisit> {
        Ok(SourceScanCandidateVisit::Fallback(
            ScanSegmentFallback::NoManifest,
        ))
    }

    fn visit_adjacent_relationships_owned(
        &self,
        _node_id: NodeId,
        _rel_type: Option<RelTypeId>,
        _direction: AdjacencyDirection,
        _consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        Ok(ScanControl::Continue)
    }

    fn visit_adjacent_relationships_with_filter_owned(
        &self,
        _node_id: NodeId,
        _rel_type: Option<RelTypeId>,
        _direction: AdjacencyDirection,
        _filter: &PropertyFilter,
        _consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
    ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
        Ok((ScanControl::Continue, None))
    }

    fn scan_relationships_with_filter_pruning<'a>(
        &'a self,
        _rel_type: Option<RelTypeId>,
        _filter: Option<&PropertyFilter>,
    ) -> Result<PrunedRelationshipScan<'a>> {
        Ok(PrunedRelationshipScan {
            relationships: Box::new(std::iter::empty()),
            report: ScanPruningReport {
                target_kind: hawdb_storage_contracts::scan::ScanPruningTargetKind::Relationship,
                label_id: None,
                rel_type_id: None,
                strategy: hawdb_storage_contracts::scan::ScanPruningStrategy::FullLabelScan,
                pruned: false,
                exact_empty: true,
                candidate_count_before_pruning: 0,
                pruned_candidate_count: 0,
                candidate_count_before_filter: 0,
                output_count: 0,
                filtered_out_count: 0,
            },
        })
    }

    fn scan_nodes_with_filter_pruning<'a>(
        &'a self,
        _catalog: &Catalog,
        label_id: Option<LabelId>,
        _filter: Option<&PropertyFilter>,
    ) -> Result<PrunedNodeScan<'a>> {
        Ok(PrunedNodeScan {
            nodes: Box::new(self.nodes.iter().filter_map(move |node| {
                label_id
                    .is_none_or(|label| node.labels.contains(&label))
                    .then_some(std::borrow::Cow::Borrowed(node))
            })),
            report: ScanPruningReport {
                target_kind: hawdb_storage_contracts::scan::ScanPruningTargetKind::Node,
                label_id,
                rel_type_id: None,
                strategy: hawdb_storage_contracts::scan::ScanPruningStrategy::FullLabelScan,
                pruned: false,
                exact_empty: self.nodes.is_empty(),
                candidate_count_before_pruning: self.nodes.len(),
                pruned_candidate_count: 0,
                candidate_count_before_filter: self.nodes.len(),
                output_count: self.nodes.len(),
                filtered_out_count: 0,
            },
        })
    }
}
