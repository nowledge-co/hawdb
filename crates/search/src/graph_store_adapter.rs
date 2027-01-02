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

//! Search projection source backed by the embedded graph store.

use crate::{projection_business_label_value, SearchProjectionSource};
use hawdb_core::error::Result;
use hawdb_core::schema::Catalog;
use hawdb_storage::adjacency::AdjacencyDirection;
use hawdb_storage::store::{GraphScanControl, GraphStore, NodeId, NodeRecord};
use std::collections::{BTreeSet, HashMap};

impl SearchProjectionSource for GraphStore {
    fn source_graph_commit_epoch(&self) -> u64 {
        self.commit_epoch()
    }

    fn estimated_projection_node_count(&self) -> usize {
        self.basic_statistics().node_count as usize
    }

    fn visit_projection_nodes(
        &self,
        visitor: &mut dyn FnMut(NodeRecord) -> Result<()>,
    ) -> Result<()> {
        for node in self.node_records_owned() {
            visitor(node?)?;
        }
        Ok(())
    }

    fn projection_business_labels(
        &self,
        catalog: &Catalog,
        node: &NodeRecord,
    ) -> Result<Vec<String>> {
        let Some(has_label_type_id) = catalog.rel_type_id("HAS_LABEL") else {
            return Ok(Vec::new());
        };
        let Some(label_label_id) = catalog.label_id("Label") else {
            return Ok(Vec::new());
        };
        let mut labels = BTreeSet::new();
        let mut callback_error = None;
        // Resolve only this node's HAS_LABEL adjacency, in both directions,
        // instead of scanning every HAS_LABEL relationship per node.
        for direction in [AdjacencyDirection::Outgoing, AdjacencyDirection::Incoming] {
            // Only the endpoints are used: no canonical record lookup (#2161).
            self.visit_adjacent_relationship_refs(
                node.id,
                Some(has_label_type_id),
                direction,
                |relationship| {
                    let label_node_id = match direction {
                        AdjacencyDirection::Outgoing => relationship.target,
                        AdjacencyDirection::Incoming => relationship.source,
                    };
                    match self.node_owned(label_node_id) {
                        Ok(Some(label)) if label.labels.contains(&label_label_id) => {
                            if let Some(value) = projection_business_label_value(&label) {
                                labels.insert(value);
                            }
                        }
                        Ok(_) => {}
                        Err(error) => {
                            callback_error = Some(error);
                            return Ok(GraphScanControl::Stop);
                        }
                    }
                    Ok(GraphScanControl::Continue)
                },
            )?;
            if let Some(error) = callback_error.take() {
                return Err(error);
            }
        }
        Ok(labels.into_iter().collect())
    }

    fn projection_business_labels_by_node(
        &self,
        catalog: &Catalog,
    ) -> Result<HashMap<NodeId, Vec<String>>> {
        let Some(has_label_type_id) = catalog.rel_type_id("HAS_LABEL") else {
            return Ok(HashMap::new());
        };
        let Some(label_label_id) = catalog.label_id("Label") else {
            return Ok(HashMap::new());
        };

        let mut label_values = HashMap::new();
        self.visit_nodes_owned(Some(label_label_id), |label| {
            if let Some(value) = projection_business_label_value(&label) {
                label_values.insert(label.id, value);
            }
            GraphScanControl::Continue
        })?;

        let mut labels_by_node = HashMap::<NodeId, BTreeSet<String>>::new();
        self.visit_relationships_owned(Some(has_label_type_id), |relationship| {
            if let Some(value) = label_values.get(&relationship.source) {
                labels_by_node
                    .entry(relationship.target)
                    .or_default()
                    .insert(value.clone());
            }
            if let Some(value) = label_values.get(&relationship.target) {
                labels_by_node
                    .entry(relationship.source)
                    .or_default()
                    .insert(value.clone());
            }
            GraphScanControl::Continue
        })?;

        Ok(labels_by_node
            .into_iter()
            .map(|(node_id, labels)| (node_id, labels.into_iter().collect()))
            .collect())
    }
}
