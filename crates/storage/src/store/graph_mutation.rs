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

//! Public mutation API, WAL-op builders, merge matching, and search-projection change recording for [`GraphStore`].

use super::*;

#[path = "graph_mutation/checkpoint_capture.rs"]
mod checkpoint_capture;

#[cfg(test)]
#[path = "graph_mutation/indexed_merge_tests.rs"]
mod indexed_merge_tests;

// Use the same bound for observed cold probes and estimated posting-list size.
const MAX_COLD_MERGE_POINT_READS: usize = 32;

impl GraphStore {
    pub fn create_node(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        mut properties: BTreeMap<String, Value>,
    ) -> Result<NodeId> {
        catalog.fill_creation_defaults(
            TableKind::Node,
            label,
            &mut properties,
            &mut lazy_creation_clock(None),
        );
        let label_id = catalog.get_or_create_label(label);
        let id = NodeId(self.next_node_id);
        let mut ops = [WalOp::CreateNode {
            id,
            label: label.to_string(),
            properties,
        }];
        fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, true)?;
        let [WalOp::CreateNode { properties, .. }] = ops else {
            unreachable!("single CreateNode op");
        };
        self.apply_create_node(catalog, id, label_id, properties);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn merge_node(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        match_properties: BTreeMap<String, Value>,
        on_create_properties: BTreeMap<String, Value>,
        on_match_assignments: &[NodeSetAssignment],
        post_merge_assignments: &[NodeSetAssignment],
    ) -> Result<(NodeId, bool)> {
        let label_id = catalog.get_or_create_label(label);
        if let Some(id) =
            self.find_node_by_label_and_properties(catalog, label_id, &match_properties)?
        {
            if !on_match_assignments.is_empty() || !post_merge_assignments.is_empty() {
                let mut assignments =
                    Vec::with_capacity(on_match_assignments.len() + post_merge_assignments.len());
                assignments.extend_from_slice(on_match_assignments);
                assignments.extend_from_slice(post_merge_assignments);
                let ops = self.node_set_property_ops(&[id], &assignments)?;
                self.validate_constraints_for_ops(catalog, &ops)?;
                self.append_graph_wal_and_capture(catalog, &ops, false)?;
                for op in ops {
                    self.apply_wal_op(catalog, op)?;
                }
                self.finish_non_relational_commit();
            }
            return Ok((id, false));
        }
        let mut properties = match_properties;
        for (property, value) in on_create_properties {
            properties.insert(property, value);
        }
        catalog.fill_creation_defaults(
            TableKind::Node,
            label,
            &mut properties,
            &mut lazy_creation_clock(None),
        );
        apply_node_assignments_to_properties(&mut properties, post_merge_assignments)?;
        let id = NodeId(self.next_node_id);
        let mut ops = [WalOp::CreateNode {
            id,
            label: label.to_string(),
            properties,
        }];
        fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, true)?;
        let [WalOp::CreateNode { properties, .. }] = ops else {
            unreachable!("single CreateNode op");
        };
        self.apply_create_node(catalog, id, label_id, properties);
        self.finish_non_relational_commit();
        Ok((id, true))
    }

    pub fn create_relationship(
        &mut self,
        catalog: &mut Catalog,
        source: NodeId,
        target: NodeId,
        rel_type: &str,
        mut properties: BTreeMap<String, Value>,
    ) -> Result<RelId> {
        if !self.contains_node(source)? {
            return Err(HawDBError::Storage(format!(
                "source node {} does not exist",
                source.0
            )));
        }
        if !self.contains_node(target)? {
            return Err(HawDBError::Storage(format!(
                "target node {} does not exist",
                target.0
            )));
        }
        catalog.fill_creation_defaults(
            TableKind::Relationship,
            rel_type,
            &mut properties,
            &mut lazy_creation_clock(None),
        );
        let rel_type_id = catalog.get_or_create_rel_type(rel_type);
        let id = RelId(self.next_rel_id);
        let ops = [WalOp::CreateRelationship {
            id,
            source,
            target,
            rel_type: rel_type.to_string(),
            properties,
        }];
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, true)?;
        let [WalOp::CreateRelationship { properties, .. }] = ops else {
            unreachable!("single CreateRelationship op");
        };
        self.apply_create_relationship(id, source, target, rel_type_id, properties);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_relationships_between_matches(
        &mut self,
        catalog: &mut Catalog,
        request: MatchedRelationshipCreate,
    ) -> Result<Vec<(NodeId, RelId, NodeId)>> {
        let source_label_id = if request.source_label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(&request.source_label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let target_label_id = if request.target_label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(&request.target_label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let sources =
            self.matching_node_ids(catalog, source_label_id, request.source_filter.as_ref())?;
        let targets =
            self.matching_node_ids(catalog, target_label_id, request.target_filter.as_ref())?;
        if sources.is_empty() || targets.is_empty() {
            return Ok(Vec::new());
        }

        catalog.get_or_create_rel_type(&request.rel_type);
        let mut next_rel_id = self.next_rel_id;
        let mut rows = Vec::with_capacity(sources.len() * targets.len());
        let mut ops = Vec::with_capacity(sources.len() * targets.len());
        for source in sources {
            for target in &targets {
                let rel = RelId(next_rel_id);
                next_rel_id += 1;
                ops.push(WalOp::CreateRelationship {
                    id: rel,
                    source,
                    target: *target,
                    rel_type: request.rel_type.clone(),
                    properties: request.rel_properties.clone(),
                });
                rows.push((source, rel, *target));
            }
        }
        fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(rows)
    }

    pub fn merge_relationships_between_matches(
        &mut self,
        catalog: &mut Catalog,
        request: MatchedRelationshipMerge,
    ) -> Result<Vec<(NodeId, RelId, NodeId, bool)>> {
        let source_label_id = if request.source_label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(&request.source_label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let target_label_id = if request.target_label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(&request.target_label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let sources =
            self.matching_node_ids(catalog, source_label_id, request.source_filter.as_ref())?;
        let targets =
            self.matching_node_ids(catalog, target_label_id, request.target_filter.as_ref())?;
        if sources.is_empty() || targets.is_empty() {
            return Ok(Vec::new());
        }

        let rel_type_id = catalog.get_or_create_rel_type(&request.rel_type);
        let mut next_rel_id = self.next_rel_id;
        let mut rows = Vec::with_capacity(sources.len() * targets.len());
        let mut ops = Vec::new();
        for source in sources {
            for target in &targets {
                if let Some(rel) = self.find_relationship_by_property_subset(
                    source,
                    *target,
                    rel_type_id,
                    &request.rel_match_properties,
                )? {
                    rows.push((source, rel, *target, false));
                    continue;
                }
                let rel = RelId(next_rel_id);
                next_rel_id += 1;
                let mut properties = request.rel_match_properties.clone();
                for (property, value) in &request.on_create_properties {
                    properties.insert(property.clone(), value.clone());
                }
                ops.push(WalOp::CreateRelationship {
                    id: rel,
                    source,
                    target: *target,
                    rel_type: request.rel_type.clone(),
                    properties,
                });
                rows.push((source, rel, *target, true));
            }
        }
        if !ops.is_empty() {
            fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
            self.validate_constraints_for_ops(catalog, &ops)?;
            self.append_graph_wal_and_capture(catalog, &ops, false)?;
            for op in ops {
                self.apply_wal_op(catalog, op)?;
            }
            self.finish_non_relational_commit();
        }
        Ok(rows)
    }

    pub fn merge_relationships_from_matched_relationships(
        &mut self,
        catalog: &mut Catalog,
        request: MatchedRelationshipCopyMerge,
    ) -> Result<Vec<(NodeId, RelId, NodeId, bool)>> {
        let source_label_id = if request.source_label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(&request.source_label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let target_label_id = if request.target_label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(&request.target_label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let Some(old_rel_type_id) = catalog.rel_type_id(&request.old_rel_type) else {
            return Ok(Vec::new());
        };
        let new_rel_type_id = catalog.get_or_create_rel_type(&request.new_rel_type);
        let old_relationships = self
            .scan_relationships(Some(old_rel_type_id))
            .filter(|relationship| {
                properties_contain_all(&relationship.properties, &request.old_rel_filter)
                    && self
                        .nodes
                        .get(&relationship.source)
                        .map(|node| {
                            source_label_id
                                .map(|label_id| node.labels.contains(&label_id))
                                .unwrap_or(true)
                                && request
                                    .source_filter
                                    .as_ref()
                                    .map(|filter| {
                                        property_filter_matches(filter, node.id.0, &node.properties)
                                    })
                                    .unwrap_or(true)
                        })
                        .unwrap_or(false)
                    && self
                        .nodes
                        .get(&relationship.target)
                        .map(|node| {
                            target_label_id
                                .map(|label_id| node.labels.contains(&label_id))
                                .unwrap_or(true)
                                && request
                                    .target_filter
                                    .as_ref()
                                    .map(|filter| {
                                        property_filter_matches(filter, node.id.0, &node.properties)
                                    })
                                    .unwrap_or(true)
                        })
                        .unwrap_or(false)
            })
            .cloned()
            .collect::<Vec<_>>();

        let mut next_rel_id = self.next_rel_id;
        let mut rows = Vec::with_capacity(old_relationships.len());
        let mut ops = Vec::new();
        for old_relationship in old_relationships {
            if let Some(rel) = self.find_relationship_by_property_subset(
                old_relationship.source,
                old_relationship.target,
                new_rel_type_id,
                &request.new_rel_match_properties,
            )? {
                rows.push((old_relationship.source, rel, old_relationship.target, false));
                continue;
            }
            let rel = RelId(next_rel_id);
            next_rel_id += 1;
            let mut properties = request.new_rel_match_properties.clone();
            for (property, value) in &request.on_create_properties {
                let value = match value {
                    RelationshipOnCreatePropertyValue::Value(value) => value.clone(),
                    RelationshipOnCreatePropertyValue::MatchedRelationshipProperty { property } => {
                        old_relationship
                            .properties
                            .get(property)
                            .cloned()
                            .unwrap_or(Value::Null)
                    }
                };
                properties.insert(property.clone(), value);
            }
            ops.push(WalOp::CreateRelationship {
                id: rel,
                source: old_relationship.source,
                target: old_relationship.target,
                rel_type: request.new_rel_type.clone(),
                properties,
            });
            rows.push((old_relationship.source, rel, old_relationship.target, true));
        }
        if !ops.is_empty() {
            fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
            self.validate_constraints_for_ops(catalog, &ops)?;
            self.append_graph_wal_and_capture(catalog, &ops, false)?;
            for op in ops {
                self.apply_wal_op(catalog, op)?;
            }
            self.finish_non_relational_commit();
        }
        Ok(rows)
    }

    pub fn merge_relationships_to_matched_target(
        &mut self,
        catalog: &mut Catalog,
        request: MatchedRelationshipRetargetMerge,
    ) -> Result<Vec<(NodeId, RelId, NodeId, bool)>> {
        let source_label_id = optional_label_id(catalog, &request.source_label);
        if !request.source_label.is_empty() && source_label_id.is_none() {
            return Ok(Vec::new());
        }
        let Some(old_target_label_id) = endpoint_label_id(catalog, &request.old_target_label)
        else {
            return Ok(Vec::new());
        };
        let Some(new_target_label_id) = endpoint_label_id(catalog, &request.new_target_label)
        else {
            return Ok(Vec::new());
        };
        let Some(old_rel_type_id) = catalog.rel_type_id(&request.old_rel_type) else {
            return Ok(Vec::new());
        };
        let new_rel_type_id = catalog.get_or_create_rel_type(&request.new_rel_type);
        let source_ids = self
            .scan_relationships(Some(old_rel_type_id))
            .filter(|relationship| {
                properties_contain_all(&relationship.properties, &request.old_rel_filter)
                    && self
                        .nodes
                        .get(&relationship.source)
                        .map(|node| {
                            source_label_id
                                .map(|label_id| node.labels.contains(&label_id))
                                .unwrap_or(true)
                                && request
                                    .source_filter
                                    .as_ref()
                                    .map(|filter| {
                                        property_filter_matches(filter, node.id.0, &node.properties)
                                    })
                                    .unwrap_or(true)
                        })
                        .unwrap_or(false)
                    && self
                        .nodes
                        .get(&relationship.target)
                        .map(|node| {
                            old_target_label_id.is_none_or(|label| node.labels.contains(&label))
                                && request
                                    .old_target_filter
                                    .as_ref()
                                    .map(|filter| {
                                        property_filter_matches(filter, node.id.0, &node.properties)
                                    })
                                    .unwrap_or(true)
                        })
                        .unwrap_or(false)
            })
            .map(|relationship| relationship.source)
            .collect::<BTreeSet<_>>();
        if source_ids.is_empty() {
            return Ok(Vec::new());
        }
        let target_ids = self.matching_node_ids(
            catalog,
            new_target_label_id,
            request.new_target_filter.as_ref(),
        )?;
        let mut next_rel_id = self.next_rel_id;
        let mut rows = Vec::new();
        let mut ops = Vec::new();
        for source in source_ids {
            for target in &target_ids {
                if let Some(rel) = self.find_relationship_by_property_subset(
                    source,
                    *target,
                    new_rel_type_id,
                    &request.new_rel_match_properties,
                )? {
                    rows.push((source, rel, *target, false));
                    continue;
                }
                let rel = RelId(next_rel_id);
                next_rel_id += 1;
                let mut properties = request.new_rel_match_properties.clone();
                properties.extend(request.on_create_properties.clone());
                ops.push(WalOp::CreateRelationship {
                    id: rel,
                    source,
                    target: *target,
                    rel_type: request.new_rel_type.clone(),
                    properties,
                });
                rows.push((source, rel, *target, true));
            }
        }
        if !ops.is_empty() {
            fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
            self.validate_constraints_for_ops(catalog, &ops)?;
            self.append_graph_wal_and_capture(catalog, &ops, false)?;
            for op in ops {
                self.apply_wal_op(catalog, op)?;
            }
            self.finish_non_relational_commit();
        }
        Ok(rows)
    }

    pub fn merge_relationships_from_matched_target(
        &mut self,
        catalog: &mut Catalog,
        request: MatchedRelationshipSourceRetargetMerge,
    ) -> Result<Vec<(NodeId, RelId, NodeId, bool)>> {
        let old_source_label_id = optional_label_id(catalog, &request.old_source_label);
        if !request.old_source_label.is_empty() && old_source_label_id.is_none() {
            return Ok(Vec::new());
        }
        let Some(old_target_label_id) = endpoint_label_id(catalog, &request.old_target_label)
        else {
            return Ok(Vec::new());
        };
        let new_source_label_id = optional_label_id(catalog, &request.new_source_label);
        if !request.new_source_label.is_empty() && new_source_label_id.is_none() {
            return Ok(Vec::new());
        }
        let Some(old_rel_type_id) = catalog.rel_type_id(&request.old_rel_type) else {
            return Ok(Vec::new());
        };
        let new_rel_type_id = catalog.get_or_create_rel_type(&request.new_rel_type);
        let target_ids = self
            .scan_relationships(Some(old_rel_type_id))
            .filter(|relationship| {
                properties_contain_all(&relationship.properties, &request.old_rel_filter)
                    && self
                        .nodes
                        .get(&relationship.source)
                        .map(|node| {
                            old_source_label_id
                                .map(|label_id| node.labels.contains(&label_id))
                                .unwrap_or(true)
                                && request
                                    .old_source_filter
                                    .as_ref()
                                    .map(|filter| {
                                        property_filter_matches(filter, node.id.0, &node.properties)
                                    })
                                    .unwrap_or(true)
                        })
                        .unwrap_or(false)
                    && self
                        .nodes
                        .get(&relationship.target)
                        .map(|node| {
                            old_target_label_id.is_none_or(|label| node.labels.contains(&label))
                                && request
                                    .old_target_filter
                                    .as_ref()
                                    .map(|filter| {
                                        property_filter_matches(filter, node.id.0, &node.properties)
                                    })
                                    .unwrap_or(true)
                        })
                        .unwrap_or(false)
            })
            .map(|relationship| relationship.target)
            .collect::<BTreeSet<_>>();
        if target_ids.is_empty() {
            return Ok(Vec::new());
        }
        let source_ids = self.matching_node_ids(
            catalog,
            new_source_label_id,
            request.new_source_filter.as_ref(),
        )?;
        let mut next_rel_id = self.next_rel_id;
        let mut rows = Vec::new();
        let mut ops = Vec::new();
        for source in source_ids {
            for target in &target_ids {
                if let Some(rel) = self.find_relationship_by_property_subset(
                    source,
                    *target,
                    new_rel_type_id,
                    &request.new_rel_match_properties,
                )? {
                    rows.push((source, rel, *target, false));
                    continue;
                }
                let rel = RelId(next_rel_id);
                next_rel_id += 1;
                let mut properties = request.new_rel_match_properties.clone();
                properties.extend(request.on_create_properties.clone());
                ops.push(WalOp::CreateRelationship {
                    id: rel,
                    source,
                    target: *target,
                    rel_type: request.new_rel_type.clone(),
                    properties,
                });
                rows.push((source, rel, *target, true));
            }
        }
        if !ops.is_empty() {
            fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
            self.validate_constraints_for_ops(catalog, &ops)?;
            self.append_graph_wal_and_capture(catalog, &ops, false)?;
            for op in ops {
                self.apply_wal_op(catalog, op)?;
            }
            self.finish_non_relational_commit();
        }
        Ok(rows)
    }

    pub fn set_node_property(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        filter: Option<&PropertyFilter>,
        property: &str,
        value: Value,
    ) -> Result<Vec<NodeId>> {
        let label_id = if label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let ids = self.matching_node_ids(catalog, label_id, filter)?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ops = ids
            .iter()
            .map(|id| WalOp::SetNodeProperty {
                id: *id,
                property: property.to_string(),
                value: value.clone(),
            })
            .collect::<Vec<_>>();
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(ids)
    }

    pub fn add_int_node_property(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        filter: Option<&PropertyFilter>,
        property: &str,
        amount: i64,
    ) -> Result<Vec<NodeId>> {
        let label_id = if label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let ids = self.matching_node_ids(catalog, label_id, filter)?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ops = ids
            .iter()
            .map(|id| {
                let node = self.node_owned(*id)?.ok_or_else(|| {
                    HawDBError::Storage(format!("node {} disappeared during property update", id.0))
                })?;
                let current = match node.properties.get(property) {
                    None | Some(Value::Null) => 0,
                    Some(Value::Int(value)) => *value,
                    Some(value) => {
                        return Err(HawDBError::Execution(format!(
                            "property increment requires an integer or null value, got {value:?}"
                        )));
                    }
                };
                let value = current.checked_add(amount).ok_or_else(|| {
                    HawDBError::Execution("property increment overflowed i64".to_string())
                })?;
                Ok(WalOp::SetNodeProperty {
                    id: *id,
                    property: property.to_string(),
                    value: Value::Int(value),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            if let WalOp::SetNodeProperty {
                id,
                property,
                value,
            } = op
            {
                self.apply_set_node_property(catalog, id, property, value);
            }
        }
        self.finish_non_relational_commit();
        Ok(ids)
    }

    pub fn set_node_properties(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        filter: Option<&PropertyFilter>,
        assignments: &[NodeSetAssignment],
    ) -> Result<Vec<NodeId>> {
        let label_id = if label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let ids = self.matching_node_ids(catalog, label_id, filter)?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ops = self.node_set_property_ops(&ids, assignments)?;
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(ids)
    }

    pub fn set_node_properties_by_ids(
        &mut self,
        catalog: &mut Catalog,
        ids: &[NodeId],
        assignments: &[NodeSetAssignment],
    ) -> Result<Vec<NodeId>> {
        self.set_node_properties_by_ids_with_limits(
            catalog,
            ids,
            assignments,
            MutationLimits::default(),
        )
    }

    pub fn set_node_properties_by_ids_with_limits(
        &mut self,
        catalog: &mut Catalog,
        ids: &[NodeId],
        assignments: &[NodeSetAssignment],
        limits: MutationLimits,
    ) -> Result<Vec<NodeId>> {
        self.set_node_properties_by_ids_counted(catalog, ids, assignments, limits)?;
        Ok(ids.to_vec())
    }

    /// [`Self::set_node_properties_by_ids_with_limits`], returning the
    /// counters of the writes it executed: one property set per assignment
    /// and node, whether or not the value changes.
    #[doc(hidden)]
    pub fn set_node_properties_by_ids_counted(
        &mut self,
        catalog: &mut Catalog,
        ids: &[NodeId],
        assignments: &[NodeSetAssignment],
        limits: MutationLimits,
    ) -> Result<QueryCounters> {
        if ids.is_empty() {
            return Ok(QueryCounters::default());
        }
        let operation_count = ids.len().checked_mul(assignments.len()).ok_or_else(|| {
            HawDBError::Execution("mutation operation count overflow".to_string())
        })?;
        ensure_additional_mutation_limits(0, 0, operation_count, ids.len(), limits)?;
        let ops = self.node_set_property_ops(ids, assignments)?;
        let counters = count_executed_writes(&ops);
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(counters)
    }

    pub(super) fn node_set_property_ops(
        &self,
        ids: &[NodeId],
        assignments: &[NodeSetAssignment],
    ) -> Result<Vec<WalOp>> {
        let mut ops = Vec::with_capacity(ids.len().saturating_mul(assignments.len()));
        for id in ids {
            let node = self.node_owned(*id)?.ok_or_else(|| {
                HawDBError::Storage(format!("node {} disappeared during property update", id.0))
            })?;
            for assignment in assignments {
                let value = evaluate_node_set_value(&node.properties, assignment)?;
                ops.push(WalOp::SetNodeProperty {
                    id: *id,
                    property: assignment.property.clone(),
                    value,
                });
            }
        }
        Ok(ops)
    }

    pub fn delete_nodes(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        filter: Option<&PropertyFilter>,
        detach: bool,
    ) -> Result<Vec<NodeId>> {
        let label_id = if label.is_empty() {
            None
        } else {
            let Some(label_id) = catalog.label_id(label) else {
                return Ok(Vec::new());
            };
            Some(label_id)
        };
        let ids = self.matching_node_ids(catalog, label_id, filter)?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ops = self.delete_node_ops(&ids, detach)?;
        self.ensure_out_of_core_delta_admission(&ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(ids)
    }

    #[doc(hidden)]
    pub fn delete_node_ids_with_limits(
        &mut self,
        catalog: &mut Catalog,
        ids: &[NodeId],
        detach: bool,
        limits: MutationLimits,
    ) -> Result<Vec<NodeId>> {
        self.delete_node_ids_counted(catalog, ids, detach, limits)?;
        Ok(ids.to_vec())
    }

    /// [`Self::delete_node_ids_with_limits`], returning the counters of the
    /// writes it executed, including relationships a detach deletes.
    #[doc(hidden)]
    pub fn delete_node_ids_counted(
        &mut self,
        catalog: &mut Catalog,
        ids: &[NodeId],
        detach: bool,
        limits: MutationLimits,
    ) -> Result<QueryCounters> {
        if ids.is_empty() {
            return Ok(QueryCounters::default());
        }
        ensure_additional_mutation_limits(0, 0, 0, ids.len(), limits)?;
        let ops = self.delete_node_ops_bounded(ids, detach, limits.max_operations.get())?;
        let counters = count_executed_writes(&ops);
        self.ensure_out_of_core_delta_admission(&ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(counters)
    }

    pub fn delete_relationships(
        &mut self,
        catalog: &mut Catalog,
        request: RelationshipDeleteRequest,
    ) -> Result<Vec<RelId>> {
        let Some(source_label_id) = endpoint_label_id(catalog, &request.source_label) else {
            return Ok(Vec::new());
        };
        let Some(target_label_id) = endpoint_label_id(catalog, &request.target_label) else {
            return Ok(Vec::new());
        };
        let Some(rel_type_id) = catalog.rel_type_id(&request.rel_type) else {
            return Ok(Vec::new());
        };
        // `None`: an unconstrained source matches every relationship.
        let source_ids = (source_label_id.is_some() || request.filter.is_some())
            .then(|| self.matching_node_ids(catalog, source_label_id, request.filter.as_ref()))
            .transpose()?
            .map(|ids| ids.into_iter().collect::<BTreeSet<_>>());
        if source_ids.as_ref().is_some_and(BTreeSet::is_empty) {
            return Ok(Vec::new());
        }
        let target_ids = request
            .target_filter
            .as_ref()
            .map(|filter| {
                self.matching_node_ids(catalog, target_label_id, Some(filter))
                    .map(|ids| ids.into_iter().collect::<BTreeSet<_>>())
            })
            .transpose()?;
        if target_ids.as_ref().is_some_and(BTreeSet::is_empty) {
            return Ok(Vec::new());
        }
        let mut ids = Vec::new();
        for relationship in self.relationship_records_owned() {
            let relationship = relationship?;
            if relationship.rel_type != rel_type_id
                || source_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&relationship.source))
                || request.rel_filter.as_ref().is_some_and(|filter| {
                    !property_filter_matches(filter, relationship.id.0, &relationship.properties)
                })
            {
                continue;
            }
            let target_matches = self.node_owned(relationship.target)?.is_some_and(|target| {
                target_label_id.is_none_or(|label| target.labels.contains(&label))
                    && target_ids
                        .as_ref()
                        .is_none_or(|ids| ids.contains(&relationship.target))
            });
            if target_matches {
                ids.push(relationship.id);
            }
        }
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ops = ids
            .iter()
            .copied()
            .map(|id| WalOp::DeleteRelationship { id })
            .collect::<Vec<_>>();
        self.ensure_out_of_core_delta_admission(&ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(ids)
    }

    pub fn delete_relationship_target_nodes(
        &mut self,
        catalog: &mut Catalog,
        request: RelationshipTargetNodeDelete,
    ) -> Result<Vec<NodeId>> {
        let ids = self.relationship_target_node_ids(catalog, &request)?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ops = self.delete_node_ops(&ids, request.detach)?;
        self.ensure_out_of_core_delta_admission(&ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(ids)
    }

    fn relationship_target_node_ids(
        &self,
        catalog: &Catalog,
        request: &RelationshipTargetNodeDelete,
    ) -> Result<Vec<NodeId>> {
        self.relationship_target_node_ids_bounded(catalog, request, usize::MAX)
    }

    fn relationship_target_node_ids_bounded(
        &self,
        catalog: &Catalog,
        request: &RelationshipTargetNodeDelete,
        max_ids: usize,
    ) -> Result<Vec<NodeId>> {
        let Some(source_label_id) = endpoint_label_id(catalog, &request.source_label) else {
            return Ok(Vec::new());
        };
        let Some(target_label_id) = endpoint_label_id(catalog, &request.target_label) else {
            return Ok(Vec::new());
        };
        let Some(rel_type_id) = catalog.rel_type_id(&request.rel_type) else {
            return Ok(Vec::new());
        };
        // `None`: an unconstrained source matches every relationship.
        let source_ids = (source_label_id.is_some() || request.source_filter.is_some())
            .then(|| {
                self.matching_node_ids_bounded(
                    source_label_id,
                    request.source_filter.as_ref(),
                    max_ids,
                    "max_mutation_affected_rows",
                )
            })
            .transpose()?
            .map(|ids| ids.into_iter().collect::<BTreeSet<_>>());
        if source_ids.as_ref().is_some_and(BTreeSet::is_empty) {
            return Ok(Vec::new());
        }
        let target_ids = request
            .target_filter
            .as_ref()
            .map(|filter| {
                self.matching_node_ids_bounded(
                    target_label_id,
                    Some(filter),
                    max_ids,
                    "max_mutation_affected_rows",
                )
                .map(|ids| ids.into_iter().collect::<BTreeSet<_>>())
            })
            .transpose()?;
        if target_ids.as_ref().is_some_and(BTreeSet::is_empty) {
            return Ok(Vec::new());
        }
        let mut ids = BTreeSet::new();
        let mut callback_error = None;
        self.visit_relationships_owned(Some(rel_type_id), |relationship| {
            if source_ids
                .as_ref()
                .is_some_and(|ids| !ids.contains(&relationship.source))
                || request.rel_filter.as_ref().is_some_and(|filter| {
                    !property_filter_matches(filter, relationship.id.0, &relationship.properties)
                })
                || target_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&relationship.target))
            {
                return GraphScanControl::Continue;
            }
            match self.node_owned(relationship.target) {
                Ok(Some(target))
                    if target_label_id.is_none_or(|label| target.labels.contains(&label)) =>
                {
                    ids.insert(relationship.target);
                    if ids.len() > max_ids {
                        callback_error = Some(HawDBError::Execution(format!(
                            "mutation would exceed max_mutation_affected_rows {max_ids}"
                        )));
                        return GraphScanControl::Stop;
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    callback_error = Some(error);
                    return GraphScanControl::Stop;
                }
            }
            GraphScanControl::Continue
        })?;
        if let Some(error) = callback_error {
            return Err(error);
        }
        Ok(ids.into_iter().collect())
    }

    pub(super) fn relationship_target_node_ids_with_pending_bounded(
        &self,
        catalog: &Catalog,
        request: &RelationshipTargetNodeDelete,
        pending_nodes: &[PendingNode],
        pending_relationships: &[PendingRelationship],
        max_ids: usize,
    ) -> Result<Vec<NodeId>> {
        let Some(source_label_id) = endpoint_label_id(catalog, &request.source_label) else {
            return Ok(Vec::new());
        };
        let Some(target_label_id) = endpoint_label_id(catalog, &request.target_label) else {
            return Ok(Vec::new());
        };
        let Some(rel_type_id) = catalog.rel_type_id(&request.rel_type) else {
            return Ok(Vec::new());
        };
        // `None`: an unconstrained source matches every relationship.
        let source_ids = (source_label_id.is_some() || request.source_filter.is_some())
            .then(|| {
                self.matching_node_ids_with_pending_bounded(
                    source_label_id,
                    request.source_filter.as_ref(),
                    pending_nodes,
                    max_ids,
                    "max_mutation_affected_rows",
                )
            })
            .transpose()?
            .map(|ids| ids.into_iter().collect::<BTreeSet<_>>());
        if source_ids.as_ref().is_some_and(BTreeSet::is_empty) {
            return Ok(Vec::new());
        }
        let target_ids = request
            .target_filter
            .as_ref()
            .map(|filter| {
                self.matching_node_ids_with_pending_bounded(
                    target_label_id,
                    Some(filter),
                    pending_nodes,
                    max_ids,
                    "max_mutation_affected_rows",
                )
                .map(|ids| ids.into_iter().collect::<BTreeSet<_>>())
            })
            .transpose()?;
        if target_ids.as_ref().is_some_and(BTreeSet::is_empty) {
            return Ok(Vec::new());
        }
        let mut ids = self.relationship_target_node_ids_bounded(catalog, request, max_ids)?;
        for (relationship_id, source, target, pending_rel_type_id, properties) in
            pending_relationships
        {
            if *pending_rel_type_id != rel_type_id
                || source_ids.as_ref().is_some_and(|ids| !ids.contains(source))
                || request.rel_filter.as_ref().is_some_and(|filter| {
                    !property_filter_matches(filter, relationship_id.0, properties)
                })
                || !node_matches_label_and_filter(
                    self,
                    pending_nodes,
                    *target,
                    target_label_id,
                    request.target_filter.as_ref(),
                )?
                || target_ids.as_ref().is_some_and(|ids| !ids.contains(target))
            {
                continue;
            }
            ids.push(*target);
            if ids.len() > max_ids {
                return Err(HawDBError::Execution(format!(
                    "mutation would exceed max_mutation_affected_rows {max_ids}"
                )));
            }
        }
        Ok(ids
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect())
    }

    pub fn set_relationship_property(
        &mut self,
        catalog: &mut Catalog,
        update: RelationshipPropertyUpdate,
    ) -> Result<Vec<RelId>> {
        self.set_relationship_properties(
            catalog,
            RelationshipPropertiesUpdate {
                source_label: update.source_label,
                filter: update.filter,
                rel_type: update.rel_type,
                target_label: update.target_label,
                target_filter: update.target_filter,
                rel_filter: update.rel_filter,
                assignments: vec![RelationshipSetAssignment {
                    property: update.property,
                    value: update.value,
                }],
            },
        )
    }

    pub fn set_relationship_properties(
        &mut self,
        catalog: &mut Catalog,
        update: RelationshipPropertiesUpdate,
    ) -> Result<Vec<RelId>> {
        let Some(source_label_id) = endpoint_label_id(catalog, &update.source_label) else {
            return Ok(Vec::new());
        };
        let Some(target_label_id) = endpoint_label_id(catalog, &update.target_label) else {
            return Ok(Vec::new());
        };
        let Some(rel_type_id) = catalog.rel_type_id(&update.rel_type) else {
            return Ok(Vec::new());
        };
        // `None`: an unconstrained source matches every relationship.
        let source_ids = (source_label_id.is_some() || update.filter.is_some())
            .then(|| self.matching_node_ids(catalog, source_label_id, update.filter.as_ref()))
            .transpose()?
            .map(|ids| ids.into_iter().collect::<BTreeSet<_>>());
        if source_ids.as_ref().is_some_and(BTreeSet::is_empty) {
            return Ok(Vec::new());
        }
        let mut ids = Vec::new();
        for relationship in self.relationship_records_owned() {
            let relationship = relationship?;
            if relationship.rel_type != rel_type_id
                || source_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&relationship.source))
                || update.rel_filter.as_ref().is_some_and(|filter| {
                    !property_filter_matches(filter, relationship.id.0, &relationship.properties)
                })
            {
                continue;
            }
            if self.node_owned(relationship.target)?.is_some_and(|target| {
                target_label_id.is_none_or(|label| target.labels.contains(&label))
                    && update.target_filter.as_ref().is_none_or(|filter| {
                        property_filter_matches(filter, target.id.0, &target.properties)
                    })
            }) {
                ids.push(relationship.id);
            }
        }
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut ops =
            ids.iter()
                .flat_map(|id| {
                    update.assignments.iter().map(move |assignment| {
                        WalOp::SetRelationshipProperty {
                            id: *id,
                            property: assignment.property.clone(),
                            value: assignment.value.clone(),
                        }
                    })
                })
                .collect::<Vec<_>>();
        fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok(ids)
    }

    pub fn create_connected_nodes(
        &mut self,
        catalog: &mut Catalog,
        mut request: ConnectedNodesCreate,
    ) -> Result<(NodeId, RelId, NodeId)> {
        let mut clock = lazy_creation_clock(None);
        catalog.fill_creation_defaults(
            TableKind::Node,
            &request.source_label,
            &mut request.source_properties,
            &mut clock,
        );
        catalog.fill_creation_defaults(
            TableKind::Node,
            &request.target_label,
            &mut request.target_properties,
            &mut clock,
        );
        catalog.fill_creation_defaults(
            TableKind::Relationship,
            &request.rel_type,
            &mut request.rel_properties,
            &mut clock,
        );
        let source_label_id = catalog.get_or_create_label(&request.source_label);
        let target_label_id = catalog.get_or_create_label(&request.target_label);
        let rel_type_id = catalog.get_or_create_rel_type(&request.rel_type);
        let source = NodeId(self.next_node_id);
        let target = NodeId(self.next_node_id + 1);
        let relationship = RelId(self.next_rel_id);
        let mut ops = vec![
            WalOp::CreateNode {
                id: source,
                label: request.source_label.clone(),
                properties: request.source_properties.clone(),
            },
            WalOp::CreateNode {
                id: target,
                label: request.target_label.clone(),
                properties: request.target_properties.clone(),
            },
            WalOp::CreateRelationship {
                id: relationship,
                source,
                target,
                rel_type: request.rel_type.clone(),
                properties: request.rel_properties.clone(),
            },
        ];
        fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        self.apply_create_node(catalog, source, source_label_id, request.source_properties);
        self.apply_create_node(catalog, target, target_label_id, request.target_properties);
        self.apply_create_relationship(
            relationship,
            source,
            target,
            rel_type_id,
            request.rel_properties,
        );
        self.finish_non_relational_commit();
        Ok((source, relationship, target))
    }

    pub fn merge_connected_nodes(
        &mut self,
        catalog: &mut Catalog,
        request: ConnectedNodesCreate,
    ) -> Result<(NodeId, RelId, NodeId, bool)> {
        let source_label_id = catalog.get_or_create_label(&request.source_label);
        let target_label_id = catalog.get_or_create_label(&request.target_label);
        let rel_type_id = catalog.get_or_create_rel_type(&request.rel_type);
        let source = self.find_node_by_label_and_properties(
            catalog,
            source_label_id,
            &request.source_properties,
        )?;
        let target = self.find_node_by_label_and_properties(
            catalog,
            target_label_id,
            &request.target_properties,
        )?;
        if let (Some(source), Some(target)) = (source, target)
            && let Some(relationship) = self.find_relationship_by_properties(
                source,
                target,
                rel_type_id,
                &request.rel_properties,
            )?
        {
            return Ok((source, relationship, target, false));
        }

        let source = source.unwrap_or(NodeId(self.next_node_id));
        let target = target.unwrap_or_else(|| {
            if source.0 == self.next_node_id {
                NodeId(self.next_node_id + 1)
            } else {
                NodeId(self.next_node_id)
            }
        });
        let relationship = RelId(self.next_rel_id);
        let mut ops = self.merge_connected_node_ops(&request, source, target, relationship)?;
        fill_creation_defaults(catalog, &mut ops, &mut lazy_creation_clock(None));
        self.validate_constraints_for_ops(catalog, &ops)?;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for op in ops {
            self.apply_wal_op(catalog, op)?;
        }
        self.finish_non_relational_commit();
        Ok((source, relationship, target, true))
    }

    pub(super) fn relational_primary_key_changes_from_wal_ops(
        &self,
        ops: &[WalOp],
    ) -> Result<Option<hawdb_storage::relational::RelationalPrimaryKeyChangeCapture>> {
        self.relational_primary_key_changes_from_wal_ops_with_work_context(ops, None)
    }

    pub(super) fn relational_primary_key_changes_from_wal_ops_with_work_context(
        &self,
        ops: &[WalOp],
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Option<hawdb_storage::relational::RelationalPrimaryKeyChangeCapture>> {
        let mut captures = Vec::new();
        collect_relational_primary_key_changes_from_wal_ops(ops, &mut captures, work)?;
        if captures.len() > 1 {
            return Ok(Some(
                hawdb_storage::relational::RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                    reason: hawdb_storage::relational::RelationalPrimaryKeyChangeRebuildReason::MultipleRelationalTransactions,
                },
            ));
        }
        Ok(captures.pop())
    }

    pub(super) fn find_node_by_label_and_properties(
        &self,
        catalog: &Catalog,
        label_id: LabelId,
        properties: &BTreeMap<String, Value>,
    ) -> Result<Option<NodeId>> {
        let cold_projection = self
            .canonical_base
            .as_ref()
            .zip(self.persistent_property_projection.as_ref());
        // A newly declared index may cover the resident delta but not the
        // canonical base. Only a complete checkpoint projection can exclude it.
        // Choose the first eligible key in BTreeMap order; recheck every match property.
        if let Some((property, value)) = properties.iter().find(|(property, _)| {
            catalog.has_scalar_property_index(label_id, property)
                && (!self.canonical_base_out_of_core
                    || cold_projection.is_some_and(|(_, projection)| {
                        projection.manifest().supports(
                            label_id,
                            property,
                            PersistentPropertyProjectionKind::Equality,
                        )
                    }))
        }) {
            let mut found = self
                .seek_nodes_by_property(label_id, property, value)
                .find(|node| properties_contain_all(&node.properties, properties))
                .map(|node| node.id);
            let mut scan_fallback = false;
            if self.canonical_base_out_of_core
                && let Some((reader, projection)) = cold_projection
            {
                if !projection.is_poisoned()
                    && self.cold_merge_index_is_low_selectivity(catalog, label_id, property)
                {
                    reader
                        .scan_nodes_by_property_control(label_id, property, value, |node| {
                            if found.is_some_and(|id| node.id >= id) {
                                return Ok(CanonicalScanControl::Stop);
                            }
                            if !self.node_tombstones.contains(&node.id)
                                && !self.nodes.contains_key(&node.id)
                                && properties_contain_all(&node.properties, properties)
                            {
                                found = Some(node.id);
                                return Ok(CanonicalScanControl::Stop);
                            }
                            Ok(CanonicalScanControl::Continue)
                        })
                        .map_err(canonical_segment_error)?;
                    return Ok(found);
                }
                // Repeated point reads revisit canonical segment framing. Bound
                // this work when selectivity statistics are missing or stale.
                let mut point_reads = 0;
                let (report, _) = projection
                    .scan_equality_candidates(label_id, property, value, |node_id| {
                        if self.node_tombstones.contains(&node_id)
                            || self.nodes.contains_key(&node_id)
                            || found.is_some_and(|id| node_id >= id)
                        {
                            return Ok(CanonicalScanControl::Continue);
                        }
                        if point_reads == MAX_COLD_MERGE_POINT_READS {
                            scan_fallback = true;
                            return Ok(CanonicalScanControl::Stop);
                        }
                        point_reads += 1;
                        let node = reader.get_node(node_id)?.ok_or_else(|| {
                            PersistentPropertyProjectionError::Corrupt(format!(
                                "property projection references missing canonical node {}",
                                node_id.0
                            ))
                        })?;
                        if !node.labels.contains(&label_id)
                            || node.properties.get(property) != Some(value)
                        {
                            return Err(PersistentPropertyProjectionError::Corrupt(format!(
                                "property projection candidate {} fails its canonical equality predicate",
                                node_id.0
                            )));
                        }
                        // Preserve the scan's first match across base and delta
                        // without collecting or sorting the candidate IDs.
                        if properties_contain_all(&node.properties, properties) {
                            found = Some(node_id);
                        }
                        Ok(CanonicalScanControl::Continue)
                    })
                    .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
                self.graph_index_read_metrics
                    .record_property(PersistentGraphIndexClass::NodeEquality, report);
            }
            if !scan_fallback {
                return Ok(found);
            }
        }
        let mut found = None;
        self.visit_nodes_owned(Some(label_id), |node| {
            if properties_contain_all(&node.properties, properties) {
                found = Some(node.id);
                GraphScanControl::Stop
            } else {
                GraphScanControl::Continue
            }
        })?;
        Ok(found)
    }

    fn cold_merge_index_is_low_selectivity(
        &self,
        catalog: &Catalog,
        label_id: LabelId,
        property: &str,
    ) -> bool {
        // Statistics only select a scan; they never establish a match or miss.
        // The canonical scan still uses its Bloom filter for absent keys.
        catalog
            .property_index_id(label_id, property)
            .and_then(|index| self.checkpoint_statistics.index_samples.get(&index))
            .is_some_and(|sample| {
                sample.estimated_unique_values().is_some_and(|unique| {
                    sample.index_size > unique.saturating_mul(MAX_COLD_MERGE_POINT_READS as u64)
                })
            })
    }

    pub(super) fn find_relationship_by_properties(
        &self,
        source: NodeId,
        target: NodeId,
        rel_type_id: RelTypeId,
        properties: &BTreeMap<String, Value>,
    ) -> Result<Option<RelId>> {
        let mut found = None;
        // Match the key first; fetch the record only for candidate edges to
        // `target` (#2161: checkpointed entries carry no record).
        self.visit_adjacent_relationship_refs(
            source,
            Some(rel_type_id),
            AdjacencyDirection::Outgoing,
            |relationship| {
                if relationship.target == target
                    && relationship.with_record(|record| &record.properties == properties)?
                {
                    found = Some(relationship.id);
                    Ok(GraphScanControl::Stop)
                } else {
                    Ok(GraphScanControl::Continue)
                }
            },
        )?;
        Ok(found)
    }

    pub(super) fn find_relationship_by_property_subset(
        &self,
        source: NodeId,
        target: NodeId,
        rel_type_id: RelTypeId,
        properties: &BTreeMap<String, Value>,
    ) -> Result<Option<RelId>> {
        let mut found = None;
        self.visit_adjacent_relationship_refs(
            source,
            Some(rel_type_id),
            AdjacencyDirection::Outgoing,
            |relationship| {
                if relationship.target == target
                    && (properties.is_empty()
                        || relationship.with_record(|record| {
                            properties_contain_all(&record.properties, properties)
                        })?)
                {
                    found = Some(relationship.id);
                    Ok(GraphScanControl::Stop)
                } else {
                    Ok(GraphScanControl::Continue)
                }
            },
        )?;
        Ok(found)
    }

    pub(super) fn find_relationships_by_property_subset(
        &self,
        source: NodeId,
        target: NodeId,
        rel_type_id: RelTypeId,
        properties: &BTreeMap<String, Value>,
        overrides: &BTreeMap<RelId, BTreeMap<String, Value>>,
    ) -> Result<Vec<RelId>> {
        let mut found = Vec::new();
        self.visit_adjacent_relationship_refs(
            source,
            Some(rel_type_id),
            AdjacencyDirection::Outgoing,
            |relationship| {
                if relationship.target == target {
                    let matches = if properties.is_empty() {
                        true
                    } else if let Some(updated) = overrides.get(&relationship.id) {
                        properties_contain_all(updated, properties)
                    } else {
                        relationship.with_record(|record| {
                            properties_contain_all(&record.properties, properties)
                        })?
                    };
                    if matches {
                        found.push(relationship.id);
                    }
                }
                Ok(GraphScanControl::Continue)
            },
        )?;
        Ok(found)
    }

    fn merge_connected_node_ops(
        &self,
        request: &ConnectedNodesCreate,
        source: NodeId,
        target: NodeId,
        relationship: RelId,
    ) -> Result<Vec<WalOp>> {
        let mut ops = Vec::new();
        if !self.contains_node(source)? {
            ops.push(WalOp::CreateNode {
                id: source,
                label: request.source_label.clone(),
                properties: request.source_properties.clone(),
            });
        }
        if !self.contains_node(target)? {
            ops.push(WalOp::CreateNode {
                id: target,
                label: request.target_label.clone(),
                properties: request.target_properties.clone(),
            });
        }
        ops.push(WalOp::CreateRelationship {
            id: relationship,
            source,
            target,
            rel_type: request.rel_type.clone(),
            properties: request.rel_properties.clone(),
        });
        Ok(ops)
    }

    fn matching_node_ids(
        &self,
        catalog: &Catalog,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
    ) -> Result<Vec<NodeId>> {
        if !self.canonical_base_out_of_core {
            return Ok(self
                .scan_nodes_with_filter_pruning(catalog, label_id, filter)
                .nodes
                .into_iter()
                .map(|node| node.id)
                .collect());
        }
        let mut ids = Vec::new();
        self.visit_nodes_owned(label_id, |node| {
            if filter
                .is_none_or(|filter| property_filter_matches(filter, node.id.0, &node.properties))
            {
                ids.push(node.id);
            }
            GraphScanControl::Continue
        })?;
        Ok(ids)
    }

    pub(super) fn matching_node_ids_bounded(
        &self,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
        max_ids: usize,
        limit_name: &str,
    ) -> Result<Vec<NodeId>> {
        self.matching_node_ids_bounded_indexed(None, label_id, filter, max_ids, limit_name)
    }

    /// Committed node IDs matching `label_id` and `filter`.
    ///
    /// `indexed_catalog` names the catalog whose property indexes this store
    /// has populated (the committed catalog, never one with indexes staged in
    /// the same transaction). With it, an equality term on an indexed property
    /// seeks candidates instead of decoding the whole label; every candidate is
    /// rechecked against the full filter.
    pub(super) fn matching_node_ids_bounded_indexed(
        &self,
        indexed_catalog: Option<&Catalog>,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
        max_ids: usize,
        limit_name: &str,
    ) -> Result<Vec<NodeId>> {
        if let Some(ids) =
            self.indexed_matching_node_ids(indexed_catalog, label_id, filter, max_ids, limit_name)?
        {
            return Ok(ids);
        }
        if let Some((values, recheck)) = filter.and_then(internal_id_candidates) {
            let mut ids = BTreeSet::new();
            for value in values {
                let Value::Int(value) = value else { continue };
                let id = NodeId(*value as u64);
                if ids.contains(&id) {
                    continue;
                }
                let matches = self.node_owned(id)?.is_some_and(|node| {
                    label_id.is_none_or(|label| node.labels.contains(&label))
                        && recheck
                            .iter()
                            .all(|filter| property_filter_matches(filter, id.0, &node.properties))
                });
                if matches {
                    if ids.len() == max_ids {
                        return Err(HawDBError::Execution(format!(
                            "mutation would exceed {limit_name} {max_ids}"
                        )));
                    }
                    ids.insert(id);
                }
            }
            return Ok(ids.into_iter().collect());
        }
        record_matched_node_label_scan();
        self.graph_index_read_metrics
            .record_mutation_target_label_scan();
        // Decode only the properties the filter reads: a matched node needs
        // its id here, never its full record.
        let mut required = BTreeSet::new();
        if let Some(filter) = filter {
            collect_filter_properties(filter, &mut required);
        }
        let mut ids = Vec::with_capacity(max_ids.min(1024));
        let mut exceeded = false;
        self.visit_projected_nodes_owned(label_id, &required, |node| {
            if filter
                .is_none_or(|filter| property_filter_matches(filter, node.id.0, &node.properties))
            {
                if ids.len() == max_ids {
                    exceeded = true;
                    return GraphScanControl::Stop;
                }
                ids.push(node.id);
            }
            GraphScanControl::Continue
        })?;
        if exceeded {
            return Err(HawDBError::Execution(format!(
                "mutation would exceed {limit_name} {max_ids}"
            )));
        }
        Ok(ids)
    }

    fn indexed_matching_node_ids(
        &self,
        indexed_catalog: Option<&Catalog>,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
        max_ids: usize,
        limit_name: &str,
    ) -> Result<Option<Vec<NodeId>>> {
        let (Some(catalog), Some(label_id), Some(filter)) = (indexed_catalog, label_id, filter)
        else {
            return Ok(None);
        };
        let cold_projection = self
            .canonical_base
            .as_ref()
            .zip(self.persistent_property_projection.as_ref());
        // The resident index covers every resident node; nodes left in an
        // out-of-core canonical base also need a complete equality projection.
        let out_of_core = self.canonical_base_out_of_core && self.canonical_base.is_some();
        let projection_serves = |property: &str| {
            cold_projection.is_some_and(|(_, projection)| {
                !projection.is_poisoned()
                    && projection.manifest().supports(
                        label_id,
                        property,
                        PersistentPropertyProjectionKind::Equality,
                    )
            })
        };
        let terms = equality_seek_terms(filter);
        // Prefer an index the projection serves. An out-of-core index it does
        // not serve yet still seeks resident nodes and scans the canonical
        // base by property, as reads do, instead of scanning the label (#2019).
        let Some((property, values)) = terms
            .iter()
            .find(|(property, _)| {
                catalog.has_scalar_property_index(label_id, property)
                    && (!out_of_core || projection_serves(property))
            })
            .or_else(|| {
                terms.iter().find(|(property, _)| {
                    out_of_core && catalog.has_scalar_property_index(label_id, property)
                })
            })
            .copied()
        else {
            return Ok(None);
        };
        let canonical_property_scan = out_of_core && !projection_serves(property);
        let matches = |node: &NodeRecord| {
            node.labels.contains(&label_id)
                && property_filter_matches(filter, node.id.0, &node.properties)
        };
        if canonical_property_scan {
            self.graph_index_read_metrics
                .record_mutation_target_property_scan();
        } else {
            self.graph_index_read_metrics
                .record_mutation_target_index_seek();
        }
        // The cap is checked before each new distinct match, as the label scan
        // does, so a high-fanout key under a small limit stops at the first
        // excess match instead of collecting (and, out of core, hydrating)
        // the whole posting list.
        let mut ids = BTreeSet::new();
        let mut exceeded = false;
        'values: for value in values {
            for node in self.seek_nodes_by_property(label_id, property, value) {
                self.graph_index_read_metrics
                    .record_mutation_target_index_candidate();
                if matches(node) && !ids.contains(&node.id) {
                    if ids.len() == max_ids {
                        exceeded = true;
                        break 'values;
                    }
                    ids.insert(node.id);
                }
            }
            if canonical_property_scan {
                let reader = self
                    .canonical_base
                    .as_ref()
                    .expect("out-of-core store has a canonical base");
                reader
                    .scan_nodes_by_property_control(label_id, property, value, |node| {
                        if self.node_tombstones.contains(&node.id)
                            || self.nodes.contains_key(&node.id)
                            || ids.contains(&node.id)
                        {
                            return Ok(CanonicalScanControl::Continue);
                        }
                        self.graph_index_read_metrics
                            .record_mutation_target_index_candidate();
                        if matches(&node) {
                            if ids.len() == max_ids {
                                exceeded = true;
                                return Ok(CanonicalScanControl::Stop);
                            }
                            ids.insert(node.id);
                        }
                        Ok(CanonicalScanControl::Continue)
                    })
                    .map_err(canonical_segment_error)?;
                if exceeded {
                    break 'values;
                }
            } else if out_of_core && let Some((reader, projection)) = cold_projection {
                let (report, _) = projection
                    .scan_equality_candidates(label_id, property, value, |node_id| {
                        if self.node_tombstones.contains(&node_id)
                            || self.nodes.contains_key(&node_id)
                            || ids.contains(&node_id)
                        {
                            return Ok(CanonicalScanControl::Continue);
                        }
                        self.graph_index_read_metrics
                            .record_mutation_target_index_candidate();
                        let node = reader.get_node(node_id)?.ok_or_else(|| {
                            PersistentPropertyProjectionError::Corrupt(format!(
                                "property projection references missing canonical node {}",
                                node_id.0
                            ))
                        })?;
                        if matches(&node) {
                            if ids.len() == max_ids {
                                exceeded = true;
                                return Ok(CanonicalScanControl::Stop);
                            }
                            ids.insert(node_id);
                        }
                        Ok(CanonicalScanControl::Continue)
                    })
                    .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
                self.graph_index_read_metrics
                    .record_property(PersistentGraphIndexClass::NodeEquality, report);
                if exceeded {
                    break 'values;
                }
            }
        }
        if exceeded {
            return Err(HawDBError::Execution(format!(
                "mutation would exceed {limit_name} {max_ids}"
            )));
        }
        Ok(Some(ids.into_iter().collect()))
    }

    pub(super) fn matching_node_ids_with_pending_bounded(
        &self,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
        pending_nodes: &[PendingNode],
        max_ids: usize,
        limit_name: &str,
    ) -> Result<Vec<NodeId>> {
        self.matching_node_ids_with_pending_bounded_indexed(
            None,
            label_id,
            filter,
            pending_nodes,
            max_ids,
            limit_name,
        )
    }

    pub(super) fn matching_node_ids_with_pending_bounded_indexed(
        &self,
        indexed_catalog: Option<&Catalog>,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
        pending_nodes: &[PendingNode],
        max_ids: usize,
        limit_name: &str,
    ) -> Result<Vec<NodeId>> {
        let mut ids = self.matching_node_ids_bounded_indexed(
            indexed_catalog,
            label_id,
            filter,
            max_ids,
            limit_name,
        )?;
        for id in Self::pending_node_ids_matching(label_id, filter, pending_nodes) {
            if ids.len() == max_ids {
                return Err(HawDBError::Execution(format!(
                    "mutation would exceed {limit_name} {max_ids}"
                )));
            }
            ids.push(id);
        }
        Ok(ids)
    }

    pub(super) fn pending_node_ids_matching(
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
        pending_nodes: &[PendingNode],
    ) -> Vec<NodeId> {
        if pending_nodes.is_empty() {
            return Vec::new();
        }
        if let Some((values, recheck)) = filter.and_then(internal_id_candidates) {
            return values
                .iter()
                .filter_map(|value| {
                    let Value::Int(value) = value else {
                        return None;
                    };
                    let id = NodeId(*value as u64);
                    let (_, label, properties) =
                        &pending_nodes[pending_node_index(pending_nodes, id)?];
                    (label_id.is_none_or(|expected| expected == *label)
                        && recheck
                            .iter()
                            .all(|filter| property_filter_matches(filter, id.0, properties)))
                    .then_some(id)
                })
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
        }
        pending_nodes
            .iter()
            .filter(|(id, pending_label_id, properties)| {
                label_id.is_none_or(|label_id| *pending_label_id == label_id)
                    && filter.is_none_or(|filter| property_filter_matches(filter, id.0, properties))
            })
            .map(|(id, _, _)| *id)
            .collect()
    }

    fn delete_node_ops(&self, ids: &[NodeId], detach: bool) -> Result<Vec<WalOp>> {
        self.delete_node_ops_bounded(ids, detach, usize::MAX)
    }

    pub(super) fn delete_node_ops_bounded(
        &self,
        ids: &[NodeId],
        detach: bool,
        max_operations: usize,
    ) -> Result<Vec<WalOp>> {
        ensure_graph_read_flags_usable(&self.integrity_poisoned, &self.post_wal_apply_poisoned)?;
        let mut relationship_ids = BTreeSet::new();
        for id in ids {
            for direction in [AdjacencyDirection::Outgoing, AdjacencyDirection::Incoming] {
                self.visit_adjacent_relationship_refs(*id, None, direction, |relationship| {
                    if !detach {
                        return Err(HawDBError::Storage(format!(
                            "node {} has relationships; use DETACH DELETE",
                            id.0
                        )));
                    }
                    relationship_ids.insert(relationship.id);
                    if relationship_ids.len().saturating_add(ids.len()) > max_operations {
                        return Err(HawDBError::Execution(format!(
                            "mutation would exceed max_mutation_operations {max_operations}"
                        )));
                    }
                    Ok(GraphScanControl::Continue)
                })?;
            }
        }
        if ids.len() > max_operations {
            return Err(HawDBError::Execution(format!(
                "mutation would exceed max_mutation_operations {max_operations}"
            )));
        }
        let mut ops = relationship_ids
            .into_iter()
            .map(|id| WalOp::DeleteRelationship { id })
            .collect::<Vec<_>>();
        ops.extend(ids.iter().copied().map(|id| WalOp::DeleteNode { id }));
        Ok(ops)
    }
}

fn collect_relational_primary_key_changes_from_wal_ops(
    ops: &[WalOp],
    captures: &mut Vec<hawdb_storage::relational::RelationalPrimaryKeyChangeCapture>,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<()> {
    for op in ops {
        let unit = work
            .map(|work| work.start_unit().map_err(HawDBError::from_storage_error))
            .transpose()?;
        match op {
            WalOp::Relational { record } => {
                // This unit controls traversal to the record. Its codec's
                // allocations and interior loops are a separate boundary.
                if let Some(unit) = unit {
                    unit.finish();
                }
                if let Some(work) = work {
                    work.checkpoint().map_err(HawDBError::from_storage_error)?;
                }
                let batch = decode_relational_wal_batch(record, RelationalDecodeLimits::wal())
                    .map_err(crate::relational::RelationalError::into_wal_recovery_error)?;
                captures.push(batch.primary_key_changes.unwrap_or(
                    hawdb_storage::relational::RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                        reason: hawdb_storage::relational::RelationalPrimaryKeyChangeRebuildReason::MissingWalCapture,
                    },
                ));
            }
            WalOp::RelationalSnapshot { .. } => {
                captures.push(
                    hawdb_storage::relational::RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                        reason:
                            hawdb_storage::relational::RelationalPrimaryKeyChangeRebuildReason::SnapshotReplacement,
                    },
                );
                if let Some(unit) = unit {
                    unit.finish();
                }
            }
            WalOp::Batch(ops) => {
                if let Some(unit) = unit {
                    unit.finish();
                }
                collect_relational_primary_key_changes_from_wal_ops(ops, captures, work)?;
            }
            _ => {
                if let Some(unit) = unit {
                    unit.finish();
                }
            }
        }
    }
    if let Some(work) = work {
        work.checkpoint().map_err(HawDBError::from_storage_error)?;
    }
    Ok(())
}

// Membership is established by the candidate loop. Rechecking the leading
// IdIn for each candidate would turn a fan-out endpoint into quadratic work.
/// Every property name `filter` reads.
fn collect_filter_properties(filter: &PropertyFilter, out: &mut BTreeSet<String>) {
    match filter {
        PropertyFilter::And(filters) | PropertyFilter::Or(filters) => {
            for filter in filters {
                collect_filter_properties(filter, out);
            }
        }
        PropertyFilter::Not(filter) => collect_filter_properties(filter, out),
        PropertyFilter::IdEq { .. }
        | PropertyFilter::IdNotEq { .. }
        | PropertyFilter::IdRange { .. }
        | PropertyFilter::IdIn { .. } => {}
        PropertyFilter::Eq { property, .. }
        | PropertyFilter::NotEq { property, .. }
        | PropertyFilter::IsNull { property }
        | PropertyFilter::IsNotNull { property }
        | PropertyFilter::In { property, .. }
        | PropertyFilter::ListContains { property, .. }
        | PropertyFilter::ListContainsLower { property, .. }
        | PropertyFilter::Contains { property, .. }
        | PropertyFilter::StartsWith { property, .. }
        | PropertyFilter::EndsWith { property, .. }
        | PropertyFilter::RegexMatch { property, .. }
        | PropertyFilter::DefaultIfNullOrEq { property, .. }
        | PropertyFilter::Range { property, .. } => {
            out.insert(property.clone());
        }
    }
}

/// Equality terms an index can seek: `property = value` or `property IN
/// values`, alone or as a conjunct. NULL and float operands are left to the
/// scan (NULL never matches; float equality and index key order differ on NaN).
fn equality_seek_terms(filter: &PropertyFilter) -> Vec<(&str, &[Value])> {
    fn seekable(values: &[Value]) -> bool {
        values
            .iter()
            .all(|value| !matches!(value, Value::Null | Value::Float(_)))
    }
    fn term(filter: &PropertyFilter) -> Option<(&str, &[Value])> {
        match filter {
            PropertyFilter::Eq { property, value } if seekable(std::slice::from_ref(value)) => {
                Some((property.as_str(), std::slice::from_ref(value)))
            }
            PropertyFilter::In { property, values } if seekable(values) => {
                Some((property.as_str(), values.as_slice()))
            }
            _ => None,
        }
    }
    match filter {
        PropertyFilter::And(filters) => filters.iter().filter_map(term).collect(),
        filter => term(filter).into_iter().collect(),
    }
}

pub(super) fn internal_id_candidates(
    filter: &PropertyFilter,
) -> Option<(&[Value], &[PropertyFilter])> {
    match filter {
        PropertyFilter::IdEq { value } => Some((std::slice::from_ref(value), &[])),
        PropertyFilter::IdIn { values } => Some((values, &[])),
        PropertyFilter::And(filters) => match filters.first()? {
            PropertyFilter::IdEq { value } => Some((std::slice::from_ref(value), &filters[1..])),
            PropertyFilter::IdIn { values } => Some((values, &filters[1..])),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod endpoint_existence_tests {
    use super::*;

    struct Fixture(std::path::PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn create_relationship_checks_endpoints_without_cloning_large_node_properties() {
        let dir = std::env::temp_dir().join(format!(
            "hawdb-graph-mutation-endpoints-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let _fixture = Fixture(dir.clone());
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnCheckpoint,
            WalReplayConfig {
                residency_mode: StorageResidencyMode::OutOfCore,
                ..WalReplayConfig::default()
            },
        )
        .unwrap();

        let big_payload = "x".repeat(64 * 1024);
        let a = store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([("payload".into(), Value::String(big_payload.clone()))]),
            )
            .unwrap();
        let b = store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([("payload".into(), Value::String(big_payload))]),
            )
            .unwrap();

        // Missing source/target return exact error messages.
        let missing = NodeId(999_999);
        assert_eq!(
            store
                .create_relationship(&mut catalog, missing, b, "LINK", BTreeMap::new())
                .unwrap_err()
                .to_string(),
            "storage error: source node 999999 does not exist"
        );
        assert_eq!(
            store
                .create_relationship(&mut catalog, a, missing, "LINK", BTreeMap::new())
                .unwrap_err()
                .to_string(),
            "storage error: target node 999999 does not exist"
        );

        // Resident endpoint validation must not clone the 64 KiB node payloads.
        let obs = crate::test_allocator::AllocationObservation::start_all();
        store
            .create_relationship(&mut catalog, a, b, "LINK", BTreeMap::new())
            .unwrap();
        let stats = obs.finish_stats();
        assert!(
            stats.allocated_bytes < 32 * 1024,
            "create_relationship cloned endpoint node payloads: {stats:?}"
        );

        // Out-of-core canonical endpoints succeed, and tombstoned endpoints fail closed.
        store.checkpoint(&catalog).unwrap();
        assert!(store.is_out_of_core());
        let obs = crate::test_allocator::AllocationObservation::start_all();
        store
            .create_relationship(&mut catalog, a, b, "LINK", BTreeMap::new())
            .unwrap();
        let ooc_stats = obs.finish_stats();
        assert!(
            ooc_stats.allocated_bytes < 32 * 1024,
            "out-of-core create_relationship decoded endpoint payloads: {ooc_stats:?}"
        );

        let deleted = store
            .delete_nodes(
                &mut catalog,
                "Item",
                Some(&PropertyFilter::IdEq {
                    value: Value::Int(b.0 as i64),
                }),
                true,
            )
            .unwrap();
        assert_eq!(deleted, vec![b]);
        assert_eq!(
            store
                .create_relationship(&mut catalog, a, b, "LINK", BTreeMap::new())
                .unwrap_err()
                .to_string(),
            format!("storage error: target node {} does not exist", b.0)
        );
    }

    #[test]
    fn delete_node_ops_bounded_uses_adjacency_and_preserves_invariants() {
        let dir = std::env::temp_dir().join(format!(
            "hawdb-delete-node-ops-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let _fixture = Fixture(dir.clone());
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnCheckpoint,
            WalReplayConfig {
                residency_mode: StorageResidencyMode::OutOfCore,
                ..WalReplayConfig::default()
            },
        )
        .unwrap();

        let big = "z".repeat(64 * 1024);
        let isolated = store
            .create_node(&mut catalog, "Item", BTreeMap::new())
            .unwrap();
        let a = store
            .create_node(&mut catalog, "Item", BTreeMap::new())
            .unwrap();
        let b = store
            .create_node(&mut catalog, "Item", BTreeMap::new())
            .unwrap();
        let self_loop = store
            .create_relationship(
                &mut catalog,
                a,
                a,
                "LOOP",
                BTreeMap::from([("payload".into(), Value::String(big.clone()))]),
            )
            .unwrap();
        let cross = store
            .create_relationship(
                &mut catalog,
                a,
                b,
                "LINK",
                BTreeMap::from([("payload".into(), Value::String(big))]),
            )
            .unwrap();

        let assert_invariants = |s: &GraphStore, check_no_clone: bool| {
            // !detach names the first conflicting node in input order (skipping isolated).
            assert_eq!(
                s.delete_node_ops_bounded(&[isolated, b, a], false, 100)
                    .unwrap_err()
                    .to_string(),
                format!(
                    "storage error: node {} has relationships; use DETACH DELETE",
                    b.0
                )
            );
            // Self-loop, dual-endpoint delete, and duplicate ids deduplicate RelIds in sorted order.
            let obs = crate::test_allocator::AllocationObservation::start_all();
            let ops = s.delete_node_ops_bounded(&[a, b, a], true, 5).unwrap();
            let stats = obs.finish_stats();
            let summary = ops
                .into_iter()
                .map(|op| match op {
                    WalOp::DeleteRelationship { id } => (0u8, id.0),
                    WalOp::DeleteNode { id } => (1u8, id.0),
                    other => panic!("unexpected op: {other:?}"),
                })
                .collect::<Vec<_>>();
            assert_eq!(
                summary,
                vec![(0, self_loop.0), (0, cross.0), (1, a.0), (1, b.0), (1, a.0),]
            );
            if check_no_clone {
                assert!(
                    stats.allocated_bytes < 32 * 1024,
                    "delete_node_ops_bounded cloned 64 KiB relationship payload: {stats:?}"
                );
            }
            // max_operations counts unique RelIds + ids.len(): 2 + 3 = 5 passes, 4 fails.
            assert!(s
                .delete_node_ops_bounded(&[a, b, a], true, 4)
                .unwrap_err()
                .to_string()
                .contains("max_mutation_operations 4"));
        };

        // 1. Resident delta.
        assert_invariants(&store, true);

        // 2. Out-of-core checkpointed WITH canonical adjacency index.
        store.checkpoint(&catalog).unwrap();
        assert!(store.is_out_of_core());
        assert!(store.canonical_adjacency.is_some());
        assert_invariants(&store, false);

        // 3. Out-of-core checkpointed WITHOUT canonical adjacency index (endpoint-scan fallback).
        store.canonical_adjacency = None;
        assert_invariants(&store, false);

        // 4. Poisoned store fails closed.
        store
            .integrity_poisoned
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(store.delete_node_ops_bounded(&[a], true, 100).is_err());
    }
}
