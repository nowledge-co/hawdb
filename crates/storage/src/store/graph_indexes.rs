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

//! Schema and index DDL, maintenance, backfill, and constraint validation methods for [`GraphStore`].

use super::*;

#[cfg(test)]
#[path = "graph_indexes/endpoint_validation_tests.rs"]
mod endpoint_validation_tests;

impl GraphStore {
    pub(super) fn remove_stored_node_from_derived_property_indexes(
        &mut self,
        catalog: &Catalog,
        id: NodeId,
        property: &str,
    ) {
        let Some(node) = self.nodes.get(&id) else {
            return;
        };
        remove_node_composite_entries(
            &mut self.composite_property_index,
            catalog,
            node,
            Some(property),
        );
        remove_node_text_entries(
            &mut self.full_text_property_index,
            &self.property_name_interner,
            catalog,
            node,
            Some(property),
        );
    }

    pub(super) fn add_stored_node_to_derived_property_indexes(
        &mut self,
        catalog: &Catalog,
        id: NodeId,
        property: &str,
    ) {
        let Some(node) = self.nodes.get(&id) else {
            return;
        };
        add_node_composite_entries(
            &mut self.composite_property_index,
            catalog,
            node,
            Some(property),
        );
        add_node_text_entries(
            &mut self.full_text_property_index,
            &self.property_name_interner,
            catalog,
            node,
            Some(property),
        );
    }

    pub fn create_node_label(&mut self, catalog: &mut Catalog, label: &str) -> Result<LabelId> {
        if let Some(id) = catalog.label_id(label) {
            return Ok(id);
        }
        self.append_durable_wal_batch(&[WalOp::CreateNodeLabel {
            label: label.to_string(),
        }])?;
        let id = catalog.get_or_create_label(label);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_relationship_type(
        &mut self,
        catalog: &mut Catalog,
        rel_type: &str,
    ) -> Result<RelTypeId> {
        if let Some(id) = catalog.rel_type_id(rel_type) {
            return Ok(id);
        }
        self.append_durable_wal_batch(&[WalOp::CreateRelationshipType {
            rel_type: rel_type.to_string(),
        }])?;
        let id = catalog.get_or_create_rel_type(rel_type);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_node_table(&mut self, catalog: &mut Catalog, name: &str) -> Result<TableId> {
        if let Some(id) = catalog.table_id(TableKind::Node, name) {
            return Ok(id);
        }
        self.append_durable_wal_batch(&[WalOp::CreateNodeTable {
            name: name.to_string(),
        }])?;
        catalog.get_or_create_label(name);
        let id = catalog.get_or_create_table(TableKind::Node, name);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_relationship_table(
        &mut self,
        catalog: &mut Catalog,
        name: &str,
    ) -> Result<TableId> {
        if let Some(id) = catalog.table_id(TableKind::Relationship, name) {
            return Ok(id);
        }
        self.append_durable_wal_batch(&[WalOp::CreateRelationshipTable {
            name: name.to_string(),
        }])?;
        catalog.get_or_create_rel_type(name);
        let id = catalog.get_or_create_table(TableKind::Relationship, name);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_property_descriptor(
        &mut self,
        catalog: &mut Catalog,
        table_kind: TableKind,
        table: &str,
        property: &str,
        value_type: PropertyType,
        nullable: bool,
    ) -> Result<PropertyId> {
        let table_id = ensure_table_descriptor(catalog, table_kind, table);
        if let Some(id) = catalog.property_descriptor_id(table_id, property) {
            if let Some(existing) = catalog.property_descriptor(id) {
                ensure_property_declaration_matches(
                    table,
                    property,
                    existing,
                    value_type,
                    nullable,
                    None,
                    "create_property_descriptor",
                )?;
            }
            return Ok(id);
        }
        let (ops, declared, state) = property_declaration_ops(
            catalog,
            self,
            &PropertyDeclaration {
                table_kind,
                table,
                table_id,
                property,
                value_type,
                nullable,
                default: None,
            },
        )?;
        self.append_durable_wal_batch(&ops)?;
        let id = catalog.get_or_create_property_with_default(
            table_id, property, value_type, nullable, declared, state,
        );
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn alter_table_state(
        &mut self,
        catalog: &mut Catalog,
        table_kind: TableKind,
        table: &str,
        state: SchemaObjectState,
    ) -> Result<(TableId, bool)> {
        let Some(id) = catalog.table_id(table_kind, table) else {
            return Err(HawDBError::Storage(format!(
                "schema table '{table}' does not exist"
            )));
        };
        let Some(descriptor) = catalog.table_descriptor(id) else {
            return Err(HawDBError::Storage(format!(
                "schema table '{table}' does not exist"
            )));
        };
        if descriptor.state == state {
            return Ok((id, false));
        }
        self.append_durable_wal_batch(&[WalOp::AlterTableState {
            table_kind,
            table: table.to_string(),
            state,
        }])?;
        catalog.set_table_state(id, state);
        self.finish_non_relational_commit();
        Ok((id, true))
    }

    pub fn alter_property_state(
        &mut self,
        catalog: &mut Catalog,
        table_kind: TableKind,
        table: &str,
        property: &str,
        state: SchemaObjectState,
    ) -> Result<(PropertyId, bool)> {
        let Some(table_id) = catalog.table_id(table_kind, table) else {
            return Err(HawDBError::Storage(format!(
                "schema table '{table}' does not exist"
            )));
        };
        let Some(id) = catalog.property_descriptor_id(table_id, property) else {
            return Err(HawDBError::Storage(format!(
                "schema property '{table}.{property}' does not exist"
            )));
        };
        let Some(descriptor) = catalog.property_descriptor(id) else {
            return Err(HawDBError::Storage(format!(
                "schema property '{table}.{property}' does not exist"
            )));
        };
        if descriptor.state == state {
            return Ok((id, false));
        }
        if state == SchemaObjectState::Public {
            validate_property_descriptor(
                catalog,
                self,
                table_id,
                property,
                descriptor.value_type,
                descriptor.nullable,
            )?;
        }
        self.append_durable_wal_batch(&[WalOp::AlterPropertyState {
            table_kind,
            table: table.to_string(),
            property: property.to_string(),
            state,
        }])?;
        catalog.set_property_state(id, state);
        self.finish_non_relational_commit();
        Ok((id, true))
    }

    pub fn run_schema_maintenance(
        &mut self,
        catalog: &mut Catalog,
    ) -> Result<Vec<SchemaMaintenanceAction>> {
        self.run_schema_maintenance_with_budget(catalog, None)
    }

    pub fn run_bounded_schema_maintenance(
        &mut self,
        catalog: &mut Catalog,
        max_estimated_operations: usize,
    ) -> Result<Vec<SchemaMaintenanceAction>> {
        self.run_schema_maintenance_with_budget(catalog, Some(max_estimated_operations))
    }

    fn run_schema_maintenance_with_budget(
        &mut self,
        catalog: &mut Catalog,
        max_estimated_operations: Option<usize>,
    ) -> Result<Vec<SchemaMaintenanceAction>> {
        let mut ops = Vec::new();
        let mut data_ops = Vec::new();
        let mut actions = Vec::new();
        let mut used_estimated_operations = 0usize;

        let gc_table_ids = catalog
            .table_descriptors()
            .filter(|table| table.state == SchemaObjectState::Gc)
            .map(|table| table.id)
            .collect::<BTreeSet<_>>();

        for property in catalog.property_descriptors() {
            if gc_table_ids.contains(&property.table_id) {
                continue;
            }
            let Some(table) = catalog.table_descriptor(property.table_id) else {
                continue;
            };
            match property.state {
                SchemaObjectState::Backfill if property.default.is_some() => {
                    // Fill records that lack the property, bounded by the
                    // remaining budget. The advance to Validating shares the
                    // atomic WAL batch of the final fills, so a crash leaves
                    // either a resumable Backfill or a completed one.
                    let backfill_value = property
                        .default
                        .as_ref()
                        .map(|default| default.backfill_value.clone())
                        .unwrap_or(Value::Null);
                    let remaining_budget = max_estimated_operations
                        .map(|max| max.saturating_sub(used_estimated_operations));
                    if remaining_budget == Some(0) {
                        continue;
                    }
                    let cursor = catalog.property_backfill_cursor(property.id);
                    let batch = property_backfill_ops_from(
                        catalog,
                        self,
                        table,
                        &property.name,
                        &backfill_value,
                        cursor,
                        remaining_budget,
                    );
                    used_estimated_operations =
                        used_estimated_operations.saturating_add(batch.ops.len().max(1));
                    let filled = batch.ops.len();
                    data_ops.extend(batch.ops);
                    if batch.complete {
                        ops.push(WalOp::AlterPropertyState {
                            table_kind: table.kind,
                            table: table.name.clone(),
                            property: property.name.clone(),
                            state: SchemaObjectState::Validating,
                        });
                    } else if let Some(last_record_id) = batch.last_record_id {
                        ops.push(WalOp::AdvancePropertyBackfillCursor {
                            table_kind: table.kind,
                            table: table.name.clone(),
                            property: property.name.clone(),
                            last_record_id,
                        });
                    }
                    actions.push(SchemaMaintenanceAction {
                        object_type: "property".to_string(),
                        object: format!("{}.{}", table.name, property.name),
                        from_state: property.state,
                        to_state: batch.complete.then_some(SchemaObjectState::Validating),
                        action: if batch.complete {
                            "advance".to_string()
                        } else {
                            format!("backfill {filled}")
                        },
                    });
                }
                SchemaObjectState::Backfill => {
                    let estimated_operations =
                        self.schema_table_record_count(catalog, table).max(1);
                    if !reserve_schema_maintenance_budget(
                        &mut used_estimated_operations,
                        max_estimated_operations,
                        estimated_operations,
                    ) {
                        continue;
                    }
                    validate_property_descriptor(
                        catalog,
                        self,
                        property.table_id,
                        &property.name,
                        property.value_type,
                        property.nullable,
                    )?;
                    ops.push(WalOp::AlterPropertyState {
                        table_kind: table.kind,
                        table: table.name.clone(),
                        property: property.name.clone(),
                        state: SchemaObjectState::Validating,
                    });
                    actions.push(SchemaMaintenanceAction {
                        object_type: "property".to_string(),
                        object: format!("{}.{}", table.name, property.name),
                        from_state: property.state,
                        to_state: Some(SchemaObjectState::Validating),
                        action: "advance".to_string(),
                    });
                }
                SchemaObjectState::Validating => {
                    let estimated_operations =
                        self.schema_table_record_count(catalog, table).max(1);
                    if !reserve_schema_maintenance_budget(
                        &mut used_estimated_operations,
                        max_estimated_operations,
                        estimated_operations,
                    ) {
                        continue;
                    }
                    validate_property_descriptor(
                        catalog,
                        self,
                        property.table_id,
                        &property.name,
                        property.value_type,
                        property.nullable,
                    )?;
                    ops.push(WalOp::AlterPropertyState {
                        table_kind: table.kind,
                        table: table.name.clone(),
                        property: property.name.clone(),
                        state: SchemaObjectState::Public,
                    });
                    actions.push(SchemaMaintenanceAction {
                        object_type: "property".to_string(),
                        object: format!("{}.{}", table.name, property.name),
                        from_state: property.state,
                        to_state: Some(SchemaObjectState::Public),
                        action: "advance".to_string(),
                    });
                }
                SchemaObjectState::Gc => {
                    if !reserve_schema_maintenance_budget(
                        &mut used_estimated_operations,
                        max_estimated_operations,
                        1,
                    ) {
                        continue;
                    }
                    ops.push(WalOp::GcPropertyDescriptor {
                        table_kind: table.kind,
                        table: table.name.clone(),
                        property: property.name.clone(),
                    });
                    actions.push(SchemaMaintenanceAction {
                        object_type: "property".to_string(),
                        object: format!("{}.{}", table.name, property.name),
                        from_state: property.state,
                        to_state: None,
                        action: "gc".to_string(),
                    });
                }
                SchemaObjectState::DeleteOnly
                | SchemaObjectState::WriteOnly
                | SchemaObjectState::Public => {}
            }
        }

        for table in catalog.table_descriptors() {
            match table.state {
                SchemaObjectState::Backfill => {
                    let estimated_operations =
                        self.schema_table_record_count(catalog, table).max(1);
                    if !reserve_schema_maintenance_budget(
                        &mut used_estimated_operations,
                        max_estimated_operations,
                        estimated_operations,
                    ) {
                        continue;
                    }
                    ops.push(WalOp::AlterTableState {
                        table_kind: table.kind,
                        table: table.name.clone(),
                        state: SchemaObjectState::Validating,
                    });
                    actions.push(SchemaMaintenanceAction {
                        object_type: "table".to_string(),
                        object: table.name.clone(),
                        from_state: table.state,
                        to_state: Some(SchemaObjectState::Validating),
                        action: "advance".to_string(),
                    });
                }
                SchemaObjectState::Validating => {
                    let active_property_count = catalog
                        .property_descriptors()
                        .filter(|property| {
                            property.table_id == table.id && property.state != SchemaObjectState::Gc
                        })
                        .count()
                        .max(1);
                    let estimated_operations = self
                        .schema_table_record_count(catalog, table)
                        .max(1)
                        .saturating_mul(active_property_count);
                    if !reserve_schema_maintenance_budget(
                        &mut used_estimated_operations,
                        max_estimated_operations,
                        estimated_operations,
                    ) {
                        continue;
                    }
                    validate_table_descriptor(catalog, self, table.id)?;
                    ops.push(WalOp::AlterTableState {
                        table_kind: table.kind,
                        table: table.name.clone(),
                        state: SchemaObjectState::Public,
                    });
                    actions.push(SchemaMaintenanceAction {
                        object_type: "table".to_string(),
                        object: table.name.clone(),
                        from_state: table.state,
                        to_state: Some(SchemaObjectState::Public),
                        action: "advance".to_string(),
                    });
                }
                SchemaObjectState::Gc => {
                    let properties = catalog
                        .property_descriptors()
                        .filter(|property| property.table_id == table.id)
                        .cloned()
                        .collect::<Vec<_>>();
                    let estimated_operations = properties.len().saturating_add(1);
                    if !reserve_schema_maintenance_budget(
                        &mut used_estimated_operations,
                        max_estimated_operations,
                        estimated_operations,
                    ) {
                        continue;
                    }
                    for property in properties {
                        ops.push(WalOp::GcPropertyDescriptor {
                            table_kind: table.kind,
                            table: table.name.clone(),
                            property: property.name.clone(),
                        });
                        actions.push(SchemaMaintenanceAction {
                            object_type: "property".to_string(),
                            object: format!("{}.{}", table.name, property.name),
                            from_state: property.state,
                            to_state: None,
                            action: "gc".to_string(),
                        });
                    }
                    ops.push(WalOp::GcTableDescriptor {
                        table_kind: table.kind,
                        table: table.name.clone(),
                    });
                    actions.push(SchemaMaintenanceAction {
                        object_type: "table".to_string(),
                        object: table.name.clone(),
                        from_state: table.state,
                        to_state: None,
                        action: "gc".to_string(),
                    });
                }
                SchemaObjectState::DeleteOnly
                | SchemaObjectState::WriteOnly
                | SchemaObjectState::Public => {}
            }
        }

        if ops.is_empty() && data_ops.is_empty() {
            return Ok(actions);
        }
        if !data_ops.is_empty() {
            self.validate_constraints_for_ops(catalog, &data_ops)?;
        }
        // Backfill writes precede the state changes in one atomic WAL batch.
        let data_op_count = data_ops.len();
        data_ops.extend(ops);
        let ops = data_ops;
        self.append_graph_wal_and_capture(catalog, &ops, false)?;
        for (index, op) in ops.into_iter().enumerate() {
            if index < data_op_count {
                self.apply_wal_op(catalog, op)?;
            } else {
                self.apply_schema_maintenance_op(catalog, op);
            }
        }
        self.finish_non_relational_commit();
        Ok(actions)
    }

    pub fn plan_schema_maintenance(&self, catalog: &Catalog) -> Vec<SchemaMaintenancePlanItem> {
        let mut plan = Vec::new();

        let gc_table_ids = catalog
            .table_descriptors()
            .filter(|table| table.state == SchemaObjectState::Gc)
            .map(|table| table.id)
            .collect::<BTreeSet<_>>();

        for property in catalog.property_descriptors().cloned() {
            if gc_table_ids.contains(&property.table_id) {
                continue;
            }
            let Some(table) = catalog.table_descriptor(property.table_id) else {
                continue;
            };
            let estimated_operations = self.schema_table_record_count(catalog, table).max(1);
            match property.state {
                SchemaObjectState::Backfill => {
                    plan.push(SchemaMaintenancePlanItem {
                        object_type: "property".to_string(),
                        object: format!("{}.{}", table.name, property.name),
                        from_state: property.state,
                        to_state: Some(SchemaObjectState::Validating),
                        action: "advance".to_string(),
                        estimated_operations,
                    });
                }
                SchemaObjectState::Validating => {
                    plan.push(SchemaMaintenancePlanItem {
                        object_type: "property".to_string(),
                        object: format!("{}.{}", table.name, property.name),
                        from_state: property.state,
                        to_state: Some(SchemaObjectState::Public),
                        action: "advance".to_string(),
                        estimated_operations,
                    });
                }
                SchemaObjectState::Gc => {
                    plan.push(SchemaMaintenancePlanItem {
                        object_type: "property".to_string(),
                        object: format!("{}.{}", table.name, property.name),
                        from_state: property.state,
                        to_state: None,
                        action: "gc".to_string(),
                        estimated_operations: 1,
                    });
                }
                SchemaObjectState::DeleteOnly
                | SchemaObjectState::WriteOnly
                | SchemaObjectState::Public => {}
            }
        }

        for table in catalog.table_descriptors().cloned() {
            let record_count = self.schema_table_record_count(catalog, &table).max(1);
            match table.state {
                SchemaObjectState::Backfill => {
                    plan.push(SchemaMaintenancePlanItem {
                        object_type: "table".to_string(),
                        object: table.name.clone(),
                        from_state: table.state,
                        to_state: Some(SchemaObjectState::Validating),
                        action: "advance".to_string(),
                        estimated_operations: record_count,
                    });
                }
                SchemaObjectState::Validating => {
                    let active_property_count = catalog
                        .property_descriptors()
                        .filter(|property| {
                            property.table_id == table.id && property.state != SchemaObjectState::Gc
                        })
                        .count()
                        .max(1);
                    plan.push(SchemaMaintenancePlanItem {
                        object_type: "table".to_string(),
                        object: table.name.clone(),
                        from_state: table.state,
                        to_state: Some(SchemaObjectState::Public),
                        action: "advance".to_string(),
                        estimated_operations: record_count.saturating_mul(active_property_count),
                    });
                }
                SchemaObjectState::Gc => {
                    for property in catalog
                        .property_descriptors()
                        .filter(|property| property.table_id == table.id)
                    {
                        plan.push(SchemaMaintenancePlanItem {
                            object_type: "property".to_string(),
                            object: format!("{}.{}", table.name, property.name),
                            from_state: property.state,
                            to_state: None,
                            action: "gc".to_string(),
                            estimated_operations: 1,
                        });
                    }
                    plan.push(SchemaMaintenancePlanItem {
                        object_type: "table".to_string(),
                        object: table.name.clone(),
                        from_state: table.state,
                        to_state: None,
                        action: "gc".to_string(),
                        estimated_operations: 1,
                    });
                }
                SchemaObjectState::DeleteOnly
                | SchemaObjectState::WriteOnly
                | SchemaObjectState::Public => {}
            }
        }

        plan
    }

    fn schema_table_record_count(&self, catalog: &Catalog, table: &TableDescriptor) -> usize {
        match table.kind {
            TableKind::Node => {
                let Some(label_id) = catalog.label_id(&table.name) else {
                    return 0;
                };
                self.index_label_record_count(label_id)
            }
            TableKind::Relationship => {
                let Some(rel_type_id) = catalog.rel_type_id(&table.name) else {
                    return 0;
                };
                self.relationships
                    .values()
                    .filter(|relationship| relationship.rel_type == rel_type_id)
                    .count()
            }
        }
    }

    fn index_label_record_count(&self, label_id: LabelId) -> usize {
        self.nodes
            .values()
            .filter(|node| node.labels.contains(&label_id))
            .count()
    }

    pub fn create_property_index(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        property: &str,
    ) -> Result<IndexId> {
        let label_id = catalog.get_or_create_label(label);
        if let Some(id) = catalog.property_index_id(label_id, property) {
            return Ok(id);
        }
        self.append_durable_wal_batch(&[WalOp::CreateIndex {
            label: label.to_string(),
            property: property.to_string(),
        }])?;
        let id = catalog.get_or_create_property_index(label_id, property);
        self.backfill_property_index(catalog, label_id, property);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_composite_property_index(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        properties: &[String],
    ) -> Result<IndexId> {
        if properties.len() < 2 {
            return Err(HawDBError::Storage(
                "composite index requires at least two properties".to_string(),
            ));
        }
        let label_id = catalog.get_or_create_label(label);
        if let Some(id) = catalog.composite_property_index_id(label_id, properties) {
            return Ok(id);
        }
        self.append_durable_wal_batch(&[WalOp::CreateCompositeIndex {
            label: label.to_string(),
            properties: properties.to_vec(),
        }])?;
        let id = catalog.get_or_create_composite_property_index(label_id, properties);
        self.rebuild_composite_property_index_for_descriptor(id, label_id, properties);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_range_property_index(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        property: &str,
    ) -> Result<IndexId> {
        let label_id = catalog.get_or_create_label(label);
        if let Some(id) = catalog.property_index_id_with_kind(label_id, property, IndexKind::Range)
        {
            return Ok(id);
        }
        self.append_durable_wal_batch(&[WalOp::CreateRangeIndex {
            label: label.to_string(),
            property: property.to_string(),
        }])?;
        let id =
            catalog.get_or_create_property_index_with_kind(label_id, property, IndexKind::Range);
        self.backfill_property_index(catalog, label_id, property);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_full_text_property_index(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        property: &str,
    ) -> Result<IndexId> {
        let label_id = catalog.get_or_create_label(label);
        if let Some(id) =
            catalog.property_index_id_with_kind(label_id, property, IndexKind::FullText)
        {
            return Ok(id);
        }
        self.append_durable_wal_batch(&[WalOp::CreateFullTextIndex {
            label: label.to_string(),
            property: property.to_string(),
        }])?;
        let id =
            catalog.get_or_create_property_index_with_kind(label_id, property, IndexKind::FullText);
        self.rebuild_full_text_property_index_for_descriptor(label_id, property);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn rebuild_bounded_property_index_projections(
        &mut self,
        catalog: &Catalog,
        max_estimated_operations: usize,
    ) -> Vec<PropertyIndexProjectionRebuildAction> {
        let mut actions = Vec::new();
        let mut used_estimated_operations = 0usize;

        for index in catalog.composite_property_indexes() {
            let estimated_operations = self.index_label_record_count(index.label_id).max(1);
            if !reserve_schema_maintenance_budget(
                &mut used_estimated_operations,
                Some(max_estimated_operations),
                estimated_operations,
            ) {
                continue;
            }
            let indexed_entries =
                self.rebuild_composite_property_index_projection(index.label_id, &index.properties);
            if self.canonical_base_out_of_core {
                self.checkpoint_statistics.index_samples.remove(&index.id);
            } else {
                let unique_values = composite_property_index_unique_values(
                    &self.composite_property_index,
                    index.label_id,
                    &index.properties,
                );
                self.checkpoint_statistics.index_samples.insert(
                    index.id,
                    IndexStatisticsSample::exact(indexed_entries as u64, unique_values),
                );
            }
            actions.push(PropertyIndexProjectionRebuildAction {
                index_kind: "composite".to_string(),
                label: catalog
                    .label_name(index.label_id)
                    .unwrap_or("<unknown>")
                    .to_string(),
                properties: index.properties.clone(),
                estimated_operations,
                indexed_entries,
            });
        }

        for index in catalog.property_indexes() {
            if index.kind != IndexKind::FullText {
                continue;
            }
            let estimated_operations = self.index_label_record_count(index.label_id).max(1);
            if !reserve_schema_maintenance_budget(
                &mut used_estimated_operations,
                Some(max_estimated_operations),
                estimated_operations,
            ) {
                continue;
            }
            let indexed_entries =
                self.rebuild_full_text_property_index_projection(index.label_id, &index.property);
            actions.push(PropertyIndexProjectionRebuildAction {
                index_kind: "full_text".to_string(),
                label: catalog
                    .label_name(index.label_id)
                    .unwrap_or("<unknown>")
                    .to_string(),
                properties: vec![index.property.clone()],
                estimated_operations,
                indexed_entries,
            });
        }

        actions
    }

    pub fn bounded_property_index_projection_estimated_operations(
        &self,
        catalog: &Catalog,
        max_estimated_operations: usize,
    ) -> usize {
        let mut used_estimated_operations = 0usize;

        for index in catalog.composite_property_indexes() {
            let estimated_operations = self.index_label_record_count(index.label_id).max(1);
            let _ = reserve_schema_maintenance_budget(
                &mut used_estimated_operations,
                Some(max_estimated_operations),
                estimated_operations,
            );
        }

        for index in catalog.property_indexes() {
            if index.kind != IndexKind::FullText {
                continue;
            }
            let estimated_operations = self.index_label_record_count(index.label_id).max(1);
            let _ = reserve_schema_maintenance_budget(
                &mut used_estimated_operations,
                Some(max_estimated_operations),
                estimated_operations,
            );
        }

        used_estimated_operations
    }

    pub fn property_index_projection_estimated_operations(&self, catalog: &Catalog) -> usize {
        let composite_operations = catalog
            .composite_property_indexes()
            .map(|index| self.index_label_record_count(index.label_id).max(1))
            .fold(0usize, usize::saturating_add);
        let full_text_operations = catalog
            .property_indexes()
            .filter(|index| index.kind == IndexKind::FullText)
            .map(|index| self.index_label_record_count(index.label_id).max(1))
            .fold(0usize, usize::saturating_add);
        composite_operations.saturating_add(full_text_operations)
    }

    pub fn create_unique_constraint(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        property: &str,
    ) -> Result<ConstraintId> {
        let label_id = catalog.get_or_create_label(label);
        if let Some(id) = catalog.unique_constraint_id(label_id, property) {
            return Ok(id);
        }
        self.validate_unique_constraint(catalog, label_id, property)?;
        self.append_durable_wal_batch(&[WalOp::CreateUniqueConstraint {
            label: label.to_string(),
            property: property.to_string(),
        }])?;
        let id = catalog.get_or_create_unique_constraint(label_id, property);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_node_property_exists_constraint(
        &mut self,
        catalog: &mut Catalog,
        label: &str,
        property: &str,
    ) -> Result<ConstraintId> {
        let label_id = catalog.get_or_create_label(label);
        if let Some(id) = catalog.node_property_exists_constraint_id(label_id, property) {
            return Ok(id);
        }
        self.validate_node_property_exists_constraint(catalog, label_id, property)?;
        self.append_durable_wal_batch(&[WalOp::CreateNodePropertyExistsConstraint {
            label: label.to_string(),
            property: property.to_string(),
        }])?;
        let id = catalog.get_or_create_node_property_exists_constraint(label_id, property);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_relationship_property_exists_constraint(
        &mut self,
        catalog: &mut Catalog,
        rel_type: &str,
        property: &str,
    ) -> Result<ConstraintId> {
        let rel_type_id = catalog.get_or_create_rel_type(rel_type);
        if let Some(id) = catalog.relationship_property_exists_constraint_id(rel_type_id, property)
        {
            return Ok(id);
        }
        self.validate_relationship_property_exists_constraint(catalog, rel_type_id, property)?;
        self.append_durable_wal_batch(&[WalOp::CreateRelationshipPropertyExistsConstraint {
            rel_type: rel_type.to_string(),
            property: property.to_string(),
        }])?;
        let id =
            catalog.get_or_create_relationship_property_exists_constraint(rel_type_id, property);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn create_relationship_unique_constraint(
        &mut self,
        catalog: &mut Catalog,
        rel_type: &str,
        property: &str,
    ) -> Result<ConstraintId> {
        let rel_type_id = catalog.get_or_create_rel_type(rel_type);
        if let Some(id) = catalog.relationship_unique_constraint_id(rel_type_id, property) {
            return Ok(id);
        }
        self.validate_relationship_unique_constraint(catalog, rel_type_id, property)?;
        self.append_durable_wal_batch(&[WalOp::CreateRelationshipUniqueConstraint {
            rel_type: rel_type.to_string(),
            property: property.to_string(),
        }])?;
        let id = catalog.get_or_create_relationship_unique_constraint(rel_type_id, property);
        self.finish_non_relational_commit();
        Ok(id)
    }

    pub fn property_index_consistency_report(
        &self,
        catalog: &Catalog,
    ) -> PropertyIndexConsistencyReport {
        let recomputed_node_index = recompute_node_property_index(&self.nodes, catalog);
        let recomputed_relationship_index =
            recompute_relationship_property_index(&self.relationships);
        PropertyIndexConsistencyReport::new(
            self.commit_epoch,
            &self.property_index,
            &recomputed_node_index,
            &self.relationship_property_index,
            &recomputed_relationship_index,
        )
    }

    pub(super) fn add_node_to_composite_property_indexes(
        &mut self,
        catalog: &Catalog,
        node: &NodeRecord,
    ) {
        add_node_composite_entries(&mut self.composite_property_index, catalog, node, None);
    }

    pub(super) fn remove_node_from_composite_property_indexes(
        &mut self,
        catalog: &Catalog,
        node: &NodeRecord,
    ) {
        remove_node_composite_entries(&mut self.composite_property_index, catalog, node, None);
    }

    /// Estimates the working memory required to backfill a property index over
    /// the nodes currently held in `self.nodes` (#2101). Returns `0` when the
    /// index already exists in `catalog`.
    #[doc(hidden)]
    pub fn estimate_property_index_build_bytes(
        &self,
        catalog: &Catalog,
        label: &str,
        properties: &[String],
        kind: IndexKind,
    ) -> u64 {
        let Some(label_id) = catalog.label_id(label) else {
            return 0;
        };
        let exists = match kind {
            IndexKind::Equality if properties.len() > 1 => catalog
                .composite_property_index_id(label_id, properties)
                .is_some(),
            _ => properties.first().is_some_and(|property| {
                catalog
                    .property_index_id_with_kind(label_id, property, kind)
                    .is_some()
            }),
        };
        if exists || self.nodes.is_empty() {
            return 0;
        }
        // `backfill_property_index` / `rebuild_*_projection` borrow
        // `self.nodes` directly without cloning a `Vec<NodeRecord>`.
        let mut bytes = 0u64;
        let property_name_bytes: u64 = properties.iter().map(|name| name.len() as u64).sum();
        for node in self.nodes.values() {
            if !node.labels.contains(&label_id) {
                continue;
            }
            match kind {
                IndexKind::Equality if properties.len() > 1 => {
                    if properties
                        .iter()
                        .all(|property| node.properties.contains_key(property))
                    {
                        let values_bytes: u64 = properties
                            .iter()
                            .filter_map(|property| node.properties.get(property))
                            .map(|value| crate::mutation::estimated_value_bytes(value) as u64)
                            .sum();
                        bytes = bytes
                            .saturating_add(property_name_bytes)
                            .saturating_add(values_bytes)
                            .saturating_add(64);
                    }
                }
                IndexKind::Equality | IndexKind::Range => {
                    if let Some(value) = properties
                        .first()
                        .and_then(|property| node.properties.get(property))
                    {
                        bytes = bytes
                            .saturating_add(property_name_bytes)
                            .saturating_add(crate::mutation::estimated_value_bytes(value) as u64)
                            .saturating_add(64);
                    }
                }
                IndexKind::FullText => {
                    if let Some(Value::String(text)) = properties
                        .first()
                        .and_then(|property| node.properties.get(property))
                    {
                        for token in full_text_index_tokens(text) {
                            bytes = bytes
                                .saturating_add(property_name_bytes)
                                .saturating_add(token.len() as u64)
                                .saturating_add(64);
                        }
                    }
                }
            }
        }
        bytes
    }

    /// Indexes the nodes that already carry `property` under `label_id`.
    ///
    /// Only declared properties are indexed on write, so a newly declared
    /// index starts empty and would be missing exactly the nodes written
    /// before the declaration. The pruner treats a declared index as
    /// complete, so an unbackfilled one makes queries omit rows rather than
    /// run slowly.
    pub(super) fn backfill_property_index(
        &mut self,
        catalog: &Catalog,
        label_id: LabelId,
        property: &str,
    ) {
        let mut statistics_eligible = true;
        let mut property_key: Option<Arc<str>> = None;
        for node in self.nodes.values() {
            if !node.labels.contains(&label_id) {
                continue;
            }
            let Some(value) = node.properties.get(property) else {
                continue;
            };
            if statistics_eligible
                && !node_property_supports_optimizer_statistics(
                    Some(catalog),
                    label_id,
                    property,
                    value,
                )
            {
                statistics_eligible = false;
            }
            let key = Arc::clone(
                property_key.get_or_insert_with(|| self.property_name_interner.intern(property)),
            );
            self.property_index
                .entry_or_default((label_id, key, value.clone()))
                .insert(node.id);
        }
        if self.canonical_base_out_of_core {
            self.checkpoint_statistics
                .property_distinct_counts
                .remove(&(label_id, property.to_string()));
            for index in catalog.property_indexes().filter(|index| {
                index.label_id == label_id
                    && index.property == property
                    && index.kind != IndexKind::FullText
            }) {
                self.checkpoint_statistics.index_samples.remove(&index.id);
            }
            return;
        }
        // The backfill already walked every node, so the distinct count costs
        // nothing extra here. Deferring it to the next checkpoint would leave
        // the optimizer on its no-statistics fallback for a property the user
        // just asked to index, which is the case where a good estimate is
        // most likely to be wanted.
        let (index_size, unique_values) =
            scalar_property_index_cardinality(&self.property_index, label_id, property);
        if !statistics_eligible || unique_values == 0 {
            self.checkpoint_statistics
                .property_distinct_counts
                .remove(&(label_id, property.to_string()));
        } else {
            self.checkpoint_statistics
                .property_distinct_counts
                .insert((label_id, property.to_string()), unique_values);
        }
        for index in catalog.property_indexes().filter(|index| {
            index.label_id == label_id
                && index.property == property
                && index.kind != IndexKind::FullText
        }) {
            self.checkpoint_statistics.index_samples.insert(
                index.id,
                IndexStatisticsSample::exact(index_size, unique_values),
            );
        }
    }

    pub(super) fn rebuild_composite_property_index_for_descriptor(
        &mut self,
        index_id: IndexId,
        label_id: LabelId,
        properties: &[String],
    ) {
        let indexed_entries =
            self.rebuild_composite_property_index_projection(label_id, properties) as u64;
        if self.canonical_base_out_of_core {
            self.checkpoint_statistics.index_samples.remove(&index_id);
            return;
        }
        let unique_values = composite_property_index_unique_values(
            &self.composite_property_index,
            label_id,
            properties,
        );
        self.checkpoint_statistics.index_samples.insert(
            index_id,
            IndexStatisticsSample::exact(indexed_entries, unique_values),
        );
    }

    fn rebuild_composite_property_index_projection(
        &mut self,
        label_id: LabelId,
        properties: &[String],
    ) -> usize {
        self.composite_property_index
            .retain(|(candidate_label_id, key), _| {
                *candidate_label_id != label_id || key.properties.as_ref() != properties
            });
        let schema = Arc::<[String]>::from(properties);
        let mut indexed_entries = 0usize;
        for node in self.nodes.values() {
            if !node.labels.contains(&label_id) {
                continue;
            }
            let Some(key) =
                crate::statistics::composite_property_index_key_with_schema(node, &schema)
            else {
                continue;
            };
            self.composite_property_index
                .entry_or_default((label_id, key))
                .insert(node.id);
            indexed_entries = indexed_entries.saturating_add(1);
        }
        indexed_entries
    }

    pub(super) fn add_node_to_full_text_property_indexes(
        &mut self,
        catalog: &Catalog,
        node: &NodeRecord,
    ) {
        add_node_text_entries(
            &mut self.full_text_property_index,
            &self.property_name_interner,
            catalog,
            node,
            None,
        );
    }

    pub(super) fn remove_node_from_full_text_property_indexes(
        &mut self,
        catalog: &Catalog,
        node: &NodeRecord,
    ) {
        remove_node_text_entries(
            &mut self.full_text_property_index,
            &self.property_name_interner,
            catalog,
            node,
            None,
        );
    }

    pub(super) fn rebuild_full_text_property_index_for_descriptor(
        &mut self,
        label_id: LabelId,
        property: &str,
    ) {
        self.rebuild_full_text_property_index_projection(label_id, property);
    }

    fn rebuild_full_text_property_index_projection(
        &mut self,
        label_id: LabelId,
        property: &str,
    ) -> usize {
        self.full_text_property_index
            .retain(|(candidate_label_id, candidate_property, _), _| {
                *candidate_label_id != label_id || candidate_property.as_ref() != property
            });
        let property_key = self.property_name_interner.intern(property);
        let mut indexed_entries = 0usize;
        for node in self.nodes.values() {
            if !node.labels.contains(&label_id) {
                continue;
            }
            let Some(Value::String(value)) = node.properties.get(property) else {
                continue;
            };
            for token in full_text_index_tokens(value) {
                self.full_text_property_index
                    .entry_or_default((label_id, Arc::clone(&property_key), token))
                    .insert(node.id);
                indexed_entries = indexed_entries.saturating_add(1);
            }
        }
        indexed_entries
    }

    /// Whether an equality index is declared for `property`, considering the
    /// label the scan is restricted to.
    ///
    /// An unlabelled scan would have to consult every label's index, so it
    /// only prunes when every label that declares the property agrees. The
    /// conservative answer is to decline, which costs a scan rather than a
    /// wrong result.
    pub(super) fn indexes_property(
        &self,
        catalog: &Catalog,
        label_id: Option<LabelId>,
        property: &str,
    ) -> bool {
        match label_id {
            Some(label_id) => catalog.property_index_id(label_id, property).is_some(),
            None => false,
        }
    }

    pub(super) fn validate_constraints_for_ops(
        &self,
        catalog: &Catalog,
        ops: &[WalOp],
    ) -> Result<()> {
        wal_codec::validate_wal_op_values(ops).map_err(|error| match error {
            HawDBError::Storage(message) => HawDBError::Semantic(message),
            error => error,
        })?;
        self.ensure_out_of_core_delta_admission(ops)?;
        if self.canonical_base_out_of_core {
            return self.validate_out_of_core_record_changes(catalog, ops);
        }
        let has_constraints = catalog.unique_constraints().next().is_some()
            || catalog.relationship_unique_constraints().next().is_some()
            || catalog.node_property_exists_constraints().next().is_some()
            || catalog
                .relationship_property_exists_constraints()
                .next()
                .is_some()
            || catalog.property_descriptors().next().is_some();
        if !has_constraints && wal_ops_are_pure_data(ops) {
            return Ok(());
        }
        let touched = wal_ops_touched_records(ops);
        let mut nodes = self.nodes.clone();
        let mut relationships = self.relationships.clone();
        for op in ops {
            apply_wal_op_to_snapshot(catalog, &mut nodes, &mut relationships, op);
        }
        match touched {
            // Pure graph-data commits validate only the records they touched:
            // pre-existing records were already valid and unchanged.
            Some(touched) => {
                self.validate_unique_constraints_for_touched_nodes(catalog, &nodes, &touched)?;
                self.validate_relationship_unique_constraints_for_touched(
                    catalog,
                    &relationships,
                    &touched,
                )?;
                validate_node_property_exists_constraints_for_records(catalog, &nodes, &touched)?;
                validate_relationship_property_exists_constraints_for_records(
                    catalog,
                    &relationships,
                    &touched,
                )?;
                validate_property_schemas_for_records(catalog, &nodes, &relationships, &touched)
            }
            // Schema/DDL or unrecognized ops require full validation: new
            // constraints and property types apply to pre-existing records.
            None => {
                validate_unique_constraints(catalog, &nodes)?;
                validate_relationship_unique_constraints(catalog, &relationships)?;
                validate_node_property_exists_constraints(catalog, &nodes)?;
                validate_relationship_property_exists_constraints(catalog, &relationships)?;
                validate_property_schemas(catalog, &nodes, &relationships)
            }
        }
    }

    fn validate_unique_constraints_for_touched_nodes(
        &self,
        catalog: &Catalog,
        nodes: &impl crate::cow::NodeRecordRead,
        touched: &crate::graph_constraints::TouchedRecords,
    ) -> Result<()> {
        for constraint in catalog.unique_constraints() {
            let crate::schema::ConstraintSubject::Node(label_id) = constraint.subject else {
                continue;
            };
            // Track every touched holder in `seen_values` so a same-transaction
            // conflict against an untouched-property holder is still caught
            // when the index/scan skips `touched.nodes`, but only probe/scan
            // nodes that were created, gained the label, or changed the
            // constrained property (#2018).
            let mut seen_values = BTreeMap::<&Value, NodeId>::new();
            let mut touched_values = BTreeMap::<&Value, NodeId>::new();
            for node_id in &touched.nodes {
                let Some(node) = nodes.get(node_id) else {
                    continue;
                };
                if !node.labels.contains(&label_id) {
                    continue;
                }
                let Some(value) = node.properties.get(&constraint.property) else {
                    continue;
                };
                if value == &Value::Null {
                    continue;
                }
                if let Some(previous) = seen_values.insert(value, node.id) {
                    let label = catalog.label_name(label_id).unwrap_or("<unknown>");
                    return Err(HawDBError::Storage(format!(
                        "unique constraint violation on :{label}({}) for nodes {} and {}",
                        constraint.property, previous.0, node.id.0
                    )));
                }
                let unchanged = self.nodes.get(node_id).is_some_and(|before| {
                    before.labels.contains(&label_id)
                        && before.properties.get(&constraint.property) == Some(value)
                });
                if !unchanged {
                    touched_values.insert(value, node.id);
                }
            }
            if touched_values.is_empty() {
                continue;
            }
            // In materialized mode (`!canonical_base_out_of_core`), every untouched
            // node keeps its pre-commit state and is covered by `self.property_index`
            // whenever a scalar index is declared for `(label_id, property)`.
            // Probing the index turns per-statement validation from O(N log K) into
            // O(K log N).
            if catalog.has_scalar_property_index(label_id, &constraint.property) {
                let mut first_violation: Option<(NodeId, NodeId)> = None;
                for (value, touched_id) in touched_values {
                    #[cfg(test)]
                    record_unique_index_probe();
                    let Some(posting) = self.property_index.get_node_property(
                        label_id,
                        &constraint.property,
                        value,
                    ) else {
                        continue;
                    };
                    for existing_id in posting.iter() {
                        if touched.nodes.contains(existing_id) {
                            continue;
                        }
                        if first_violation.is_none_or(|(best, _)| *existing_id < best) {
                            first_violation = Some((*existing_id, touched_id));
                        }
                        break;
                    }
                }
                if let Some((existing_id, touched_id)) = first_violation {
                    let label = catalog.label_name(label_id).unwrap_or("<unknown>");
                    return Err(HawDBError::Storage(format!(
                        "unique constraint violation on :{label}({}) for nodes {} and {}",
                        constraint.property, existing_id.0, touched_id.0
                    )));
                }
            } else {
                #[cfg(test)]
                record_unique_full_scan();
                for node in nodes.values() {
                    if touched.nodes.contains(&node.id) || !node.labels.contains(&label_id) {
                        continue;
                    }
                    let Some(value) = node.properties.get(&constraint.property) else {
                        continue;
                    };
                    if value == &Value::Null {
                        continue;
                    }
                    if let Some(touched_id) = touched_values.get(value) {
                        let label = catalog.label_name(label_id).unwrap_or("<unknown>");
                        return Err(HawDBError::Storage(format!(
                            "unique constraint violation on :{label}({}) for nodes {} and {}",
                            constraint.property, node.id.0, touched_id.0
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn validate_relationship_unique_constraints_for_touched(
        &self,
        catalog: &Catalog,
        relationships: &crate::cow::CowRelMap,
        touched: &crate::graph_constraints::TouchedRecords,
    ) -> Result<()> {
        for constraint in catalog.relationship_unique_constraints() {
            let crate::schema::ConstraintSubject::Relationship(rel_type_id) = constraint.subject
            else {
                continue;
            };
            let mut seen_values = BTreeMap::<&Value, RelId>::new();
            let mut touched_values = BTreeMap::<&Value, RelId>::new();
            for rel_id in &touched.relationships {
                let Some(relationship) = relationships.get(rel_id) else {
                    continue;
                };
                if relationship.rel_type != rel_type_id {
                    continue;
                }
                let Some(value) = relationship.properties.get(&constraint.property) else {
                    continue;
                };
                if value == &Value::Null {
                    continue;
                }
                if let Some(previous) = seen_values.insert(value, relationship.id) {
                    let rel_type = catalog.rel_type_name(rel_type_id).unwrap_or("<unknown>");
                    return Err(HawDBError::Storage(format!(
                        "relationship unique constraint violation on :{rel_type}({}) for relationships {} and {}",
                        constraint.property, previous.0, relationship.id.0
                    )));
                }
                let unchanged = self.relationships.get(rel_id).is_some_and(|before| {
                    before.rel_type == rel_type_id
                        && before.properties.get(&constraint.property) == Some(value)
                });
                if !unchanged {
                    touched_values.insert(value, relationship.id);
                }
            }
            if touched_values.is_empty() {
                continue;
            }
            // In materialized mode, `relationship_property_index` always indexes
            // every property of every resident relationship.
            let mut first_violation: Option<(RelId, RelId)> = None;
            for (value, touched_id) in touched_values {
                #[cfg(test)]
                record_unique_index_probe();
                let Some(posting) = self.get_relationship_property_posting(
                    rel_type_id,
                    &constraint.property,
                    value,
                ) else {
                    continue;
                };
                for existing_id in posting.iter() {
                    if touched.relationships.contains(existing_id) {
                        continue;
                    }
                    if first_violation.is_none_or(|(best, _)| *existing_id < best) {
                        first_violation = Some((*existing_id, touched_id));
                    }
                    break;
                }
            }
            if let Some((existing_id, touched_id)) = first_violation {
                let rel_type = catalog.rel_type_name(rel_type_id).unwrap_or("<unknown>");
                return Err(HawDBError::Storage(format!(
                    "relationship unique constraint violation on :{rel_type}({}) for relationships {} and {}",
                    constraint.property, existing_id.0, touched_id.0
                )));
            }
        }
        Ok(())
    }

    pub(super) fn validate_unique_constraint(
        &self,
        catalog: &Catalog,
        label_id: LabelId,
        property: &str,
    ) -> Result<()> {
        if self.canonical_base_out_of_core {
            return validate_unique_property_streaming(self, catalog, label_id, property);
        }
        validate_unique_property(catalog, &self.nodes, label_id, property)
    }

    pub(super) fn validate_node_property_exists_constraint(
        &self,
        catalog: &Catalog,
        label_id: LabelId,
        property: &str,
    ) -> Result<()> {
        if self.canonical_base_out_of_core {
            let mut violation = None;
            self.visit_nodes_owned(Some(label_id), |node| {
                if !node
                    .properties
                    .get(property)
                    .is_some_and(|value| value != &Value::Null)
                {
                    violation = Some(node.id);
                    GraphScanControl::Stop
                } else {
                    GraphScanControl::Continue
                }
            })?;
            if let Some(id) = violation {
                let label = catalog.label_name(label_id).unwrap_or("<unknown>");
                return Err(HawDBError::Storage(format!(
                    "node property exists constraint violation on :{label}({property}) for node {}",
                    id.0
                )));
            }
            return Ok(());
        }
        validate_node_property_exists(catalog, &self.nodes, label_id, property)
    }

    pub(super) fn validate_relationship_unique_constraint(
        &self,
        catalog: &Catalog,
        rel_type_id: RelTypeId,
        property: &str,
    ) -> Result<()> {
        if self.canonical_base_out_of_core {
            return validate_unique_relationship_property_streaming(
                self,
                catalog,
                rel_type_id,
                property,
            );
        }
        validate_unique_relationship_property(catalog, &self.relationships, rel_type_id, property)
    }

    pub(super) fn validate_relationship_property_exists_constraint(
        &self,
        catalog: &Catalog,
        rel_type_id: RelTypeId,
        property: &str,
    ) -> Result<()> {
        if self.canonical_base_out_of_core {
            let mut violation = None;
            self.visit_relationships_owned(Some(rel_type_id), |relationship| {
                if !relationship
                    .properties
                    .get(property)
                    .is_some_and(|value| value != &Value::Null)
                {
                    violation = Some(relationship.id);
                    GraphScanControl::Stop
                } else {
                    GraphScanControl::Continue
                }
            })?;
            if let Some(id) = violation {
                let rel_type = catalog.rel_type_name(rel_type_id).unwrap_or("<unknown>");
                return Err(HawDBError::Storage(format!(
                    "relationship property exists constraint violation on :{rel_type}({property}) for relationship {}",
                    id.0
                )));
            }
            return Ok(());
        }
        validate_relationship_property_exists(catalog, &self.relationships, rel_type_id, property)
    }

    pub(super) fn validate_relationship_endpoints(&self) -> Result<()> {
        if self.canonical_base_out_of_core {
            // Existence only: collect visible node ids once with an
            // IDs-only scan instead of decoding a full node per endpoint.
            // Ids come from the monotonic allocator, so the compressed
            // bitmap stays a few bits per node rather than 8 bytes.
            let mut node_ids = roaring::RoaringTreemap::new();
            if let Some(reader) = &self.canonical_base {
                // Validate node record integrity without allocating per-node
                // `BTreeSet<LabelId>` or projection admission permits (#2161).
                reader
                    .scan_node_ids_control(|base_id| {
                        if !self.node_tombstones.contains(&base_id) {
                            node_ids.insert(base_id.0);
                        }
                        Ok(CanonicalScanControl::Continue)
                    })
                    .map_err(canonical_segment_error)?;
                for id in self.nodes.keys() {
                    if !self.node_tombstones.contains(id) {
                        node_ids.insert(id.0);
                    }
                }
            } else {
                for id in self.nodes.keys() {
                    node_ids.insert(id.0);
                }
            }
            let check = |id: RelId, source: NodeId, target: NodeId| -> Result<()> {
                for (kind, node_id) in [("source", source), ("target", target)] {
                    if !node_ids.contains(node_id.0) {
                        return Err(HawDBError::Storage(format!(
                            "relationship {} references missing {kind} node {}",
                            id.0, node_id.0
                        )));
                    }
                }
                Ok(())
            };
            let Some(reader) = &self.canonical_base else {
                for relationship in self.relationships.values() {
                    check(relationship.id, relationship.source, relationship.target)?;
                }
                return Ok(());
            };
            // Inspect canonical relationship layouts without decoding their
            // properties into owned `RelRecord` / `BTreeMap` allocations (#2161).
            let mut delta = self.relationships.iter().peekable();
            let mut validation_error = None;
            let (_, control) = reader
                .scan_relationship_inputs_control(|base| {
                    while delta.peek().is_some_and(|(id, _)| **id < base.id) {
                        let (id, relationship) =
                            delta.next().expect("peeked delta relationship exists");
                        if !self.relationship_tombstones.contains(id)
                            && let Err(error) =
                                check(relationship.id, relationship.source, relationship.target)
                        {
                            validation_error = Some(error);
                            return Ok(CanonicalScanControl::Stop);
                        }
                    }
                    if delta.peek().is_some_and(|(id, _)| **id == base.id) {
                        let (id, relationship) =
                            delta.next().expect("matching delta relationship exists");
                        if !self.relationship_tombstones.contains(id)
                            && let Err(error) =
                                check(relationship.id, relationship.source, relationship.target)
                        {
                            validation_error = Some(error);
                            return Ok(CanonicalScanControl::Stop);
                        }
                        return Ok(CanonicalScanControl::Continue);
                    }
                    if !self.relationship_tombstones.contains(&base.id)
                        && let Err(error) = check(base.id, base.layout.source, base.layout.target)
                    {
                        validation_error = Some(error);
                        return Ok(CanonicalScanControl::Stop);
                    }
                    Ok(CanonicalScanControl::Continue)
                })
                .map_err(canonical_segment_error)?;
            if control == CanonicalScanControl::Stop {
                return validation_error.map_or(Ok(()), Err);
            }
            for (id, relationship) in delta {
                if !self.relationship_tombstones.contains(id) {
                    check(relationship.id, relationship.source, relationship.target)?;
                }
            }
            return Ok(());
        }
        for relationship in self.relationships.values() {
            if !self.nodes.contains_key(&relationship.source) {
                return Err(HawDBError::Storage(format!(
                    "relationship {} references missing source node {}",
                    relationship.id.0, relationship.source.0
                )));
            }
            if !self.nodes.contains_key(&relationship.target) {
                return Err(HawDBError::Storage(format!(
                    "relationship {} references missing target node {}",
                    relationship.id.0, relationship.target.0
                )));
            }
        }
        Ok(())
    }

    pub(super) fn add_relationship_to_property_index(&mut self, relationship: &RelRecord) {
        for (property, value) in &relationship.properties {
            self.relationship_property_index
                .entry_or_default((
                    relationship.rel_type,
                    self.property_name_interner.intern(property),
                    value.clone(),
                ))
                .insert(relationship.id);
        }
    }

    pub(super) fn remove_relationship_from_property_index(&mut self, relationship: &RelRecord) {
        for (property, value) in &relationship.properties {
            let Some(property_key) = self.property_name_interner.get(property) else {
                continue;
            };
            let key = (relationship.rel_type, property_key, value.clone());
            let empty = self
                .relationship_property_index
                .get_mut(&key)
                .is_some_and(|mut ids| {
                    ids.remove(&relationship.id);
                    ids.is_empty()
                });
            if empty {
                self.relationship_property_index.remove(&key);
            }
        }
    }
}

fn add_node_composite_entries(
    index: &mut CompositePropertyIndex,
    catalog: &Catalog,
    node: &NodeRecord,
    changed_property: Option<&str>,
) {
    for (descriptor, schema) in catalog.composite_property_indexes_with_schemas() {
        if changed_property.is_some_and(|property| {
            !descriptor
                .properties
                .iter()
                .any(|candidate| candidate.as_str() == property)
        }) {
            continue;
        }
        if !node.labels.contains(&descriptor.label_id) {
            continue;
        }
        let Some(key) = crate::statistics::composite_property_index_key_with_schema(node, schema)
        else {
            continue;
        };
        index
            .entry_or_default((descriptor.label_id, key))
            .insert(node.id);
    }
}

fn remove_node_composite_entries(
    index: &mut CompositePropertyIndex,
    catalog: &Catalog,
    node: &NodeRecord,
    changed_property: Option<&str>,
) {
    for (descriptor, schema) in catalog.composite_property_indexes_with_schemas() {
        if changed_property.is_some_and(|property| {
            !descriptor
                .properties
                .iter()
                .any(|candidate| candidate.as_str() == property)
        }) {
            continue;
        }
        if !node.labels.contains(&descriptor.label_id) {
            continue;
        }
        let Some(key) = crate::statistics::composite_property_index_key_with_schema(node, schema)
        else {
            continue;
        };
        let map_key = (descriptor.label_id, key);
        let empty = index.get_mut(&map_key).is_some_and(|mut ids| {
            ids.remove(&node.id);
            ids.is_empty()
        });
        if empty {
            index.remove(&map_key);
        }
    }
}

fn add_node_text_entries(
    index: &mut FullTextPropertyIndex,
    interner: &PropertyNameInterner,
    catalog: &Catalog,
    node: &NodeRecord,
    changed_property: Option<&str>,
) {
    for descriptor in catalog.property_indexes() {
        if changed_property.is_some_and(|property| descriptor.property != property) {
            continue;
        }
        if descriptor.kind != IndexKind::FullText || !node.labels.contains(&descriptor.label_id) {
            continue;
        }
        let Some(Value::String(value)) = node.properties.get(&descriptor.property) else {
            continue;
        };
        let property_key = interner.intern(&descriptor.property);
        for token in full_text_index_tokens(value) {
            index
                .entry_or_default((descriptor.label_id, Arc::clone(&property_key), token))
                .insert(node.id);
        }
    }
}

fn remove_node_text_entries(
    index: &mut FullTextPropertyIndex,
    interner: &PropertyNameInterner,
    catalog: &Catalog,
    node: &NodeRecord,
    changed_property: Option<&str>,
) {
    for descriptor in catalog.property_indexes() {
        if changed_property.is_some_and(|property| descriptor.property != property) {
            continue;
        }
        if descriptor.kind != IndexKind::FullText || !node.labels.contains(&descriptor.label_id) {
            continue;
        }
        let Some(Value::String(value)) = node.properties.get(&descriptor.property) else {
            continue;
        };
        let Some(property_key) = interner.get(&descriptor.property) else {
            continue;
        };
        for token in full_text_index_tokens(value) {
            let map_key = (descriptor.label_id, Arc::clone(&property_key), token);
            let empty = index.get_mut(&map_key).is_some_and(|mut ids| {
                ids.remove(&node.id);
                ids.is_empty()
            });
            if empty {
                index.remove(&map_key);
            }
        }
    }
}

#[cfg(test)]
mod node_borrow_index_tests {
    use super::*;
    use crate::test_allocator::AllocationObservation;

    #[test]
    fn property_index_backfill_and_rebuilds_borrow_nodes_without_full_table_clone() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::default();
        let large_blob = "b".repeat(64 * 1024);

        for _ in 0..64 {
            store
                .create_node(
                    &mut catalog,
                    "Item",
                    BTreeMap::from([("blob".to_string(), Value::String(large_blob.clone()))]),
                )
                .unwrap();
            store
                .create_node(
                    &mut catalog,
                    "Other",
                    BTreeMap::from([
                        ("blob".to_string(), Value::String(large_blob.clone())),
                        ("tag".to_string(), Value::String("hit".to_string())),
                        ("k1".to_string(), Value::String("x".to_string())),
                        ("k2".to_string(), Value::String("y".to_string())),
                        ("text".to_string(), Value::String("alpha beta".to_string())),
                    ]),
                )
                .unwrap();
        }
        let hit_id = store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    ("blob".to_string(), Value::String(large_blob)),
                    ("tag".to_string(), Value::String("hit".to_string())),
                    ("k1".to_string(), Value::String("x".to_string())),
                    ("k2".to_string(), Value::String("y".to_string())),
                    ("text".to_string(), Value::String("alpha beta".to_string())),
                ]),
            )
            .unwrap();

        let item_label = catalog.label_id("Item").unwrap();
        let missing_est = store.estimate_property_index_build_bytes(
            &catalog,
            "Item",
            &["missing".to_string()],
            IndexKind::Equality,
        );
        assert_eq!(missing_est, 0);

        let tag_est = store.estimate_property_index_build_bytes(
            &catalog,
            "Item",
            &["tag".to_string()],
            IndexKind::Equality,
        );
        assert!(tag_est > 0 && tag_est < 32 * 1024, "tag_est={tag_est}");

        let scalar_id = catalog.get_or_create_property_index(item_label, "tag");
        let obs = AllocationObservation::start_all();
        store.backfill_property_index(&catalog, item_label, "tag");
        let scalar_stats = obs.finish_stats();
        assert!(
            scalar_stats.allocated_bytes < 32 * 1024,
            "scalar backfill allocated {} bytes",
            scalar_stats.allocated_bytes
        );
        let tag_key = store.property_name_interner.get("tag").unwrap();
        let scalar_posting = store
            .property_index
            .get(&(
                item_label,
                Arc::clone(&tag_key),
                Value::String("hit".into()),
            ))
            .unwrap();
        assert_eq!(scalar_posting.len(), 1);
        assert!(scalar_posting.contains(&hit_id));
        assert_eq!(
            store
                .checkpoint_statistics
                .property_distinct_counts
                .get(&(item_label, "tag".to_string())),
            Some(&1)
        );
        assert_eq!(
            store.checkpoint_statistics.index_samples.get(&scalar_id),
            Some(&IndexStatisticsSample::exact(1, 1))
        );

        let composite_props = vec!["k1".to_string(), "k2".to_string()];
        let composite_id =
            catalog.get_or_create_composite_property_index(item_label, &composite_props);
        let obs = AllocationObservation::start_all();
        store.rebuild_composite_property_index_for_descriptor(
            composite_id,
            item_label,
            &composite_props,
        );
        let composite_stats = obs.finish_stats();
        assert!(
            composite_stats.allocated_bytes < 32 * 1024,
            "composite rebuild allocated {} bytes",
            composite_stats.allocated_bytes
        );
        let schema = Arc::<[String]>::from(composite_props.as_slice());
        let hit_node = store.nodes.get(&hit_id).unwrap();
        let comp_key =
            crate::statistics::composite_property_index_key_with_schema(hit_node, &schema).unwrap();
        let comp_posting = store
            .composite_property_index
            .get(&(item_label, comp_key))
            .unwrap();
        assert_eq!(comp_posting.len(), 1);
        assert!(comp_posting.contains(&hit_id));
        assert_eq!(
            store.checkpoint_statistics.index_samples.get(&composite_id),
            Some(&IndexStatisticsSample::exact(1, 1))
        );

        let _ft_id =
            catalog.get_or_create_property_index_with_kind(item_label, "text", IndexKind::FullText);
        let obs = AllocationObservation::start_all();
        store.rebuild_full_text_property_index_for_descriptor(item_label, "text");
        let ft_stats = obs.finish_stats();
        assert!(
            ft_stats.allocated_bytes < 32 * 1024,
            "full-text rebuild allocated {} bytes",
            ft_stats.allocated_bytes
        );
        let text_key = store.property_name_interner.get("text").unwrap();
        let expected_tokens = full_text_index_tokens("alpha beta");
        assert!(!expected_tokens.is_empty());
        for token in expected_tokens {
            let ft_posting = store
                .full_text_property_index
                .get(&(item_label, Arc::clone(&text_key), token))
                .unwrap();
            assert_eq!(ft_posting.len(), 1);
            assert!(ft_posting.contains(&hit_id));
        }

        // Verify out-of-core mode clears statistics samples without cloning nodes.
        store.canonical_base_out_of_core = true;
        store.backfill_property_index(&catalog, item_label, "tag");
        assert!(!store
            .checkpoint_statistics
            .property_distinct_counts
            .contains_key(&(item_label, "tag".to_string())));
        assert!(!store
            .checkpoint_statistics
            .index_samples
            .contains_key(&scalar_id));
        store.rebuild_composite_property_index_for_descriptor(
            composite_id,
            item_label,
            &composite_props,
        );
        assert!(!store
            .checkpoint_statistics
            .index_samples
            .contains_key(&composite_id));
    }

    #[test]
    fn unique_constraint_validation_borrows_keys_and_preserves_conflicts() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        store
            .create_property_index(&mut catalog, "User", "email")
            .unwrap();
        store
            .create_unique_constraint(&mut catalog, "User", "email")
            .unwrap();
        store
            .create_relationship_unique_constraint(&mut catalog, "FOLLOWS", "code")
            .unwrap();

        let existing_email = format!("existing-{}", "a".repeat(4096));
        let u1 = store
            .create_node(
                &mut catalog,
                "User",
                BTreeMap::from([("email".into(), Value::String(existing_email.clone()))]),
            )
            .unwrap();
        let u2 = store
            .create_node(
                &mut catalog,
                "User",
                BTreeMap::from([("email".into(), Value::String("other".into()))]),
            )
            .unwrap();
        let existing_code = format!("rel-{}", "b".repeat(4096));
        let r1 = store
            .create_relationship(
                &mut catalog,
                u1,
                u2,
                "FOLLOWS",
                BTreeMap::from([("code".into(), Value::String(existing_code.clone()))]),
            )
            .unwrap();

        // Direct borrowed validation of touched unique nodes/rels allocates
        // far less than the 4 KiB key payload (zero Value::clone()).
        let mut touched_node_state = store.nodes.clone();
        let new_node_id = NodeId(u2.0 + 10);
        let new_email = format!("fresh-{}", "c".repeat(4096));
        touched_node_state.insert(
            new_node_id,
            NodeRecord {
                id: new_node_id,
                labels: BTreeSet::from([catalog.label_id("User").unwrap()]),
                properties: BTreeMap::from([("email".into(), Value::String(new_email))]),
            },
        );
        let mut touched = crate::graph_constraints::TouchedRecords::default();
        touched.nodes.insert(new_node_id);
        let obs = AllocationObservation::start_all();
        store
            .validate_unique_constraints_for_touched_nodes(&catalog, &touched_node_state, &touched)
            .unwrap();
        let node_stats = obs.finish_stats();
        assert!(
            node_stats.allocated_bytes < 1024,
            "node unique probe allocated {} bytes (expected zero key clone)",
            node_stats.allocated_bytes
        );

        let mut touched_rel_state = store.relationships.clone();
        let new_rel_id = RelId(r1.0 + 10);
        let new_code = format!("fresh-rel-{}", "d".repeat(4096));
        touched_rel_state.insert(
            new_rel_id,
            RelRecord {
                id: new_rel_id,
                rel_type: catalog.rel_type_id("FOLLOWS").unwrap(),
                source: u1,
                target: u2,
                properties: BTreeMap::from([("code".into(), Value::String(new_code))]),
            },
        );
        let mut touched = crate::graph_constraints::TouchedRecords::default();
        touched.relationships.insert(new_rel_id);
        let obs = AllocationObservation::start_all();
        store
            .validate_relationship_unique_constraints_for_touched(
                &catalog,
                &touched_rel_state,
                &touched,
            )
            .unwrap();
        let rel_stats = obs.finish_stats();
        assert!(
            rel_stats.allocated_bytes < 1024,
            "relationship unique probe allocated {} bytes (expected zero key clone)",
            rel_stats.allocated_bytes
        );

        // Updating an existing record with its own unchanged value succeeds.
        store
            .set_node_property(
                &mut catalog,
                "User",
                Some(&PropertyFilter::Eq {
                    property: "email".into(),
                    value: Value::String(existing_email.clone()),
                }),
                "email",
                Value::String(existing_email.clone()),
            )
            .unwrap();

        // Pre-existing node conflict preserves exact message.
        let err = store
            .create_node(
                &mut catalog,
                "User",
                BTreeMap::from([("email".into(), Value::String(existing_email.clone()))]),
            )
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(&format!(
                "unique constraint violation on :User(email) for nodes {} and",
                u1.0
            )),
            "unexpected error: {err}"
        );

        // Same-transaction duplicate node conflict preserves exact message.
        let dup_email = "dup-in-tx".to_string();
        let mut dup_state = store.nodes.clone();
        let n_a = NodeId(u2.0 + 20);
        let n_b = NodeId(u2.0 + 21);
        for id in [n_a, n_b] {
            dup_state.insert(
                id,
                NodeRecord {
                    id,
                    labels: BTreeSet::from([catalog.label_id("User").unwrap()]),
                    properties: BTreeMap::from([(
                        "email".into(),
                        Value::String(dup_email.clone()),
                    )]),
                },
            );
        }
        let mut dup_touched = crate::graph_constraints::TouchedRecords::default();
        dup_touched.nodes.extend([n_a, n_b]);
        let err = store
            .validate_unique_constraints_for_touched_nodes(&catalog, &dup_state, &dup_touched)
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            format!(
                "storage error: unique constraint violation on :User(email) for nodes {} and {}",
                n_a.0, n_b.0
            )
        );

        // Pre-existing relationship conflict preserves exact message.
        let err = store
            .create_relationship(
                &mut catalog,
                u1,
                u2,
                "FOLLOWS",
                BTreeMap::from([("code".into(), Value::String(existing_code))]),
            )
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(&format!(
                "relationship unique constraint violation on :FOLLOWS(code) for relationships {} and",
                r1.0
            )),
            "unexpected error: {err}"
        );

        // Same-transaction duplicate relationship conflict preserves exact message.
        let dup_code = "dup-rel-in-tx".to_string();
        let mut dup_rel_state = store.relationships.clone();
        let r_a = RelId(r1.0 + 20);
        let r_b = RelId(r1.0 + 21);
        for id in [r_a, r_b] {
            dup_rel_state.insert(
                id,
                RelRecord {
                    id,
                    rel_type: catalog.rel_type_id("FOLLOWS").unwrap(),
                    source: u1,
                    target: u2,
                    properties: BTreeMap::from([("code".into(), Value::String(dup_code.clone()))]),
                },
            );
        }
        let mut dup_rel_touched = crate::graph_constraints::TouchedRecords::default();
        dup_rel_touched.relationships.extend([r_a, r_b]);
        let err = store
            .validate_relationship_unique_constraints_for_touched(
                &catalog,
                &dup_rel_state,
                &dup_rel_touched,
            )
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            format!(
                "storage error: relationship unique constraint violation on :FOLLOWS(code) for relationships {} and {}",
                r_a.0, r_b.0
            )
        );
    }
}
