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

use super::super::PhysicalPlan;
use hawdb_plan_cypher::LogicalPlan;

pub(super) fn lower(logical: &LogicalPlan) -> Option<PhysicalPlan> {
    match logical {
        LogicalPlan::CreateNodeLabel { label } => Some(PhysicalPlan::CreateNodeLabel {
            label: label.clone(),
        }),
        LogicalPlan::CreateRelationshipType { rel_type } => {
            Some(PhysicalPlan::CreateRelationshipType {
                rel_type: rel_type.clone(),
            })
        }
        LogicalPlan::CreateNodeTable { name } => {
            Some(PhysicalPlan::CreateNodeTable { name: name.clone() })
        }
        LogicalPlan::CreateNodeTableWithSchema {
            name,
            if_not_exists,
            columns,
            primary_key,
        } => Some(PhysicalPlan::CreateNodeTableWithSchema {
            name: name.clone(),
            if_not_exists: *if_not_exists,
            columns: columns.clone(),
            primary_key: primary_key.clone(),
        }),
        LogicalPlan::CreateRelationshipTable { name } => {
            Some(PhysicalPlan::CreateRelationshipTable { name: name.clone() })
        }
        LogicalPlan::CreateProperty {
            table_kind,
            table,
            property,
            value_type,
            nullable,
            default,
        } => Some(PhysicalPlan::CreateProperty {
            table_kind: *table_kind,
            table: table.clone(),
            property: property.clone(),
            value_type: *value_type,
            nullable: *nullable,
            default: default.clone(),
        }),
        LogicalPlan::AlterTableState {
            table_kind,
            table,
            state,
        } => Some(PhysicalPlan::AlterTableState {
            table_kind: *table_kind,
            table: table.clone(),
            state: *state,
        }),
        LogicalPlan::AlterPropertyState {
            table_kind,
            table,
            property,
            state,
        } => Some(PhysicalPlan::AlterPropertyState {
            table_kind: *table_kind,
            table: table.clone(),
            property: property.clone(),
            state: *state,
        }),
        LogicalPlan::AlterPropertyDefault {
            table_kind,
            table,
            property,
            default,
        } => Some(PhysicalPlan::AlterPropertyDefault {
            table_kind: *table_kind,
            table: table.clone(),
            property: property.clone(),
            default: default.clone(),
        }),
        LogicalPlan::CreateIndex { label, property } => Some(PhysicalPlan::CreateIndex {
            label: label.clone(),
            property: property.clone(),
        }),
        LogicalPlan::CreateCompositeIndex { label, properties } => {
            Some(PhysicalPlan::CreateCompositeIndex {
                label: label.clone(),
                properties: properties.clone(),
            })
        }
        LogicalPlan::CreateRangeIndex { label, property } => Some(PhysicalPlan::CreateRangeIndex {
            label: label.clone(),
            property: property.clone(),
        }),
        LogicalPlan::CreateFullTextIndex { label, property } => {
            Some(PhysicalPlan::CreateFullTextIndex {
                label: label.clone(),
                property: property.clone(),
            })
        }
        LogicalPlan::CreateUniqueConstraint { label, property } => {
            Some(PhysicalPlan::CreateUniqueConstraint {
                label: label.clone(),
                property: property.clone(),
            })
        }
        LogicalPlan::CreateNodePropertyExistsConstraint { label, property } => {
            Some(PhysicalPlan::CreateNodePropertyExistsConstraint {
                label: label.clone(),
                property: property.clone(),
            })
        }
        LogicalPlan::CreateRelationshipUniqueConstraint { rel_type, property } => {
            Some(PhysicalPlan::CreateRelationshipUniqueConstraint {
                rel_type: rel_type.clone(),
                property: property.clone(),
            })
        }
        LogicalPlan::CreateRelationshipPropertyExistsConstraint { rel_type, property } => {
            Some(PhysicalPlan::CreateRelationshipPropertyExistsConstraint {
                rel_type: rel_type.clone(),
                property: property.clone(),
            })
        }
        _ => None,
    }
}
