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

//! Storage-neutral projected graph definition and predicate contracts.

use hawdb_core::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedGraphDefinition {
    pub node_labels: Vec<String>,
    pub rel_types: Vec<String>,
    pub relationship_predicates: BTreeMap<String, ProjectedRelationshipPredicate>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectedRelationshipPredicate {
    And(Vec<ProjectedRelationshipPredicate>),
    Eq { property: String, value: Value },
    Gte { property: String, value: Value },
}

impl ProjectedRelationshipPredicate {
    pub fn matches(&self, properties: &BTreeMap<String, Value>) -> bool {
        match self {
            Self::And(predicates) => predicates
                .iter()
                .all(|predicate| predicate.matches(properties)),
            Self::Eq { property, value } => properties.get(property) == Some(value),
            Self::Gte { property, value } => properties
                .get(property)
                .and_then(|actual| crate::predicate::comparable_value_ordering(actual, value))
                .is_some_and(|ordering| !ordering.is_lt()),
        }
    }
}
