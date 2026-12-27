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

//! Row-sourced mutation batches staged before the write guard.
//!
//! `LOAD CSV` and `UNWIND` resolve every row to a storage mutation before the
//! database write guard is taken. A `LOAD CSV` list is charged to the
//! statement's query memory ledger, because its file is not resident before
//! the statement runs. An `UNWIND` list keeps the existing contract: its rows
//! are a parameter the caller already holds, bounded by the mutation limits.
//! Matched-relationship endpoints are resolved to internal node ids with one
//! charged pass per endpoint pattern, so the commit under the guard performs
//! point lookups instead of one label scan per row and endpoint. The id lists
//! copied into each row's endpoint filters are charged on both paths, and a
//! batch whose resolved Cartesian products exceed the affected-row limit is
//! refused before any list is copied.

use crate::binding::{map_memory_bytes, value_memory_bytes};
use crate::store::GraphExecutionRead;
use crate::{QueryMemoryClass, QueryMemoryLease, QueryMemoryLedger};
use hawdb_core::{Catalog, Result, RuntimeTaskContext, Value};
use hawdb_storage_contracts::mutation::{
    GraphMutation, MutationLimits, NodeSetAssignment, NodeSetValue, PropertyFilter,
};
use std::collections::BTreeMap;
use std::mem::size_of;

/// A statement's resolved mutations. A charged batch keeps its resident bytes
/// on the statement's query memory ledger until it is committed or dropped.
#[derive(Debug)]
pub struct StagedMutations {
    mutations: Vec<GraphMutation>,
    ledger: QueryMemoryLedger,
    charge: QueryMemoryLease,
    /// Endpoint resolution's pattern-map lease, held until the commit.
    endpoint_charge: Option<QueryMemoryLease>,
    charges_list: bool,
}

/// The ledger charges of a staged batch handed to a commit; keep it alive
/// until storage returns.
#[derive(Debug)]
pub struct StagedCharge {
    _mutations: QueryMemoryLease,
    _endpoints: Option<QueryMemoryLease>,
}

/// What [`StagedMutations::resolve_endpoints`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EndpointResolutionReport {
    /// Distinct `(label, property names)` endpoint patterns.
    pub patterns: usize,
    /// Patterns resolved by one projected label scan.
    pub label_scans: usize,
    /// Patterns resolved through a declared scalar property index.
    pub index_lookups: usize,
    /// Node records produced by those scans and lookups.
    pub nodes_visited: usize,
    /// Endpoint filters rewritten to internal-id matches.
    pub rewritten_endpoints: usize,
}

impl StagedMutations {
    /// A batch whose mutations are charged to `ledger` as they are staged.
    pub(crate) fn charged(ledger: &QueryMemoryLedger) -> Result<Self> {
        Self::new(ledger, true)
    }

    /// A batch whose mutation list is bounded only by the mutation limits, as
    /// `UNWIND` batches were before staging; endpoint resolution still charges
    /// `ledger` for the scans and id maps it builds and for the id lists it
    /// copies into the staged endpoint filters.
    pub(crate) fn uncharged_list(ledger: &QueryMemoryLedger) -> Result<Self> {
        Self::new(ledger, false)
    }

    fn new(ledger: &QueryMemoryLedger, charges_list: bool) -> Result<Self> {
        let charge = ledger
            .account(
                QueryMemoryClass::BlockingState,
                "staged graph mutations",
                ledger.budget_bytes(),
            )
            .reserve(size_of::<Self>())?;
        Ok(Self {
            mutations: Vec::new(),
            ledger: ledger.clone(),
            charge,
            endpoint_charge: None,
            charges_list,
        })
    }

    /// Charges `mutation` before retaining it; the statement fails closed when
    /// the ledger cannot admit it.
    pub(crate) fn push(&mut self, mutation: GraphMutation) -> Result<()> {
        if !self.charges_list {
            self.mutations.push(mutation);
            return Ok(());
        }
        let spare = if self.mutations.len() == self.mutations.capacity() {
            // Vec growth doubles the slot array; charge the new slots up front.
            self.mutations.capacity().max(4) * size_of::<GraphMutation>()
        } else {
            0
        };
        self.charge.grow(
            graph_mutation_memory_bytes(&mutation)
                .saturating_sub(size_of::<GraphMutation>())
                .saturating_add(spare),
        )?;
        self.mutations.push(mutation);
        Ok(())
    }

    /// Admit the owned property copy and vector growth before cloning input.
    pub(crate) fn push_create_node(
        &mut self,
        label: &str,
        properties: &BTreeMap<String, Value>,
    ) -> Result<()> {
        let spare = if self.mutations.len() == self.mutations.capacity() {
            self.mutations
                .capacity()
                .max(4)
                .saturating_mul(size_of::<GraphMutation>())
        } else {
            0
        };
        self.charge.grow(
            label
                .len()
                .saturating_add(map_memory_bytes(properties))
                .saturating_add(spare),
        )?;
        self.mutations.push(GraphMutation::CreateNode {
            label: label.to_owned(),
            properties: properties.clone(),
        });
        Ok(())
    }

    pub fn mutations(&self) -> &[GraphMutation] {
        &self.mutations
    }

    pub fn len(&self) -> usize {
        self.mutations.len()
    }

    pub fn is_empty(&self) -> bool {
        self.mutations.is_empty()
    }

    /// Bytes currently charged to the statement ledger for this batch.
    pub fn charged_bytes(&self) -> usize {
        self.charge.bytes()
    }

    /// Hands the mutations to a commit. Keep the returned lease alive until
    /// the commit returns so the batch stays charged while storage owns it.
    pub fn into_parts(self) -> (Vec<GraphMutation>, StagedCharge) {
        (
            self.mutations,
            StagedCharge {
                _mutations: self.charge,
                _endpoints: self.endpoint_charge,
            },
        )
    }

    /// Resolves every matched-relationship endpoint (both CREATE and MERGE)
    /// against the snapshot the commit will use through one unified resolver
    /// charged to the statement ledger, so neither form falls back to per-row
    /// scans under the guard.
    pub fn resolve_endpoints(
        &mut self,
        catalog: &Catalog,
        store: &dyn GraphExecutionRead,
        limits: MutationLimits,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<EndpointResolutionReport> {
        let (report, endpoint_charge) = super::preflight::resolve_matched_relationship_endpoints(
            &mut self.mutations,
            catalog,
            store,
            limits,
            super::preflight::EndpointResolutionLedger {
                ledger: &self.ledger,
                row_charge: Some(&mut self.charge),
            },
            None,
            task_context,
        )?;
        if endpoint_charge.is_some() {
            self.endpoint_charge = endpoint_charge;
        }
        Ok(report)
    }

    /// Resolves only matched-relationship CREATE endpoints through the same
    /// unified resolver as [`Self::resolve_endpoints`].
    pub fn resolve_matched_endpoints(
        &mut self,
        catalog: &Catalog,
        store: &dyn GraphExecutionRead,
        limits: MutationLimits,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<EndpointResolutionReport> {
        let (report, endpoint_charge) = super::preflight::resolve_matched_relationship_endpoints(
            &mut self.mutations,
            catalog,
            store,
            limits,
            super::preflight::EndpointResolutionLedger {
                ledger: &self.ledger,
                row_charge: Some(&mut self.charge),
            },
            Some(super::preflight::MatchedEndpointKind::Create),
            task_context,
        )?;
        if endpoint_charge.is_some() {
            self.endpoint_charge = endpoint_charge;
        }
        Ok(report)
    }
}

/// Estimated resident bytes of one staged mutation, including its inline slot.
pub(crate) fn graph_mutation_memory_bytes(mutation: &GraphMutation) -> usize {
    let label_bytes = |label: &str| label.len();
    size_of::<GraphMutation>().saturating_add(match mutation {
        GraphMutation::CreateNode { label, properties } => {
            label_bytes(label).saturating_add(map_memory_bytes(properties))
        }
        GraphMutation::MergeNode {
            label,
            match_properties,
            on_create_properties,
            on_match_assignments,
            post_merge_assignments,
        } => label_bytes(label)
            .saturating_add(map_memory_bytes(match_properties))
            .saturating_add(map_memory_bytes(on_create_properties))
            .saturating_add(assignments_memory_bytes(on_match_assignments))
            .saturating_add(assignments_memory_bytes(post_merge_assignments)),
        GraphMutation::CreateRelationshipsBetweenMatches(request) => {
            label_bytes(&request.source_label)
                .saturating_add(label_bytes(&request.target_label))
                .saturating_add(label_bytes(&request.rel_type))
                .saturating_add(map_memory_bytes(&request.rel_properties))
                .saturating_add(optional_filter_memory_bytes(request.source_filter.as_ref()))
                .saturating_add(optional_filter_memory_bytes(request.target_filter.as_ref()))
        }
        GraphMutation::SetMatchedNodes(nodes) => nodes.iter().fold(0usize, |total, node| {
            total
                .saturating_add(size_of::<hawdb_storage_contracts::mutation::MatchedNodeSet>())
                .saturating_add(node.label.len())
                .saturating_add(optional_filter_memory_bytes(node.filter.as_ref()))
                .saturating_add(
                    node.assignments.iter().fold(
                        node.assignments
                            .capacity()
                            .saturating_mul(size_of::<(String, Value)>()),
                        |bytes, (property, value)| {
                            bytes.saturating_add(property.len()).saturating_add(
                                value_memory_bytes(value).saturating_sub(size_of::<Value>()),
                            )
                        },
                    ),
                )
        }),
        // Row-sourced statements stage only the forms above.
        _ => 0,
    })
}

fn assignments_memory_bytes(assignments: &[NodeSetAssignment]) -> usize {
    assignments.iter().fold(0usize, |total, assignment| {
        let value = match &assignment.value {
            NodeSetValue::Value(value)
            | NodeSetValue::Coalesce { default: value }
            | NodeSetValue::PreserveNewerExisting {
                incoming: value, ..
            }
            | NodeSetValue::PreserveOlderExisting {
                incoming: value, ..
            } => value_memory_bytes(value),
            NodeSetValue::AddInt { .. } | NodeSetValue::DecrementFloorZero => 0,
        };
        total
            .saturating_add(size_of::<NodeSetAssignment>())
            .saturating_add(assignment.property.len())
            .saturating_add(value)
    })
}

fn optional_filter_memory_bytes(filter: Option<&PropertyFilter>) -> usize {
    filter.map_or(0, |filter| {
        size_of::<PropertyFilter>().saturating_add(property_filter_memory_bytes(filter))
    })
}

/// Heap bytes owned by `filter`, excluding its own inline slot.
pub(super) fn property_filter_memory_bytes(filter: &PropertyFilter) -> usize {
    let values = |values: &[Value]| {
        values
            .iter()
            .map(value_memory_bytes)
            .fold(0usize, usize::saturating_add)
    };
    let bound = |bound: &Option<(Value, bool)>| {
        bound
            .as_ref()
            .map_or(0, |(value, _)| value_memory_bytes(value))
    };
    match filter {
        PropertyFilter::And(filters) | PropertyFilter::Or(filters) => {
            filters.iter().fold(0usize, |total, filter| {
                total
                    .saturating_add(size_of::<PropertyFilter>())
                    .saturating_add(property_filter_memory_bytes(filter))
            })
        }
        PropertyFilter::Not(filter) => {
            size_of::<PropertyFilter>().saturating_add(property_filter_memory_bytes(filter))
        }
        PropertyFilter::IdEq { value } | PropertyFilter::IdNotEq { value } => {
            value_memory_bytes(value)
        }
        PropertyFilter::IdRange { lower, upper } => bound(lower).saturating_add(bound(upper)),
        PropertyFilter::IdIn { values: list } => values(list),
        PropertyFilter::Eq { property, value }
        | PropertyFilter::NotEq { property, value }
        | PropertyFilter::ListContains { property, value } => {
            property.len().saturating_add(value_memory_bytes(value))
        }
        PropertyFilter::IsNull { property } | PropertyFilter::IsNotNull { property } => {
            property.len()
        }
        PropertyFilter::In {
            property,
            values: list,
        } => property.len().saturating_add(values(list)),
        PropertyFilter::ListContainsLower { property, value }
        | PropertyFilter::Contains { property, value }
        | PropertyFilter::StartsWith { property, value }
        | PropertyFilter::EndsWith { property, value } => {
            property.len().saturating_add(value.len())
        }
        PropertyFilter::RegexMatch { property, pattern } => {
            property.len().saturating_add(pattern.as_str().len())
        }
        PropertyFilter::DefaultIfNullOrEq {
            property,
            empty,
            default,
            value,
            ..
        } => property
            .len()
            .saturating_add(value_memory_bytes(empty))
            .saturating_add(value_memory_bytes(default))
            .saturating_add(value_memory_bytes(value)),
        PropertyFilter::Range {
            property,
            lower,
            upper,
        } => property
            .len()
            .saturating_add(bound(lower))
            .saturating_add(bound(upper)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;

    #[test]
    fn create_node_copy_refusal_keeps_staged_batch_empty() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(1024).unwrap());
        let mut staged = StagedMutations::charged(&ledger).unwrap();
        let before = staged.charged_bytes();
        let properties =
            BTreeMap::from([("payload".to_owned(), Value::String("x".repeat(64 * 1024)))]);
        assert!(staged.push_create_node("Probe", &properties).is_err());
        assert!(staged.is_empty());
        assert_eq!(staged.mutations.capacity(), 0);
        assert_eq!(staged.charged_bytes(), before);
    }
}
