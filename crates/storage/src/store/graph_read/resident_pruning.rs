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

use super::*;
use crate::graph_index::RelIdPropertyPostingList;
use crate::read_view::{AdmittedKeySet, GraphReadAllocation};

pub(super) trait CandidatePermit {
    fn bytes(&self) -> usize;
    fn grow(&mut self, bytes: usize) -> Result<()>;
}

impl CandidatePermit for Box<dyn GraphReadAllocation> {
    fn bytes(&self) -> usize {
        self.as_ref().bytes()
    }
    fn grow(&mut self, bytes: usize) -> Result<()> {
        self.as_mut().grow(bytes)
    }
}

pub(super) struct StackPermit<P>(P);

impl<P: GraphReadAllocation> CandidatePermit for StackPermit<P> {
    fn bytes(&self) -> usize {
        self.0.bytes()
    }
    fn grow(&mut self, bytes: usize) -> Result<()> {
        self.0.grow(bytes)
    }
}

pub(super) enum CandidateKeys<P> {
    Boxed(AdmittedKeySet<RelId>),
    Permit {
        keys: BTreeSet<RelId>,
        checked: Option<P>,
        allocation: Option<P>,
    },
}

impl<P> CandidateKeys<P> {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Boxed(keys) => keys.len(),
            Self::Permit { keys, .. } => keys.len(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(super) fn contains(&self, id: &RelId) -> bool {
        match self {
            Self::Boxed(keys) => keys.contains(id),
            Self::Permit { keys, .. } => keys.contains(id),
        }
    }

    pub(super) fn iter(&self) -> std::collections::btree_set::Iter<'_, RelId> {
        match self {
            Self::Boxed(keys) => keys.iter(),
            Self::Permit { keys, .. } => keys.iter(),
        }
    }
}

impl<P: CandidatePermit> CandidateKeys<P> {
    fn try_insert(
        &mut self,
        key: RelId,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit_retained: &mut Option<&mut dyn FnMut(usize) -> Result<Option<P>>>,
    ) -> Result<Option<bool>> {
        match self {
            Self::Boxed(keys) => keys.try_insert(key).map(Some),
            Self::Permit {
                keys,
                checked,
                allocation,
            } => {
                if let Some(task) = task_context {
                    task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
                }
                if keys.contains(&key) {
                    return Ok(Some(false));
                }
                let key_bytes = std::mem::size_of::<RelId>();
                let bytes = keys
                    .len()
                    .saturating_add(1)
                    .saturating_mul(64usize.saturating_add(key_bytes.saturating_mul(2)))
                    .saturating_add(128usize.saturating_add(key_bytes.saturating_mul(11)));
                if let Some(permit) = allocation.as_mut() {
                    let additional = bytes.saturating_sub(permit.bytes());
                    permit.grow(additional)?;
                    if permit.bytes() < bytes {
                        return Err(HawDBError::Execution(
                            "graph read admission did not grow its allocation permit".into(),
                        ));
                    }
                } else {
                    let admit_retained = admit_retained.as_mut().ok_or_else(|| {
                        HawDBError::Execution("missing retained candidate key allocator".into())
                    })?;
                    let Some(permit) = admit_retained(bytes)? else {
                        return Ok(None);
                    };
                    if permit.bytes() < bytes {
                        return Err(HawDBError::Execution(
                            "graph read admission did not grow its allocation permit".into(),
                        ));
                    }
                    *allocation = Some(permit);
                    *checked = None;
                }
                Ok(Some(keys.insert(key)))
            }
        }
    }
}

pub(super) struct AdmittedRelationshipCandidates<P = Box<dyn GraphReadAllocation>> {
    pub(super) ids: CandidateKeys<P>,
    pub(super) strategy: ScanPruningStrategy,
    _descriptor: P,
}

struct PruningContext<'a, P: CandidatePermit> {
    task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
    admit: &'a mut dyn FnMut(usize) -> Result<Option<P>>,
    admit_retained: Option<&'a mut dyn FnMut(usize) -> Result<Option<P>>>,
    wrap_keys: &'a mut dyn FnMut(P) -> CandidateKeys<P>,
}

impl GraphStore {
    /// Resident indexed candidates are admitted incrementally, before tree
    /// insertion. Stop building when adjacency is the cheaper access path.
    pub(super) fn prune_resident_relationships_admitted(
        &self,
        rel_type: RelTypeId,
        filter: &PropertyFilter,
        max_keys: usize,
        admit: &mut dyn FnMut(usize) -> Result<Option<Box<dyn GraphReadAllocation>>>,
    ) -> Result<Option<AdmittedRelationshipCandidates>> {
        let mut wrap_keys =
            |allocation| CandidateKeys::Boxed(AdmittedKeySet::with_allocation(allocation));
        let mut ctx = PruningContext {
            task_context: None,
            admit,
            admit_retained: None,
            wrap_keys: &mut wrap_keys,
        };
        self.prune_resident_relationships_selected(rel_type, filter, max_keys, &mut ctx)
    }

    /// Like [`Self::prune_resident_relationships_admitted`], keeping probe,
    /// key, and candidate-set permits in stack `P` values without boxing
    /// `Box<dyn GraphReadAllocation>` (#2341).
    pub(super) fn prune_resident_relationships_with_permit<P: GraphReadAllocation>(
        &self,
        rel_type: RelTypeId,
        filter: &PropertyFilter,
        max_keys: usize,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
        admit: &mut dyn FnMut(usize) -> Result<Option<P>>,
        admit_retained: &mut dyn FnMut(usize) -> Result<Option<P>>,
    ) -> Result<Option<AdmittedRelationshipCandidates<StackPermit<P>>>> {
        let mut admit_wrapped = |bytes| Ok(admit(bytes)?.map(StackPermit));
        let mut admit_retained_wrapped = |bytes| Ok(admit_retained(bytes)?.map(StackPermit));
        let mut wrap_keys = |checked| CandidateKeys::Permit {
            keys: BTreeSet::new(),
            checked: Some(checked),
            allocation: None,
        };
        let mut ctx = PruningContext {
            task_context,
            admit: &mut admit_wrapped,
            admit_retained: Some(&mut admit_retained_wrapped),
            wrap_keys: &mut wrap_keys,
        };
        self.prune_resident_relationships_selected(rel_type, filter, max_keys, &mut ctx)
    }

    fn prune_resident_relationships_selected<P: CandidatePermit>(
        &self,
        rel_type: RelTypeId,
        filter: &PropertyFilter,
        max_keys: usize,
        ctx: &mut PruningContext<'_, P>,
    ) -> Result<Option<AdmittedRelationshipCandidates<P>>> {
        if let PropertyFilter::And(filters) = filter {
            let mut best: Option<AdmittedRelationshipCandidates<P>> = None;
            for child in filters {
                // A child no smaller than the best candidate cannot replace it,
                // so it may stop building at that size.
                let cap = best
                    .as_ref()
                    .map_or(max_keys, |best| best.ids.len().min(max_keys));
                if let Some(candidate) =
                    self.prune_resident_relationships_selected(rel_type, child, cap, ctx)?
                {
                    if candidate.ids.is_empty() {
                        return Ok(Some(candidate));
                    }
                    if best
                        .as_ref()
                        .is_none_or(|best| candidate.ids.len() < best.ids.len())
                    {
                        best = Some(candidate);
                    }
                }
            }
            return Ok(best);
        }
        if let PropertyFilter::Or(filters) = filter {
            let Some(descriptor) = (ctx.admit)(128)? else {
                return Ok(None);
            };
            if descriptor.bytes() < 128 {
                return Err(HawDBError::Execution(
                    "relationship probe admission returned an insufficient allocation permit"
                        .into(),
                ));
            }
            let Some(allocation) = (ctx.admit)(0)? else {
                return Ok(None);
            };
            let mut ids = (ctx.wrap_keys)(allocation);
            for child in filters {
                let Some(candidate) =
                    self.prune_resident_relationships_selected(rel_type, child, max_keys, ctx)?
                else {
                    return Ok(None);
                };
                for id in candidate.ids.iter() {
                    if !ids.contains(id) && ids.len() == max_keys {
                        return Ok(None);
                    }
                    if ids
                        .try_insert(*id, ctx.task_context, &mut ctx.admit_retained)?
                        .is_none()
                    {
                        return Ok(None);
                    }
                }
            }
            return Ok(Some(AdmittedRelationshipCandidates {
                ids,
                strategy: if filters.is_empty() {
                    ScanPruningStrategy::Empty
                } else {
                    ScanPruningStrategy::OrUnion
                },
                _descriptor: descriptor,
            }));
        }
        let property = match filter {
            PropertyFilter::Eq { property, .. }
            | PropertyFilter::NotEq { property, .. }
            | PropertyFilter::In { property, .. }
            | PropertyFilter::IsNull { property }
            | PropertyFilter::IsNotNull { property }
            | PropertyFilter::DefaultIfNullOrEq { property, .. } => Some(property),
            PropertyFilter::Range {
                property,
                lower,
                upper,
            } if lower.is_some() || upper.is_some() => Some(property),
            PropertyFilter::IdEq { .. } | PropertyFilter::IdIn { .. } => None,
            PropertyFilter::IdRange { lower, upper } if lower.is_some() || upper.is_some() => None,
            _ => return Ok(None),
        };
        let descriptor_bytes =
            128usize.saturating_add(property.map_or(0, |property| property.len()));
        let Some(mut descriptor) = (ctx.admit)(descriptor_bytes)? else {
            return Ok(None);
        };
        if descriptor.bytes() < descriptor_bytes {
            return Err(HawDBError::Execution(
                "relationship probe admission returned an insufficient allocation permit".into(),
            ));
        }
        let Some(allocation) = (ctx.admit)(0)? else {
            return Ok(None);
        };
        let task_context = ctx.task_context;
        let mut ids = (ctx.wrap_keys)(allocation);
        let mut insert =
            |id,
             admit_retained: &mut Option<&mut dyn FnMut(usize) -> Result<Option<P>>>|
             -> Result<Option<bool>> {
                if !ids.contains(&id) && ids.len() == max_keys {
                    return Ok(Some(false));
                }
                match ids.try_insert(id, task_context, admit_retained)? {
                    Some(_) => Ok(Some(true)),
                    None => Ok(None),
                }
            };
        if property.is_none()
            || matches!(
                filter,
                PropertyFilter::IsNull { .. } | PropertyFilter::DefaultIfNullOrEq { .. }
            )
        {
            for record in self.relationships.values() {
                if let Some(task) = task_context {
                    task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
                }
                descriptor.grow(0)?;
                if record.rel_type == rel_type
                    && match filter {
                        PropertyFilter::IdEq { value } => matches!(value, Value::Int(value) if u64::try_from(*value).ok() == Some(record.id.0)),
                        PropertyFilter::IdIn { values } => values.iter().any(|value| matches!(value, Value::Int(value) if u64::try_from(*value).ok() == Some(record.id.0))),
                        _ => property_filter_matches(filter, record.id.0, &record.properties),
                    }
                {
                    match insert(record.id, &mut ctx.admit_retained)? {
                        Some(true) => {}
                        Some(false) | None => return Ok(None),
                    }
                }
            }
        } else if let Some(property) = property {
            // Equality and membership read their exact keys; other filters read
            // only this type's postings for the property. Scanning the whole
            // index here made every source node pay for every relationship
            // property entry (#1546).
            let exact = match filter {
                PropertyFilter::Eq { value, .. } => Some(std::slice::from_ref(value)),
                PropertyFilter::In { values, .. } => Some(values.as_slice()),
                _ => None,
            };
            if let Some(values) = exact {
                for value in values {
                    if let Some(task) = task_context {
                        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
                    }
                    descriptor.grow(0)?;
                    let Some(_key) = admit_key_copy_with_permit(ctx.admit, property, value)? else {
                        return Ok(None);
                    };
                    record_index_entry_visit();
                    let Some(posting) =
                        self.get_relationship_property_posting(rel_type, property, value)
                    else {
                        continue;
                    };
                    // A posting larger than the cap cannot prune; reject it
                    // before copying any identifier.
                    if posting.len() > max_keys {
                        return Ok(None);
                    }
                    for id in posting.iter() {
                        match insert(*id, &mut ctx.admit_retained)? {
                            Some(true) => {}
                            Some(false) | None => return Ok(None),
                        }
                    }
                }
            } else {
                let Some(_key) = admit_key_copy_with_permit(ctx.admit, property, &Value::Null)?
                else {
                    return Ok(None);
                };
                for ((candidate_type, candidate_property, value), posting) in
                    self.relationship_property_postings(rel_type, property)
                {
                    if let Some(task) = task_context {
                        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
                    }
                    descriptor.grow(0)?;
                    record_index_entry_visit();
                    if *candidate_type != rel_type
                        || candidate_property.as_ref() != property.as_str()
                    {
                        continue;
                    }
                    let matches = match filter {
                        PropertyFilter::NotEq {
                            value: expected, ..
                        } => value != expected,
                        PropertyFilter::IsNotNull { .. } => value != &Value::Null,
                        PropertyFilter::Range { lower, upper, .. } => {
                            range_bounds_match(value, lower.as_ref(), upper.as_ref())
                        }
                        _ => unreachable!(),
                    };
                    if matches {
                        for id in posting.iter() {
                            match insert(*id, &mut ctx.admit_retained)? {
                                Some(true) => {}
                                Some(false) | None => return Ok(None),
                            }
                        }
                    }
                }
            }
        }
        let strategy = match filter {
            PropertyFilter::Eq { property, .. } => ScanPruningStrategy::PropertyEq {
                property: property.clone(),
            },
            PropertyFilter::NotEq { property, .. } => ScanPruningStrategy::PropertyNotEq {
                property: property.clone(),
            },
            PropertyFilter::In { values, .. } if values.is_empty() => ScanPruningStrategy::Empty,
            PropertyFilter::In { property, .. } => ScanPruningStrategy::PropertyIn {
                property: property.clone(),
            },
            PropertyFilter::IsNull { property } => ScanPruningStrategy::PropertyMissingOrNull {
                property: property.clone(),
            },
            PropertyFilter::IsNotNull { property } => ScanPruningStrategy::PropertyExists {
                property: property.clone(),
            },
            PropertyFilter::Range { property, .. } => ScanPruningStrategy::PropertyRange {
                property: property.clone(),
            },
            PropertyFilter::DefaultIfNullOrEq {
                property, negated, ..
            } => {
                if *negated {
                    ScanPruningStrategy::PropertyDefaultIfNullNotEq {
                        property: property.clone(),
                    }
                } else {
                    ScanPruningStrategy::PropertyDefaultIfNullEq {
                        property: property.clone(),
                    }
                }
            }
            PropertyFilter::IdEq { .. } => ScanPruningStrategy::IdEq,
            PropertyFilter::IdIn { values } => {
                if values.is_empty() {
                    ScanPruningStrategy::Empty
                } else {
                    ScanPruningStrategy::IdIn
                }
            }
            PropertyFilter::IdRange { .. } => ScanPruningStrategy::IdRange,
            _ => unreachable!(),
        };
        Ok(Some(AdmittedRelationshipCandidates {
            ids,
            strategy,
            _descriptor: descriptor,
        }))
    }
}

pub use hawdb_storage_contracts::scan::{
    EndpointCandidates, RelationshipEndpoints, RelationshipSeedConstraints,
};

trait RelationshipSeedConstraintsExt {
    fn matches(&self, record: &RelRecord, rel_type: RelTypeId) -> bool;
    fn probes(&self) -> Vec<(&str, Vec<&Value>)>;
}

impl RelationshipSeedConstraintsExt for RelationshipSeedConstraints<'_> {
    fn matches(&self, record: &RelRecord, rel_type: RelTypeId) -> bool {
        record.rel_type == rel_type
            && self
                .properties
                .iter()
                .all(|(property, value)| record.properties.get(property) == Some(value))
            && self.property_in.is_none_or(|(property, values)| {
                record
                    .properties
                    .get(property)
                    .is_some_and(|actual| !matches!(actual, Value::Null) && values.contains(actual))
            })
    }

    /// One probe per equality and one for the `IN` list, whose values are
    /// distinct and non-NULL.
    fn probes(&self) -> Vec<(&str, Vec<&Value>)> {
        let mut probes = self
            .properties
            .iter()
            .map(|(property, value)| (property.as_str(), vec![value]))
            .collect::<Vec<_>>();
        if let Some((property, values)) = self.property_in {
            let mut distinct = Vec::with_capacity(values.len());
            for value in values {
                if !matches!(value, Value::Null) && !distinct.contains(&value) {
                    distinct.push(value);
                }
            }
            probes.push((property, distinct));
        }
        probes
    }
}

impl GraphStore {
    /// Endpoint node ids of `rel_type` relationships that satisfy
    /// `constraints`: the sources, the targets, or both. The ids are sorted
    /// and distinct. A resident store reads the resident relationship
    /// property index; an out-of-core store reads the persisted relationship
    /// equality projection of its canonical base and merges the resident
    /// delta. The `IN` list's postings are unioned. `None` means neither can
    /// answer within `max_relationships` candidate relationships (no
    /// constraint is given, an out-of-core store has no complete projection
    /// for any of them, the smallest posting is larger, or admission
    /// refused), so the caller keeps its node-first path (#1548).
    pub fn relationship_property_endpoint_candidates(
        &self,
        rel_type: RelTypeId,
        constraints: RelationshipSeedConstraints<'_>,
        endpoints: RelationshipEndpoints,
        max_relationships: usize,
        admit: &mut dyn FnMut(usize) -> Result<Option<Box<dyn GraphReadAllocation>>>,
    ) -> Result<Option<EndpointCandidates>> {
        let probes = constraints.probes();
        if probes.is_empty() {
            return Ok(None);
        }
        // An `IN` list without a non-NULL value matches no relationship.
        if let Some((property, _)) = probes.iter().find(|(_, values)| values.is_empty()) {
            let Some(allocation) = admit(0)? else {
                return Ok(None);
            };
            return Ok(Some(EndpointCandidates {
                ids: Vec::new(),
                probed_property: (*property).to_string(),
                allocation,
            }));
        }
        if self.canonical_base.is_some() {
            return self.canonical_relationship_property_endpoint_candidates(
                rel_type,
                constraints,
                probes,
                endpoints,
                (max_relationships, admit),
            );
        }
        let mut smallest: Option<(&str, Vec<&RelIdPropertyPostingList>, usize)> = None;
        for (property, values) in probes {
            let mut postings = Vec::with_capacity(values.len());
            let mut len = 0usize;
            for value in values {
                let Some(_key) = admit_key_copy_with_permit(admit, property, value)? else {
                    return Ok(None);
                };
                record_index_entry_visit();
                if let Some(posting) =
                    self.get_relationship_property_posting(rel_type, property, value)
                {
                    len = len.saturating_add(posting.len());
                    postings.push(posting);
                }
            }
            if len == 0 {
                // No relationship carries any of the values: no endpoint can match.
                let Some(allocation) = admit(0)? else {
                    return Ok(None);
                };
                return Ok(Some(EndpointCandidates {
                    ids: Vec::new(),
                    probed_property: property.to_string(),
                    allocation,
                }));
            }
            if smallest
                .as_ref()
                .is_none_or(|(_, _, smallest)| len < *smallest)
            {
                smallest = Some((property, postings, len));
            }
        }
        let (probed_property, postings, len) = smallest.expect("at least one property was probed");
        if len > max_relationships {
            return Ok(None);
        }
        let Some(allocation) = admit(endpoint_bytes(len, endpoints))? else {
            return Ok(None);
        };
        let mut ids = Vec::with_capacity(len.saturating_mul(endpoints.per_relationship()));
        for posting in postings {
            for id in posting.iter() {
                let Some(record) = self.relationships.get(id) else {
                    return Err(HawDBError::StorageIntegrity(format!(
                        "relationship property index references missing relationship {}",
                        id.0
                    )));
                };
                push_matching_endpoints(&mut ids, record, rel_type, constraints, endpoints);
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Ok(Some(EndpointCandidates {
            ids,
            probed_property: probed_property.to_string(),
            allocation,
        }))
    }

    /// The out-of-core form: the canonical base answers from its persisted
    /// relationship equality projection, and the resident delta, which holds
    /// every created or rewritten relationship, from its own index.
    fn canonical_relationship_property_endpoint_candidates(
        &self,
        rel_type: RelTypeId,
        constraints: RelationshipSeedConstraints<'_>,
        probes: Vec<(&str, Vec<&Value>)>,
        endpoints: RelationshipEndpoints,
        (max_relationships, admit): (usize, &mut SeedAdmission<'_>),
    ) -> Result<Option<EndpointCandidates>> {
        let Some(projection) = self.persistent_property_projection.as_ref() else {
            return Ok(None);
        };
        if projection.is_poisoned() {
            return Ok(None);
        }
        // Rank the complete projections by their block-granular estimate,
        // which overcounts small postings sharing a block. Each later probe is
        // collected only below the smallest posting found so far, so the
        // smallest posting answers and larger ones stop at that cap.
        let mut ranked = Vec::new();
        for (property, values) in probes {
            if !projection.manifest().supports_relationship(
                rel_type,
                property,
                PersistentPropertyProjectionKind::RelationshipEquality,
            ) {
                continue;
            }
            let mut estimate = 0u64;
            for value in &values {
                let (entries, report) = projection
                    .estimate_relationship_equality_entries(rel_type, property, value)
                    .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
                self.graph_index_read_metrics
                    .record_property(PersistentGraphIndexClass::RelationshipEquality, report);
                estimate = estimate.saturating_add(entries);
            }
            ranked.push((estimate, property, values));
        }
        ranked.sort_by_key(|(estimate, _, _)| *estimate);
        let mut best = None;
        let mut best_len = None;
        for (estimate, property, values) in ranked {
            let delta = values
                .iter()
                .filter_map(|value| {
                    self.get_relationship_property_posting(rel_type, property, value)
                })
                .collect::<Vec<_>>();
            let delta_len = delta
                .iter()
                .fold(0usize, |total, posting| total.saturating_add(posting.len()));
            // Only a strictly smaller posting replaces the best one.
            let cap = best_len.map_or(max_relationships, |len: usize| len.saturating_sub(1));
            if delta_len > cap {
                continue;
            }
            match self.canonical_relationship_posting(
                (rel_type, property, &values),
                estimate,
                cap - delta_len,
                admit,
            )? {
                BaseRelationshipPosting::Within(base, allocation) => {
                    let len = base.len().saturating_add(delta_len);
                    best = Some((property, values, base, (allocation, delta), delta_len));
                    best_len = Some(len);
                    if len == 0 {
                        break;
                    }
                }
                BaseRelationshipPosting::Overflow => {}
                BaseRelationshipPosting::Refused => return Ok(None),
            }
        }
        if let Some((property, values, base, (_base_allocation, delta), delta_len)) = best {
            let relationships = base.len().saturating_add(delta_len);
            let Some(allocation) = admit(endpoint_bytes(relationships, endpoints))? else {
                return Ok(None);
            };
            let mut ids =
                Vec::with_capacity(relationships.saturating_mul(endpoints.per_relationship()));
            let mut reader = crate::read_view::GraphReadAllocator::new(&mut *admit, None);
            for id in base {
                let row = match self.relationship_with_allocation(id, &mut reader)? {
                    AdmittedRelationshipRead::Relationship(row) => row,
                    AdmittedRelationshipRead::Stopped => return Ok(None),
                    AdmittedRelationshipRead::Missing => {
                        return Err(HawDBError::StorageIntegrity(format!(
                            "relationship property projection references missing canonical relationship {}",
                            id.0
                        )));
                    }
                };
                let (record, _permit) = row.into_parts();
                if record.rel_type != rel_type
                    || !record
                        .properties
                        .get(property)
                        .is_some_and(|actual| values.contains(&actual))
                {
                    return Err(HawDBError::StorageIntegrity(format!(
                        "relationship property projection candidate {} fails its canonical seek predicate",
                        id.0
                    )));
                }
                push_matching_endpoints(&mut ids, &record, rel_type, constraints, endpoints);
            }
            for posting in delta {
                for id in posting.iter() {
                    let Some(record) = self.relationships.get(id) else {
                        return Err(HawDBError::StorageIntegrity(format!(
                            "relationship property index references missing relationship {}",
                            id.0
                        )));
                    };
                    push_matching_endpoints(&mut ids, record, rel_type, constraints, endpoints);
                }
            }
            ids.sort_unstable();
            ids.dedup();
            return Ok(Some(EndpointCandidates {
                ids,
                probed_property: property.to_string(),
                allocation,
            }));
        }
        Ok(None)
    }

    /// Canonical relationship ids carrying `property` equal to one of
    /// `values`, excluding tombstoned relationships and those the delta
    /// rewrites.
    fn canonical_relationship_posting(
        &self,
        (rel_type, property, values): (RelTypeId, &str, &[&Value]),
        estimate: u64,
        cap: usize,
        admit: &mut dyn FnMut(usize) -> Result<Option<Box<dyn GraphReadAllocation>>>,
    ) -> Result<BaseRelationshipPosting> {
        let projection = self
            .persistent_property_projection
            .as_ref()
            .expect("the caller checked the projection");
        // The estimate counts every entry of the overlapping blocks, so it
        // bounds the matches; one more than the cap detects an overflow.
        let slots = usize::try_from(estimate)
            .unwrap_or(usize::MAX)
            .min(cap.saturating_add(1));
        let Some(allocation) = admit(slots.saturating_mul(std::mem::size_of::<RelId>()))? else {
            return Ok(BaseRelationshipPosting::Refused);
        };
        let mut ids = Vec::with_capacity(slots);
        let mut overflow = false;
        for value in values {
            let (report, _control) = projection
                .scan_relationship_equality_candidates(rel_type, property, value, |id| {
                    if self.relationship_tombstones.contains(&id)
                        || self.relationships.contains_key(&id)
                    {
                        return Ok(CanonicalScanControl::Continue);
                    }
                    if ids.len() == slots {
                        overflow = true;
                        return Ok(CanonicalScanControl::Stop);
                    }
                    ids.push(id);
                    Ok(CanonicalScanControl::Continue)
                })
                .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
            self.graph_index_read_metrics
                .record_property(PersistentGraphIndexClass::RelationshipEquality, report);
            if overflow {
                return Ok(BaseRelationshipPosting::Overflow);
            }
        }
        if ids.len() > cap {
            return Ok(BaseRelationshipPosting::Overflow);
        }
        ids.sort_unstable();
        ids.dedup();
        Ok(BaseRelationshipPosting::Within(ids, allocation))
    }
}

/// Seed admission: `None` refuses, and the caller keeps its node-first path.
type SeedAdmission<'a> = dyn FnMut(usize) -> Result<Option<Box<dyn GraphReadAllocation>>> + 'a;

/// One canonical posting: within the cap with its admitted ids, larger than
/// the cap, or refused by admission.
enum BaseRelationshipPosting {
    Within(Vec<RelId>, Box<dyn GraphReadAllocation>),
    Overflow,
    Refused,
}

/// Bytes of the endpoint ids seeded from `relationships` relationships.
fn endpoint_bytes(relationships: usize, endpoints: RelationshipEndpoints) -> usize {
    relationships
        .saturating_mul(endpoints.per_relationship())
        .saturating_mul(std::mem::size_of::<NodeId>())
}

/// Pushes the requested endpoints of `record` when it is a `rel_type`
/// relationship satisfying `constraints`.
fn push_matching_endpoints(
    ids: &mut Vec<NodeId>,
    record: &RelRecord,
    rel_type: RelTypeId,
    constraints: RelationshipSeedConstraints<'_>,
    endpoints: RelationshipEndpoints,
) {
    if !constraints.matches(record, rel_type) {
        return;
    }
    if matches!(
        endpoints,
        RelationshipEndpoints::Sources | RelationshipEndpoints::Both
    ) {
        ids.push(record.source);
    }
    if matches!(
        endpoints,
        RelationshipEndpoints::Targets | RelationshipEndpoints::Both
    ) {
        ids.push(record.target);
    }
}

trait RelationshipEndpointsExt {
    fn per_relationship(self) -> usize;
}

impl RelationshipEndpointsExt for RelationshipEndpoints {
    fn per_relationship(self) -> usize {
        match self {
            Self::Both => 2,
            Self::Sources | Self::Targets => 1,
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Relationship property index entries visited by pruning on this thread.
    static INDEX_ENTRIES_VISITED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn record_index_entry_visit() {
    #[cfg(test)]
    INDEX_ENTRIES_VISITED.with(|visited| visited.set(visited.get() + 1));
}

/// Admits the owned copy of one probe key (property name and value).
fn admit_key_copy_with_permit<P: CandidatePermit>(
    admit: &mut dyn FnMut(usize) -> Result<Option<P>>,
    property: &str,
    value: &Value,
) -> Result<Option<P>> {
    let bytes = std::mem::size_of::<(RelTypeId, String, Value)>()
        .saturating_add(property.len() + 1)
        .saturating_add(
            usize::try_from(crate::mutation::estimated_value_bytes(value)).unwrap_or(usize::MAX),
        );
    admit(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admitted_resident_filter_families_preserve_rows_reports_and_stop() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let source = store
            .create_node(&mut catalog, "Source", BTreeMap::new())
            .unwrap();
        let other = store
            .create_node(&mut catalog, "Source", BTreeMap::new())
            .unwrap();
        for (ordinal, state) in [
            Some("active"),
            Some("inactive"),
            Some("active"),
            None,
            Some(""),
            Some("active"),
        ]
        .into_iter()
        .enumerate()
        {
            let target = store
                .create_node(&mut catalog, "Target", BTreeMap::new())
                .unwrap();
            let mut properties =
                BTreeMap::from([("timestamp".into(), Value::Int(ordinal as i64 * 10))]);
            if let Some(state) = state {
                properties.insert("state".into(), Value::String(state.into()));
            }
            store
                .create_relationship(&mut catalog, source, target, "LINK", properties)
                .unwrap();
        }
        store
            .create_relationship(
                &mut catalog,
                other,
                source,
                "LINK",
                BTreeMap::from([
                    ("state".into(), Value::String("active".into())),
                    ("timestamp".into(), Value::Int(70)),
                ]),
            )
            .unwrap();
        let rel_type = catalog.rel_type_id("LINK").unwrap();
        let active = PropertyFilter::Eq {
            property: "state".into(),
            value: Value::String("active".into()),
        };
        let range = PropertyFilter::Range {
            property: "timestamp".into(),
            lower: Some((Value::Int(10), true)),
            upper: Some((Value::Int(40), true)),
        };
        let filters = vec![
            active.clone(),
            range.clone(),
            PropertyFilter::And(vec![active.clone(), range]),
            PropertyFilter::Or(vec![
                active.clone(),
                PropertyFilter::Eq {
                    property: "state".into(),
                    value: Value::String("inactive".into()),
                },
            ]),
            PropertyFilter::In {
                property: "state".into(),
                values: vec![
                    Value::String("active".into()),
                    Value::String("active".into()),
                ],
            },
            PropertyFilter::In {
                property: "state".into(),
                values: vec![],
            },
            PropertyFilter::NotEq {
                property: "state".into(),
                value: Value::String("inactive".into()),
            },
            PropertyFilter::IsNull {
                property: "state".into(),
            },
            PropertyFilter::IsNotNull {
                property: "state".into(),
            },
            PropertyFilter::DefaultIfNullOrEq {
                property: "state".into(),
                empty: Value::String("".into()),
                default: Value::String("default".into()),
                value: Value::String("default".into()),
                negated: false,
            },
            PropertyFilter::DefaultIfNullOrEq {
                property: "state".into(),
                empty: Value::String("".into()),
                default: Value::String("default".into()),
                value: Value::String("active".into()),
                negated: true,
            },
            PropertyFilter::IdEq {
                value: Value::Int(-1),
            },
            PropertyFilter::IdEq {
                value: Value::Int(2),
            },
            PropertyFilter::IdIn {
                values: vec![Value::Int(-1), Value::Int(2), Value::Int(2)],
            },
            PropertyFilter::IdRange {
                lower: Some((Value::Int(1), true)),
                upper: Some((Value::Int(3), true)),
            },
            PropertyFilter::Or(vec![
                active.clone(),
                PropertyFilter::IdNotEq {
                    value: Value::Int(2),
                },
            ]),
        ];
        for filter in filters {
            let mut expected = Vec::new();
            store
                .visit_adjacent_relationships_with_filter_owned(
                    source,
                    Some(rel_type),
                    AdjacencyDirection::Outgoing,
                    &filter,
                    |record| {
                        expected.push(record.id);
                        GraphScanControl::Continue
                    },
                )
                .unwrap();
            expected.sort_unstable();
            let mut actual = Vec::new();
            let mut admit = |bytes| {
                Ok(Some(
                    Box::new(UnaccountedReadAllocation(bytes)) as Box<dyn GraphReadAllocation>
                ))
            };
            let (control, report) = store
                .visit_filtered_ordered_relationships_with_allocation(
                    (source, Some(rel_type), AdjacencyDirection::Outgoing),
                    &filter,
                    64 * 1024,
                    &mut crate::read_view::ControlledGraphReadAllocator::new(&mut admit, None),
                    |record| {
                        actual.push(record.into_parts().0.id);
                        Ok(GraphScanControl::Continue)
                    },
                )
                .unwrap();
            actual.sort_unstable();
            assert_eq!(control, GraphScanControl::Continue);
            assert_eq!(actual, expected, "{filter:?}");
            if let Some(report) = report {
                assert!(report.pruned);
                assert_eq!(report.candidate_count_before_pruning, 7);
                assert_eq!(
                    report.pruned_candidate_count + report.candidate_count_before_filter,
                    7
                );
                assert_eq!(
                    report.filtered_out_count + report.output_count,
                    report.candidate_count_before_filter
                );
                assert!(report.output_count >= actual.len());
            }
        }
        let mut calls = 0;
        let mut admit = |_| {
            calls += 1;
            Ok(None)
        };
        let (control, report) = store
            .visit_filtered_ordered_relationships_with_allocation(
                (source, Some(rel_type), AdjacencyDirection::Outgoing),
                &active,
                64 * 1024,
                &mut crate::read_view::ControlledGraphReadAllocator::new(&mut admit, None),
                |_| panic!("stopped probe must not own or emit a source record"),
            )
            .unwrap();
        assert_eq!(control, GraphScanControl::Stop);
        assert!(report.is_none());
        assert_eq!(calls, 1, "normal Stop must not invoke fallback admission");
    }

    /// Pruning reads only the probed keys, or this type's postings for the
    /// property, and an AND stops building a child larger than its best
    /// candidate (#1546).
    #[test]
    fn indexed_relationship_pruning_reads_only_the_probed_keys() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let hub = store
            .create_node(&mut catalog, "Entity", BTreeMap::new())
            .unwrap();
        let mut sources = Vec::new();
        for offset in 0..300_i64 {
            let source = store
                .create_node(&mut catalog, "Entity", BTreeMap::new())
                .unwrap();
            sources.push(source);
            for (rel_type, state) in [("LINK", "active"), ("OTHER", "active")] {
                store
                    .create_relationship(
                        &mut catalog,
                        source,
                        hub,
                        rel_type,
                        BTreeMap::from([
                            ("table".into(), Value::Int(7)),
                            ("offset".into(), Value::Int(offset)),
                            ("state".into(), Value::String(state.into())),
                            ("stat".into(), Value::Int(offset % 3)),
                            ("statex".into(), Value::Int(offset)),
                        ]),
                    )
                    .unwrap();
            }
        }
        let rel_type = catalog.rel_type_id("LINK").unwrap();
        let eq = |property: &str, value: Value| PropertyFilter::Eq {
            property: property.into(),
            value,
        };
        let mut admit = |bytes| {
            Ok(Some(
                Box::new(UnaccountedReadAllocation(bytes)) as Box<dyn GraphReadAllocation>
            ))
        };
        let mut prune = |filter: &PropertyFilter, max_keys| {
            INDEX_ENTRIES_VISITED.with(|visited| visited.set(0));
            let candidate = store
                .prune_resident_relationships_admitted(rel_type, filter, max_keys, &mut admit)
                .unwrap()
                .map(|candidate| candidate.ids.iter().copied().collect::<Vec<_>>());
            (candidate, INDEX_ENTRIES_VISITED.with(std::cell::Cell::get))
        };
        // Mem's occurrence lookup: a common table id and a unique offset.
        let occurrence = PropertyFilter::And(vec![
            eq("table", Value::Int(7)),
            eq("offset", Value::Int(42)),
        ]);
        let (candidate, visited) = prune(&occurrence, 1);
        assert_eq!(candidate.map(|ids| ids.len()), Some(1));
        assert!(visited <= 2, "visited {visited} index entries");
        // The common posting alone exceeds a one-relationship cap at once.
        let (candidate, visited) = prune(&eq("table", Value::Int(7)), 1);
        assert_eq!(candidate, None);
        assert_eq!(visited, 1);
        // A range reads only this property's 300 keys, not `stat`/`statex`.
        let range = PropertyFilter::Range {
            property: "offset".into(),
            lower: Some((Value::Int(10), true)),
            upper: Some((Value::Int(19), true)),
        };
        let (candidate, visited) = prune(&range, usize::MAX);
        assert_eq!(candidate.map(|ids| ids.len()), Some(10));
        assert_eq!(visited, 300);
        let (candidate, visited) = prune(
            &PropertyFilter::IsNotNull {
                property: "stat".into(),
            },
            usize::MAX,
        );
        assert_eq!(candidate.map(|ids| ids.len()), Some(300));
        assert_eq!(visited, 3);
        // Results still match the unpruned adjacency for every source.
        let filters = [
            occurrence.clone(),
            eq("state", Value::String("active".into())),
            PropertyFilter::In {
                property: "offset".into(),
                values: vec![
                    Value::Int(3),
                    Value::Int(3),
                    Value::Int(299),
                    Value::Int(900),
                ],
            },
            PropertyFilter::NotEq {
                property: "stat".into(),
                value: Value::Int(1),
            },
            PropertyFilter::IsNotNull {
                property: "stat".into(),
            },
            range,
        ];
        for source in [sources[3], sources[42], sources[299]] {
            for filter in &filters {
                let mut expected = Vec::new();
                store
                    .visit_adjacent_relationships_with_filter_owned(
                        source,
                        Some(rel_type),
                        AdjacencyDirection::Outgoing,
                        filter,
                        |record| {
                            expected.push(record.id);
                            GraphScanControl::Continue
                        },
                    )
                    .unwrap();
                let mut actual = Vec::new();
                let mut admit = |bytes| {
                    Ok(Some(
                        Box::new(UnaccountedReadAllocation(bytes)) as Box<dyn GraphReadAllocation>
                    ))
                };
                store
                    .visit_filtered_ordered_relationships_with_allocation(
                        (source, Some(rel_type), AdjacencyDirection::Outgoing),
                        filter,
                        64 * 1024,
                        &mut crate::read_view::ControlledGraphReadAllocator::new(&mut admit, None),
                        |record| {
                            actual.push(record.into_parts().0.id);
                            Ok(GraphScanControl::Continue)
                        },
                    )
                    .unwrap();
                expected.sort_unstable();
                actual.sort_unstable();
                assert_eq!(actual, expected, "{filter:?}");
            }
        }
    }

    #[test]
    fn borrowed_relationship_property_lookups_match_total_order_and_segment_boundaries() {
        use crate::test_allocator::AllocationObservation;
        use hawdb_core::Decimal;

        let mut catalog = Catalog::default();
        let mut store = GraphStore::in_memory();
        let source = store
            .create_node(&mut catalog, "Entity", BTreeMap::new())
            .unwrap();
        let target = store
            .create_node(&mut catalog, "Entity", BTreeMap::new())
            .unwrap();

        // Populate enough distinct entries across two relationship types and
        // prefix-adjacent / NUL-successor property names to span multiple COW
        // segments.
        for i in 0..700_i64 {
            store
                .create_relationship(
                    &mut catalog,
                    source,
                    target,
                    "LINK",
                    BTreeMap::from([
                        ("score".into(), Value::Int(i - 100)),
                        ("score\0".into(), Value::Int(i)),
                        ("scorex".into(), Value::Int(i)),
                    ]),
                )
                .unwrap();
            store
                .create_relationship(
                    &mut catalog,
                    source,
                    target,
                    "OTHER",
                    BTreeMap::from([("score".into(), Value::Int(i))]),
                )
                .unwrap();
        }
        // Add mixed Value variants including Null, -0.0/0.0, infinities, NaNs,
        // Decimal, String, and a NUL-successor Null key.
        let mixed = [
            Value::Null,
            Value::Bool(false),
            Value::Bool(true),
            Value::Float(f64::NEG_INFINITY),
            Value::Float(-0.0),
            Value::Float(0.0),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NAN),
            Value::Float(-f64::NAN),
            Value::Decimal(Decimal::new(-500, 2).unwrap()),
            Value::Decimal(Decimal::new(1000, 2).unwrap()),
            Value::String("alpha".into()),
            Value::String("z".repeat(4096)),
        ];
        for value in &mixed {
            store
                .create_relationship(
                    &mut catalog,
                    source,
                    target,
                    "LINK",
                    BTreeMap::from([
                        ("score".into(), value.clone()),
                        ("score\0".into(), Value::Null),
                    ]),
                )
                .unwrap();
        }
        assert!(
            store.relationship_property_index.segment_count() > 1,
            "expected multi-segment relationship_property_index"
        );

        let link = catalog.rel_type_id("LINK").unwrap();
        let other = catalog.rel_type_id("OTHER").unwrap();
        let oracle = store
            .relationship_property_index
            .iter()
            .map(|(k, v)| (k.clone(), v.iter().copied().collect::<Vec<_>>()))
            .collect::<BTreeMap<_, _>>();

        // Point lookup parity across every entry and every segment boundary.
        for (key, expected_ids) in &oracle {
            let actual = store
                .get_relationship_property_posting(key.0, key.1.as_ref(), &key.2)
                .map(|p| p.iter().copied().collect::<Vec<_>>());
            assert_eq!(actual.as_deref(), Some(expected_ids.as_slice()));
        }
        for missing in [
            (link, "score", Value::String("missing".into())),
            (link, "absent", Value::Int(1)),
            (other, "score\0", Value::Null),
        ] {
            assert!(store
                .get_relationship_property_posting(missing.0, missing.1, &missing.2)
                .is_none());
        }

        // Zero heap allocation on borrowed point and range lookups (even for 4 KiB String).
        let big_string = Value::String("z".repeat(4096));
        let obs = AllocationObservation::start_all();
        let big_hit = store.get_relationship_property_posting(link, "score", &big_string);
        let point_stats = obs.finish_stats();
        assert_eq!(big_hit.map(RelIdPropertyPostingList::len), Some(1));
        assert_eq!(
            point_stats.allocated_bytes, 0,
            "borrowed point lookup allocated {} bytes",
            point_stats.allocated_bytes
        );

        // Range parity: must yield strictly `(link, "score", *)`, never `"score\0"` or `OTHER`.
        let expected_range = oracle
            .iter()
            .filter(|(k, _)| k.0 == link && k.1.as_ref() == "score")
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Vec<_>>();
        let obs = AllocationObservation::start_all();
        let actual_range = store
            .relationship_property_postings(link, "score")
            .map(|(k, v)| (k.clone(), v.iter().copied().collect::<Vec<_>>()))
            .collect::<Vec<_>>();
        let range_stats = obs.finish_stats();
        assert_eq!(actual_range, expected_range);
        assert!(actual_range
            .iter()
            .all(|((rt, prop, _), _)| *rt == link && prop.as_ref() == "score"));
        // Empty property range yields zero entries.
        assert_eq!(
            store.relationship_property_postings(link, "absent").count(),
            0
        );
        // Note: collecting `actual_range` allocates output Vecs; measure iterator setup + scan alone.
        let _ = range_stats;
        let obs = AllocationObservation::start_all();
        let count = store.relationship_property_postings(link, "score").count();
        let scan_stats = obs.finish_stats();
        assert_eq!(count, actual_range.len());
        assert_eq!(
            scan_stats.allocated_bytes, 0,
            "borrowed range scan allocated {} bytes",
            scan_stats.allocated_bytes
        );

        // Ensure pruning visits exact `(link, "score", *)` count without `"score\0"`.
        let mut admit = |bytes| {
            Ok(Some(
                Box::new(UnaccountedReadAllocation(bytes)) as Box<dyn GraphReadAllocation>
            ))
        };
        INDEX_ENTRIES_VISITED.with(|visited| visited.set(0));
        let pruned = store
            .prune_resident_relationships_admitted(
                link,
                &PropertyFilter::IsNotNull {
                    property: "score".into(),
                },
                usize::MAX,
                &mut admit,
            )
            .unwrap()
            .unwrap();
        let visited = INDEX_ENTRIES_VISITED.with(std::cell::Cell::get);
        assert_eq!(visited, actual_range.len());
        assert_eq!(pruned.ids.len(), 700 + mixed.len() - 1);
    }
}
