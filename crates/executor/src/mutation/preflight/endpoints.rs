// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::super::staged::{property_filter_memory_bytes, EndpointResolutionReport};
use super::*;
use crate::binding::value_memory_bytes;
use crate::store::admit_graph_read;
use crate::{ExecutionMemoryConfig, QueryMemoryClass, QueryMemoryLease, QueryMemoryLedger};
use hawdb_core::LabelId;
use hawdb_storage_contracts::mutation::{
    ensure_additional_mutation_limits, remaining_mutation_affected_rows, PropertyFilter,
};
use hawdb_storage_contracts::read_view::GraphReadAllocator;
use std::collections::BTreeSet;
use std::mem::size_of;

/// Keyed by `(Option<LabelId>, sorted distinct property names)`. `None`
/// represents an unlabelled all-nodes scan, kept distinct from a named `""`
/// label.
type PatternKey = (Option<LabelId>, Vec<String>);
type Matches = BTreeMap<Vec<Value>, Vec<NodeId>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::mutation) enum MatchedEndpointKind {
    Create,
    Merge,
}

impl MatchedEndpointKind {
    fn matches(self, mutation: &GraphMutation) -> bool {
        match self {
            Self::Create => matches!(
                mutation,
                GraphMutation::CreateRelationshipsBetweenMatches(_)
            ),
            Self::Merge => matches!(mutation, GraphMutation::MergeRelationshipsBetweenMatches(_)),
        }
    }
}

struct MatchedEndpoints<'a> {
    kind: MatchedEndpointKind,
    source_label: &'a str,
    source_filter: &'a Option<PropertyFilter>,
    target_label: &'a str,
    target_filter: &'a Option<PropertyFilter>,
}

impl<'a> MatchedEndpoints<'a> {
    fn from_mutation(
        mutation: &'a GraphMutation,
        only: Option<MatchedEndpointKind>,
    ) -> Option<Self> {
        let endpoints = match mutation {
            GraphMutation::CreateRelationshipsBetweenMatches(request) => Self {
                kind: MatchedEndpointKind::Create,
                source_label: &request.source_label,
                source_filter: &request.source_filter,
                target_label: &request.target_label,
                target_filter: &request.target_filter,
            },
            GraphMutation::MergeRelationshipsBetweenMatches(request) => Self {
                kind: MatchedEndpointKind::Merge,
                source_label: &request.source_label,
                source_filter: &request.source_filter,
                target_label: &request.target_label,
                target_filter: &request.target_filter,
            },
            _ => return None,
        };
        only.is_none_or(|kind| kind == endpoints.kind)
            .then_some(endpoints)
    }
}

struct MatchedEndpointsMut<'a> {
    kind: MatchedEndpointKind,
    source_label: &'a str,
    source_filter: &'a mut Option<PropertyFilter>,
    target_label: &'a str,
    target_filter: &'a mut Option<PropertyFilter>,
}

impl<'a> MatchedEndpointsMut<'a> {
    fn from_mutation(
        mutation: &'a mut GraphMutation,
        only: Option<MatchedEndpointKind>,
    ) -> Option<Self> {
        let endpoints = match mutation {
            GraphMutation::CreateRelationshipsBetweenMatches(request) => Self {
                kind: MatchedEndpointKind::Create,
                source_label: &request.source_label,
                source_filter: &mut request.source_filter,
                target_label: &request.target_label,
                target_filter: &mut request.target_filter,
            },
            GraphMutation::MergeRelationshipsBetweenMatches(request) => Self {
                kind: MatchedEndpointKind::Merge,
                source_label: &request.source_label,
                source_filter: &mut request.source_filter,
                target_label: &request.target_label,
                target_filter: &mut request.target_filter,
            },
            _ => return None,
        };
        only.is_none_or(|kind| kind == endpoints.kind)
            .then_some(endpoints)
    }
}

enum EndpointKey {
    /// Matches no nodes (unknown label or empty `Or([])` from a NULL value).
    Empty,
    /// Equality-only endpoint, including unlabelled (`None`) and property-less (`[]`).
    Pattern {
        label_id: Option<LabelId>,
        names: Vec<String>,
        values: Vec<Value>,
    },
    /// Non-equality or non-canonical filter; leave unresolved for storage commit.
    Unkeyed,
}

fn endpoint_key(catalog: &Catalog, label: &str, filter: &Option<PropertyFilter>) -> EndpointKey {
    let label_id = if label.is_empty() {
        None
    } else {
        match catalog.label_id(label) {
            Some(id) => Some(id),
            None => return EndpointKey::Empty,
        }
    };
    let equalities = match filter.as_ref() {
        None => &[][..],
        Some(PropertyFilter::Eq { .. }) => std::slice::from_ref(filter.as_ref().unwrap()),
        Some(PropertyFilter::And(filters)) if !filters.is_empty() => filters.as_slice(),
        Some(PropertyFilter::Or(filters)) if filters.is_empty() => return EndpointKey::Empty,
        _ => return EndpointKey::Unkeyed,
    };
    let mut names = Vec::with_capacity(equalities.len());
    let mut values = Vec::with_capacity(equalities.len());
    for filter in equalities {
        let PropertyFilter::Eq { property, value } = filter else {
            return EndpointKey::Unkeyed;
        };
        // Distinct names in ascending order give one canonical key per pattern.
        if names.last().is_some_and(|last: &String| last >= property) {
            return EndpointKey::Unkeyed;
        }
        names.push(property.clone());
        values.push(value.clone());
    }
    EndpointKey::Pattern {
        label_id,
        names,
        values,
    }
}

fn label_is_missing(catalog: &Catalog, label: &str) -> bool {
    !label.is_empty() && catalog.label_id(label).is_none()
}

fn endpoint_entry_bytes(values: &[Value]) -> usize {
    size_of::<(Vec<Value>, Vec<NodeId>)>() * 3
        + values.iter().map(value_memory_bytes).sum::<usize>()
}

/// `IdEq` / `IdIn` followed by the original filter when present, flattening an
/// equality conjunction.
fn id_led_filter(ids: &[NodeId], original: Option<PropertyFilter>) -> PropertyFilter {
    let id_filter = match ids {
        [id] => PropertyFilter::IdEq {
            value: Value::Int(id.0 as i64),
        },
        ids => PropertyFilter::IdIn {
            values: ids.iter().map(|id| Value::Int(id.0 as i64)).collect(),
        },
    };
    let Some(original) = original else {
        return id_filter;
    };
    let mut filters = vec![id_filter];
    match original {
        PropertyFilter::And(rest) => filters.extend(rest),
        other => filters.push(other),
    }
    PropertyFilter::And(filters)
}

fn lookup_ids<'a>(
    patterns: &'a BTreeMap<PatternKey, Matches>,
    catalog: &Catalog,
    label: &str,
    filter: &Option<PropertyFilter>,
) -> Option<&'a [NodeId]> {
    match endpoint_key(catalog, label, filter) {
        EndpointKey::Empty => Some(&[]),
        EndpointKey::Unkeyed => None,
        EndpointKey::Pattern {
            label_id,
            names,
            values,
        } => {
            let ids = patterns
                .get(&(label_id, names))
                .and_then(|matches| matches.get(&values))
                .expect("every live staged endpoint key was registered before resolution");
            Some(ids.as_slice())
        }
    }
}

pub(in crate::mutation) struct EndpointResolutionLedger<'a> {
    pub(in crate::mutation) ledger: &'a QueryMemoryLedger,
    pub(in crate::mutation) row_charge: Option<&'a mut QueryMemoryLease>,
}

/// Unified pre-guard endpoint resolver for row-sourced relationship CREATE and
/// MERGE batches.
///
/// Resolves every distinct `(Option<LabelId>, property names)` pattern once
/// through a declared scalar property index on a resident store or otherwise
/// by a single projected scan (all-nodes scan for unlabelled endpoints, zero
/// decoded properties for property-less endpoints). Checks `limits` in commit
/// order before copying any per-row id list and charges all maps and copies to
/// `accounting.ledger`.
///
/// When `accounting.row_charge` is `Some`, rewritten filter copies are charged
/// there and this returns `None` (the temporary pattern-map charge drops
/// before return); otherwise rewritten copies are charged to a separate
/// returned lease.
pub(in crate::mutation) fn resolve_matched_relationship_endpoints(
    mutations: &mut [GraphMutation],
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    limits: MutationLimits,
    accounting: EndpointResolutionLedger<'_>,
    only: Option<MatchedEndpointKind>,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<(EndpointResolutionReport, Option<QueryMemoryLease>)> {
    let EndpointResolutionLedger { ledger, row_charge } = accounting;
    let has_target = mutations.iter().any(|mutation| match only {
        Some(kind) => kind.matches(mutation),
        None => matches!(
            mutation,
            GraphMutation::CreateRelationshipsBetweenMatches(_)
                | GraphMutation::MergeRelationshipsBetweenMatches(_)
        ),
    });
    if !has_target {
        return Ok((EndpointResolutionReport::default(), None));
    }

    let mut report = EndpointResolutionReport::default();
    let index_account = ledger.account_with_budget_option(
        QueryMemoryClass::BlockingState,
        "matched endpoint resolution",
        ledger.budget_bytes(),
        hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
    );
    let mut index_charge = index_account.reserve(0)?;
    let mut patterns: BTreeMap<PatternKey, Matches> = BTreeMap::new();

    for (index, mutation) in mutations.iter().enumerate() {
        if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
            runtime_checkpoint(task_context)?;
        }
        let Some(endpoints) = MatchedEndpoints::from_mutation(mutation, only) else {
            continue;
        };
        if label_is_missing(catalog, endpoints.source_label)
            || label_is_missing(catalog, endpoints.target_label)
        {
            continue;
        }
        for (label, filter) in [
            (endpoints.source_label, endpoints.source_filter),
            (endpoints.target_label, endpoints.target_filter),
        ] {
            let EndpointKey::Pattern {
                label_id,
                names,
                values,
            } = endpoint_key(catalog, label, filter)
            else {
                continue;
            };
            let key = (label_id, names);
            if !patterns.contains_key(&key) {
                index_charge.grow(
                    size_of::<(PatternKey, Matches)>() * 3
                        + key
                            .1
                            .iter()
                            .map(|name| size_of::<String>() + name.len())
                            .sum::<usize>(),
                )?;
            }
            let matches = patterns.entry(key).or_default();
            if let std::collections::btree_map::Entry::Vacant(entry) = matches.entry(values) {
                index_charge.grow(endpoint_entry_bytes(entry.key()))?;
                entry.insert(Vec::new());
            }
        }
    }

    report.patterns = patterns.len();
    for ((label_id, names), matches) in &mut patterns {
        runtime_checkpoint(task_context)?;
        let required = names.iter().cloned().collect::<BTreeSet<_>>();
        let read_account = ledger.account_with_budget_option(
            QueryMemoryClass::ExternalRead,
            "matched endpoint scan",
            ledger.budget_bytes(),
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
        );
        let use_index = label_id.is_some_and(|label| {
            !names.is_empty()
                && !store.is_out_of_core()
                && catalog.has_scalar_property_index(label, &names[0])
        });
        let mut leading = Vec::new();
        let mut leading_charge = read_account.reserve(0)?;
        if use_index {
            // Keys are sorted, so equal leading values are adjacent.
            for values in matches.keys() {
                if leading.last() != Some(&values[0]) {
                    leading_charge.grow(value_memory_bytes(&values[0]))?;
                    leading.push(values[0].clone());
                }
            }
        }
        let mut admit = |bytes| admit_graph_read(&read_account, task_context, bytes);
        let mut allocator = GraphReadAllocator::new(&mut admit, task_context);
        let mut visited = 0usize;
        let used_index = {
            let mut consumer = |mut node: hawdb_storage_contracts::ProjectedNodeRecord| {
                visited += 1;
                if visited.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
                    runtime_checkpoint(task_context)?;
                }
                let Some(values) = names
                    .iter()
                    .map(|name| node.properties.remove(name))
                    .collect::<Option<Vec<_>>>()
                else {
                    return Ok(ScanControl::Continue);
                };
                if let Some(ids) = matches.get_mut(&values) {
                    if ids.len() == limits.max_affected_rows.get() {
                        return Err(HawDBError::Execution(format!(
                            "mutation would exceed max_mutation_affected_rows {}",
                            limits.max_affected_rows.get()
                        )));
                    }
                    // Account for Vec's next capacity before retaining another id.
                    if ids.len() == ids.capacity() {
                        index_charge.grow(ids.capacity().max(4) * size_of::<NodeId>())?;
                    }
                    ids.push(node.id);
                }
                Ok(ScanControl::Continue)
            };
            let indexed = use_index
                && store
                    .visit_indexed_projected_nodes_by_property_admitted(
                        label_id.expect("indexed label"),
                        &names[0],
                        &leading,
                        &required,
                        &mut allocator,
                        &mut consumer,
                    )?
                    .is_some();
            if !indexed {
                store.visit_projected_nodes_admitted(
                    *label_id,
                    &required,
                    &mut allocator,
                    &mut consumer,
                )?;
            }
            indexed
        };
        report.nodes_visited += visited;
        if used_index {
            report.index_lookups += 1;
        } else {
            report.label_scans += 1;
        }
        runtime_checkpoint(task_context)?;
        for ids in matches.values_mut() {
            // Commit visits ids in ascending order, as the label scan did.
            ids.sort_unstable();
            ids.dedup();
        }
    }

    enum RowRewrite {
        Skip,
        EmptyMerge,
        Live { creates_nothing: bool },
    }

    // Pass 1: validate every live row in commit order before rewriting any
    // row or allocating any per-row id copy.
    let mut affected = 0usize;
    let mut exact = true;
    let mut rewrites = Vec::new();
    for (index, mutation) in mutations.iter().enumerate() {
        if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
            runtime_checkpoint(task_context)?;
        }
        let Some(endpoints) = MatchedEndpoints::from_mutation(mutation, only) else {
            continue;
        };
        if label_is_missing(catalog, endpoints.source_label)
            || label_is_missing(catalog, endpoints.target_label)
        {
            rewrites.push(match endpoints.kind {
                MatchedEndpointKind::Create => RowRewrite::Skip,
                // MERGE keeps its rewritten empty-id invariant for pre-commit
                // RETURN projections without checking or scanning either side.
                MatchedEndpointKind::Merge => RowRewrite::EmptyMerge,
            });
            continue;
        }
        let resolved = [
            lookup_ids(
                &patterns,
                catalog,
                endpoints.source_label,
                endpoints.source_filter,
            ),
            lookup_ids(
                &patterns,
                catalog,
                endpoints.target_label,
                endpoints.target_filter,
            ),
        ];
        let remaining = remaining_mutation_affected_rows(affected, limits)?;
        if resolved.iter().flatten().any(|ids| ids.len() > remaining) {
            return Err(HawDBError::Execution(format!(
                "mutation would exceed max_mutation_affected_rows {remaining}"
            )));
        }
        if let [Some(sources), Some(targets)] = resolved {
            let pairs = sources.len().checked_mul(targets.len()).ok_or_else(|| {
                HawDBError::Execution("mutation Cartesian product overflow".to_string())
            })?;
            ensure_additional_mutation_limits(affected, affected, pairs, pairs, limits)?;
            affected += pairs;
        } else {
            exact = false;
        }
        // A row with an empty endpoint creates/merges nothing. While every
        // earlier row's count is exact the checks above already raised any
        // error the commit would, so the other side's ids need not be copied.
        rewrites.push(RowRewrite::Live {
            creates_nothing: exact && resolved.iter().flatten().any(|ids| ids.is_empty()),
        });
    }

    // Pass 2: rewrite rows now that the entire batch fits `limits`. When
    // `row_charge` is `None`, retain only the rewritten-copy charge so the
    // temporary pattern-map charge drops before returning.
    let mut row_charge = row_charge;
    let mut copy_charge = if row_charge.is_none() {
        Some(
            ledger
                .account_with_budget_option(
                    QueryMemoryClass::BlockingState,
                    "matched endpoint copies",
                    ledger.budget_bytes(),
                    hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
                )
                .reserve(0)?,
        )
    } else {
        None
    };
    let mut rewrite_iter = rewrites.into_iter();
    for (index, mutation) in mutations.iter_mut().enumerate() {
        if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
            runtime_checkpoint(task_context)?;
        }
        let Some(endpoints) = MatchedEndpointsMut::from_mutation(mutation, only) else {
            continue;
        };
        let (resolved, creates_nothing) =
            match rewrite_iter.next().expect("checked every target mutation") {
                RowRewrite::Skip => continue,
                RowRewrite::EmptyMerge => ([Some(&[][..]), Some(&[][..])], true),
                RowRewrite::Live { creates_nothing } => (
                    [
                        lookup_ids(
                            &patterns,
                            catalog,
                            endpoints.source_label,
                            endpoints.source_filter,
                        ),
                        lookup_ids(
                            &patterns,
                            catalog,
                            endpoints.target_label,
                            endpoints.target_filter,
                        ),
                    ],
                    creates_nothing,
                ),
            };
        for (ids, filter) in resolved
            .into_iter()
            .zip([endpoints.source_filter, endpoints.target_filter])
        {
            let Some(ids) = ids else {
                continue;
            };
            let ids = if creates_nothing { &[][..] } else { ids };
            let original = filter.take();
            let before = original.as_ref().map_or(0, property_filter_memory_bytes);
            let rewritten = id_led_filter(ids, original);
            let growth = property_filter_memory_bytes(&rewritten).saturating_sub(before);
            match row_charge.as_deref_mut() {
                Some(charge) => charge.grow(growth)?,
                None => copy_charge.as_mut().expect("copy charge").grow(growth)?,
            }
            *filter = Some(rewritten);
            report.rewritten_endpoints += 1;
        }
    }
    drop(patterns);
    drop(index_charge);
    Ok((report, copy_charge))
}

/// Resolve against the same statement snapshot that staging/commit will use.
/// Keep the returned lease alive until the rewritten batch is consumed.
pub fn resolve_relationship_merge_endpoints(
    mutations: &mut [GraphMutation],
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    limits: MutationLimits,
    memory: &ExecutionMemoryConfig,
    task: Option<&RuntimeTaskContext>,
) -> Result<Option<QueryMemoryLease>> {
    if !matches!(
        mutations.first(),
        Some(GraphMutation::MergeRelationshipsBetweenMatches(_))
    ) {
        return Ok(None);
    }
    let ledger = QueryMemoryLedger::for_query(memory, task)?;
    let (_report, charge) = resolve_matched_relationship_endpoints(
        mutations,
        catalog,
        store,
        limits,
        EndpointResolutionLedger {
            ledger: &ledger,
            row_charge: None,
        },
        Some(MatchedEndpointKind::Merge),
        task,
    )?;
    Ok(charge)
}

pub(super) fn resolved_ids(filter: &Option<PropertyFilter>) -> &[Value] {
    let filter = match filter.as_ref().expect("resolved endpoint") {
        PropertyFilter::And(filters) => &filters[0],
        filter => filter,
    };
    match filter {
        PropertyFilter::IdEq { value } => std::slice::from_ref(value),
        PropertyFilter::IdIn { values } => values,
        _ => unreachable!("resolved endpoint ids"),
    }
}
