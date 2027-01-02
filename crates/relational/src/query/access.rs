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

mod range;

pub(super) use crate::physical_plan::predicate_is_covered_by_access;
pub(super) use hawdb_optimizer::relational_sargability::collect_conjunctive_join_equalities;
use hawdb_optimizer::relational_sargability::{
    canonical_keyset_values_with_range, collect_conjunctive_in_lists,
    predicate_is_covered_by_equalities, predicate_is_covered_by_range,
    visit_conjunctive_equalities,
};
use std::hash::{Hash, Hasher};

const INLINE_EQUALITIES: usize = 4;

enum InlineConjunctiveEqualities<'a> {
    Empty,
    Inline {
        items: [(&'a SqlColumnRef, &'a hawdb_sql::SqlValue); INLINE_EQUALITIES],
        len: usize,
    },
    Heap(Vec<(&'a SqlColumnRef, &'a hawdb_sql::SqlValue)>),
}

impl<'a> InlineConjunctiveEqualities<'a> {
    const fn new() -> Self {
        Self::Empty
    }

    fn push(&mut self, column: &'a SqlColumnRef, value: &'a hawdb_sql::SqlValue) {
        match self {
            Self::Empty => {
                *self = Self::Inline {
                    items: [(column, value); INLINE_EQUALITIES],
                    len: 1,
                };
            }
            Self::Inline { items, len } if *len < INLINE_EQUALITIES => {
                items[*len] = (column, value);
                *len += 1;
            }
            Self::Inline { items, len } => {
                let mut heap = Vec::with_capacity(INLINE_EQUALITIES * 2);
                heap.extend_from_slice(&items[..*len]);
                heap.push((column, value));
                *self = Self::Heap(heap);
            }
            Self::Heap(heap) => heap.push((column, value)),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Inline { len, .. } => *len,
            Self::Heap(heap) => heap.len(),
        }
    }

    fn as_slice(&self) -> &[(&'a SqlColumnRef, &'a hawdb_sql::SqlValue)] {
        match self {
            Self::Empty => &[],
            Self::Inline { items, len } => &items[..*len],
            Self::Heap(heap) => heap.as_slice(),
        }
    }
}

use super::{
    bind_sql_value, relational_unique_index_name, resolve_column,
    select_relational_access_path_with_context, value_to_relational_as, BTreeMap, BTreeSet,
    BoundRow, HawDBError, PlannedJoin, RelationalAccessCandidate, RelationalAccessPathDescriptor,
    RelationalAccessPathKind, RelationalBaseAccess, RelationalIndexRangeScan,
    RelationalIndexReadMode, RelationalIndexRuntime, RelationalIndexScanDirection,
    RelationalJoinAccess, RelationalJoinAccessCandidate, RelationalKey, RelationalReadRow,
    RelationalRowReadMode, RelationalRowRuntime, RelationalRowSource, RelationalState,
    RelationalTableSchema, RelationalValue, Result, SqlColumnRef, SqlNullOrder, SqlOrderDirection,
    SqlPredicate, Value,
};
use hawdb_optimizer::RelationalAccessCostContext;
use hawdb_storage::relational::{RelationalPredicate, RelationalScalarType};

pub(super) struct RelationalBaseAccessPlanning<'a, R> {
    pub(super) cost_context: RelationalAccessCostContext,
    pub(super) index_read_mode: RelationalIndexReadMode<'a, R>,
    pub(super) index_runtime: Option<&'a RelationalIndexRuntime<'a, R>>,
    pub(super) fields: &'a crate::field_plan::RelationalFieldPlan,
    pub(super) predicate: Option<&'a SqlPredicate>,
    pub(super) order_by: &'a [hawdb_sql::SqlOrderItem],
    pub(super) prefer_ordered_access: bool,
    pub(super) parameters: &'a [Value],
    pub(super) state: &'a RelationalState,
    pub(super) schema: &'a RelationalTableSchema,
    pub(super) table: &'a str,
    pub(super) qualifier: &'a str,
    pub(super) cardinality_limit: usize,
    pub(super) projection: RelationalProjectionAccessPlanning,
}

pub(super) struct RelationalJoinAccessPlanning<'a, R> {
    pub(super) predicate: &'a SqlPredicate,
    pub(super) state: &'a RelationalState,
    pub(super) schema: &'a RelationalTableSchema,
    pub(super) table: &'a str,
    pub(super) qualifier: &'a str,
    pub(super) index_read_mode: RelationalIndexReadMode<'a, R>,
    pub(super) projection: RelationalProjectionAccessPlanning,
    pub(super) fields: &'a crate::field_plan::RelationalFieldPlan,
    pub(super) cost_context: RelationalAccessCostContext,
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RelationalProjectionAccessPlanning {
    pub(super) force_full_scan: bool,
    pub(super) row_count_override: Option<usize>,
}

pub(super) fn projection_access_planning(
    row_read_mode: RelationalRowReadMode<'_, impl crate::row_runtime::RelationalRowStoreReader>,
    table: &str,
) -> RelationalProjectionAccessPlanning {
    RelationalProjectionAccessPlanning {
        force_full_scan: row_read_mode.is_projection_table(table)
            || row_read_mode.is_memory_overlay_table(table),
        row_count_override: row_read_mode.projection_estimated_rows(table),
    }
}

const MAX_IN_LIST_PREFIX_EXPANSION: usize = 1024;
const IN_LIST_ROW_BATCH_SIZE: usize = 64;

pub(super) fn choose_base_access(
    planning: RelationalBaseAccessPlanning<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
) -> Result<RelationalAccessCandidate> {
    let RelationalBaseAccessPlanning {
        fields,
        predicate,
        order_by,
        prefer_ordered_access,
        parameters,
        state,
        schema,
        table,
        qualifier,
        cardinality_limit,
        projection,
        ..
    } = planning;
    let mut equalities = InlineConjunctiveEqualities::new();
    let mut raw_in_lists = Vec::new();
    if let Some(predicate) = predicate {
        visit_conjunctive_equalities(predicate, &mut |column, value| {
            equalities.push(column, value);
        });
        collect_conjunctive_in_lists(predicate, &mut raw_in_lists);
    }
    if !projection.force_full_scan
        && !schema.primary_key.is_empty()
        && raw_in_lists.is_empty()
        && (!prefer_ordered_access || order_by.is_empty())
        && equalities.len() >= schema.primary_key.len()
        && schema.primary_key.len() <= 4
        && let Some(key) = try_bind_primary_key_equalities(
            equalities.as_slice(),
            parameters,
            schema,
            table,
            qualifier,
        )?
    {
        // A non-covering secondary index is strictly more expensive than a
        // direct primary-key point lookup (extra index lookup + row fetch).
        // Only fall through to full candidate enumeration when a secondary
        // index or unique constraint could cover the scan fields, or when
        // persisted snapshot costing prefers a full scan over a point lookup.
        let any_covering_secondary = schema.unique_constraints.iter().any(|columns| {
            fields
                .index_covers_table(table, schema, columns)
                .unwrap_or(true)
        }) || schema.indexes.iter().any(|index| {
            fields
                .index_covers_table_with_included(
                    table,
                    schema,
                    &index.columns,
                    &index.included_columns,
                )
                .unwrap_or(true)
        });
        if !any_covering_secondary {
            let mut candidate = single_primary_key_candidate(schema, key);
            fields.apply_access_coverage(&mut candidate.descriptor, table, schema)?;
            let pk_beats_full_scan = if planning.cost_context
                == hawdb_optimizer::RelationalAccessCostContext::default()
            {
                true
            } else {
                let row_count = projection
                    .row_count_override
                    .unwrap_or_else(|| state.row_count(table));
                let full_scan = RelationalAccessPathDescriptor {
                    kind: RelationalAccessPathKind::FullScan,
                    name: "__full_scan".to_string(),
                    index_columns: Vec::new(),
                    access_columns: BTreeSet::new(),
                    equality_prefix_len: 0,
                    order_prefix_len: 0,
                    exclusive_range: false,
                    range: None,
                    reverse_order: false,
                    unique_point: false,
                    covering: false,
                    requires_row_fetch: false,
                    estimated_rows: row_count.min(cardinality_limit).max(1),
                };
                hawdb_optimizer::estimate_relational_access_path_cost_with_context(
                    &candidate.descriptor,
                    planning.cost_context,
                )
                .cost
                    < hawdb_optimizer::estimate_relational_access_path_cost_with_context(
                        &full_scan,
                        planning.cost_context,
                    )
                    .cost
            };
            if pk_beats_full_scan {
                return Ok(candidate);
            }
        }
    }
    let mut bound = BTreeMap::<&str, RelationalValue>::new();
    for &(column, value) in equalities.as_slice() {
        if column
            .qualifier
            .as_deref()
            .is_some_and(|candidate| candidate != table && candidate != qualifier)
        {
            continue;
        }
        let Some(position) = schema.column_position(&column.name) else {
            continue;
        };
        let value = value_to_relational_as(
            bind_sql_value(value, parameters)?,
            schema.columns[position].scalar_type,
        )?;
        if matches!(value, RelationalValue::Null) {
            continue;
        }
        if !schema.columns[position]
            .scalar_type
            .same_value_domain(value.scalar_type())
        {
            // Different numeric domains need residual evaluation, never a rounded key.
            continue;
        }
        match bound.entry(column.name.as_str()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(value);
            }
            std::collections::btree_map::Entry::Occupied(entry) if entry.get() == &value => {}
            std::collections::btree_map::Entry::Occupied(_) => {
                // The residual predicate will reject the contradictory equality.
            }
        }
    }
    let mut in_lists = BTreeMap::<&str, BTreeSet<RelationalValue>>::new();
    for (column, values) in raw_in_lists {
        if column
            .qualifier
            .as_deref()
            .is_some_and(|candidate| candidate != table && candidate != qualifier)
        {
            continue;
        }
        let Some(position) = schema.column_position(&column.name) else {
            continue;
        };
        let scalar_type = schema.columns[position].scalar_type;
        let mut bound_set = BTreeSet::new();
        let mut usable = true;
        for expr in values {
            let Some(sql_value) = expr.as_value() else {
                usable = false;
                break;
            };
            let value =
                value_to_relational_as(bind_sql_value(sql_value, parameters)?, scalar_type)?;
            if matches!(value, RelationalValue::Null) {
                continue;
            }
            if !scalar_type.same_value_domain(value.scalar_type()) {
                usable = false;
                break;
            }
            if let RelationalValue::DoublePrecision(float) = value
                && (!float.is_finite() || float == 0.0)
            {
                // Keep -0.0 / +0.0 / NaN float edge cases in residual evaluation.
                usable = false;
                break;
            }
            bound_set.insert(value);
        }
        if !usable {
            continue;
        }
        match in_lists.entry(column.name.as_str()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(bound_set);
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                entry.get_mut().retain(|value| bound_set.contains(value));
            }
        }
    }

    let row_count = projection
        .row_count_override
        .unwrap_or_else(|| state.row_count(table));
    let expected_candidates = if projection.force_full_scan {
        1
    } else {
        1 + usize::from(!schema.primary_key.is_empty())
            + schema.unique_constraints.len().saturating_mul(2)
            + schema.indexes.len().saturating_mul(2)
    };
    let mut descriptors = Vec::with_capacity(expected_candidates);
    let mut accesses = Vec::with_capacity(expected_candidates);
    descriptors.push(RelationalAccessPathDescriptor {
        kind: RelationalAccessPathKind::FullScan,
        name: "__full_scan".to_string(),
        index_columns: Vec::new(),
        access_columns: BTreeSet::new(),
        equality_prefix_len: 0,
        order_prefix_len: 0,
        exclusive_range: false,
        range: None,
        reverse_order: false,
        unique_point: false,
        covering: false,
        requires_row_fetch: false,
        estimated_rows: row_count.min(cardinality_limit).max(1),
    });
    accesses.push(RelationalBaseAccess::FullScan);

    if !projection.force_full_scan {
        if let Some(candidate) = primary_key_candidate(&planning, &bound, &in_lists, row_count)? {
            descriptors.push(candidate.descriptor);
            accesses.push(candidate.access);
        } else if let Some(candidate) = range::primary_key_range_candidate(&planning, &bound)? {
            descriptors.push(candidate.descriptor);
            accesses.push(candidate.access);
        }
        for (ordinal, columns) in schema.unique_constraints.iter().enumerate() {
            let name = relational_unique_index_name(ordinal);
            if let Some(candidate) =
                index_access_candidate(&planning, name.clone(), columns, true, &bound)?
            {
                descriptors.push(candidate.descriptor);
                accesses.push(candidate.access);
            }
            if let Some(candidate) =
                index_in_access_candidate(&planning, name, columns, true, &bound, &in_lists)?
            {
                descriptors.push(candidate.descriptor);
                accesses.push(candidate.access);
            }
        }
        for index in &schema.indexes {
            if !partial_index_predicate_is_implied(
                index.predicate.as_ref(),
                predicate,
                parameters,
                schema,
                table,
                qualifier,
            ) {
                continue;
            }
            if let Some(candidate) = index_access_candidate(
                &planning,
                index.name.clone(),
                &index.columns,
                index.unique,
                &bound,
            )? {
                descriptors.push(candidate.descriptor);
                accesses.push(candidate.access);
            }
            if let Some(candidate) = index_in_access_candidate(
                &planning,
                index.name.clone(),
                &index.columns,
                index.unique,
                &bound,
                &in_lists,
            )? {
                descriptors.push(candidate.descriptor);
                accesses.push(candidate.access);
            }
        }
    }

    // Coverage must participate in costing before skyline pruning and selection.
    for descriptor in &mut descriptors {
        fields.apply_access_coverage(descriptor, table, schema)?;
    }
    if descriptors.len() == 1 {
        return Ok(RelationalAccessCandidate {
            descriptor: descriptors.pop().expect("full scan descriptor"),
            access: accesses.pop().expect("full scan access"),
        });
    }
    if prefer_ordered_access && !order_by.is_empty() {
        let len = descriptors.len();
        let mut any_ordered = false;
        let mut ordered_mask = 0u64;
        let mut ordered_heap = (len > u64::BITS as usize).then(|| vec![false; len]);
        for (index, descriptor) in descriptors.iter().enumerate() {
            let order_matched = descriptor.order_prefix_len == order_by.len()
                || (descriptor.kind == RelationalAccessPathKind::Index
                    && !descriptor.reverse_order
                    && secondary_index_satisfies_full_order_with_trailing_pk(
                        order_by, descriptor, schema, table, qualifier,
                    ));
            let predicate_covered = if descriptor.order_prefix_len == order_by.len() {
                predicate_is_covered_by_access(predicate, descriptor, order_by, table, qualifier)
            } else {
                predicate_is_covered_by_equalities(
                    predicate,
                    &descriptor.access_columns,
                    table,
                    qualifier,
                ) || descriptor.range.as_ref().is_some_and(|range| {
                    predicate_is_covered_by_range(
                        predicate,
                        &descriptor.access_columns,
                        &range.column,
                        table,
                        qualifier,
                    )
                })
            };
            let eligible = order_matched && predicate_covered;
            if eligible {
                any_ordered = true;
                if let Some(flags) = ordered_heap.as_mut() {
                    flags[index] = true;
                } else {
                    ordered_mask |= 1u64 << index;
                }
            }
        }
        if any_ordered {
            let mut idx = 0usize;
            descriptors.retain(|_| {
                let keep = ordered_heap
                    .as_deref()
                    .map_or_else(|| (ordered_mask & (1u64 << idx)) != 0, |flags| flags[idx]);
                idx += 1;
                keep
            });
            let mut idx = 0usize;
            accesses.retain(|_| {
                let keep = ordered_heap
                    .as_deref()
                    .map_or_else(|| (ordered_mask & (1u64 << idx)) != 0, |flags| flags[idx]);
                idx += 1;
                keep
            });
        }
    }
    debug_assert_eq!(descriptors.len(), accesses.len());
    let position = hawdb_optimizer::select_relational_access_path_index_with_context(
        &descriptors,
        planning.cost_context,
    )
    .map_err(|error| HawDBError::Execution(format!("invalid relational access path: {error}")))?
    .expect("full scan is always an access-path candidate");
    Ok(RelationalAccessCandidate {
        descriptor: descriptors.swap_remove(position),
        access: accesses.swap_remove(position),
    })
}

pub(super) fn complete_key(
    columns: &[String],
    bound: &BTreeMap<&str, RelationalValue>,
) -> Option<RelationalKey> {
    let first = bound.get(columns.first()?.as_str())?;
    if columns[1..]
        .iter()
        .any(|column| !bound.contains_key(column.as_str()))
    {
        return None;
    }
    let mut values = Vec::with_capacity(columns.len());
    values.push(first.clone());
    for column in &columns[1..] {
        values.push(bound[column.as_str()].clone());
    }
    Some(RelationalKey(values))
}

fn try_bind_primary_key_equalities(
    equalities: &[(&SqlColumnRef, &hawdb_sql::SqlValue)],
    parameters: &[Value],
    schema: &RelationalTableSchema,
    table: &str,
    qualifier: &str,
) -> Result<Option<RelationalKey>> {
    let pk_len = schema.primary_key.len();
    debug_assert!(pk_len > 0 && pk_len <= 4);
    let mut slots: [Option<RelationalValue>; 4] = [None, None, None, None];
    let mut matched = 0usize;
    for &(column, value) in equalities {
        if column
            .qualifier
            .as_deref()
            .is_some_and(|candidate| candidate != table && candidate != qualifier)
        {
            continue;
        }
        let Some(position) = schema.column_position(&column.name) else {
            continue;
        };
        let value = value_to_relational_as(
            bind_sql_value(value, parameters)?,
            schema.columns[position].scalar_type,
        )?;
        if matches!(value, RelationalValue::Null) {
            continue;
        }
        if !schema.columns[position]
            .scalar_type
            .same_value_domain(value.scalar_type())
        {
            continue;
        }
        let last_match = schema
            .primary_key
            .iter()
            .enumerate()
            .rfind(|(pk_index, pk_column)| *pk_column == &column.name && slots[*pk_index].is_none())
            .map(|(pk_index, _)| pk_index);
        let Some(last_match) = last_match else {
            continue;
        };
        for (pk_index, pk_column) in schema.primary_key.iter().enumerate() {
            if pk_index != last_match && pk_column == &column.name && slots[pk_index].is_none() {
                slots[pk_index] = Some(value.clone());
                matched += 1;
            }
        }
        slots[last_match] = Some(value);
        matched += 1;
    }
    if matched != pk_len {
        return Ok(None);
    }
    let mut values = Vec::with_capacity(pk_len);
    for slot in slots.into_iter().take(pk_len) {
        values.push(slot.expect("matched primary-key column"));
    }
    Ok(Some(RelationalKey(values)))
}

pub(super) fn index_access_candidate(
    planning: &RelationalBaseAccessPlanning<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    name: String,
    columns: &[String],
    unique: bool,
    bound: &BTreeMap<&str, RelationalValue>,
) -> Result<Option<RelationalAccessCandidate>> {
    let prefix = columns
        .iter()
        .map_while(|column| bound.get(column.as_str()).cloned())
        .collect::<Vec<_>>();
    index_access_candidate_for_prefix(planning, name, columns, unique, RelationalKey(prefix))
}

fn primary_key_candidate(
    planning: &RelationalBaseAccessPlanning<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    bound: &BTreeMap<&str, RelationalValue>,
    in_lists: &BTreeMap<&str, BTreeSet<RelationalValue>>,
    row_count: usize,
) -> Result<Option<RelationalAccessCandidate>> {
    let schema = planning.schema;
    if schema.primary_key.is_empty() {
        return Ok(None);
    }
    if let Some((prefix_len, keys)) =
        expand_in_list_prefixes(&schema.primary_key, bound, in_lists, true)
    {
        debug_assert_eq!(prefix_len, schema.primary_key.len());
        if keys.is_empty() {
            return Ok(Some(primary_key_in_candidate(schema, Vec::new(), 1)));
        }
        if keys.len() == 1 && complete_key(&schema.primary_key, bound).is_none() {
            return Ok(Some(single_primary_key_candidate(
                schema,
                keys.into_iter().next().expect("single key"),
            )));
        }
        if keys.len() > 1 {
            let estimated_rows = keys
                .len()
                .min(row_count.max(1))
                .min(planning.cardinality_limit)
                .max(1);
            return Ok(Some(primary_key_in_candidate(schema, keys, estimated_rows)));
        }
    }
    Ok(complete_key(&schema.primary_key, bound)
        .map(|key| single_primary_key_candidate(schema, key)))
}

fn single_primary_key_candidate(
    schema: &RelationalTableSchema,
    key: RelationalKey,
) -> RelationalAccessCandidate {
    RelationalAccessCandidate {
        descriptor: RelationalAccessPathDescriptor {
            kind: RelationalAccessPathKind::PrimaryKey,
            name: "__primary_key".to_string(),
            index_columns: schema.primary_key.clone(),
            access_columns: schema.primary_key.iter().cloned().collect(),
            equality_prefix_len: schema.primary_key.len(),
            order_prefix_len: 0,
            exclusive_range: false,
            range: None,
            reverse_order: false,
            unique_point: true,
            covering: false,
            requires_row_fetch: false,
            estimated_rows: 1,
        },
        access: RelationalBaseAccess::PrimaryKey(key),
    }
}

fn primary_key_in_candidate(
    schema: &RelationalTableSchema,
    keys: Vec<RelationalKey>,
    estimated_rows: usize,
) -> RelationalAccessCandidate {
    RelationalAccessCandidate {
        descriptor: RelationalAccessPathDescriptor {
            kind: RelationalAccessPathKind::PrimaryKey,
            name: "__primary_key".to_string(),
            index_columns: schema.primary_key.clone(),
            access_columns: schema.primary_key.iter().cloned().collect(),
            equality_prefix_len: schema.primary_key.len(),
            order_prefix_len: 0,
            exclusive_range: false,
            range: None,
            reverse_order: false,
            unique_point: false,
            covering: false,
            requires_row_fetch: false,
            estimated_rows,
        },
        access: RelationalBaseAccess::PrimaryKeyIn(keys),
    }
}

fn expand_in_list_prefixes(
    columns: &[String],
    bound: &BTreeMap<&str, RelationalValue>,
    in_lists: &BTreeMap<&str, BTreeSet<RelationalValue>>,
    require_full: bool,
) -> Option<(usize, Vec<RelationalKey>)> {
    if columns.is_empty() || in_lists.is_empty() {
        return None;
    }
    let mut prefixes = vec![Vec::<RelationalValue>::new()];
    let mut prefix_len = 0usize;
    let mut used_in_list = false;
    for column in columns {
        let column_values = match (bound.get(column.as_str()), in_lists.get(column.as_str())) {
            (Some(eq_value), Some(set)) => {
                used_in_list = true;
                if set.contains(eq_value) {
                    vec![eq_value.clone()]
                } else {
                    Vec::new()
                }
            }
            (Some(eq_value), None) => vec![eq_value.clone()],
            (None, Some(set)) => {
                used_in_list = true;
                set.iter().cloned().collect()
            }
            (None, None) => {
                if require_full && !prefixes.is_empty() {
                    return None;
                }
                break;
            }
        };
        if column_values.is_empty() {
            prefixes.clear();
            prefix_len = if require_full {
                columns.len()
            } else {
                prefix_len.saturating_add(1)
            };
            break;
        }
        let Some(expanded) = prefixes.len().checked_mul(column_values.len()) else {
            if require_full {
                return None;
            }
            break;
        };
        if expanded > MAX_IN_LIST_PREFIX_EXPANSION {
            if require_full {
                return None;
            }
            break;
        }
        let mut next = Vec::with_capacity(expanded);
        for prefix in &prefixes {
            for value in &column_values {
                let mut combined = Vec::with_capacity(prefix.len().saturating_add(1));
                combined.extend(prefix.iter().cloned());
                combined.push(value.clone());
                next.push(combined);
            }
        }
        prefixes = next;
        prefix_len = prefix_len.saturating_add(1);
    }
    if !used_in_list || prefix_len == 0 || (require_full && prefix_len != columns.len()) {
        return None;
    }
    Some((
        prefix_len,
        prefixes.into_iter().map(RelationalKey).collect(),
    ))
}

fn index_in_access_candidate(
    planning: &RelationalBaseAccessPlanning<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    name: String,
    columns: &[String],
    unique: bool,
    bound: &BTreeMap<&str, RelationalValue>,
    in_lists: &BTreeMap<&str, BTreeSet<RelationalValue>>,
) -> Result<Option<RelationalAccessCandidate>> {
    let bound_prefix_len = columns
        .iter()
        .take_while(|column| bound.contains_key(column.as_str()))
        .count();
    let Some((prefix_len, prefixes)) = expand_in_list_prefixes(columns, bound, in_lists, false)
    else {
        return Ok(None);
    };
    if prefix_len <= bound_prefix_len && !prefixes.is_empty() {
        return Ok(None);
    }
    if !prefixes.is_empty()
        && !index_prefix_covers_matches(planning.schema, columns, prefix_len, unique)
    {
        return Ok(None);
    }
    if prefixes.len() == 1 && prefix_len > bound_prefix_len {
        return index_access_candidate_for_prefix(
            planning,
            name,
            columns,
            unique,
            prefixes.into_iter().next().expect("single prefix"),
        );
    }
    let row_count = planning
        .projection
        .row_count_override
        .unwrap_or_else(|| planning.state.row_count(planning.table));
    let estimated_rows = estimate_index_in_rows(
        planning, &name, columns, unique, prefix_len, &prefixes, row_count,
    )?;
    let access_columns = columns[..prefix_len]
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    Ok(Some(RelationalAccessCandidate {
        descriptor: RelationalAccessPathDescriptor {
            kind: RelationalAccessPathKind::Index,
            name: name.clone(),
            index_columns: columns.to_vec(),
            access_columns,
            equality_prefix_len: prefix_len,
            order_prefix_len: 0,
            exclusive_range: false,
            range: None,
            reverse_order: false,
            unique_point: false,
            covering: false,
            requires_row_fetch: true,
            estimated_rows,
        },
        access: RelationalBaseAccess::IndexIn { name, prefixes },
    }))
}

fn estimate_index_in_rows(
    planning: &RelationalBaseAccessPlanning<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    name: &str,
    columns: &[String],
    unique: bool,
    prefix_len: usize,
    prefixes: &[RelationalKey],
    row_count: usize,
) -> Result<usize> {
    if prefixes.is_empty() {
        return Ok(1);
    }
    let cap = planning.cardinality_limit;
    if unique && prefix_len == columns.len() {
        return Ok(prefixes.len().min(row_count.max(1)).min(cap).max(1));
    }
    if planning.state.materialized_index_postings_resident() {
        let mut total = 0usize;
        for prefix in prefixes {
            let count = planning
                .state
                .index_prefix_cardinality_at_most(planning.table, name, prefix, cap)
                .ok_or_else(|| {
                    HawDBError::Execution(format!(
                        "relational index {name} on table {} is not materialized",
                        planning.table
                    ))
                })?;
            total = total.saturating_add(count).min(cap);
            if total >= cap {
                break;
            }
        }
        return Ok(total.max(1));
    }
    if let Some(statistics) =
        planning
            .index_read_mode
            .probe_statistics(planning.table, name, prefix_len)
    {
        let fanout = usize::try_from(statistics.average_fanout())
            .unwrap_or(usize::MAX)
            .max(1);
        return Ok(prefixes
            .len()
            .saturating_mul(fanout)
            .min(row_count.max(1))
            .min(cap)
            .max(1));
    }
    let has_included_columns = planning
        .schema
        .indexes
        .iter()
        .find(|index| index.name == name)
        .is_some_and(|index| !index.included_columns.is_empty());
    if !unique
        && !has_included_columns
        && prefix_len == columns.len()
        && prefixes.len() <= 32
        && let Some(runtime) = planning.index_runtime
    {
        let mut total = 0u64;
        let mut all_known = true;
        for prefix in prefixes {
            match runtime.exact_posting_count(planning.table, name, prefix)? {
                Some(count) => total = total.saturating_add(count),
                None => {
                    all_known = false;
                    break;
                }
            }
        }
        if all_known {
            return Ok(usize::try_from(total)
                .unwrap_or(usize::MAX)
                .min(row_count.max(1))
                .min(cap)
                .max(1));
        }
    }
    let heuristic_fanout = row_count.div_ceil(64).max(1);
    Ok(prefixes
        .len()
        .saturating_mul(heuristic_fanout)
        .min(row_count.max(1))
        .min(cap)
        .max(1))
}

fn index_access_candidate_for_prefix(
    planning: &RelationalBaseAccessPlanning<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    name: String,
    columns: &[String],
    unique: bool,
    key: RelationalKey,
) -> Result<Option<RelationalAccessCandidate>> {
    let RelationalBaseAccessPlanning {
        order_by,
        state,
        schema,
        table,
        qualifier,
        cardinality_limit,
        ..
    } = planning;
    let prefix_len = key.0.len();
    let bounds = range::bind_range(planning, columns, &key)?;
    if !index_prefix_covers_matches(
        schema,
        columns,
        prefix_len + usize::from(bounds.is_some()),
        unique,
    ) {
        return Ok(None);
    }
    let range_column = bounds.as_ref().map(|_| columns[prefix_len].as_str());
    let (mut order_prefix_len, mut direction) = index_order_prefix(
        order_by,
        columns,
        prefix_len,
        schema,
        table,
        qualifier,
        range_column,
    );
    let access_columns = columns[..prefix_len]
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    let range_covered = range_column.is_some_and(|column| {
        predicate_is_covered_by_range(
            planning.predicate,
            &access_columns,
            column,
            table,
            qualifier,
        )
    });
    let equality_covered =
        predicate_is_covered_by_equalities(planning.predicate, &access_columns, table, qualifier);
    let has_included_columns = schema
        .indexes
        .iter()
        .find(|index| index.name == name)
        .is_some_and(|index| !index.included_columns.is_empty());
    let exclusive_bound = if equality_covered {
        None
    } else if !has_included_columns
        && order_prefix_len == order_by.len()
        && prefix_len.saturating_add(order_by.len()) == columns.len()
    {
        bind_canonical_keyset_bound(planning, &key, &access_columns, range_column)?
    } else {
        None
    };
    // An empty equality prefix is legal only when a real first-column range or
    // a complete row-constructor cursor supplies the traversal bound. Never
    // turn a NULL or incompatible cursor into an unbounded empty-prefix scan.
    if prefix_len == 0 && bounds.is_none() && exclusive_bound.is_none() {
        return Ok(None);
    }
    if !equality_covered && !range_covered && exclusive_bound.is_none() {
        order_prefix_len = 0;
        direction = RelationalIndexScanDirection::Forward;
    }
    let scan = RelationalIndexRangeScan {
        prefix: key.clone(),
        bounds: bounds.clone().map(Box::new),
        exclusive_bound: exclusive_bound.clone(),
        direction,
    };
    let estimated_rows = if bounds.is_some() {
        // Never count an entire interval during preparation of a bounded page.
        // Small resident ranges have an exact count; larger or detached ranges
        // use a cost estimate, not a scan or a claim of exact cardinality.
        let probe_limit = (*cardinality_limit).min(64);
        let observed = if state.materialized_index_postings_resident() {
            state
                .index_range_cardinality_at_most(table, &name, &scan, probe_limit)
                .ok_or_else(|| {
                    HawDBError::Execution(format!(
                        "relational index {name} on table {table} is not materialized"
                    ))
                })?
        } else {
            probe_limit
        };
        if observed < probe_limit {
            observed
        } else {
            planning
                .index_read_mode
                .probe_statistics(table, &name, prefix_len)
                .map(|s| usize::try_from(s.average_fanout()).unwrap_or(usize::MAX))
                .unwrap_or_else(|| state.row_count(table))
                .div_ceil(3)
                .max(observed)
                .min(*cardinality_limit)
        }
    } else {
        match state.index_prefix_cardinality_at_most(table, &name, &key, *cardinality_limit) {
            Some(rows) => rows,
            None if !state.materialized_index_postings_resident() => {
                // A covering key can span many leaves with distinct payloads.
                // Use prefix statistics rather than walking those leaves to plan a read.
                let exact_count = if !unique && !has_included_columns && prefix_len == columns.len()
                {
                    planning
                        .index_runtime
                        .map(|runtime| runtime.exact_posting_count(table, &name, &key))
                        .transpose()?
                        .flatten()
                } else {
                    None
                };
                if let Some(count) = exact_count {
                    usize::try_from(count)
                        .unwrap_or(usize::MAX)
                        .min(state.row_count(table))
                        .min(*cardinality_limit)
                } else if unique && prefix_len == columns.len() {
                    usize::from(state.row_count(table) != 0)
                } else {
                    // Persisted indexes may have fresh prefix NDV statistics even
                    // when their posting lists are absent from the in-memory state.
                    planning
                        .index_read_mode
                        .probe_statistics(table, &name, prefix_len)
                        .map(|statistics| {
                            usize::try_from(statistics.average_fanout()).unwrap_or(usize::MAX)
                        })
                        .unwrap_or_else(|| state.row_count(table))
                        .min(state.row_count(table))
                        .min(*cardinality_limit)
                }
            }
            None => {
                return Err(HawDBError::Execution(format!(
                    "relational index {name} on table {table} is not materialized"
                )));
            }
        }
    };
    let estimated_rows = estimated_rows.max(1);

    Ok(Some(RelationalAccessCandidate {
        descriptor: RelationalAccessPathDescriptor {
            kind: RelationalAccessPathKind::Index,
            name: name.clone(),
            index_columns: columns.to_vec(),
            access_columns,
            equality_prefix_len: prefix_len,
            order_prefix_len,
            exclusive_range: exclusive_bound.is_some(),
            range: bounds
                .as_ref()
                .map(|bounds| hawdb_optimizer::RelationalRangeAccess {
                    column: columns[prefix_len].clone(),
                    lower_inclusive: bounds.lower.as_ref().map(|b| b.inclusive),
                    upper_inclusive: bounds.upper.as_ref().map(|b| b.inclusive),
                    empty: bounds.empty,
                }),
            reverse_order: direction == RelationalIndexScanDirection::Backward,
            unique_point: unique && prefix_len == columns.len(),
            covering: false,
            requires_row_fetch: true,
            estimated_rows,
        },
        access: RelationalBaseAccess::Index { name, scan },
    }))
}

pub(super) fn index_order_prefix(
    order_by: &[hawdb_sql::SqlOrderItem],
    index_columns: &[String],
    equality_prefix_len: usize,
    schema: &RelationalTableSchema,
    table: &str,
    qualifier: &str,
    non_null_range: Option<&str>,
) -> (usize, RelationalIndexScanDirection) {
    if order_by.is_empty()
        || equality_prefix_len.saturating_add(order_by.len()) > index_columns.len()
    {
        return (0, RelationalIndexScanDirection::Forward);
    }
    let direction = match order_by[0].direction {
        SqlOrderDirection::Asc => RelationalIndexScanDirection::Forward,
        SqlOrderDirection::Desc => RelationalIndexScanDirection::Backward,
    };
    for (ordinal, item) in order_by.iter().enumerate() {
        let Some(column) = item.expression.as_column() else {
            return (0, RelationalIndexScanDirection::Forward);
        };
        if item.direction != order_by[0].direction
            || column
                .qualifier
                .as_deref()
                .is_some_and(|candidate| candidate != table && candidate != qualifier)
            || column.name != index_columns[equality_prefix_len + ordinal]
        {
            return (0, RelationalIndexScanDirection::Forward);
        }
        let Some(position) = schema.column_position(&column.name) else {
            return (0, RelationalIndexScanDirection::Forward);
        };
        if schema.columns[position].nullable
            && non_null_range != Some(column.name.as_str())
            && (direction == RelationalIndexScanDirection::Backward
                || !matches!(item.nulls, SqlNullOrder::First))
        {
            return (0, RelationalIndexScanDirection::Forward);
        }
    }
    (order_by.len(), direction)
}

/// Checks whether a forward secondary index scan satisfies `order_by` when
/// `order_by` continues past all remaining `index_columns` into the table's
/// primary-key tie-breaker order.
///
/// Forward secondary index scans without `INCLUDE` columns emit entries
/// strictly ordered by `(index_key ASC, primary_key ASC)` in both live and
/// persisted storage. Indexes with `INCLUDE (...)` columns store
/// `(index_key, included_columns..., primary_key)`, so ties on `index_key`
/// are ordered by included columns before `primary_key` and must not claim
/// trailing primary-key order. Backward scans do not reverse posting primary
/// keys in live storage, so this check only accepts `SqlOrderDirection::Asc`.
pub(super) fn secondary_index_satisfies_full_order_with_trailing_pk(
    order_by: &[hawdb_sql::SqlOrderItem],
    descriptor: &RelationalAccessPathDescriptor,
    schema: &RelationalTableSchema,
    table: &str,
    qualifier: &str,
) -> bool {
    if schema
        .indexes
        .iter()
        .find(|index| index.name == descriptor.name)
        .is_some_and(|index| !index.included_columns.is_empty())
    {
        return false;
    }
    let index_columns = &descriptor.index_columns;
    let equality_prefix_len = descriptor.equality_prefix_len;
    let non_null_range = descriptor.range.as_ref().map(|range| range.column.as_str());
    let remaining_index_cols = index_columns.len().saturating_sub(equality_prefix_len);
    if order_by.is_empty()
        || order_by.len() <= remaining_index_cols
        || schema.primary_key.is_empty()
        || order_by
            .iter()
            .any(|item| item.direction != SqlOrderDirection::Asc)
    {
        return false;
    }
    let mut expected_columns = index_columns[equality_prefix_len..].iter().chain(
        schema
            .primary_key
            .iter()
            .filter(|pk_col| !index_columns.contains(pk_col)),
    );
    for item in order_by {
        let Some(expected) = expected_columns.next() else {
            return false;
        };
        let Some(column) = item.expression.as_column() else {
            return false;
        };
        if column
            .qualifier
            .as_deref()
            .is_some_and(|candidate| candidate != table && candidate != qualifier)
            || column.name != *expected
        {
            return false;
        }
        let Some(position) = schema.column_position(&column.name) else {
            return false;
        };
        if schema.columns[position].nullable
            && non_null_range != Some(column.name.as_str())
            && !matches!(item.nulls, SqlNullOrder::First)
        {
            return false;
        }
    }
    true
}

pub(super) fn bind_canonical_keyset_bound(
    planning: &RelationalBaseAccessPlanning<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    prefix: &RelationalKey,
    access_columns: &BTreeSet<String>,
    range_column: Option<&str>,
) -> Result<Option<RelationalKey>> {
    let RelationalBaseAccessPlanning {
        predicate,
        order_by,
        schema,
        table,
        qualifier,
        parameters,
        ..
    } = planning;
    let Some(values) = canonical_keyset_values_with_range(
        *predicate,
        access_columns,
        order_by,
        table,
        qualifier,
        range_column,
    ) else {
        return Ok(None);
    };
    let mut bound = prefix.0.clone();
    for (value, item) in values.into_iter().zip(order_by.iter()) {
        let Some(position) = schema.column_position(&item.expression.require_column()?.name) else {
            return Ok(None);
        };
        let value = value_to_relational_as(
            bind_sql_value(value, parameters)?,
            schema.columns[position].scalar_type,
        )?;
        if (schema.columns[position].nullable
            && range_column != Some(item.expression.require_column()?.name.as_str()))
            || matches!(value, RelationalValue::Null)
            || !schema.columns[position]
                .scalar_type
                .same_value_domain(value.scalar_type())
        {
            return Ok(None);
        }
        bound.push(value);
    }
    Ok(Some(RelationalKey(bound)))
}

pub(super) fn choose_join_access(
    planning: RelationalJoinAccessPlanning<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
) -> Result<RelationalJoinAccessCandidate> {
    let RelationalJoinAccessPlanning {
        predicate,
        state,
        schema,
        table,
        qualifier,
        index_read_mode,
        projection,
        fields,
        cost_context,
    } = planning;
    let mut bound = BTreeMap::<String, SqlColumnRef>::new();
    collect_conjunctive_join_equalities(predicate, table, qualifier, &mut bound);
    let row_count = projection
        .row_count_override
        .unwrap_or_else(|| state.row_count(table));
    let mut candidates = vec![RelationalJoinAccessCandidate {
        descriptor: RelationalAccessPathDescriptor {
            kind: RelationalAccessPathKind::FullScan,
            name: "__full_scan".to_string(),
            index_columns: Vec::new(),
            access_columns: BTreeSet::new(),
            equality_prefix_len: 0,
            order_prefix_len: 0,
            exclusive_range: false,
            range: None,
            reverse_order: false,
            unique_point: false,
            covering: false,
            requires_row_fetch: false,
            estimated_rows: row_count.max(1),
        },
        access: RelationalJoinAccess::FullScan,
    }];

    if !projection.force_full_scan {
        if let Some(columns) = complete_join_columns(&schema.primary_key, &bound) {
            candidates.push(RelationalJoinAccessCandidate {
                descriptor: RelationalAccessPathDescriptor {
                    kind: RelationalAccessPathKind::PrimaryKey,
                    name: "__primary_key".to_string(),
                    index_columns: schema.primary_key.clone(),
                    access_columns: schema.primary_key.iter().cloned().collect(),
                    equality_prefix_len: schema.primary_key.len(),
                    order_prefix_len: 0,
                    exclusive_range: false,
                    range: None,
                    reverse_order: false,
                    unique_point: true,
                    covering: false,
                    requires_row_fetch: false,
                    estimated_rows: usize::from(row_count != 0).max(1),
                },
                access: RelationalJoinAccess::PrimaryKey(columns),
            });
        }
        for (ordinal, columns) in schema.unique_constraints.iter().enumerate() {
            if let Some(candidate) = join_index_access_candidate(
                relational_unique_index_name(ordinal),
                columns,
                true,
                &bound,
                row_count,
                schema,
                index_read_mode,
            ) {
                candidates.push(candidate);
            }
        }
        for index in &schema.indexes {
            if index.predicate.is_some() {
                continue;
            }
            if let Some(candidate) = join_index_access_candidate(
                index.name.clone(),
                &index.columns,
                index.unique,
                &bound,
                row_count,
                schema,
                index_read_mode,
            ) {
                candidates.push(candidate);
            }
        }
    }

    for candidate in &mut candidates {
        fields.apply_access_coverage(&mut candidate.descriptor, table, schema)?;
    }
    let selected = select_relational_access_path_with_context(
        candidates
            .iter()
            .map(|candidate| candidate.descriptor.clone()),
        cost_context,
    )
    .map_err(|error| HawDBError::Execution(format!("invalid relational join access: {error}")))?
    .expect("full scan is always a join access-path candidate");
    let position = candidates
        .iter()
        .position(|candidate| candidate.descriptor == selected)
        .expect("selected relational join access path came from the candidate set");
    Ok(candidates.swap_remove(position))
}

fn partial_index_predicate_is_implied(
    index_predicate: Option<&RelationalPredicate>,
    query_predicate: Option<&SqlPredicate>,
    parameters: &[Value],
    schema: &RelationalTableSchema,
    table: &str,
    qualifier: &str,
) -> bool {
    let Some(index_predicate) = index_predicate else {
        return true;
    };
    let Some(query_predicate) = query_predicate else {
        return false;
    };
    let mut query_terms = Vec::new();
    collect_sql_conjuncts(query_predicate, &mut query_terms);
    let compiled = query_terms
        .into_iter()
        .filter_map(|term| {
            crate::statement::compile_mutation_predicate(
                term,
                parameters,
                schema,
                Some(qualifier),
                table,
            )
            .ok()
        })
        .collect::<Vec<_>>();
    let mut required = Vec::new();
    collect_relational_conjuncts(index_predicate, &mut required);
    required
        .into_iter()
        .all(|term| compiled.iter().any(|candidate| candidate == term))
}

fn collect_sql_conjuncts<'a>(predicate: &'a SqlPredicate, output: &mut Vec<&'a SqlPredicate>) {
    if let hawdb_sql::ExprKind::And(left, right) = &predicate.kind {
        collect_sql_conjuncts(left, output);
        collect_sql_conjuncts(right, output);
    } else {
        output.push(predicate);
    }
}

fn collect_relational_conjuncts<'a>(
    predicate: &'a RelationalPredicate,
    output: &mut Vec<&'a RelationalPredicate>,
) {
    if let RelationalPredicate::And(left, right) = predicate {
        collect_relational_conjuncts(left, output);
        collect_relational_conjuncts(right, output);
    } else {
        output.push(predicate);
    }
}

pub(super) fn complete_join_columns(
    columns: &[String],
    bound: &BTreeMap<String, SqlColumnRef>,
) -> Option<Vec<(String, SqlColumnRef)>> {
    if columns.is_empty() {
        return None;
    }
    columns
        .iter()
        .map(|column| {
            bound
                .get(column)
                .cloned()
                .map(|outer| (column.clone(), outer))
        })
        .collect()
}

pub(super) fn join_index_access_candidate(
    name: String,
    columns: &[String],
    unique: bool,
    bound: &BTreeMap<String, SqlColumnRef>,
    row_count: usize,
    schema: &RelationalTableSchema,
    index_read_mode: RelationalIndexReadMode<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
) -> Option<RelationalJoinAccessCandidate> {
    let access_columns = columns
        .iter()
        .map_while(|column| {
            bound
                .get(column)
                .cloned()
                .map(|outer| (column.clone(), outer))
        })
        .collect::<Vec<_>>();
    if access_columns.is_empty() {
        return None;
    }
    let equality_prefix_len = access_columns.len();
    if !index_prefix_covers_matches(schema, columns, equality_prefix_len, unique) {
        return None;
    }
    let unique_point = unique && equality_prefix_len == columns.len();
    let estimated_rows = if unique_point {
        usize::from(row_count != 0)
    } else {
        index_read_mode
            .probe_statistics(&schema.name, &name, equality_prefix_len)
            .map(|statistics| {
                debug_assert!(statistics.distinct_non_null_values <= statistics.non_null_rows);
                debug_assert!(statistics.fanout <= statistics.non_null_rows);
                debug_assert!(statistics.fanout >= statistics.average_fanout());
                usize::try_from(statistics.average_fanout())
                    .unwrap_or(usize::MAX)
                    .min(row_count)
            })
            .unwrap_or(row_count)
    }
    .max(1);
    Some(RelationalJoinAccessCandidate {
        descriptor: RelationalAccessPathDescriptor {
            kind: RelationalAccessPathKind::Index,
            name: name.clone(),
            index_columns: columns.to_vec(),
            access_columns: columns[..equality_prefix_len].iter().cloned().collect(),
            equality_prefix_len,
            order_prefix_len: 0,
            exclusive_range: false,
            range: None,
            reverse_order: false,
            unique_point,
            covering: false,
            requires_row_fetch: true,
            estimated_rows,
        },
        access: RelationalJoinAccess::Index {
            name,
            columns: access_columns,
        },
    })
}

fn index_prefix_covers_matches(
    schema: &RelationalTableSchema,
    columns: &[String],
    prefix_len: usize,
    unique: bool,
) -> bool {
    // Unique indexes omit every key containing NULL. A non-NULL equality
    // prefix is complete only when the remaining key columns cannot be NULL.
    !unique
        || columns[prefix_len..].iter().all(|name| {
            schema
                .column_position(name)
                .is_some_and(|position| !schema.columns[position].nullable)
        })
}

pub(super) struct ResolvedProbeJoinColumn<'a> {
    pub(super) join_column: &'a str,
    pub(super) outer_column: &'a SqlColumnRef,
    pub(super) target_type: Option<RelationalScalarType>,
}

pub(super) fn resolve_probe_join_columns<'a>(
    schema: &RelationalTableSchema,
    columns: &'a [(String, SqlColumnRef)],
) -> Vec<ResolvedProbeJoinColumn<'a>> {
    columns
        .iter()
        .map(|(join_column, outer_column)| ResolvedProbeJoinColumn {
            join_column: join_column.as_str(),
            outer_column,
            target_type: schema
                .column_position(join_column)
                .map(|position| schema.columns[position].scalar_type),
        })
        .collect()
}

const INLINE_PROBE_JOIN_COLUMNS: usize = 4;

#[derive(Clone, Copy)]
pub(super) enum ProbeValue<'a> {
    Ref(hawdb_storage::relational::RelationalValueRef<'a>),
    Decimal(hawdb_core::Decimal),
    BigInt(i64),
}

impl<'a> ProbeValue<'a> {
    #[inline]
    fn as_ref(&self) -> hawdb_storage::relational::RelationalValueRef<'a> {
        match self {
            Self::Ref(value) => *value,
            Self::Decimal(value) => hawdb_storage::relational::RelationalValueRef::Decimal(*value),
            Self::BigInt(value) => hawdb_storage::relational::RelationalValueRef::BigInt(*value),
        }
    }

    #[inline]
    pub(super) fn hash_into(self, state: &mut impl Hasher) {
        hash_relational_value_ref(self.as_ref(), state);
    }

    #[cfg(test)]
    #[inline]
    fn eq_owned(self, other: &RelationalValue) -> bool {
        self.as_ref() == other.as_ref()
    }
}

#[inline]
pub(super) fn hash_relational_value_ref(
    value: hawdb_storage::relational::RelationalValueRef<'_>,
    state: &mut impl Hasher,
) {
    use hawdb_storage::relational::RelationalValueRef as V;
    match value {
        V::Null => 0u8.hash(state),
        V::Boolean(value) => {
            1u8.hash(state);
            value.hash(state);
        }
        V::BigInt(value) => {
            2u8.hash(state);
            value.hash(state);
        }
        V::DoublePrecision(value) => {
            3u8.hash(state);
            value.to_bits().hash(state);
        }
        V::Text(value) => {
            4u8.hash(state);
            value.hash(state);
        }
        V::Bytea(value) => {
            5u8.hash(state);
            value.hash(state);
        }
        V::Uuid(value) => {
            6u8.hash(state);
            value.hash(state);
        }
        V::Overflow(reference) => {
            7u8.hash(state);
            reference.hash(state);
        }
        V::Vector(value) => {
            8u8.hash(state);
            value.hash(state);
        }
        V::Decimal(value) => {
            9u8.hash(state);
            value.hash(state);
        }
        V::Timestamp(value) => {
            10u8.hash(state);
            value.hash(state);
        }
        V::TimestampTz(value) => {
            11u8.hash(state);
            value.hash(state);
        }
    }
}

pub(super) struct ProbeJoinKey<'a> {
    inline: [ProbeValue<'a>; INLINE_PROBE_JOIN_COLUMNS],
    heap: Vec<ProbeValue<'a>>,
    len: usize,
}

impl<'a> ProbeJoinKey<'a> {
    #[inline]
    pub(super) fn from_inline(
        values: [ProbeValue<'a>; INLINE_PROBE_JOIN_COLUMNS],
        len: usize,
    ) -> Self {
        Self {
            inline: values,
            heap: Vec::new(),
            len,
        }
    }

    #[inline]
    pub(super) fn as_slice(&self) -> &[ProbeValue<'a>] {
        if self.len <= INLINE_PROBE_JOIN_COLUMNS {
            &self.inline[..self.len]
        } else {
            self.heap.as_slice()
        }
    }

    #[inline]
    pub(super) fn hash_into(&self, state: &mut impl Hasher) {
        let slice = self.as_slice();
        slice.len().hash(state);
        for value in slice {
            value.hash_into(state);
        }
    }

    #[cfg(test)]
    #[inline]
    pub(super) fn matches_owned(&self, key: &RelationalKey) -> bool {
        let slice = self.as_slice();
        slice.len() == key.0.len()
            && slice
                .iter()
                .zip(key.0.iter())
                .all(|(left, right)| left.eq_owned(right))
    }
}

#[cfg(test)]
pub(super) fn hash_relational_key_for_probe(key: &RelationalKey, state: &mut impl Hasher) {
    key.0.len().hash(state);
    for value in &key.0 {
        ProbeValue::Ref(value.as_ref()).hash_into(state);
    }
}

pub(super) fn resolve_probe_join_key<'a>(
    row: &'a BoundRow<'a>,
    columns: &[ResolvedProbeJoinColumn<'_>],
    schema_name: &str,
) -> Result<Option<ProbeJoinKey<'a>>> {
    let mut inline = [ProbeValue::Ref(hawdb_storage::relational::RelationalValueRef::Null);
        INLINE_PROBE_JOIN_COLUMNS];
    let use_inline = columns.len() <= INLINE_PROBE_JOIN_COLUMNS;
    let mut heap = if use_inline {
        Vec::new()
    } else {
        Vec::with_capacity(columns.len())
    };
    for (index, column) in columns.iter().enumerate() {
        let borrowed = resolve_column(row, column.outer_column)?;
        if matches!(borrowed, RelationalValue::Null) {
            return Ok(None);
        }
        let target_type = column.target_type.ok_or_else(|| {
            HawDBError::Semantic(format!(
                "relational join table {schema_name} has no column {}",
                column.join_column
            ))
        })?;
        let (coerced, coerced_type) = match (target_type, borrowed) {
            (RelationalScalarType::Decimal(_), RelationalValue::BigInt(value)) => {
                let decimal: hawdb_core::Decimal = (*value).into();
                let scalar_type = Some(RelationalScalarType::Decimal(decimal.decimal_type()));
                (ProbeValue::Decimal(decimal), scalar_type)
            }
            (RelationalScalarType::BigInt, RelationalValue::Decimal(value)) => {
                // A fractional or out-of-range Decimal cannot equal any BIGINT
                // index key. Assignment rounding must never affect a join.
                let Ok(value) = value.to_i64() else {
                    return Ok(None);
                };
                (
                    ProbeValue::BigInt(value),
                    Some(RelationalScalarType::BigInt),
                )
            }
            (_, value) => (ProbeValue::Ref(value.as_ref()), value.scalar_type()),
        };
        if !target_type.same_value_domain(coerced_type) {
            return Err(HawDBError::Semantic(format!(
                "relational join comparison on {} has an incompatible scalar type",
                column.join_column
            )));
        }
        if use_inline {
            inline[index] = coerced;
        } else {
            heap.push(coerced);
        }
    }
    Ok(Some(if use_inline {
        ProbeJoinKey::from_inline(inline, columns.len())
    } else {
        ProbeJoinKey {
            inline,
            heap,
            len: columns.len(),
        }
    }))
}

pub(super) fn bound_join_key(
    row: &BoundRow<'_>,
    schema: &RelationalTableSchema,
    columns: &[(String, SqlColumnRef)],
) -> Result<Option<RelationalKey>> {
    let mut values = Vec::with_capacity(columns.len());
    for (join_column, outer_column) in columns {
        let mut value = resolve_column(row, outer_column)?.clone();
        if matches!(value, RelationalValue::Null) {
            return Ok(None);
        }
        let position = schema.column_position(join_column).ok_or_else(|| {
            HawDBError::Semantic(format!(
                "relational join table {} has no column {join_column}",
                schema.name
            ))
        })?;
        value = match (schema.columns[position].scalar_type, value) {
            (RelationalScalarType::Decimal(_), RelationalValue::BigInt(value)) => {
                RelationalValue::Decimal(value.into())
            }
            (RelationalScalarType::BigInt, RelationalValue::Decimal(value)) => {
                // A fractional or out-of-range Decimal cannot equal any BIGINT
                // index key. Assignment rounding must never affect a join.
                let Ok(value) = value.to_i64() else {
                    return Ok(None);
                };
                RelationalValue::BigInt(value)
            }
            (_, value) => value,
        };
        if !schema.columns[position]
            .scalar_type
            .same_value_domain(value.scalar_type())
        {
            return Err(HawDBError::Semantic(format!(
                "relational join comparison on {join_column} has an incompatible scalar type"
            )));
        }
        values.push(value);
    }
    Ok(Some(RelationalKey(values)))
}

pub(super) fn visit_join_entries<'a>(
    state: &'a RelationalState,
    index_runtime: &RelationalIndexRuntime<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    row_runtime: &RelationalRowRuntime<'a>,
    planned: &PlannedJoin<'a>,
    row: &BoundRow<'a>,
    visit: &mut dyn FnMut(RelationalReadRow) -> Result<bool>,
) -> Result<bool> {
    let table = &planned.join.table.name;
    match &planned.access {
        RelationalJoinAccess::PrimaryKey(columns) => {
            let Some(key) = bound_join_key(row, planned.schema, columns)? else {
                return Ok(true);
            };
            match row_runtime.read_point(table, &key)? {
                Some(row) => visit(row),
                None => Ok(true),
            }
        }
        RelationalJoinAccess::Index { name, columns } => {
            let Some(prefix) = bound_join_key(row, planned.schema, columns)? else {
                return Ok(true);
            };
            index_runtime.visit_prefix(state, table, name, &prefix, |key| {
                match row_runtime.read_point(table, key)? {
                    Some(row) => visit(row),
                    None => Err(HawDBError::StorageIntegrity(format!(
                        "relational index {name} on table {table} points to missing row {key:?}"
                    ))),
                }
            })
        }
        RelationalJoinAccess::FullScan => row_runtime.visit_all(table, visit),
    }
}

pub(super) fn visit_base_entries<'a>(
    state: &'a RelationalState,
    index_runtime: &RelationalIndexRuntime<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    row_runtime: &RelationalRowRuntime<'a>,
    table: &str,
    access: &RelationalBaseAccess,
    descriptor: Option<&RelationalAccessPathDescriptor>,
    visit: &mut dyn FnMut(RelationalRowSource<'a>) -> Result<bool>,
) -> Result<bool> {
    match access {
        RelationalBaseAccess::PrimaryKey(key) => match row_runtime.read_point_source(table, key)? {
            Some(source) => visit(source),
            None => Ok(true),
        },
        RelationalBaseAccess::PrimaryKeyIn(keys) => {
            if keys.is_empty() {
                return Ok(true);
            }
            let mut sorted_key_ids = Vec::with_capacity(keys.len().min(IN_LIST_ROW_BATCH_SIZE));
            for chunk in keys.chunks(IN_LIST_ROW_BATCH_SIZE) {
                sorted_key_ids.clear();
                sorted_key_ids.extend(0..chunk.len());
                sorted_key_ids.sort_unstable_by(|&a, &b| chunk[a].cmp(&chunk[b]));
                let rows = row_runtime.read_points_sources(table, chunk, &sorted_key_ids)?;
                for source in rows {
                    if let Some(source) = source
                        && !visit(source)?
                    {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        }
        RelationalBaseAccess::PrimaryKeyRange(range) => {
            row_runtime.visit_primary_key_range_source(table, range, visit)
        }
        RelationalBaseAccess::Index { name, scan } => {
            let covered_columns = descriptor
                .filter(|descriptor| descriptor.covering)
                .map(|descriptor| descriptor.index_columns.as_slice());
            index_runtime.visit_range_entries(state, table, name, scan, |index_key, key| {
                let source = match covered_columns {
                    Some(index_columns) => row_runtime
                        .read_index_covered(table, name, index_columns, index_key, key)?
                        .map(RelationalRowSource::Owned),
                    None => row_runtime.read_point_source(table, key)?,
                };
                match source {
                    Some(source) => visit(source),
                    None => Err(HawDBError::StorageIntegrity(format!(
                        "relational index {name} on table {table} points to missing or non-coverable row {key:?}"
                    ))),
                }
            })
        }
        RelationalBaseAccess::IndexIn { name, prefixes } => {
            if prefixes.is_empty() {
                return Ok(true);
            }
            let covered_columns = descriptor
                .filter(|descriptor| descriptor.covering)
                .map(|descriptor| descriptor.index_columns.as_slice());
            if let Some(index_columns) = covered_columns {
                return index_runtime.visit_prefix_entries_many(
                    state,
                    table,
                    name,
                    prefixes,
                    |_, index_key, key| {
                        let Some(row) = row_runtime.read_index_covered(
                            table,
                            name,
                            index_columns,
                            index_key,
                            key,
                        )?
                        else {
                            return Err(HawDBError::StorageIntegrity(format!(
                                "relational index {name} on table {table} points to missing or non-coverable row {key:?}"
                            )));
                        };
                        visit(RelationalRowSource::Owned(row))
                    },
                );
            }
            let mut batch_pks: Vec<RelationalKey> = Vec::with_capacity(IN_LIST_ROW_BATCH_SIZE);
            let mut batch_len = 0usize;
            let mut sorted_key_ids = Vec::with_capacity(IN_LIST_ROW_BATCH_SIZE);
            let mut stopped = false;
            let flush_batch = |pks: &[RelationalKey],
                               sorted_key_ids: &mut Vec<usize>,
                               visit: &mut dyn FnMut(RelationalRowSource<'a>) -> Result<bool>|
             -> Result<bool> {
                if pks.is_empty() {
                    return Ok(true);
                }
                sorted_key_ids.clear();
                sorted_key_ids.extend(0..pks.len());
                sorted_key_ids.sort_unstable_by(|&a, &b| pks[a].cmp(&pks[b]));
                let rows = row_runtime.read_points_sources(table, pks, sorted_key_ids)?;
                for (index, source) in rows.into_iter().enumerate() {
                    let Some(source) = source else {
                        let pk = &pks[index];
                        return Err(HawDBError::StorageIntegrity(format!(
                            "relational index {name} on table {table} points to missing or non-coverable row {pk:?}"
                        )));
                    };
                    if !visit(source)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            };
            let fully_consumed = index_runtime.visit_prefix_entries_many(
                state,
                table,
                name,
                prefixes,
                |_, _, key| {
                    // Reuse pooled key Vec buffers across batches to avoid
                    // reallocating one Vec<RelationalValue> per matched row.
                    if let Some(slot) = batch_pks.get_mut(batch_len) {
                        slot.0.clone_from(&key.0);
                    } else {
                        batch_pks.push(key.clone());
                    }
                    batch_len += 1;
                    if batch_len >= IN_LIST_ROW_BATCH_SIZE {
                        let keep_going =
                            flush_batch(&batch_pks[..batch_len], &mut sorted_key_ids, visit)?;
                        batch_len = 0;
                        if !keep_going {
                            stopped = true;
                            return Ok(false);
                        }
                    }
                    Ok(true)
                },
            )?;
            if stopped {
                return Ok(false);
            }
            if !flush_batch(&batch_pks[..batch_len], &mut sorted_key_ids, visit)? {
                return Ok(false);
            }
            Ok(fully_consumed)
        }
        RelationalBaseAccess::FullScan => row_runtime.visit_all_source(table, visit),
    }
}

#[cfg(test)]
mod partial_index_tests {
    use super::*;
    use hawdb_storage::relational::{
        RelationalColumnSchema, RelationalComparisonOp, RelationalScalarType,
    };

    fn schema() -> RelationalTableSchema {
        RelationalTableSchema {
            name: "items".into(),
            columns: vec![
                RelationalColumnSchema {
                    name: "tenant_id".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "active".into(),
                    scalar_type: RelationalScalarType::Boolean,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "deleted_at".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["tenant_id".into()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
            materialized_view: None,
        }
    }

    fn selection(sql: &str) -> SqlPredicate {
        let statement = hawdb_sql::parse_postgres_sql(sql).expect("query syntax");
        let hawdb_sql::SqlStatement::Select(select) = statement else {
            panic!("expected SELECT");
        };
        select.selection.expect("WHERE predicate")
    }

    #[test]
    fn planner_requires_a_conservative_partial_index_implication_proof() {
        let predicate = RelationalPredicate::And(
            Box::new(RelationalPredicate::Compare {
                column: "active".into(),
                op: RelationalComparisonOp::Eq,
                value: RelationalValue::Boolean(true),
            }),
            Box::new(RelationalPredicate::IsNull {
                column: "deleted_at".into(),
                negated: false,
            }),
        );
        let schema = schema();
        let matching = selection(
            "SELECT tenant_id FROM items AS i WHERE i.tenant_id = 7 AND i.active = TRUE AND i.deleted_at IS NULL",
        );
        assert!(partial_index_predicate_is_implied(
            Some(&predicate),
            Some(&matching),
            &[],
            &schema,
            "items",
            "i",
        ));

        let missing =
            selection("SELECT tenant_id FROM items AS i WHERE i.tenant_id = 7 AND i.active = TRUE");
        assert!(!partial_index_predicate_is_implied(
            Some(&predicate),
            Some(&missing),
            &[],
            &schema,
            "items",
            "i",
        ));

        let merely_related = selection(
            "SELECT tenant_id FROM items AS i WHERE i.tenant_id = 7 AND i.active = TRUE AND i.deleted_at <= 10",
        );
        assert!(!partial_index_predicate_is_implied(
            Some(&predicate),
            Some(&merely_related),
            &[],
            &schema,
            "items",
            "i",
        ));
    }

    #[test]
    fn contradictory_secondary_index_eq_and_in_does_not_collide() {
        let mut state = RelationalState::default();
        let ddl = crate::compile_relational_statement_sql(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT)",
            &[],
            &state,
        )
        .unwrap();
        state = state
            .stage_transaction(ddl, Default::default(), Default::default())
            .unwrap();
        let idx =
            crate::compile_relational_statement_sql("CREATE INDEX idx_a ON t (a)", &[], &state)
                .unwrap();
        state = state
            .stage_transaction(idx, Default::default(), Default::default())
            .unwrap();
        for (id, a) in [(1, 1), (2, 2), (3, 3)] {
            let ins = crate::compile_relational_statement_sql(
                &format!("INSERT INTO t VALUES ({id}, {a})"),
                &[],
                &state,
            )
            .unwrap();
            state = state
                .stage_transaction(ins, Default::default(), Default::default())
                .unwrap();
        }
        let prepared =
            hawdb_sql::prepare_postgres_sql("SELECT id FROM t WHERE a = 1 AND a IN (2, 3)")
                .unwrap();
        let hawdb_sql::SqlStatement::Select(select) = prepared.statement else {
            panic!("expected SELECT");
        };
        let schema = state.table_schema("t").unwrap();
        let fields =
            crate::field_plan::plan_relational_execution_field_plan(&select, &state, false)
                .unwrap();
        let selected = choose_base_access(RelationalBaseAccessPlanning {
            cost_context: hawdb_optimizer::RelationalAccessCostContext::default(),
            index_read_mode: crate::index_runtime::RelationalIndexReadMode::<
                crate::RelationalMaterializedReader,
            >::Materialized,
            index_runtime: None,
            fields: &fields,
            predicate: select.selection.as_ref(),
            order_by: &select.order_by,
            prefer_ordered_access: false,
            parameters: &[],
            state: &state,
            schema,
            table: "t",
            qualifier: "t",
            cardinality_limit: usize::MAX,
            projection: RelationalProjectionAccessPlanning::default(),
        })
        .unwrap();
        // Contradictory equality + IN on non-unique secondary index must never panic or mismatch.
        assert_eq!(selected.descriptor.kind, RelationalAccessPathKind::Index);
        assert_eq!(selected.descriptor.name, "idx_a");
    }

    #[test]
    fn index_selector_matches_owned_selector_for_duplicate_and_range_descriptors() {
        let base = |name: &str, range: Option<hawdb_optimizer::RelationalRangeAccess>| {
            RelationalAccessPathDescriptor {
                kind: RelationalAccessPathKind::Index,
                name: name.to_string(),
                index_columns: vec!["a".to_string(), "b".to_string()],
                access_columns: BTreeSet::from(["a".to_string()]),
                equality_prefix_len: 1,
                order_prefix_len: 0,
                exclusive_range: false,
                range,
                reverse_order: false,
                unique_point: false,
                covering: false,
                requires_row_fetch: true,
                estimated_rows: 1,
            }
        };
        let range_desc = base(
            "idx_a",
            Some(hawdb_optimizer::RelationalRangeAccess {
                column: "b".to_string(),
                lower_inclusive: Some(true),
                upper_inclusive: Some(false),
                empty: false,
            }),
        );
        let candidates = vec![base("idx_a", None), base("idx_a", None), range_desc.clone()];
        let ctx = hawdb_optimizer::RelationalAccessCostContext::default();
        let owned = select_relational_access_path_with_context(candidates.clone(), ctx)
            .unwrap()
            .unwrap();
        let idx =
            hawdb_optimizer::select_relational_access_path_index_with_context(&candidates, ctx)
                .unwrap()
                .unwrap();
        assert_eq!(candidates[idx], owned);
        assert_eq!(idx, 2);
        assert_eq!(candidates[idx].range, range_desc.range);
    }

    #[test]
    fn inline_conjunctive_equalities_preserves_order_and_promotes_past_four() {
        let cols: Vec<SqlColumnRef> = (0..6)
            .map(|i| SqlColumnRef {
                qualifier: None,
                name: format!("c{i}"),
            })
            .collect();
        let vals: Vec<hawdb_sql::SqlValue> = (0..6).map(hawdb_sql::SqlValue::Parameter).collect();
        let mut eqs = InlineConjunctiveEqualities::new();
        assert_eq!(eqs.len(), 0);
        assert!(eqs.as_slice().is_empty());
        assert!(matches!(eqs, InlineConjunctiveEqualities::Empty));

        for i in 0..INLINE_EQUALITIES {
            eqs.push(&cols[i], &vals[i]);
            assert_eq!(eqs.len(), i + 1);
            assert!(matches!(eqs, InlineConjunctiveEqualities::Inline { .. }));
        }
        eqs.push(&cols[4], &vals[4]);
        assert_eq!(eqs.len(), 5);
        assert!(matches!(eqs, InlineConjunctiveEqualities::Heap(_)));
        eqs.push(&cols[5], &vals[5]);
        assert_eq!(eqs.len(), 6);
        let names: Vec<&str> = eqs
            .as_slice()
            .iter()
            .map(|(c, _)| c.name.as_str())
            .collect();
        assert_eq!(names, vec!["c0", "c1", "c2", "c3", "c4", "c5"]);
    }

    #[test]
    fn visit_base_entries_uses_borrowed_lookups_and_reuses_batch_key_slots() {
        use hawdb_storage::relational::{
            RelationalIndexReadLimits, RelationalMutationLimits, RelationalOverflowConfig,
            RelationalRowPageSnapshotReadLimits,
        };

        let big = "overflow-".repeat(2048);
        let mut state = RelationalState::default();
        let mut sqls = vec![
            "CREATE TABLE acc_test (id BIGINT PRIMARY KEY, cat TEXT, val BIGINT, body TEXT)"
                .to_string(),
            "CREATE INDEX idx_acc_cat ON acc_test (cat)".to_string(),
        ];
        for id in 0..150i64 {
            let cat = if id < 140 { "hot" } else { "warm" };
            let body = if id == 77 {
                big.clone()
            } else {
                format!("b{id}")
            };
            sqls.push(format!(
                "INSERT INTO acc_test (id, cat, val, body) VALUES ({id}, '{cat}', {}, '{body}')",
                id * 10
            ));
        }
        for sql in &sqls {
            let tx = crate::compile_relational_statement_sql(sql, &[], &state)
                .unwrap_or_else(|e| panic!("compile '{sql}': {e}"));
            state = state
                .stage_transaction(
                    tx,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .unwrap_or_else(|e| panic!("apply '{sql}': {e}"));
        }

        let task = hawdb_core::RuntimeTaskContext::default();
        let make_runtime = || {
            let hawdb_sql::SqlStatement::Select(select) =
                hawdb_sql::prepare_postgres_sql("SELECT id, val, body FROM acc_test")
                    .unwrap()
                    .statement
            else {
                panic!("expected SELECT");
            };
            let field_plan =
                crate::field_plan::plan_relational_field_plan(&select, &state).unwrap();
            let index_runtime =
                RelationalIndexRuntime::new(
                    crate::index_runtime::RelationalIndexReadMode::<
                        crate::RelationalMaterializedReader,
                    >::Materialized,
                    RelationalIndexReadLimits::default(),
                );
            let row_runtime = RelationalRowRuntime::new(
                &state,
                None,
                None,
                field_plan,
                RelationalRowPageSnapshotReadLimits::default(),
                hawdb_storage::relational::RelationalHydrationBudget::default(),
                &task,
            );
            (index_runtime, row_runtime)
        };

        // 1. PrimaryKey point lookup: BorrowedMemory for normal, Owned for overflow.
        let (index_runtime, row_runtime) = make_runtime();
        let mut seen = Vec::new();
        assert!(visit_base_entries(
            &state,
            &index_runtime,
            &row_runtime,
            "acc_test",
            &RelationalBaseAccess::PrimaryKey(RelationalKey(vec![RelationalValue::BigInt(5)])),
            None,
            &mut |source| {
                assert!(source.is_borrowed_memory());
                seen.push(source.value(0)?.clone());
                Ok(true)
            },
        )
        .unwrap());
        assert_eq!(seen, vec![RelationalValue::BigInt(5)]);

        let mut ovf_borrowed = true;
        assert!(visit_base_entries(
            &state,
            &index_runtime,
            &row_runtime,
            "acc_test",
            &RelationalBaseAccess::PrimaryKey(RelationalKey(vec![RelationalValue::BigInt(77)])),
            None,
            &mut |source| {
                ovf_borrowed = source.is_borrowed_memory();
                assert_eq!(source.value(3)?, &RelationalValue::Text(big.clone()));
                Ok(true)
            },
        )
        .unwrap());
        assert!(!ovf_borrowed);

        // 2. PrimaryKeyIn (>64 keys, with duplicates and a missing key) preserves exact input order.
        let (index_runtime, row_runtime) = make_runtime();
        let mut keys: Vec<RelationalKey> = (0..70i64)
            .rev()
            .map(|id| RelationalKey(vec![RelationalValue::BigInt(id)]))
            .collect();
        keys.push(RelationalKey(vec![RelationalValue::BigInt(999)]));
        keys.push(RelationalKey(vec![RelationalValue::BigInt(5)]));
        let mut in_ids = Vec::new();
        assert!(visit_base_entries(
            &state,
            &index_runtime,
            &row_runtime,
            "acc_test",
            &RelationalBaseAccess::PrimaryKeyIn(keys),
            None,
            &mut |source| {
                assert!(source.is_borrowed_memory());
                let RelationalValue::BigInt(id) = source.value(0)? else {
                    panic!("expected BIGINT id");
                };
                in_ids.push(*id);
                Ok(true)
            },
        )
        .unwrap());
        let mut expected_in: Vec<i64> = (0..70i64).rev().collect();
        expected_in.push(5);
        assert_eq!(in_ids, expected_in);

        // 3. IndexIn spanning 3 batches (140 rows / 64 batch size) reuses batch_pks slots.
        let (index_runtime, row_runtime) = make_runtime();
        let mut idx_ids = Vec::new();
        let mut idx_borrowed = 0usize;
        let mut idx_owned = 0usize;
        assert!(visit_base_entries(
            &state,
            &index_runtime,
            &row_runtime,
            "acc_test",
            &RelationalBaseAccess::IndexIn {
                name: "idx_acc_cat".to_string(),
                prefixes: vec![RelationalKey(vec![RelationalValue::Text("hot".into())])],
            },
            None,
            &mut |source| {
                if source.is_borrowed_memory() {
                    idx_borrowed += 1;
                } else {
                    idx_owned += 1;
                }
                let RelationalValue::BigInt(id) = source.value(0)? else {
                    panic!("expected BIGINT id");
                };
                idx_ids.push(*id);
                Ok(true)
            },
        )
        .unwrap());
        idx_ids.sort_unstable();
        assert_eq!(idx_ids, (0..140i64).collect::<Vec<_>>());
        assert_eq!(idx_borrowed, 139);
        assert_eq!(idx_owned, 1);

        // 4. Index range scan emits BorrowedMemory for non-overflow rows.
        let (index_runtime, row_runtime) = make_runtime();
        let mut range_ids = Vec::new();
        assert!(visit_base_entries(
            &state,
            &index_runtime,
            &row_runtime,
            "acc_test",
            &RelationalBaseAccess::Index {
                name: "idx_acc_cat".to_string(),
                scan: hawdb_storage::relational::RelationalIndexRangeScan {
                    prefix: RelationalKey(vec![RelationalValue::Text("warm".into())]),
                    bounds: None,
                    exclusive_bound: None,
                    direction: hawdb_storage::relational::RelationalIndexScanDirection::Forward,
                },
            },
            None,
            &mut |source| {
                assert!(source.is_borrowed_memory());
                let RelationalValue::BigInt(id) = source.value(0)? else {
                    panic!("expected BIGINT id");
                };
                range_ids.push(*id);
                Ok(true)
            },
        )
        .unwrap());
        range_ids.sort_unstable();
        assert_eq!(range_ids, (140..150i64).collect::<Vec<_>>());
    }
}
