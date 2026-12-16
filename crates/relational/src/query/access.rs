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
    canonical_keyset_values_with_range, collect_conjunctive_equalities,
    predicate_is_covered_by_equalities, predicate_is_covered_by_range,
};

use super::{
    bind_sql_value, relational_unique_index_name, resolve_column,
    select_relational_access_path_with_context, value_to_relational_as, BTreeMap, BTreeSet,
    BoundRow, HawDBError, PlannedJoin, RelationalAccessCandidate, RelationalAccessPathDescriptor,
    RelationalAccessPathKind, RelationalBaseAccess, RelationalIndexRangeScan,
    RelationalIndexReadMode, RelationalIndexRuntime, RelationalIndexScanDirection,
    RelationalJoinAccess, RelationalJoinAccessCandidate, RelationalKey, RelationalReadRow,
    RelationalRowReadMode, RelationalRowRuntime, RelationalState, RelationalTableSchema,
    RelationalValue, Result, SqlColumnRef, SqlNullOrder, SqlOrderDirection, SqlPredicate, Value,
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
    let mut equalities = Vec::new();
    if let Some(predicate) = predicate {
        collect_conjunctive_equalities(predicate, &mut equalities);
    }
    let mut bound = BTreeMap::<String, RelationalValue>::new();
    for (column, value) in equalities {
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
        match bound.entry(column.name.clone()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(value);
            }
            std::collections::btree_map::Entry::Occupied(entry) if entry.get() == &value => {}
            std::collections::btree_map::Entry::Occupied(_) => {
                // The residual predicate will reject the contradictory equality.
            }
        }
    }

    let row_count = projection
        .row_count_override
        .unwrap_or_else(|| state.row_count(table));
    let mut candidates = vec![RelationalAccessCandidate {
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
            estimated_rows: row_count.min(cardinality_limit).max(1),
        },
        access: RelationalBaseAccess::FullScan,
    }];

    if !projection.force_full_scan {
        if let Some(key) = complete_key(&schema.primary_key, &bound) {
            let estimated_rows = 1;
            candidates.push(RelationalAccessCandidate {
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
                    estimated_rows,
                },
                access: RelationalBaseAccess::PrimaryKey(key),
            });
        } else if let Some(candidate) = range::primary_key_range_candidate(&planning, &bound)? {
            candidates.push(candidate);
        }
        for (ordinal, columns) in schema.unique_constraints.iter().enumerate() {
            if let Some(candidate) = index_access_candidate(
                &planning,
                relational_unique_index_name(ordinal),
                columns,
                true,
                &bound,
            )? {
                candidates.push(candidate);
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
                candidates.push(candidate);
            }
        }
    }

    // Coverage must participate in costing before skyline pruning and selection.
    for candidate in &mut candidates {
        fields.apply_access_coverage(&mut candidate.descriptor, table, schema)?;
    }
    let ordered_candidates = candidates
        .iter()
        .filter(|candidate| {
            prefer_ordered_access
                && !order_by.is_empty()
                && candidate.descriptor.order_prefix_len == order_by.len()
                && predicate_is_covered_by_access(
                    predicate,
                    &candidate.descriptor,
                    order_by,
                    table,
                    qualifier,
                )
        })
        .map(|candidate| candidate.descriptor.clone())
        .collect::<Vec<_>>();
    let descriptors = if ordered_candidates.is_empty() {
        candidates
            .iter()
            .map(|candidate| candidate.descriptor.clone())
            .collect()
    } else {
        ordered_candidates
    };
    let selected = select_relational_access_path_with_context(descriptors, planning.cost_context)
        .map_err(|error| HawDBError::Execution(format!("invalid relational access path: {error}")))?
        .expect("full scan is always an access-path candidate");
    let position = candidates
        .iter()
        .position(|candidate| candidate.descriptor == selected)
        .expect("selected relational access path came from the candidate set");
    Ok(candidates.swap_remove(position))
}

pub(super) fn complete_key(
    columns: &[String],
    bound: &BTreeMap<String, RelationalValue>,
) -> Option<RelationalKey> {
    if columns.is_empty() {
        return None;
    }
    columns
        .iter()
        .map(|column| bound.get(column).cloned())
        .collect::<Option<Vec<_>>>()
        .map(RelationalKey)
}

pub(super) fn index_access_candidate(
    planning: &RelationalBaseAccessPlanning<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    name: String,
    columns: &[String],
    unique: bool,
    bound: &BTreeMap<String, RelationalValue>,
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
    let prefix = columns
        .iter()
        .map_while(|column| bound.get(column).cloned())
        .collect::<Vec<_>>();
    let prefix_len = prefix.len();
    let key = RelationalKey(prefix);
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
    visit: &mut dyn FnMut(RelationalReadRow) -> Result<bool>,
) -> Result<bool> {
    match access {
        RelationalBaseAccess::PrimaryKey(key) => match row_runtime.read_point(table, key)? {
            Some(row) => visit(row),
            None => Ok(true),
        },
        RelationalBaseAccess::PrimaryKeyRange(range) => {
            row_runtime.visit_primary_key_range(table, range, visit)
        }
        RelationalBaseAccess::Index { name, scan } => {
            let covered_columns = descriptor
                .filter(|descriptor| descriptor.covering)
                .map(|descriptor| descriptor.index_columns.as_slice());
            index_runtime.visit_range_entries(state, table, name, scan, |index_key, key| {
                let row = match covered_columns {
                    Some(index_columns) => row_runtime
                        .read_index_covered(table, name, index_columns, index_key, key)?,
                    None => row_runtime.read_point(table, key)?,
                };
                match row {
                    Some(row) => visit(row),
                    None => Err(HawDBError::StorageIntegrity(format!(
                        "relational index {name} on table {table} points to missing or non-coverable row {key:?}"
                    ))),
                }
            })
        }
        RelationalBaseAccess::FullScan => row_runtime.visit_all(table, visit),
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
}
