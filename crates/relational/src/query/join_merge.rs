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

use std::cmp::Ordering;

use hawdb_storage::relational::{RelationalScalarType, RelationalValue};

use super::expression::resolve_column;
use super::{
    bound_row_resident_bytes, predicate_truth, visit_prepared_physical_join_plan_node, Binding,
    BoundRow, HawDBError, OperatorMemoryTracker, QueryMemoryClass, RelationalEquiJoinKeys,
    RelationalOperatorId, RelationalPhysicalJoinNode, RelationalPhysicalOutputSchema,
    RelationalPhysicalRelation, RelationalTableSchema, Result, SqlColumnRef, SqlPredicate,
};

enum CoercedJoinValue<'a> {
    Borrowed(&'a RelationalValue),
    Owned(RelationalValue),
}

impl CoercedJoinValue<'_> {
    #[inline]
    fn as_ref(&self) -> &RelationalValue {
        match self {
            Self::Borrowed(value) => value,
            Self::Owned(value) => value,
        }
    }

    #[inline]
    fn into_owned(self) -> RelationalValue {
        match self {
            Self::Borrowed(value) => value.clone(),
            Self::Owned(value) => value,
        }
    }
}

/// Reuses heap buffers for variable-length scalar values when tracking the
/// previous left merge-join key across rows.
#[inline]
fn assign_relational_value(slot: &mut RelationalValue, source: &RelationalValue) {
    match (slot, source) {
        (RelationalValue::Text(dst), RelationalValue::Text(src)) => dst.clone_from(src),
        (RelationalValue::Bytea(dst), RelationalValue::Bytea(src)) => dst.clone_from(src),
        (dst, src) => *dst = src.clone(),
    }
}

#[inline]
fn relation_binding<'r, 'a>(
    row: &'r BoundRow<'a>,
    relation: &RelationalPhysicalRelation,
) -> Result<&'r Binding<'a>> {
    row.bindings
        .iter()
        .find(|binding| binding.binding() == relation.binding)
        .ok_or_else(|| {
            HawDBError::Execution(format!(
                "equi-join relation {} is missing from its row",
                relation.qualifier
            ))
        })
}

fn resolve_right_key_positions(
    schema: &RelationalTableSchema,
    keys: &RelationalEquiJoinKeys,
) -> Vec<Option<usize>> {
    keys.columns
        .iter()
        .map(|(column, _)| schema.column_position(column))
        .collect()
}

struct LeftJoinKeyColumn<'a> {
    join_column: &'a str,
    outer_column: &'a SqlColumnRef,
    left_position: Option<usize>,
    right_position: Option<usize>,
}

fn resolve_left_join_columns<'a>(
    left_schema: Option<&RelationalTableSchema>,
    left_relation: &RelationalPhysicalRelation,
    right_schema: &RelationalTableSchema,
    keys: &'a RelationalEquiJoinKeys,
) -> Vec<LeftJoinKeyColumn<'a>> {
    keys.columns
        .iter()
        .map(|(join_column, outer_column)| {
            let qualifier_matches = outer_column.qualifier.as_deref().is_none_or(|qualifier| {
                qualifier == left_relation.qualifier || qualifier == left_relation.table
            });
            let left_position = if qualifier_matches {
                left_schema.and_then(|schema| schema.column_position(&outer_column.name))
            } else {
                None
            };
            LeftJoinKeyColumn {
                join_column: join_column.as_str(),
                outer_column,
                left_position,
                right_position: right_schema.column_position(join_column),
            }
        })
        .collect()
}

/// Validates that a right-side row has all join-key columns and returns
/// `Ok(false)` when any key column is `NULL`.
#[inline]
fn validate_right_row_non_null(
    binding: &Binding<'_>,
    relation: &RelationalPhysicalRelation,
    keys: &RelationalEquiJoinKeys,
    positions: &[Option<usize>],
) -> Result<bool> {
    for ((column, _), position) in keys.columns.iter().zip(positions.iter().copied()) {
        let position = position.ok_or_else(|| {
            HawDBError::Semantic(format!(
                "equi-join relation {} has no column {column}",
                relation.table
            ))
        })?;
        if matches!(binding.value(position)?, RelationalValue::Null) {
            return Ok(false);
        }
    }
    Ok(true)
}

#[inline]
fn cmp_right_bindings(
    left: &Binding<'_>,
    right: &Binding<'_>,
    keys: &RelationalEquiJoinKeys,
    positions: &[Option<usize>],
) -> Result<Ordering> {
    for ((column, _), position) in keys.columns.iter().zip(positions.iter().copied()) {
        let position = position.ok_or_else(|| {
            HawDBError::Semantic(format!(
                "equi-join relation {} has no column {column}",
                left.table()
            ))
        })?;
        let ordering = left.value(position)?.cmp(right.value(position)?);
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }
    Ok(Ordering::Equal)
}

#[inline]
fn read_left_key_value<'r>(
    row: &'r BoundRow<'_>,
    right_schema: &RelationalTableSchema,
    spec: &LeftJoinKeyColumn<'_>,
) -> Result<Option<CoercedJoinValue<'r>>> {
    let raw = match (row.bindings.len(), spec.left_position) {
        (1, Some(position)) => row.bindings[0].value(position)?,
        _ => resolve_column(row, spec.outer_column)?,
    };
    if matches!(raw, RelationalValue::Null) {
        return Ok(None);
    }
    let position = spec.right_position.ok_or_else(|| {
        HawDBError::Semantic(format!(
            "relational join table {} has no column {}",
            right_schema.name, spec.join_column
        ))
    })?;
    let target_type = right_schema.columns[position].scalar_type;
    let coerced = match (target_type, raw) {
        (RelationalScalarType::Decimal(_), RelationalValue::BigInt(value)) => {
            CoercedJoinValue::Owned(RelationalValue::Decimal((*value).into()))
        }
        (RelationalScalarType::BigInt, RelationalValue::Decimal(value)) => {
            // A fractional or out-of-range Decimal cannot equal any BIGINT
            // index key. Assignment rounding must never affect a join.
            let Ok(value) = value.to_i64() else {
                return Ok(None);
            };
            CoercedJoinValue::Owned(RelationalValue::BigInt(value))
        }
        (_, value) => CoercedJoinValue::Borrowed(value),
    };
    if !target_type.same_value_domain(coerced.as_ref().scalar_type()) {
        return Err(HawDBError::Semantic(format!(
            "relational join comparison on {} has an incompatible scalar type",
            spec.join_column
        )));
    }
    Ok(Some(coerced))
}

#[inline]
fn cmp_right_row_to_single_key(
    right_row: &BoundRow<'_>,
    right_relation: &RelationalPhysicalRelation,
    right_position: usize,
    left_key: &RelationalValue,
) -> Result<Ordering> {
    let binding = relation_binding(right_row, right_relation)?;
    Ok(binding.value(right_position)?.cmp(left_key))
}

#[inline]
fn cmp_right_row_to_multi_key(
    right_row: &BoundRow<'_>,
    right_relation: &RelationalPhysicalRelation,
    keys: &RelationalEquiJoinKeys,
    positions: &[Option<usize>],
    left_key: &[RelationalValue],
) -> Result<Ordering> {
    let binding = relation_binding(right_row, right_relation)?;
    for (((column, _), position), left_value) in keys
        .columns
        .iter()
        .zip(positions.iter().copied())
        .zip(left_key.iter())
    {
        let position = position.ok_or_else(|| {
            HawDBError::Semantic(format!(
                "equi-join relation {} has no column {column}",
                right_relation.table
            ))
        })?;
        let ordering = binding.value(position)?.cmp(left_value);
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }
    Ok(Ordering::Equal)
}

pub(super) struct IndexMergeJoinSpec<'a, 'b> {
    pub(super) operator_id: RelationalOperatorId,
    pub(super) predicates: &'b [SqlPredicate],
    pub(super) equi_join_keys: &'b RelationalEquiJoinKeys,
    pub(super) left: &'a RelationalPhysicalJoinNode,
    pub(super) right: &'a RelationalPhysicalJoinNode,
    pub(super) output_schema: &'b RelationalPhysicalOutputSchema,
}

pub(super) fn visit_index_merge_join<'a>(
    spec: IndexMergeJoinSpec<'a, '_>,
    outer: Option<&BoundRow<'a>>,
    context: super::PhysicalJoinTreeContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
    let IndexMergeJoinSpec {
        operator_id,
        predicates,
        equi_join_keys,
        left,
        right,
        output_schema,
    } = spec;
    let super::PhysicalJoinTreeContext {
        parameters,
        state,
        execution,
        pipeline,
        ..
    } = context;
    if outer.is_some() {
        return Err(HawDBError::Execution(
            "merge join cannot run below a probe input".to_string(),
        ));
    }
    let (
        RelationalPhysicalJoinNode::Relation(left_relation),
        RelationalPhysicalJoinNode::Relation(right_relation),
    ) = (left, right)
    else {
        return Err(HawDBError::Execution(
            "merge join requires two relation inputs".to_string(),
        ));
    };
    let right_schema = state.table_schema(&right_relation.table).ok_or_else(|| {
        HawDBError::Semantic(format!("unknown relational table {}", right_relation.table))
    })?;
    let left_schema = state.table_schema(&left_relation.table);
    let right_key_positions = resolve_right_key_positions(right_schema, equi_join_keys);
    let left_key_columns =
        resolve_left_join_columns(left_schema, left_relation, right_schema, equi_join_keys);

    let mut right_rows: Vec<BoundRow<'a>> = Vec::new();
    let mut right_tracker = OperatorMemoryTracker::with_account(
        execution.memory.blocking_operator_bytes,
        execution.memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "RelationalMergeJoinRightInput",
            execution.memory.blocking_operator_bytes,
        ),
    );
    visit_prepared_physical_join_plan_node(right, None, context, &mut |row| {
        let binding = relation_binding(&row, right_relation)?;
        if !validate_right_row_non_null(
            binding,
            right_relation,
            equi_join_keys,
            &right_key_positions,
        )? {
            return Ok(true);
        }
        if let Some(previous_row) = right_rows.last() {
            let previous_binding = relation_binding(previous_row, right_relation)?;
            if cmp_right_bindings(
                binding,
                previous_binding,
                equi_join_keys,
                &right_key_positions,
            )? == Ordering::Less
            {
                return Err(HawDBError::Execution(
                    "merge join right input violates its declared key order".to_string(),
                ));
            }
        }
        let bytes =
            bound_row_resident_bytes(&row).saturating_add(std::mem::size_of::<BoundRow<'_>>());
        if right_tracker.would_exceed(bytes) {
            return Err(HawDBError::Execution(format!(
                "RelationalMergeJoinRightInput state exceeds blocking_operator_bytes {}",
                execution.memory.blocking_operator_bytes
            )));
        }
        right_tracker.try_charge(bytes)?;
        right_rows.push(row);
        Ok(true)
    })?;
    execution
        .reports
        .borrow_mut()
        .push(hawdb_executor::blocking::in_memory_report(
            "RelationalMergeJoinRightInput",
            &right_tracker,
            right_tracker.peak_bytes,
            right_rows.len(),
            execution.memory,
        ));

    let single_key_spec = (left_key_columns.len() == 1).then_some(&left_key_columns[0]);
    let mut prev_left_single: Option<RelationalValue> = None;
    let mut prev_left_multi: Vec<RelationalValue> = Vec::new();
    let mut cur_left_multi: Vec<RelationalValue> = Vec::new();
    let mut has_prev_left_multi = false;
    let mut active_right_range = 0..0;
    let mut right_cursor = 0usize;

    visit_prepared_physical_join_plan_node(left, None, context, &mut |left_row| {
        pipeline.borrow_mut().account_candidate_work()?;
        if let Some(spec) = single_key_spec {
            let Some(left_value) = read_left_key_value(&left_row, right_schema, spec)? else {
                return Ok(true);
            };
            let ordering = prev_left_single
                .as_ref()
                .map(|previous| left_value.as_ref().cmp(previous));
            if ordering == Some(Ordering::Less) {
                return Err(HawDBError::Execution(
                    "merge join left input violates its declared key order".to_string(),
                ));
            }
            if ordering != Some(Ordering::Equal) {
                let right_pos = spec.right_position.ok_or_else(|| {
                    HawDBError::Semantic(format!(
                        "equi-join relation {} has no column {}",
                        right_relation.table, spec.join_column
                    ))
                })?;
                let left_ref = left_value.as_ref();
                while right_cursor < right_rows.len()
                    && cmp_right_row_to_single_key(
                        &right_rows[right_cursor],
                        right_relation,
                        right_pos,
                        left_ref,
                    )? == Ordering::Less
                {
                    right_cursor = right_cursor.saturating_add(1);
                }
                let start = right_cursor;
                while right_cursor < right_rows.len()
                    && cmp_right_row_to_single_key(
                        &right_rows[right_cursor],
                        right_relation,
                        right_pos,
                        left_ref,
                    )? == Ordering::Equal
                {
                    right_cursor = right_cursor.saturating_add(1);
                }
                active_right_range = start..right_cursor;
                match &mut prev_left_single {
                    Some(slot) => assign_relational_value(slot, left_ref),
                    None => prev_left_single = Some(left_value.into_owned()),
                }
            }
        } else {
            let mut idx = 0usize;
            for spec in &left_key_columns {
                let Some(value) = read_left_key_value(&left_row, right_schema, spec)? else {
                    return Ok(true);
                };
                if let Some(slot) = cur_left_multi.get_mut(idx) {
                    assign_relational_value(slot, value.as_ref());
                } else {
                    cur_left_multi.push(value.into_owned());
                }
                idx += 1;
            }
            cur_left_multi.truncate(idx);
            let ordering = has_prev_left_multi
                .then(|| cur_left_multi.as_slice().cmp(prev_left_multi.as_slice()));
            if ordering == Some(Ordering::Less) {
                return Err(HawDBError::Execution(
                    "merge join left input violates its declared key order".to_string(),
                ));
            }
            if ordering != Some(Ordering::Equal) {
                while right_cursor < right_rows.len()
                    && cmp_right_row_to_multi_key(
                        &right_rows[right_cursor],
                        right_relation,
                        equi_join_keys,
                        &right_key_positions,
                        &cur_left_multi,
                    )? == Ordering::Less
                {
                    right_cursor = right_cursor.saturating_add(1);
                }
                let start = right_cursor;
                while right_cursor < right_rows.len()
                    && cmp_right_row_to_multi_key(
                        &right_rows[right_cursor],
                        right_relation,
                        equi_join_keys,
                        &right_key_positions,
                        &cur_left_multi,
                    )? == Ordering::Equal
                {
                    right_cursor = right_cursor.saturating_add(1);
                }
                active_right_range = start..right_cursor;
                std::mem::swap(&mut prev_left_multi, &mut cur_left_multi);
                has_prev_left_multi = true;
            }
        }
        for right_row in &right_rows[active_right_range.clone()] {
            pipeline.borrow_mut().account_candidate_work()?;
            let combined = BoundRow::combine(&left_row, right_row);
            let mut predicates_match = true;
            for predicate in predicates {
                if predicate_truth(predicate, &combined, parameters)? != Some(true) {
                    predicates_match = false;
                    break;
                }
            }
            if !predicates_match {
                continue;
            }
            output_schema.ensure_matches(combined.schema_bindings())?;
            pipeline.borrow_mut().account_operator_row(operator_id)?;
            if !visit(combined)? {
                return Ok(false);
            }
        }
        Ok(true)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile_relational_statement_sql;
    use crate::index_runtime::RelationalIndexReadMode;
    use crate::physical_plan::{
        RelationalAccessCandidate, RelationalBaseAccess, RelationalPhysicalAccess,
        RelationalPhysicalJoinNode,
    };
    use crate::query::physical::RelationalExecutionAdmission;
    use crate::query::{
        execute_select, plan_relational_field_plan, prepare_relational_select, BindingMeta,
        BindingMetaTable, RelationalJoinEnumerationConfig, RelationalJoinPlanningContext,
        RelationalJoinPlanningDirective, RelationalKey, RelationalPhysicalJoinExecution,
        RelationalPhysicalJoinPlan, RelationalPipelineState, RelationalQueryLimits,
        RelationalQueryReadModes, RelationalQueryResourceContext, RelationalRowReadMode,
        RelationalSqlStageTimings, RelationalState,
    };
    use crate::row_runtime::{MemoryFieldSet, RelationalRowRuntime, RelationalRowSource};
    use hawdb_core::Value;
    use hawdb_executor::{ExecutionMemoryConfig, QueryMemoryLedger};
    use hawdb_expression::BindingId;
    use hawdb_optimizer::{
        PlanCostBreakdown, RelationalAccessPathDescriptor, RelationalAccessPathKind,
        RelationalJoinSelectivity, RelationalOperatorKind,
    };
    use hawdb_sql::SqlStatement;
    use hawdb_storage::relational::{
        RelationalHydrationBudget, RelationalIndexReadLimits, RelationalMutationLimits,
        RelationalOverflowConfig, RelationalRowPageSnapshotReadLimits,
    };
    use std::cell::RefCell;
    use std::collections::BTreeSet;
    use std::num::NonZeroUsize;

    fn full_scan_candidate() -> RelationalAccessCandidate {
        RelationalAccessCandidate {
            descriptor: RelationalAccessPathDescriptor {
                kind: RelationalAccessPathKind::FullScan,
                name: "full_scan".to_string(),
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
                estimated_rows: 0,
            },
            access: RelationalBaseAccess::FullScan,
        }
    }

    fn default_limits() -> RelationalQueryLimits {
        RelationalQueryLimits {
            max_output_rows: 128,
            max_output_payload_bytes: 256 * 1024,
            max_intermediate_rows: 256,
            max_candidate_work: 512,
            hydration: RelationalHydrationBudget::default(),
            index_read: RelationalIndexReadLimits::default(),
            row_read: RelationalRowPageSnapshotReadLimits::default(),
        }
    }

    fn apply_sql(state: RelationalState, sql: &str) -> RelationalState {
        let tx = compile_relational_statement_sql(sql, &[], &state)
            .unwrap_or_else(|error| panic!("failed to compile SQL '{sql}': {error}"));
        state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .unwrap_or_else(|error| panic!("failed to apply SQL '{sql}': {error}"))
    }

    fn run_merge_sql(state: &RelationalState, sql: &str) -> crate::query::RelationalQueryOutput {
        let prepared_sql = hawdb_sql::prepare_postgres_sql(sql).expect("valid SQL");
        let SqlStatement::Select(select) = prepared_sql.statement else {
            panic!("expected SELECT");
        };
        let limits = default_limits();
        let prepared = prepare_relational_select(
            select,
            &[],
            state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            limits,
            RelationalJoinPlanningContext::new(
                RelationalJoinEnumerationConfig::default(),
                RelationalJoinPlanningDirective::SyntaxOrder,
            ),
            RelationalSqlStageTimings::default(),
        )
        .expect("prepare merge SQL");
        let memory = ExecutionMemoryConfig::default();
        let execution = prepared
            .execution
            .admit(
                state,
                RelationalQueryReadModes::new(
                    RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                    RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
                ),
                RelationalQueryResourceContext::new(
                    RelationalJoinEnumerationConfig::default(),
                    limits,
                    &memory,
                    None,
                ),
            )
            .expect("admit merge SQL");
        let output = execute_select(&prepared, &[], execution).expect("execute merge SQL");
        assert!(
            output
                .operator_cardinality_profiles
                .iter()
                .any(|p| p.operator == RelationalOperatorKind::MergeJoin),
            "expected MergeJoin operator for '{sql}', got {:?}",
            output.operator_cardinality_profiles
        );
        output
    }

    #[test]
    fn merge_join_borrowed_keys_cover_dups_nulls_text_and_composite_keys() {
        let mut state = RelationalState::default();
        for sql in [
            "CREATE TABLE l_int (id INT PRIMARY KEY, tenant INT NOT NULL, k INT, extra INT)",
            "CREATE TABLE r_int (id INT PRIMARY KEY, k INT, extra INT)",
            "CREATE INDEX idx_l_int_k ON l_int (tenant, k)",
            "CREATE INDEX idx_r_int_k ON r_int (k)",
            "INSERT INTO l_int VALUES (1, 1, 10, 1), (2, 1, 10, 2), (3, 1, NULL, 3), (4, 1, 20, 4), (5, 2, 10, 5)",
            "INSERT INTO r_int VALUES (100, 10, 9), (101, 10, 8), (102, NULL, 7), (103, 30, 6)",
            "CREATE TABLE l_txt (id INT PRIMARY KEY, tenant INT NOT NULL, k TEXT)",
            "CREATE TABLE r_txt (id INT PRIMARY KEY, k TEXT)",
            "CREATE INDEX idx_l_txt_k ON l_txt (tenant, k)",
            "CREATE INDEX idx_r_txt_k ON r_txt (k)",
            "INSERT INTO l_txt VALUES (1, 1, 'a'), (2, 1, 'longer_key_value_012345'), (3, 1, 'longer_key_value_012345'), (4, 1, 'z'), (5, 2, 'a')",
            "INSERT INTO r_txt VALUES (10, 'a'), (11, 'longer_key_value_012345'), (12, 'longer_key_value_012345')",
            "CREATE TABLE l_cmp (id INT PRIMARY KEY, k1 INT, k2 TEXT, extra INT)",
            "CREATE TABLE r_cmp (id INT PRIMARY KEY, k1 INT, k2 TEXT, extra INT)",
            "INSERT INTO l_cmp VALUES (1, 1, 'x', 1), (2, 1, 'x', 2), (3, 1, NULL, 3), (4, NULL, 'x', 4), (5, 2, 'y', 5)",
            "INSERT INTO r_cmp VALUES (10, 1, 'x', 2), (11, 1, 'x', 9), (12, 1, NULL, 1), (13, 2, 'y', 5)",
        ] {
            state = apply_sql(state, sql);
        }

        let out_int = run_merge_sql(
            &state,
            "SELECT l.id AS lid, r.id AS rid FROM l_int AS l INNER JOIN r_int AS r ON r.k = l.k WHERE l.tenant = 1",
        );
        let pairs_int: Vec<(i64, i64)> = out_int
            .rows
            .iter()
            .map(|r| match (&r["lid"], &r["rid"]) {
                (Value::Int(a), Value::Int(b)) => (*a, *b),
                other => panic!("unexpected int pair: {other:?}"),
            })
            .collect();
        assert_eq!(pairs_int, vec![(1, 100), (1, 101), (2, 100), (2, 101)]);

        let out_txt = run_merge_sql(
            &state,
            "SELECT l.id AS lid, r.id AS rid FROM l_txt AS l INNER JOIN r_txt AS r ON r.k = l.k WHERE l.tenant = 1",
        );
        let pairs_txt: Vec<(i64, i64)> = out_txt
            .rows
            .iter()
            .map(|r| match (&r["lid"], &r["rid"]) {
                (Value::Int(a), Value::Int(b)) => (*a, *b),
                other => panic!("unexpected txt pair: {other:?}"),
            })
            .collect();
        assert_eq!(pairs_txt, vec![(1, 10), (2, 11), (2, 12), (3, 11), (3, 12)]);

        // Execute 2-column composite key merge join directly so NULLs in either
        // column, duplicate cartesian order, and residual predicate filtering
        // stay pinned independent of small-table optimizer cost thresholds.
        let left_cmp_node = RelationalPhysicalJoinNode::relation(
            BindingId::new(0),
            "l_cmp".to_string(),
            "l".to_string(),
            RelationalPhysicalAccess::Base(full_scan_candidate()),
        );
        let right_cmp_node = RelationalPhysicalJoinNode::relation(
            BindingId::new(1),
            "r_cmp".to_string(),
            "r".to_string(),
            RelationalPhysicalAccess::Base(full_scan_candidate()),
        );
        let cmp_keys = RelationalEquiJoinKeys {
            columns: vec![
                (
                    "k1".to_string(),
                    SqlColumnRef {
                        qualifier: Some("l".to_string()),
                        name: "k1".to_string(),
                    },
                ),
                (
                    "k2".to_string(),
                    SqlColumnRef {
                        qualifier: Some("l".to_string()),
                        name: "k2".to_string(),
                    },
                ),
            ],
        };
        let cmp_sql = hawdb_sql::prepare_postgres_sql(
            "SELECT l.id, r.id FROM l_cmp AS l JOIN r_cmp AS r ON r.k1 = l.k1 AND r.k2 = l.k2 WHERE l.extra <> r.extra",
        )
        .expect("valid cmp SQL");
        let SqlStatement::Select(cmp_select) = cmp_sql.statement else {
            panic!("expected SELECT");
        };
        let cmp_pred = vec![cmp_select
            .selection
            .clone()
            .expect("residual predicate parsed from SQL")];
        let cmp_tree = RelationalPhysicalJoinPlan::new(
            RelationalPhysicalJoinNode::merge_join(
                RelationalOperatorId::from_plan_index(1),
                cmp_pred.clone(),
                cmp_keys.clone(),
                RelationalJoinSelectivity::default(),
                left_cmp_node,
                right_cmp_node,
            )
            .expect("build composite merge join node"),
            PlanCostBreakdown::new(0, 0, 0, 0, 0),
        );
        let RelationalPhysicalJoinNode::Join {
            left: cmp_left,
            right: cmp_right,
            output_schema: cmp_output_schema,
            ..
        } = &cmp_tree.root
        else {
            panic!("expected composite merge join node");
        };
        let mut cmp_metas = BindingMetaTable::new();
        cmp_metas.push(BindingMeta {
            binding: BindingId::new(0),
            qualifier: "l",
            schema: state.table_schema("l_cmp").expect("l_cmp schema"),
        });
        cmp_metas.push(BindingMeta {
            binding: BindingId::new(1),
            qualifier: "r",
            schema: state.table_schema("r_cmp").expect("r_cmp schema"),
        });
        let cmp_limits = default_limits();
        let cmp_memory = ExecutionMemoryConfig::default();
        let cmp_ledger = QueryMemoryLedger::new(cmp_memory.query_memory_bytes);
        let cmp_exec = RelationalPhysicalJoinExecution {
            tree: &cmp_tree,
            memory: &cmp_memory,
            memory_ledger: &cmp_ledger,
            reports: RefCell::new(Vec::new()),
        };
        let make_cmp_profile = |idx: usize, op: RelationalOperatorKind, table: &str| {
            hawdb_optimizer::RelationalOperatorCardinalityProfile {
                operator_id: RelationalOperatorId::from_plan_index(idx),
                operator: op,
                table: table.to_string(),
                access_path: full_scan_candidate().descriptor,
                estimated_rows: 5,
                actual_rows: None,
                fully_consumed: false,
            }
        };
        let mut cmp_pipeline_state = RelationalPipelineState::new(
            None,
            cmp_limits,
            NonZeroUsize::MIN,
            vec![
                make_cmp_profile(0, RelationalOperatorKind::TableFullScan, "l_cmp"),
                make_cmp_profile(1, RelationalOperatorKind::MergeJoin, "r_cmp"),
            ],
        );
        let cmp_pipeline = RefCell::new(&mut cmp_pipeline_state);
        let cmp_idx_rt = crate::index_runtime::RelationalIndexRuntime::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            cmp_limits.index_read,
        );
        let cmp_fields = plan_relational_field_plan(&cmp_select, &state).expect("cmp field plan");
        let cmp_task = hawdb_core::RuntimeTaskContext::default();
        let cmp_row_rt = RelationalRowRuntime::new(
            &state,
            None,
            None,
            cmp_fields,
            cmp_limits.row_read,
            cmp_limits.hydration,
            &cmp_task,
        );
        let cmp_ctx = crate::query::PhysicalJoinTreeContext {
            parameters: &[],
            state: &state,
            profiled_base_binding: BindingId::new(0),
            execution: &cmp_exec,
            binding_metas: &cmp_metas,
            pipeline: &cmp_pipeline,
            index_runtime: &cmp_idx_rt,
            row_runtime: &cmp_row_rt,
        };
        let mut pairs_cmp = Vec::new();
        visit_index_merge_join(
            IndexMergeJoinSpec {
                operator_id: RelationalOperatorId::from_plan_index(1),
                predicates: &cmp_pred,
                equi_join_keys: &cmp_keys,
                left: cmp_left,
                right: cmp_right,
                output_schema: cmp_output_schema,
            },
            None,
            cmp_ctx,
            &mut |row| {
                let lid = match row.bindings[0].value(0)? {
                    RelationalValue::BigInt(v) => *v,
                    other => panic!("unexpected lid: {other:?}"),
                };
                let rid = match row.bindings[1].value(0)? {
                    RelationalValue::BigInt(v) => *v,
                    other => panic!("unexpected rid: {other:?}"),
                };
                pairs_cmp.push((lid, rid));
                Ok(true)
            },
        )
        .expect("composite merge join succeeds");
        assert_eq!(pairs_cmp, vec![(1, 10), (1, 11), (2, 11)]);

        // Cover Decimal <-> BigInt coercion directly (integral match vs fractional skip).
        let right_schema = state.table_schema("r_int").expect("r_int schema");
        let mut dec_state = RelationalState::default();
        dec_state = apply_sql(
            dec_state,
            "CREATE TABLE dec_l (id INT PRIMARY KEY, k DECIMAL(10, 2))",
        );
        dec_state = apply_sql(dec_state, "INSERT INTO dec_l VALUES (1, 10.00), (2, 10.50)");
        let dec_schema = dec_state.table_schema("dec_l").expect("dec_l schema");
        let meta = BindingMeta {
            binding: BindingId::new(0),
            qualifier: "dec_l",
            schema: dec_schema,
        };
        let outer_col = SqlColumnRef {
            qualifier: Some("dec_l".to_string()),
            name: "k".to_string(),
        };
        let eq_keys = RelationalEquiJoinKeys {
            columns: vec![("k".to_string(), outer_col)],
        };
        let left_rel = RelationalPhysicalRelation::new(
            BindingId::new(0),
            "dec_l".to_string(),
            "dec_l".to_string(),
            RelationalPhysicalAccess::Base(full_scan_candidate()),
        );
        let specs = resolve_left_join_columns(Some(dec_schema), &left_rel, right_schema, &eq_keys);
        let k1 = RelationalKey(vec![RelationalValue::BigInt(1)]);
        let k2 = RelationalKey(vec![RelationalValue::BigInt(2)]);
        let (_, row_int) = dec_state.row_entry("dec_l", &k1).expect("row 1");
        let (_, row_frac) = dec_state.row_entry("dec_l", &k2).expect("row 2");
        let field_set = MemoryFieldSet::Prefix(dec_schema.columns.len());
        let bound_int = BoundRow::single(Binding::new(
            &meta,
            Some(RelationalRowSource::BorrowedMemory {
                primary_key: &k1,
                row: row_int,
                fields: field_set.clone(),
            }),
        ));
        let bound_frac = BoundRow::single(Binding::new(
            &meta,
            Some(RelationalRowSource::BorrowedMemory {
                primary_key: &k2,
                row: row_frac,
                fields: field_set,
            }),
        ));
        let coerced = read_left_key_value(&bound_int, right_schema, &specs[0])
            .expect("valid decimal coercion")
            .expect("integral decimal matches bigint");
        assert_eq!(coerced.as_ref(), &RelationalValue::BigInt(10));
        assert!(read_left_key_value(&bound_frac, right_schema, &specs[0])
            .expect("fractional decimal check")
            .is_none());
    }

    #[test]
    fn merge_join_rejects_out_of_order_keys_on_both_sides() {
        let mut state = RelationalState::default();
        for sql in [
            "CREATE TABLE l_ord (id INT PRIMARY KEY, k INT)",
            "CREATE TABLE r_ord (id INT PRIMARY KEY, k INT)",
            "INSERT INTO l_ord VALUES (1, 1), (2, 2)",
            "INSERT INTO r_ord VALUES (1, 2), (2, 1)",
        ] {
            state = apply_sql(state, sql);
        }
        let run_full_scan_merge = |s: &RelationalState| {
            let left_node = RelationalPhysicalJoinNode::relation(
                BindingId::new(0),
                "l_ord".to_string(),
                "l".to_string(),
                RelationalPhysicalAccess::Base(full_scan_candidate()),
            );
            let right_node = RelationalPhysicalJoinNode::relation(
                BindingId::new(1),
                "r_ord".to_string(),
                "r".to_string(),
                RelationalPhysicalAccess::Base(full_scan_candidate()),
            );
            let eq_keys = RelationalEquiJoinKeys {
                columns: vec![(
                    "k".to_string(),
                    SqlColumnRef {
                        qualifier: Some("l".to_string()),
                        name: "k".to_string(),
                    },
                )],
            };
            let tree = RelationalPhysicalJoinPlan::new(
                RelationalPhysicalJoinNode::merge_join(
                    RelationalOperatorId::from_plan_index(1),
                    Vec::new(),
                    eq_keys.clone(),
                    RelationalJoinSelectivity::default(),
                    left_node,
                    right_node,
                )
                .expect("build merge join node"),
                PlanCostBreakdown::new(0, 0, 0, 0, 0),
            );
            let RelationalPhysicalJoinNode::Join {
                left,
                right,
                output_schema,
                ..
            } = &tree.root
            else {
                panic!("expected merge join node");
            };
            let mut binding_metas = BindingMetaTable::new();
            binding_metas.push(BindingMeta {
                binding: BindingId::new(0),
                qualifier: "l",
                schema: s.table_schema("l_ord").expect("l_ord schema"),
            });
            binding_metas.push(BindingMeta {
                binding: BindingId::new(1),
                qualifier: "r",
                schema: s.table_schema("r_ord").expect("r_ord schema"),
            });
            let limits = default_limits();
            let memory = ExecutionMemoryConfig::default();
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let execution = RelationalPhysicalJoinExecution {
                tree: &tree,
                memory: &memory,
                memory_ledger: &ledger,
                reports: RefCell::new(Vec::new()),
            };
            let make_profile = |idx: usize, op: RelationalOperatorKind, table: &str| {
                hawdb_optimizer::RelationalOperatorCardinalityProfile {
                    operator_id: RelationalOperatorId::from_plan_index(idx),
                    operator: op,
                    table: table.to_string(),
                    access_path: full_scan_candidate().descriptor,
                    estimated_rows: 2,
                    actual_rows: None,
                    fully_consumed: false,
                }
            };
            let mut pipeline_state = RelationalPipelineState::new(
                None,
                limits,
                NonZeroUsize::MIN,
                vec![
                    make_profile(0, RelationalOperatorKind::TableFullScan, "l_ord"),
                    make_profile(1, RelationalOperatorKind::MergeJoin, "r_ord"),
                ],
            );
            let pipeline = RefCell::new(&mut pipeline_state);
            let index_runtime = crate::index_runtime::RelationalIndexRuntime::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                limits.index_read,
            );
            let prepared_sql = hawdb_sql::prepare_postgres_sql(
                "SELECT l.id, r.id FROM l_ord AS l JOIN r_ord AS r ON r.k = l.k",
            )
            .expect("valid SQL");
            let SqlStatement::Select(select) = prepared_sql.statement else {
                panic!("expected SELECT");
            };
            let fields = plan_relational_field_plan(&select, s).expect("field plan");
            let task = hawdb_core::RuntimeTaskContext::default();
            let row_runtime = RelationalRowRuntime::new(
                s,
                None,
                None,
                fields,
                limits.row_read,
                limits.hydration,
                &task,
            );
            let context = crate::query::PhysicalJoinTreeContext {
                parameters: &[],
                state: s,
                profiled_base_binding: BindingId::new(0),
                execution: &execution,
                binding_metas: &binding_metas,
                pipeline: &pipeline,
                index_runtime: &index_runtime,
                row_runtime: &row_runtime,
            };
            visit_index_merge_join(
                IndexMergeJoinSpec {
                    operator_id: RelationalOperatorId::from_plan_index(1),
                    predicates: &[],
                    equi_join_keys: &eq_keys,
                    left,
                    right,
                    output_schema,
                },
                None,
                context,
                &mut |_| Ok(true),
            )
        };

        let right_err = run_full_scan_merge(&state).expect_err("unsorted right must fail");
        assert_eq!(
            right_err.to_string(),
            "execution error: merge join right input violates its declared key order"
        );

        let mut left_unsorted = RelationalState::default();
        for sql in [
            "CREATE TABLE l_ord (id INT PRIMARY KEY, k INT)",
            "CREATE TABLE r_ord (id INT PRIMARY KEY, k INT)",
            "INSERT INTO l_ord VALUES (1, 2), (2, 1)",
            "INSERT INTO r_ord VALUES (1, 1), (2, 2)",
        ] {
            left_unsorted = apply_sql(left_unsorted, sql);
        }
        let left_err = run_full_scan_merge(&left_unsorted).expect_err("unsorted left must fail");
        assert_eq!(
            left_err.to_string(),
            "execution error: merge join left input violates its declared key order"
        );
    }
}
