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

use super::expression::resolve_column;
use super::{
    bound_row_resident_bytes, null_extended_tree_row, predicate_truth,
    relational_key_resident_bytes, visit_prepared_physical_join_plan_node, Binding, BoundRow,
    HawDBError, OperatorMemoryTracker, QueryMemoryClass, RelationalJoinAccess, RelationalKey,
    RelationalOperatorId, RelationalPhysicalAccess, RelationalPhysicalJoinNode,
    RelationalPhysicalOutputSchema, RelationalPhysicalRelation, RelationalRowSource,
    RelationalState, RelationalTableSchema, Result, SqlColumnRef, SqlJoinKind, SqlPredicate,
};
use hawdb_storage::relational::{RelationalScalarType, RelationalValue, RelationalValueRef};
use std::cmp::Ordering;

pub(super) const BATCHED_INDEX_JOIN_CACHE_ENTRY_OVERHEAD_BYTES: usize = 128;

/// Borrowed probe-side scalar matching `access::bound_join_key` semantics
/// (including `Decimal`/`BigInt` cross-domain coercion and bit-exact `-0.0`
/// ordering) without cloning strings or allocating a key `Vec` on cache hits.
#[derive(Clone, Copy)]
enum BorrowedProbeValue<'a> {
    Ref(&'a RelationalValue),
    Decimal(hawdb_core::Decimal),
    BigInt(i64),
}

const MAX_POOLED_VARLEN_KEY_CAPACITY: usize = 64;

fn recycle_unique_keys(
    unique_keys: &mut [RelationalKey],
    active_len: &mut usize,
    has_varlen_keys: bool,
) {
    if has_varlen_keys {
        for key in &mut unique_keys[..*active_len] {
            for value in &mut key.0 {
                match value {
                    RelationalValue::Text(text) => {
                        if text.capacity() > MAX_POOLED_VARLEN_KEY_CAPACITY {
                            *value = RelationalValue::Null;
                        } else {
                            text.clear();
                        }
                    }
                    RelationalValue::Bytea(bytes) => {
                        if bytes.capacity() > MAX_POOLED_VARLEN_KEY_CAPACITY {
                            *value = RelationalValue::Null;
                        } else {
                            bytes.clear();
                        }
                    }
                    RelationalValue::Vector(_) | RelationalValue::Overflow(_) => {
                        *value = RelationalValue::Null;
                    }
                    RelationalValue::Null
                    | RelationalValue::Boolean(_)
                    | RelationalValue::BigInt(_)
                    | RelationalValue::DoublePrecision(_)
                    | RelationalValue::Decimal(_)
                    | RelationalValue::Uuid(_)
                    | RelationalValue::Timestamp(_)
                    | RelationalValue::TimestampTz(_) => {}
                }
            }
        }
    }
    *active_len = 0;
}

impl<'a> BorrowedProbeValue<'a> {
    #[inline]
    fn as_ref(self) -> RelationalValueRef<'a> {
        match self {
            Self::Ref(value) => value.as_ref(),
            Self::Decimal(value) => RelationalValueRef::Decimal(value),
            Self::BigInt(value) => RelationalValueRef::BigInt(value),
        }
    }

    #[inline]
    fn to_owned_value(self) -> RelationalValue {
        match self {
            Self::Ref(value) => value.clone(),
            Self::Decimal(value) => RelationalValue::Decimal(value),
            Self::BigInt(value) => RelationalValue::BigInt(value),
        }
    }

    #[inline]
    fn write_into_value(self, slot: &mut RelationalValue) {
        match (self, slot) {
            (Self::Ref(RelationalValue::Text(src)), RelationalValue::Text(dst)) => {
                dst.clear();
                dst.push_str(src);
            }
            (Self::Ref(RelationalValue::Bytea(src)), RelationalValue::Bytea(dst)) => {
                dst.clear();
                dst.extend_from_slice(src);
            }
            (src, dst) => {
                *dst = src.to_owned_value();
            }
        }
    }

    #[inline]
    fn cmp_owned(self, other: &RelationalValue) -> Ordering {
        self.as_ref().cmp(&other.as_ref())
    }

    #[inline]
    fn estimated_varlen_bytes(self) -> usize {
        match self.as_ref() {
            RelationalValueRef::Text(value) => value.len(),
            RelationalValueRef::Bytea(value) => value.len(),
            RelationalValueRef::Vector(value) => value.encoded().len(),
            _ => 0,
        }
    }
}

enum BorrowedProbeKey<'a> {
    One(BorrowedProbeValue<'a>),
    Two([BorrowedProbeValue<'a>; 2]),
    Many(Vec<BorrowedProbeValue<'a>>),
}

impl<'a> BorrowedProbeKey<'a> {
    #[inline]
    fn cmp_owned(&self, key: &RelationalKey) -> Ordering {
        match self {
            Self::One(value) => {
                if key.0.is_empty() {
                    Ordering::Greater
                } else {
                    value
                        .cmp_owned(&key.0[0])
                        .then_with(|| 1usize.cmp(&key.0.len()))
                }
            }
            Self::Two([left, right]) => {
                if key.0.is_empty() {
                    Ordering::Greater
                } else {
                    left.cmp_owned(&key.0[0])
                        .then_with(|| {
                            if key.0.len() < 2 {
                                Ordering::Greater
                            } else {
                                right.cmp_owned(&key.0[1])
                            }
                        })
                        .then_with(|| 2usize.cmp(&key.0.len()))
                }
            }
            Self::Many(values) => {
                for (left, right) in values.iter().zip(key.0.iter()) {
                    let ord = left.cmp_owned(right);
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                values.len().cmp(&key.0.len())
            }
        }
    }

    #[inline]
    fn to_owned_key(&self) -> RelationalKey {
        match self {
            Self::One(value) => RelationalKey(vec![value.to_owned_value()]),
            Self::Two([left, right]) => {
                RelationalKey(vec![left.to_owned_value(), right.to_owned_value()])
            }
            Self::Many(values) => RelationalKey(
                values
                    .iter()
                    .copied()
                    .map(BorrowedProbeValue::to_owned_value)
                    .collect(),
            ),
        }
    }

    #[inline]
    fn write_into_key(&self, slot: &mut RelationalKey) {
        match self {
            Self::One(value) => {
                if slot.0.len() == 1 {
                    value.write_into_value(&mut slot.0[0]);
                } else {
                    slot.0.clear();
                    slot.0.push(value.to_owned_value());
                }
            }
            Self::Two([left, right]) => {
                if slot.0.len() == 2 {
                    left.write_into_value(&mut slot.0[0]);
                    right.write_into_value(&mut slot.0[1]);
                } else {
                    slot.0.clear();
                    slot.0.reserve(2);
                    slot.0.push(left.to_owned_value());
                    slot.0.push(right.to_owned_value());
                }
            }
            Self::Many(values) => {
                if slot.0.len() == values.len() {
                    for (src, dst) in values.iter().copied().zip(slot.0.iter_mut()) {
                        src.write_into_value(dst);
                    }
                } else {
                    slot.0.clear();
                    slot.0.reserve(values.len());
                    for value in values.iter().copied() {
                        slot.0.push(value.to_owned_value());
                    }
                }
            }
        }
    }

    #[inline]
    fn estimated_memory_bytes(&self) -> usize {
        let (len, payload) = match self {
            Self::One(value) => (1usize, value.estimated_varlen_bytes()),
            Self::Two([left, right]) => (
                2usize,
                left.estimated_varlen_bytes()
                    .saturating_add(right.estimated_varlen_bytes()),
            ),
            Self::Many(values) => (
                values.len(),
                values.iter().copied().fold(0usize, |acc, value| {
                    acc.saturating_add(value.estimated_varlen_bytes())
                }),
            ),
        };
        std::mem::size_of::<RelationalKey>()
            .saturating_add(len.saturating_mul(std::mem::size_of::<RelationalValue>()))
            .saturating_add(payload)
    }
}

struct PreparedProbeColumns<'a> {
    schema: &'a RelationalTableSchema,
    columns: &'a [(String, SqlColumnRef)],
    positions: Vec<Option<usize>>,
}

impl<'a> PreparedProbeColumns<'a> {
    fn new(state: &'a RelationalState, relation: &'a RelationalPhysicalRelation) -> Result<Self> {
        let RelationalPhysicalAccess::Probe(candidate) = &relation.access else {
            return Err(HawDBError::Execution(format!(
                "batched index join relation {} is not a probe input",
                relation.qualifier
            )));
        };
        let columns = match &candidate.access {
            RelationalJoinAccess::PrimaryKey(columns)
            | RelationalJoinAccess::Index { columns, .. } => columns.as_slice(),
            RelationalJoinAccess::FullScan => {
                return Err(HawDBError::Execution(format!(
                    "batched index join relation {} has a full-scan probe",
                    relation.qualifier
                )));
            }
        };
        let schema = state.table_schema(&relation.table).ok_or_else(|| {
            HawDBError::Semantic(format!("unknown relational table {}", relation.table))
        })?;
        let positions = columns
            .iter()
            .map(|(join_column, _)| schema.column_position(join_column))
            .collect();
        Ok(Self {
            schema,
            columns,
            positions,
        })
    }

    fn has_varlen_columns(&self) -> bool {
        self.positions.iter().any(|pos| {
            pos.is_some_and(|idx| {
                matches!(
                    self.schema.columns[idx].scalar_type,
                    RelationalScalarType::Text
                        | RelationalScalarType::Bytea
                        | RelationalScalarType::Vector(_)
                )
            })
        })
    }

    #[inline]
    fn resolve_one<'r>(
        &self,
        row: &'r BoundRow<'_>,
        idx: usize,
    ) -> Result<Option<BorrowedProbeValue<'r>>> {
        let (join_column, outer_column) = &self.columns[idx];
        let raw = resolve_column(row, outer_column)?;
        if matches!(raw, RelationalValue::Null) {
            return Ok(None);
        }
        let position = self.positions[idx].ok_or_else(|| {
            HawDBError::Semantic(format!(
                "relational join table {} has no column {join_column}",
                self.schema.name
            ))
        })?;
        let target_type = self.schema.columns[position].scalar_type;
        let coerced = match (target_type, raw) {
            (RelationalScalarType::Decimal(_), RelationalValue::BigInt(value)) => {
                BorrowedProbeValue::Decimal((*value).into())
            }
            (RelationalScalarType::BigInt, RelationalValue::Decimal(value)) => {
                // A fractional or out-of-range Decimal cannot equal any BIGINT
                // index key. Assignment rounding must never affect a join.
                let Ok(value) = value.to_i64() else {
                    return Ok(None);
                };
                BorrowedProbeValue::BigInt(value)
            }
            (_, value) => BorrowedProbeValue::Ref(value),
        };
        if !target_type.same_value_domain(coerced.as_ref().scalar_type()) {
            return Err(HawDBError::Semantic(format!(
                "relational join comparison on {join_column} has an incompatible scalar type"
            )));
        }
        Ok(Some(coerced))
    }

    #[inline]
    fn resolve<'r>(&self, row: &'r BoundRow<'_>) -> Result<Option<BorrowedProbeKey<'r>>> {
        match self.columns.len() {
            1 => Ok(self.resolve_one(row, 0)?.map(BorrowedProbeKey::One)),
            2 => {
                let Some(first) = self.resolve_one(row, 0)? else {
                    return Ok(None);
                };
                let Some(second) = self.resolve_one(row, 1)? else {
                    return Ok(None);
                };
                Ok(Some(BorrowedProbeKey::Two([first, second])))
            }
            n => {
                let mut values = Vec::with_capacity(n);
                for idx in 0..n {
                    let Some(value) = self.resolve_one(row, idx)? else {
                        return Ok(None);
                    };
                    values.push(value);
                }
                Ok(Some(BorrowedProbeKey::Many(values)))
            }
        }
    }
}

pub(super) struct BatchedIndexJoinSpec<'a, 'b> {
    pub(super) operator_id: RelationalOperatorId,
    pub(super) kind: SqlJoinKind,
    pub(super) predicates: &'b [SqlPredicate],
    pub(super) left: &'a RelationalPhysicalJoinNode,
    pub(super) right: &'a RelationalPhysicalJoinNode,
    pub(super) output_schema: &'b RelationalPhysicalOutputSchema,
}

#[derive(Clone, Copy)]
struct BatchedIndexFlushSpec<'a, 'b> {
    operator_id: RelationalOperatorId,
    kind: SqlJoinKind,
    predicates: &'b [SqlPredicate],
    right: &'a RelationalPhysicalJoinNode,
    null_right: Option<&'b BoundRow<'a>>,
    output_schema: &'b RelationalPhysicalOutputSchema,
    right_meta: &'a super::BindingMeta<'a>,
    bound_pushed: Option<&'b [crate::predicate::BoundStreamingPredicate]>,
}

fn filter_and_admit_right_row<'a>(
    row_source: RelationalRowSource<'a>,
    right_relation: &RelationalPhysicalRelation,
    right_meta: &'a super::BindingMeta<'a>,
    bound_pushed: Option<&[crate::predicate::BoundStreamingPredicate]>,
    parameters: &[hawdb_core::Value],
    batch_tracker: &mut OperatorMemoryTracker,
    batch_payload_bytes: std::num::NonZeroUsize,
) -> Result<Option<BoundRow<'a>>> {
    if let Some(pushed) = bound_pushed {
        for predicate in pushed {
            if predicate
                .truth_with(&|ordinal| row_source.value(ordinal).map(RelationalValue::as_ref))?
                != Some(true)
            {
                return Ok(None);
            }
        }
    }
    let bound = BoundRow::single(Binding::new(right_meta, Some(row_source)));
    if bound_pushed.is_none() && !right_relation.pushed_predicates.is_empty() {
        for predicate in &right_relation.pushed_predicates {
            if predicate_truth(predicate, &bound, parameters)? != Some(true) {
                return Ok(None);
            }
        }
    }
    let bytes = bound_row_resident_bytes(&bound);
    if batch_tracker.would_exceed(bytes) {
        return Err(HawDBError::Execution(format!(
            "RelationalBatchedIndexJoin cache exceeds batch_payload_bytes {batch_payload_bytes}"
        )));
    }
    batch_tracker.try_charge(bytes)?;
    Ok(Some(bound))
}

fn resolve_pair_column_with_type<'r, 'b>(
    left: &'r BoundRow<'b>,
    right: &'r BoundRow<'b>,
    column: &SqlColumnRef,
) -> Result<(&'r RelationalValue, RelationalScalarType)> {
    let mut matched: Option<(&'r super::Binding<'b>, usize)> = None;
    for binding in left.bindings.iter().chain(right.bindings.iter()) {
        if column.qualifier.as_deref().is_some_and(|qualifier| {
            qualifier != binding.qualifier() && qualifier != binding.table()
        }) {
            continue;
        }
        if let Some(position) = binding.schema().column_position(&column.name) {
            if matched.is_some() {
                return Err(HawDBError::Semantic(format!(
                    "column {} is unknown or ambiguous",
                    column.name
                )));
            }
            matched = Some((binding, position));
        }
    }
    let Some((binding, position)) = matched else {
        return Err(HawDBError::Semantic(format!(
            "column {} is unknown or ambiguous",
            column.name
        )));
    };
    Ok((
        binding.value(position)?,
        binding.schema().columns[position].scalar_type,
    ))
}

fn pair_predicates_match(
    predicates: &[SqlPredicate],
    left: &BoundRow<'_>,
    right: &BoundRow<'_>,
    parameters: &[hawdb_core::Value],
) -> Result<bool> {
    for predicate in predicates {
        if crate::predicate::predicate_truth_with(predicate, parameters, &|column| {
            resolve_pair_column_with_type(left, right, column)
        })? != Some(true)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn flush_batched_index_join_rows<'a>(
    batch: &mut Vec<(BoundRow<'a>, Option<usize>)>,
    unique_keys: &[RelationalKey],
    sorted_key_ids: &[usize],
    batch_tracker: &mut OperatorMemoryTracker,
    spec: BatchedIndexFlushSpec<'a, '_>,
    context: super::PhysicalJoinTreeContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
    let BatchedIndexFlushSpec {
        operator_id,
        kind,
        predicates,
        right,
        null_right,
        output_schema,
        right_meta,
        bound_pushed,
    } = spec;
    let super::PhysicalJoinTreeContext {
        parameters,
        state,
        execution,
        pipeline,
        index_runtime,
        row_runtime,
        ..
    } = context;
    let RelationalPhysicalJoinNode::Relation(right_relation) = right else {
        return Err(HawDBError::Execution(
            "batched index nested-loop join requires a relational probe input".to_string(),
        ));
    };
    let RelationalPhysicalAccess::Probe(access) = &right_relation.access else {
        return Err(HawDBError::Execution(format!(
            "batched index join relation {} is not a probe input",
            right_relation.qualifier
        )));
    };

    let is_primary_key = matches!(access.access, RelationalJoinAccess::PrimaryKey(_));
    let covering = access.descriptor.covering;
    let mut locator_offsets: Vec<usize> = if is_primary_key {
        Vec::new()
    } else {
        vec![0usize; unique_keys.len() + 1]
    };
    let mut flat_key_ids: Vec<usize> = Vec::new();
    let mut flat_primary_keys: Vec<RelationalKey> = Vec::new();
    let mut flat_index_keys: Vec<RelationalKey> = Vec::new();
    for probe_key in unique_keys {
        if batch_tracker.would_exceed(BATCHED_INDEX_JOIN_CACHE_ENTRY_OVERHEAD_BYTES) {
            return Err(HawDBError::Execution(format!(
                "RelationalBatchedIndexJoin cache exceeds batch_payload_bytes {}",
                execution.memory.batch_payload_bytes
            )));
        }
        batch_tracker.try_charge(BATCHED_INDEX_JOIN_CACHE_ENTRY_OVERHEAD_BYTES)?;
        let key_bytes = relational_key_resident_bytes(probe_key);
        if batch_tracker.would_exceed(key_bytes) {
            return Err(HawDBError::Execution(format!(
                "RelationalBatchedIndexJoin cache exceeds batch_payload_bytes {}",
                execution.memory.batch_payload_bytes
            )));
        }
        batch_tracker.try_charge(key_bytes)?;
        if matches!(access.access, RelationalJoinAccess::FullScan) {
            return Err(HawDBError::Execution(format!(
                "batched index join relation {} has a full-scan probe",
                right_relation.qualifier
            )));
        }
    }

    if let RelationalJoinAccess::Index { name, .. } = &access.access {
        index_runtime.visit_prefix_entries_many(
            state,
            &right_relation.table,
            name,
            unique_keys,
            |prefix, index_key, primary_key| {
                let bytes = if covering {
                    relational_key_resident_bytes(index_key)
                } else {
                    0
                }
                .saturating_add(relational_key_resident_bytes(primary_key));
                if batch_tracker.would_exceed(bytes) {
                    return Err(HawDBError::Execution(format!(
                        "RelationalBatchedIndexJoin cache exceeds batch_payload_bytes {}",
                        execution.memory.batch_payload_bytes
                    )));
                }
                batch_tracker.try_charge(bytes)?;
                let pos = sorted_key_ids
                    .binary_search_by(|&id| unique_keys[id].cmp(prefix))
                    .map_err(|_| {
                        HawDBError::StorageIntegrity(
                            "batch index reader emitted an unknown requested prefix".to_string(),
                        )
                    })?;
                let key_id = sorted_key_ids[pos];
                locator_offsets[key_id + 1] += 1;
                flat_key_ids.push(key_id);
                flat_primary_keys.push(primary_key.clone());
                if covering {
                    flat_index_keys.push(index_key.clone());
                }
                Ok(true)
            },
        )?;
    }

    let mut pk_candidates: Vec<Option<BoundRow<'a>>> = Vec::new();
    let mut secondary_rows: Vec<BoundRow<'a>> = Vec::new();
    let mut secondary_offsets: Vec<usize> = Vec::new();
    if is_primary_key {
        if covering {
            return Err(HawDBError::StorageIntegrity(format!(
                "relational primary-key probe on table {} cannot claim secondary-index coverage",
                right_relation.table
            )));
        }
        let mut read_sources =
            row_runtime.read_points_sources(&right_relation.table, unique_keys, sorted_key_ids)?;
        pk_candidates = (0..unique_keys.len()).map(|_| None).collect();
        for (slot, source) in pk_candidates.iter_mut().zip(read_sources.iter_mut()) {
            let Some(row_source) = source.take() else {
                continue;
            };
            *slot = filter_and_admit_right_row(
                row_source,
                right_relation,
                right_meta,
                bound_pushed,
                parameters,
                batch_tracker,
                execution.memory.batch_payload_bytes,
            )?;
        }
    } else {
        let total_locators = flat_primary_keys.len();
        if total_locators == 0 {
            secondary_offsets = vec![0; unique_keys.len() + 1];
        } else {
            secondary_offsets = Vec::with_capacity(unique_keys.len() + 1);
            // Prefix-sum and scatter arrival indices into flat CSR order,
            // preserving exact per-key index-scan ordering with zero per-key Vecs.
            for key_id in 0..unique_keys.len() {
                locator_offsets[key_id + 1] += locator_offsets[key_id];
            }
            let mut locator_order = vec![0usize; total_locators];
            for (entry_idx, &key_id) in flat_key_ids.iter().enumerate() {
                let slot = locator_offsets[key_id];
                locator_order[slot] = entry_idx;
                locator_offsets[key_id] = slot + 1;
            }
            locator_offsets.copy_within(0..unique_keys.len(), 1);
            locator_offsets[0] = 0;

            let mut read_sources = if covering {
                None
            } else {
                let mut pk_sorted_ids: Vec<usize> = (0..total_locators).collect();
                pk_sorted_ids
                    .sort_unstable_by(|&a, &b| flat_primary_keys[a].cmp(&flat_primary_keys[b]));
                Some(row_runtime.read_points_sources(
                    &right_relation.table,
                    &flat_primary_keys,
                    &pk_sorted_ids,
                )?)
            };

            secondary_offsets.push(0);
            secondary_rows.reserve(total_locators);
            for key_id in 0..unique_keys.len() {
                let start = locator_offsets[key_id];
                let end = locator_offsets[key_id + 1];
                for &entry_idx in &locator_order[start..end] {
                    let row_source = match read_sources.as_mut() {
                        None => row_runtime
                            .read_index_covered(
                                &right_relation.table,
                                &access.descriptor.name,
                                &access.descriptor.index_columns,
                                &flat_index_keys[entry_idx],
                                &flat_primary_keys[entry_idx],
                            )?
                            .map(RelationalRowSource::Owned),
                        Some(sources) => sources[entry_idx].take(),
                    };
                    let Some(row_source) = row_source else {
                        return Err(HawDBError::StorageIntegrity(format!(
                            "relational index probe on table {} points to missing or non-coverable row {:?}",
                            right_relation.table, flat_primary_keys[entry_idx]
                        )));
                    };
                    if let Some(bound) = filter_and_admit_right_row(
                        row_source,
                        right_relation,
                        right_meta,
                        bound_pushed,
                        parameters,
                        batch_tracker,
                        execution.memory.batch_payload_bytes,
                    )? {
                        secondary_rows.push(bound);
                    }
                }
                secondary_offsets.push(secondary_rows.len());
            }
        }
    }

    'batch: for (mut left_row, probe_key_id) in batch.drain(..) {
        pipeline.borrow_mut().account_candidate_work()?;
        let Some(probe_key_id) = probe_key_id else {
            if kind != SqlJoinKind::Left {
                continue;
            }
            let Some(null_right) = null_right else {
                return Err(HawDBError::Execution(
                    "left batched index join has no null extension".to_string(),
                ));
            };
            left_row.bindings.append_cloned(&null_right.bindings);
            output_schema.ensure_matches(left_row.schema_bindings())?;
            pipeline.borrow_mut().account_operator_row(operator_id)?;
            if !visit(left_row)? {
                return Ok(false);
            }
            continue;
        };

        let mut matched = false;
        let rows: &[BoundRow<'a>] = if is_primary_key {
            match pk_candidates.get(probe_key_id) {
                Some(Some(row)) => std::slice::from_ref(row),
                Some(None) => &[],
                None => {
                    return Err(HawDBError::Execution(
                        "batched index join lost a probe cache entry".to_string(),
                    ));
                }
            }
        } else {
            let Some(&start) = secondary_offsets.get(probe_key_id) else {
                return Err(HawDBError::Execution(
                    "batched index join lost a probe cache entry".to_string(),
                ));
            };
            let Some(&end) = secondary_offsets.get(probe_key_id + 1) else {
                return Err(HawDBError::Execution(
                    "batched index join lost a probe cache entry".to_string(),
                ));
            };
            &secondary_rows[start..end]
        };
        let last_idx = rows.len().saturating_sub(1);
        for (idx, right_row) in rows.iter().enumerate() {
            pipeline.borrow_mut().account_candidate_work()?;
            if !predicates.is_empty()
                && !pair_predicates_match(predicates, &left_row, right_row, parameters)?
            {
                continue;
            }
            // On the final candidate row after predicates pass, `left_row` is
            // never reused (and `matched` becomes true so LEFT JOIN's trailing
            // unmatched path will not run), allowing a zero-clone move.
            if idx == last_idx {
                left_row.bindings.append_cloned(&right_row.bindings);
                output_schema.ensure_matches(left_row.schema_bindings())?;
                pipeline.borrow_mut().account_operator_row(operator_id)?;
                if !visit(left_row)? {
                    return Ok(false);
                }
                continue 'batch;
            }
            let mut combined = left_row.clone();
            combined.bindings.append_cloned(&right_row.bindings);
            output_schema.ensure_matches(combined.schema_bindings())?;
            matched = true;
            pipeline.borrow_mut().account_operator_row(operator_id)?;
            if !visit(combined)? {
                return Ok(false);
            }
        }
        if !matched && kind == SqlJoinKind::Left {
            let Some(null_right) = null_right else {
                return Err(HawDBError::Execution(
                    "left batched index join has no null extension".to_string(),
                ));
            };
            left_row.bindings.append_cloned(&null_right.bindings);
            output_schema.ensure_matches(left_row.schema_bindings())?;
            pipeline.borrow_mut().account_operator_row(operator_id)?;
            if !visit(left_row)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(super) fn visit_batched_index_nested_loop<'a>(
    spec: BatchedIndexJoinSpec<'a, '_>,
    outer: Option<&BoundRow<'a>>,
    context: super::PhysicalJoinTreeContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
    let BatchedIndexJoinSpec {
        operator_id,
        kind,
        predicates,
        left,
        right,
        output_schema,
    } = spec;
    let super::PhysicalJoinTreeContext {
        parameters,
        state,
        execution,
        binding_metas,
        ..
    } = context;
    let RelationalPhysicalJoinNode::Relation(right_relation) = right else {
        return Err(HawDBError::Execution(
            "batched index nested-loop join requires a relational probe input".to_string(),
        ));
    };
    let probe_columns = PreparedProbeColumns::new(state, right_relation)?;
    let schema = state.table_schema(&right_relation.table).ok_or_else(|| {
        HawDBError::Semantic(format!("unknown relational table {}", right_relation.table))
    })?;
    right_relation
        .output_schema
        .ensure_matches(std::iter::once(
            crate::physical_plan::RelationalPhysicalOutputBindingRef {
                binding: right_relation.binding,
                table: right_relation.table.as_str(),
                qualifier: right_relation.qualifier.as_str(),
            },
        ))?;
    let predicate_account = (!right_relation.pushed_predicates.is_empty()).then(|| {
        execution.memory_ledger.account_static(
            QueryMemoryClass::BlockingState,
            "StreamingPredicate IN set",
            execution.memory_ledger.query_budget_bytes(),
        )
    });
    let bound_pushed = if right_relation.pushed_predicates.is_empty() {
        Some(Vec::new())
    } else {
        right_relation
            .pushed_predicates
            .iter()
            .map(|predicate| {
                crate::predicate::BoundStreamingPredicate::bind_with_memory_account(
                    predicate,
                    parameters,
                    schema,
                    &right_relation.table,
                    &right_relation.qualifier,
                    predicate_account.as_ref(),
                )
            })
            .collect::<Result<Vec<_>>>()
            .ok()
    };
    let right_meta = binding_metas.get(right_relation.binding).ok_or_else(|| {
        HawDBError::Execution(format!(
            "binding metadata missing for relation {}",
            right_relation.qualifier
        ))
    })?;
    let null_right = (kind == SqlJoinKind::Left)
        .then(|| null_extended_tree_row(right, state, binding_metas))
        .transpose()?;
    let flush_spec = BatchedIndexFlushSpec {
        operator_id,
        kind,
        predicates,
        right,
        null_right: null_right.as_ref(),
        output_schema,
        right_meta,
        bound_pushed: bound_pushed.as_deref(),
    };
    let mut batch: Vec<(BoundRow<'a>, Option<usize>)> = Vec::new();
    let mut unique_keys: Vec<RelationalKey> = Vec::new();
    let mut active_unique_keys: usize = 0;
    let has_varlen_keys = probe_columns.has_varlen_columns();
    let mut sorted_key_ids: Vec<usize> = Vec::new();
    let mut batch_tracker = OperatorMemoryTracker::with_account(
        execution.memory.batch_payload_bytes,
        execution.memory_ledger.account_static(
            QueryMemoryClass::PipelineBatch,
            "RelationalBatchedIndexJoin input batch",
            execution.memory.batch_payload_bytes,
        ),
    );
    let mut fully_consumed = true;
    let completed =
        visit_prepared_physical_join_plan_node(left, outer, context, &mut |left_row| {
            let base_bytes = bound_row_resident_bytes(&left_row)
                .saturating_add(std::mem::size_of::<(BoundRow<'_>, Option<usize>)>());
            let probe_key = probe_columns.resolve(&left_row)?;
            let (mut probe_key_id, mut row_bytes, mut insert_pos) = match probe_key.as_ref() {
                None => (None, base_bytes, None),
                Some(key) => match sorted_key_ids
                    .binary_search_by(|&id| key.cmp_owned(&unique_keys[id]).reverse())
                {
                    Ok(pos) => (Some(sorted_key_ids[pos]), base_bytes, None),
                    Err(insert_pos) => {
                        let key_bytes = key
                            .estimated_memory_bytes()
                            .saturating_add(std::mem::size_of::<usize>());
                        (None, base_bytes.saturating_add(key_bytes), Some(insert_pos))
                    }
                },
            };
            if batch_tracker.would_exceed(row_bytes) {
                if batch.is_empty() {
                    return Err(HawDBError::Execution(format!(
                        "RelationalBatchedIndexJoin input row exceeds batch_payload_bytes {}",
                        execution.memory.batch_payload_bytes
                    )));
                }
                fully_consumed = flush_batched_index_join_rows(
                    &mut batch,
                    &unique_keys[..active_unique_keys],
                    &sorted_key_ids,
                    &mut batch_tracker,
                    flush_spec,
                    context,
                    visit,
                )?;
                batch.clear();
                recycle_unique_keys(&mut unique_keys, &mut active_unique_keys, has_varlen_keys);
                sorted_key_ids.clear();
                batch_tracker.reset();
                if !fully_consumed {
                    return Ok(false);
                }
                // After flush recycled `unique_keys`, any non-null key must be
                // re-inserted as key_id 0 with its key memory accounted for.
                if let Some(key) = probe_key.as_ref() {
                    let key_bytes = key
                        .estimated_memory_bytes()
                        .saturating_add(std::mem::size_of::<usize>());
                    row_bytes = base_bytes.saturating_add(key_bytes);
                    probe_key_id = None;
                    insert_pos = Some(0);
                } else {
                    row_bytes = base_bytes;
                    probe_key_id = None;
                    insert_pos = None;
                }
                if batch_tracker.would_exceed(row_bytes) {
                    return Err(HawDBError::Execution(format!(
                        "RelationalBatchedIndexJoin input row exceeds batch_payload_bytes {}",
                        execution.memory.batch_payload_bytes
                    )));
                }
            }
            batch_tracker.try_charge(row_bytes)?;
            let final_key_id = match (probe_key_id, insert_pos) {
                (Some(id), _) => Some(id),
                (None, Some(pos)) => {
                    let key = probe_key
                        .as_ref()
                        .expect("non-null probe key already resolved");
                    let new_id = active_unique_keys;
                    if let Some(slot) = unique_keys.get_mut(new_id) {
                        key.write_into_key(slot);
                    } else {
                        unique_keys.push(key.to_owned_key());
                    }
                    active_unique_keys += 1;
                    sorted_key_ids.insert(pos, new_id);
                    Some(new_id)
                }
                (None, None) => None,
            };
            drop(probe_key);
            batch.push((left_row, final_key_id));
            if batch.len() == execution.memory.batch_rows.get() {
                fully_consumed = flush_batched_index_join_rows(
                    &mut batch,
                    &unique_keys[..active_unique_keys],
                    &sorted_key_ids,
                    &mut batch_tracker,
                    flush_spec,
                    context,
                    visit,
                )?;
                batch.clear();
                recycle_unique_keys(&mut unique_keys, &mut active_unique_keys, has_varlen_keys);
                sorted_key_ids.clear();
                batch_tracker.reset();
            }
            Ok(fully_consumed)
        })?;
    if !completed || !fully_consumed {
        return Ok(false);
    }
    if !batch.is_empty() {
        fully_consumed = flush_batched_index_join_rows(
            &mut batch,
            &unique_keys[..active_unique_keys],
            &sorted_key_ids,
            &mut batch_tracker,
            flush_spec,
            context,
            visit,
        )?;
        batch.clear();
        unique_keys.clear();
        sorted_key_ids.clear();
    }
    batch_tracker.reset();
    Ok(fully_consumed)
}

#[cfg(test)]
mod tests {
    use super::super::physical::RelationalExecutionAdmission;
    use super::super::{
        execute_select, prepare_relational_select, BindingId, RelationalIndexReadMode,
        RelationalJoinPlanningContext, RelationalQueryLimits, RelationalQueryReadModes,
        RelationalQueryResourceContext, RelationalRowReadMode, RelationalSqlStageTimings,
    };
    use super::*;
    use crate::compile_relational_statement_sql;
    use crate::row_runtime::MemoryFieldSet;
    use hawdb_core::Value;
    use hawdb_executor::ExecutionMemoryConfig;
    use hawdb_optimizer::{RelationalJoinEnumerationConfig, RelationalOperatorKind};
    use hawdb_sql::SqlStatement;
    use hawdb_storage::relational::{
        RelationalHydrationBudget, RelationalIndexReadLimits, RelationalMutationLimits,
        RelationalOverflowConfig, RelationalRow, RelationalRowPageSnapshotReadLimits,
    };
    use std::num::NonZeroUsize;

    fn exec_ddl(state: RelationalState, sqls: &[&str]) -> RelationalState {
        let mut next = state;
        for sql in sqls {
            let tx = compile_relational_statement_sql(sql, &[], &next)
                .unwrap_or_else(|e| panic!("compile '{sql}': {e}"));
            next = next
                .stage_transaction(
                    tx,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .unwrap_or_else(|e| panic!("apply '{sql}': {e}"));
        }
        next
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

    fn run_sql(
        state: &RelationalState,
        sql: &str,
        memory: &ExecutionMemoryConfig,
    ) -> Result<crate::query::RelationalQueryOutput> {
        let prepared_sql = hawdb_sql::prepare_postgres_sql(sql).expect("prepare sql");
        let SqlStatement::Select(select) = prepared_sql.statement else {
            panic!("expected SELECT statement");
        };
        let prepared = prepare_relational_select(
            select,
            &[],
            state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            default_limits(),
            RelationalJoinPlanningContext::default(),
            RelationalSqlStageTimings::default(),
        )?;
        let execution = prepared.execution.admit(
            state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                default_limits(),
                memory,
                None,
            ),
        )?;
        execute_select(&prepared, &[], execution)
    }

    #[test]
    fn batched_index_join_deduplicates_pk_and_secondary_keys_with_nulls_and_tight_flushes() {
        let mut ddls: Vec<String> = vec![
            "CREATE TABLE probe_left (id BIGINT PRIMARY KEY, rk TEXT, sk TEXT)".into(),
            "CREATE TABLE dim_pk (rk TEXT PRIMARY KEY, label TEXT NOT NULL)".into(),
            "CREATE TABLE dim_sec (id BIGINT PRIMARY KEY, sk TEXT NOT NULL, tag TEXT NOT NULL)".into(),
            "CREATE INDEX idx_dim_sec_sk ON dim_sec (sk)".into(),
            "INSERT INTO dim_pk (rk, label) VALUES ('ap', 'asia'), ('eu', 'europe'), ('na', 'americas')".into(),
            "INSERT INTO dim_sec (id, sk, tag) VALUES (1, 'hot', 'a'), (2, 'hot', 'b'), (3, 'cold', 'c')".into(),
            "INSERT INTO probe_left (id, rk, sk) VALUES \
                (1, 'na', 'hot'), (2, 'ap', 'hot'), (3, 'na', 'cold'), \
                (4, 'eu', NULL), (5, 'ap', 'missing'), (6, NULL, 'hot')".into(),
        ];
        // Give dim_sec enough unrelated rows that the planner prefers the
        // secondary-index BatchedIndex probe over a full-scan HashJoin.
        let extras = (10..90)
            .map(|i| format!("({i}, 'e{i}', 'x')"))
            .collect::<Vec<_>>()
            .join(", ");
        ddls.push(format!("INSERT INTO dim_sec (id, sk, tag) VALUES {extras}"));
        let ddl_refs = ddls.iter().map(String::as_str).collect::<Vec<_>>();
        let state = exec_ddl(RelationalState::default(), &ddl_refs);

        let default_mem = ExecutionMemoryConfig::default();
        // Primary-key INNER join: NULL skipped, duplicates reused across batches.
        let inner_pk = run_sql(
            &state,
            "SELECT l.id, d.label FROM probe_left l INNER JOIN dim_pk d ON d.rk = l.rk ORDER BY l.id",
            &default_mem,
        )
        .expect("pk inner join");
        assert_eq!(inner_pk.rows.len(), 5);
        assert_eq!(
            inner_pk
                .rows
                .iter()
                .map(|r| (r["id"].clone(), r["label"].clone()))
                .collect::<Vec<_>>(),
            vec![
                (Value::Int(1), Value::String("americas".into())),
                (Value::Int(2), Value::String("asia".into())),
                (Value::Int(3), Value::String("americas".into())),
                (Value::Int(4), Value::String("europe".into())),
                (Value::Int(5), Value::String("asia".into())),
            ]
        );

        // Primary-key LEFT join: row 6 (NULL) null-extended.
        let left_pk = run_sql(
            &state,
            "SELECT l.id, d.label FROM probe_left l LEFT JOIN dim_pk d ON d.rk = l.rk ORDER BY l.id",
            &default_mem,
        )
        .expect("pk left join");
        assert_eq!(left_pk.rows.len(), 6);
        assert_eq!(left_pk.rows[5]["id"], Value::Int(6));
        assert_eq!(left_pk.rows[5]["label"], Value::Null);

        // Secondary-index LEFT join: preserves sorted BTreeSet dedup order and NULLs.
        // Selecting `s.id` lets `idx_dim_sec_sk` cover the probe so the planner
        // picks BatchedIndexNestedLoopLeftJoin.
        let left_sec = run_sql(
            &state,
            "SELECT l.id, s.id AS sid FROM probe_left l LEFT JOIN dim_sec s ON s.sk = l.sk AND l.id <> 999 ORDER BY l.id, s.id",
            &default_mem,
        )
        .expect("secondary left join");
        assert_eq!(
            left_sec
                .rows
                .iter()
                .map(|r| (r["id"].clone(), r["sid"].clone()))
                .collect::<Vec<_>>(),
            vec![
                (Value::Int(1), Value::Int(1)),
                (Value::Int(1), Value::Int(2)),
                (Value::Int(2), Value::Int(1)),
                (Value::Int(2), Value::Int(2)),
                (Value::Int(3), Value::Int(3)),
                (Value::Int(4), Value::Null),
                (Value::Int(5), Value::Null),
                (Value::Int(6), Value::Int(1)),
                (Value::Int(6), Value::Int(2)),
            ]
        );

        // Tiny batch_rows forces repeated flush-and-reinsert across duplicate keys.
        let tiny_rows_mem = ExecutionMemoryConfig {
            batch_rows: NonZeroUsize::new(2).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        let batched_pk = run_sql(
            &state,
            "SELECT l.id, d.label FROM probe_left l LEFT JOIN dim_pk d ON d.rk = l.rk ORDER BY l.id",
            &tiny_rows_mem,
        )
        .expect("batched pk left join");
        assert_eq!(batched_pk.rows, left_pk.rows);

        let batched_sec = run_sql(
            &state,
            "SELECT l.id, s.id AS sid FROM probe_left l LEFT JOIN dim_sec s ON s.sk = l.sk AND l.id <> 999 ORDER BY l.id, s.id",
            &tiny_rows_mem,
        )
        .expect("batched secondary left join");
        assert_eq!(batched_sec.rows, left_sec.rows);

        // Verify operator kind actually exercised BatchedIndex on PK and secondary joins.
        for (name, out) in [
            ("inner_pk", &inner_pk),
            ("left_pk", &left_pk),
            ("left_sec", &left_sec),
        ] {
            assert!(
                out.operator_cardinality_profiles.iter().any(|p| matches!(
                    p.operator,
                    RelationalOperatorKind::BatchedIndexNestedLoopJoin
                        | RelationalOperatorKind::BatchedIndexNestedLoopLeftJoin
                )),
                "expected BatchedIndex join plan for {name}, got {:?}",
                out.operator_cardinality_profiles
            );
        }

        // Tiny batch_payload_bytes that fits input rows but exceeds the probe
        // cache overhead fails closed cleanly.
        let tight_cache_mem = ExecutionMemoryConfig {
            batch_payload_bytes: NonZeroUsize::new(1024).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        let cache_err = run_sql(
            &state,
            "SELECT l.id, d.label FROM probe_left l LEFT JOIN dim_pk d ON d.rk = l.rk ORDER BY l.id",
            &tight_cache_mem,
        )
        .expect_err("tight cache budget must fail closed");
        assert!(
            cache_err
                .to_string()
                .contains("RelationalBatchedIndexJoin cache exceeds batch_payload_bytes 1024"),
            "{cache_err}"
        );

        // Tight batch_payload_bytes paired with batch_rows=2 flushes before
        // cache growth exceeds the budget and preserves exact output.
        let tight_multi_flush_mem = ExecutionMemoryConfig {
            batch_rows: NonZeroUsize::new(2).expect("non-zero"),
            batch_payload_bytes: NonZeroUsize::new(4096).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        let tight_pk = run_sql(
            &state,
            "SELECT l.id, d.label FROM probe_left l LEFT JOIN dim_pk d ON d.rk = l.rk ORDER BY l.id",
            &tight_multi_flush_mem,
        )
        .expect("tight multi-flush pk left join");
        assert_eq!(tight_pk.rows, left_pk.rows);

        // Payload-driven flush on repeated duplicate keys exercises the
        // flush-and-reinsert-as-key_id-0 path under batch_rows > row count.
        let dup_state = exec_ddl(
            RelationalState::default(),
            &[
                "CREATE TABLE dup_l (id BIGINT PRIMARY KEY, rk TEXT)",
                "CREATE TABLE dup_r (rk TEXT PRIMARY KEY, label TEXT NOT NULL)",
                "INSERT INTO dup_r (rk, label) VALUES ('ap', 'asia')",
                "INSERT INTO dup_l (id, rk) VALUES \
                    (1, 'ap'), (2, 'ap'), (3, 'ap'), (4, 'ap'), \
                    (5, 'ap'), (6, 'ap'), (7, 'ap'), (8, 'ap')",
            ],
        );
        let payload_flush_mem = ExecutionMemoryConfig {
            batch_rows: NonZeroUsize::new(64).expect("non-zero"),
            batch_payload_bytes: NonZeroUsize::new(2048).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        let payload_flush_out = run_sql(
            &dup_state,
            "SELECT l.id, d.label FROM dup_l l INNER JOIN dup_r d ON d.rk = l.rk ORDER BY l.id",
            &payload_flush_mem,
        )
        .expect("payload-driven duplicate-key flush");
        assert_eq!(payload_flush_out.rows.len(), 8);

        // Oversized single row fails closed without leaking budget.
        let tiny_payload_mem = ExecutionMemoryConfig {
            batch_payload_bytes: NonZeroUsize::new(1).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        let err = run_sql(
            &state,
            "SELECT l.id, d.label FROM probe_left l INNER JOIN dim_pk d ON d.rk = l.rk",
            &tiny_payload_mem,
        )
        .expect_err("oversized row must fail");
        assert!(
            err.to_string()
                .contains("RelationalBatchedIndexJoin input row exceeds batch_payload_bytes 1"),
            "{err}"
        );
    }

    #[test]
    fn batched_index_join_borrowed_key_handles_composite_decimal_bigint_and_neg_zero() {
        let state = exec_ddl(
            RelationalState::default(),
            &[
                "CREATE TABLE comp_left (id BIGINT PRIMARY KEY, k1 BIGINT, k2 TEXT, k3 BIGINT)",
                "CREATE TABLE comp_two (k1 BIGINT, k2 TEXT, v TEXT NOT NULL, PRIMARY KEY (k1, k2))",
                "CREATE TABLE comp_three (k1 BIGINT, k2 TEXT, k3 BIGINT, v TEXT NOT NULL, PRIMARY KEY (k1, k2, k3))",
                "INSERT INTO comp_two (k1, k2, v) VALUES (1, 'a', 'two-1a'), (2, 'b', 'two-2b')",
                "INSERT INTO comp_three (k1, k2, k3, v) VALUES (1, 'a', 10, 'three-1a10')",
                "INSERT INTO comp_left (id, k1, k2, k3) VALUES \
                    (1, 1, 'a', 10), (2, 1, 'a', 10), (3, 1, NULL, 10), (4, 2, 'b', 99)",
            ],
        );

        let mem = ExecutionMemoryConfig::default();
        let two_out = run_sql(
            &state,
            "SELECT l.id, t.v FROM comp_left l LEFT JOIN comp_two t ON t.k1 = l.k1 AND t.k2 = l.k2 AND l.id <> 999 ORDER BY l.id",
            &mem,
        )
        .expect("2-column composite join");
        assert!(
            two_out
                .operator_cardinality_profiles
                .iter()
                .any(|p| matches!(
                    p.operator,
                    RelationalOperatorKind::BatchedIndexNestedLoopJoin
                        | RelationalOperatorKind::BatchedIndexNestedLoopLeftJoin
                )),
            "expected BatchedIndex join plan for two_out, got {:?}",
            two_out.operator_cardinality_profiles
        );
        assert_eq!(
            two_out
                .rows
                .iter()
                .map(|r| r["v"].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("two-1a".into()),
                Value::String("two-1a".into()),
                Value::Null,
                Value::String("two-2b".into()),
            ]
        );

        let three_out = run_sql(
            &state,
            "SELECT l.id, t.v FROM comp_left l LEFT JOIN comp_three t ON t.k1 = l.k1 AND t.k2 = l.k2 AND t.k3 = l.k3 AND l.id <> 999 ORDER BY l.id",
            &mem,
        )
        .expect("3-column composite join");
        assert!(
            three_out
                .operator_cardinality_profiles
                .iter()
                .any(|p| matches!(
                    p.operator,
                    RelationalOperatorKind::BatchedIndexNestedLoopJoin
                        | RelationalOperatorKind::BatchedIndexNestedLoopLeftJoin
                )),
            "expected BatchedIndex join plan for three_out, got {:?}",
            three_out.operator_cardinality_profiles
        );
        assert_eq!(
            three_out
                .rows
                .iter()
                .map(|r| r["v"].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("three-1a10".into()),
                Value::String("three-1a10".into()),
                Value::Null,
                Value::Null,
            ]
        );

        // BorrowedProbeKey unit checks for Decimal/BigInt coercion, fractional
        // Decimal returning None, -0.0 vs +0.0 bit-exact ordering, and exact
        // access::bound_join_key error strings.
        let dec_val = RelationalValue::Decimal("12.5".parse().expect("decimal"));
        let int_dec = RelationalValue::Decimal("12.0".parse().expect("decimal"));
        let neg_zero = RelationalValue::DoublePrecision(-0.0);
        let pos_zero = RelationalValue::DoublePrecision(0.0);

        let k_neg = BorrowedProbeKey::One(BorrowedProbeValue::Ref(&neg_zero));
        let k_pos = RelationalKey(vec![pos_zero.clone()]);
        assert_eq!(k_neg.cmp_owned(&k_pos), Ordering::Less);
        assert_eq!(
            BorrowedProbeKey::One(BorrowedProbeValue::Ref(&pos_zero)).cmp_owned(&k_pos),
            Ordering::Equal
        );

        let dec_schema_state = exec_ddl(
            RelationalState::default(),
            &[
                "CREATE TABLE dec_tgt (id BIGINT PRIMARY KEY, note TEXT)",
                "CREATE TABLE txt_tgt (id TEXT PRIMARY KEY, note TEXT)",
            ],
        );
        let dec_schema = dec_schema_state.table_schema("dec_tgt").expect("dec_tgt");
        let txt_schema = dec_schema_state.table_schema("txt_tgt").expect("txt_tgt");
        let empty_pk = RelationalKey(Vec::new());
        let dummy_data = RelationalRow::new(vec![int_dec.clone(), dec_val]);
        let dummy_meta = super::super::BindingMeta {
            binding: BindingId::new(0),
            qualifier: "src",
            schema: dec_schema,
        };
        let dummy_row = BoundRow::single(Binding::new(
            &dummy_meta,
            Some(RelationalRowSource::BorrowedMemory {
                primary_key: &empty_pk,
                row: &dummy_data,
                fields: MemoryFieldSet::Prefix(2),
            }),
        ));
        let cols_exact = [(
            "id".to_string(),
            SqlColumnRef {
                qualifier: Some("src".to_string()),
                name: "id".to_string(),
            },
        )];
        let cols_frac = [(
            "id".to_string(),
            SqlColumnRef {
                qualifier: Some("src".to_string()),
                name: "note".to_string(),
            },
        )];
        let cols_missing = [(
            "nope".to_string(),
            SqlColumnRef {
                qualifier: Some("src".to_string()),
                name: "id".to_string(),
            },
        )];
        let prep_exact = PreparedProbeColumns {
            schema: dec_schema,
            columns: &cols_exact,
            positions: vec![dec_schema.column_position("id")],
        };
        let owned_exact = prep_exact
            .resolve(&dummy_row)
            .expect("exact decimal->bigint")
            .expect("non-null")
            .to_owned_key();
        assert_eq!(
            owned_exact,
            RelationalKey(vec![RelationalValue::BigInt(12)])
        );

        let prep_frac = PreparedProbeColumns {
            schema: dec_schema,
            columns: &cols_frac,
            positions: vec![dec_schema.column_position("id")],
        };
        assert!(prep_frac
            .resolve(&dummy_row)
            .expect("fractional decimal->bigint")
            .is_none());

        let prep_missing = PreparedProbeColumns {
            schema: dec_schema,
            columns: &cols_missing,
            positions: vec![None],
        };
        let got_missing = prep_missing.resolve(&dummy_row).err().expect("missing col");
        let exp_missing =
            super::super::access::bound_join_key(&dummy_row, dec_schema, &cols_missing)
                .expect_err("expected missing col");
        assert_eq!(got_missing.to_string(), exp_missing.to_string());

        let prep_incompat = PreparedProbeColumns {
            schema: txt_schema,
            columns: &cols_exact,
            positions: vec![txt_schema.column_position("id")],
        };
        let got_incompat = prep_incompat
            .resolve(&dummy_row)
            .err()
            .expect("incompatible type");
        let exp_incompat =
            super::super::access::bound_join_key(&dummy_row, txt_schema, &cols_exact)
                .expect_err("expected incompatible type");
        assert_eq!(got_incompat.to_string(), exp_incompat.to_string());

        // BigInt -> Decimal coercion keeps exact owned value and ordering.
        let int_data = RelationalRow::new(vec![RelationalValue::BigInt(7), RelationalValue::Null]);
        let int_meta = super::super::BindingMeta {
            binding: BindingId::new(0),
            qualifier: "src",
            schema: dec_schema,
        };
        let int_row = BoundRow::single(Binding::new(
            &int_meta,
            Some(RelationalRowSource::BorrowedMemory {
                primary_key: &empty_pk,
                row: &int_data,
                fields: MemoryFieldSet::Prefix(2),
            }),
        ));
        let dec_col_state = exec_ddl(
            RelationalState::default(),
            &["CREATE TABLE dec_key_tgt (id DECIMAL(10, 2) PRIMARY KEY)"],
        );
        let dec_key_schema = dec_col_state
            .table_schema("dec_key_tgt")
            .expect("dec_key_tgt");
        let prep_dec = PreparedProbeColumns {
            schema: dec_key_schema,
            columns: &cols_exact,
            positions: vec![dec_key_schema.column_position("id")],
        };
        let coerced = prep_dec
            .resolve(&int_row)
            .expect("bigint->decimal")
            .expect("non-null")
            .to_owned_key();
        assert_eq!(
            coerced,
            RelationalKey(vec![RelationalValue::Decimal(7i64.into())])
        );
    }

    #[test]
    fn read_points_sources_borrows_memory_dedups_and_falls_back_on_overflow() {
        let big = "overflow-".repeat(2048);
        let state = exec_ddl(
            RelationalState::default(),
            &[
                "CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT NOT NULL)",
                "INSERT INTO docs (id, body) VALUES (1, 'short-1'), (2, 'short-2')",
                &format!("INSERT INTO docs (id, body) VALUES (3, '{big}')"),
            ],
        );
        let fields = crate::field_plan::RelationalFieldPlan::all_columns("docs", 2);
        let task = hawdb_core::RuntimeTaskContext::default();
        let runtime = crate::row_runtime::RelationalRowRuntime::new(
            &state,
            None,
            None,
            fields,
            Default::default(),
            Default::default(),
            &task,
        );
        let k1 = RelationalKey(vec![RelationalValue::BigInt(1)]);
        let k2 = RelationalKey(vec![RelationalValue::BigInt(2)]);
        let k3 = RelationalKey(vec![RelationalValue::BigInt(3)]);
        let k_missing = RelationalKey(vec![RelationalValue::BigInt(99)]);
        let keys = vec![k3.clone(), k1.clone(), k_missing, k1.clone(), k2];
        let mut sorted_ids: Vec<usize> = (0..keys.len()).collect();
        sorted_ids.sort_by(|&a, &b| keys[a].cmp(&keys[b]));

        let sources = runtime
            .read_points_sources("docs", &keys, &sorted_ids)
            .expect("read_points_sources");
        assert_eq!(sources.len(), 5);
        // k3 (overflow) falls back to Owned with hydrated value.
        let s3 = sources[0].as_ref().expect("k3 present");
        assert!(!s3.is_borrowed_memory());
        assert_eq!(s3.value(1).unwrap(), &RelationalValue::Text(big));
        // k1 (appears twice) is BorrowedMemory at both input positions.
        let s1a = sources[1].as_ref().expect("k1a present");
        let s1b = sources[3].as_ref().expect("k1b present");
        assert!(s1a.is_borrowed_memory());
        assert!(s1b.is_borrowed_memory());
        assert_eq!(
            s1a.value(1).unwrap(),
            &RelationalValue::Text("short-1".into())
        );
        assert_eq!(
            s1b.value(1).unwrap(),
            &RelationalValue::Text("short-1".into())
        );
        assert_eq!(
            s1a.resident_bytes(),
            s1a.clone().into_owned().resident_bytes()
        );
        // Missing key stays None.
        assert!(sources[2].is_none());
        // k2 is BorrowedMemory.
        let s2 = sources[4].as_ref().expect("k2 present");
        assert!(s2.is_borrowed_memory());
        assert_eq!(
            s2.value(1).unwrap(),
            &RelationalValue::Text("short-2".into())
        );
        assert_eq!(runtime.evidence().rows_visited, 3);
    }

    #[test]
    fn batched_index_join_secondary_covering_and_overflow_fallback() {
        let big = "payload-".repeat(2048);
        let state = exec_ddl(
            RelationalState::default(),
            &[
                "CREATE TABLE p_left (id BIGINT PRIMARY KEY, sk TEXT, rk BIGINT)",
                "CREATE TABLE p_cov (id BIGINT PRIMARY KEY, sk TEXT, val BIGINT)",
                "CREATE INDEX idx_p_cov_sk ON p_cov (sk, val)",
                "CREATE TABLE p_ovf (rk BIGINT PRIMARY KEY, body TEXT NOT NULL)",
                "INSERT INTO p_cov (id, sk, val) VALUES (10, 'a', 100), (11, 'a', 200), (12, 'b', 300)",
                "INSERT INTO p_ovf (rk, body) VALUES (1, 'tiny')",
                &format!("INSERT INTO p_ovf (rk, body) VALUES (2, '{big}')"),
                "INSERT INTO p_left (id, sk, rk) VALUES (1, 'a', 1), (2, 'a', 2), (3, 'c', 9)",
            ],
        );
        let mem = ExecutionMemoryConfig::default();
        let cov = run_sql(
            &state,
            "SELECT l.id, c.val FROM p_left l LEFT JOIN p_cov c ON c.sk = l.sk AND l.id <> 999 ORDER BY l.id, c.val",
            &mem,
        )
        .expect("covering secondary batched left join");
        assert_eq!(
            cov.rows
                .iter()
                .map(|r| (r["id"].clone(), r["val"].clone()))
                .collect::<Vec<_>>(),
            vec![
                (Value::Int(1), Value::Int(100)),
                (Value::Int(1), Value::Int(200)),
                (Value::Int(2), Value::Int(100)),
                (Value::Int(2), Value::Int(200)),
                (Value::Int(3), Value::Null),
            ]
        );
        let ovf = run_sql(
            &state,
            "SELECT l.id, o.body FROM p_left l LEFT JOIN p_ovf o ON o.rk = l.rk AND l.id <> 999 ORDER BY l.id",
            &mem,
        )
        .expect("overflow pk batched left join");
        assert_eq!(ovf.rows.len(), 3);
        assert_eq!(ovf.rows[0]["body"], Value::String("tiny".into()));
        assert_eq!(ovf.rows[1]["body"], Value::String(big));
        assert_eq!(ovf.rows[2]["body"], Value::Null);
    }

    #[test]
    fn batched_index_join_reuses_unique_key_slots_and_scrubs_large_varlen_keys() {
        // Direct unit check for slot recycling: scalar and small varlen buffers
        // keep capacity, while oversized Text/Bytea and Vector values are dropped.
        let mut pooled = vec![
            RelationalKey(vec![
                RelationalValue::BigInt(42),
                RelationalValue::Text("short-key".to_string()),
                RelationalValue::Bytea(vec![1, 2, 3, 4]),
            ]),
            RelationalKey(vec![
                RelationalValue::BigInt(99),
                RelationalValue::Text("x".repeat(MAX_POOLED_VARLEN_KEY_CAPACITY + 16)),
                RelationalValue::Bytea(vec![7; MAX_POOLED_VARLEN_KEY_CAPACITY + 16]),
            ]),
            RelationalKey(vec![RelationalValue::Vector(
                hawdb_core::Vector::new(&[1.0, 2.0]).expect("vector"),
            )]),
        ];
        let short_text_ptr = match &pooled[0].0[1] {
            RelationalValue::Text(s) => s.as_ptr(),
            other => panic!("expected Text, got {other:?}"),
        };
        let short_bytea_ptr = match &pooled[0].0[2] {
            RelationalValue::Bytea(b) => b.as_ptr(),
            other => panic!("expected Bytea, got {other:?}"),
        };
        let mut active = pooled.len();
        recycle_unique_keys(&mut pooled, &mut active, true);
        assert_eq!(active, 0);
        // Scalar remains intact; small Text/Bytea keep allocation with len 0.
        assert_eq!(pooled[0].0[0], RelationalValue::BigInt(42));
        match &pooled[0].0[1] {
            RelationalValue::Text(s) => {
                assert!(s.is_empty());
                assert_eq!(s.as_ptr(), short_text_ptr);
            }
            other => panic!("expected cleared Text, got {other:?}"),
        }
        match &pooled[0].0[2] {
            RelationalValue::Bytea(b) => {
                assert!(b.is_empty());
                assert_eq!(b.as_ptr(), short_bytea_ptr);
            }
            other => panic!("expected cleared Bytea, got {other:?}"),
        }
        // Oversized Text/Bytea and Vector are released to Null.
        assert_eq!(pooled[1].0[1], RelationalValue::Null);
        assert_eq!(pooled[1].0[2], RelationalValue::Null);
        assert_eq!(pooled[2].0[0], RelationalValue::Null);

        // Overwriting the recycled slot reuses the exact same small Text/Bytea buffer
        // and replaces scrubbed Null with the next batch's value.
        let v_int = RelationalValue::BigInt(7);
        let v_txt = RelationalValue::Text("next".to_string());
        let v_bytes = RelationalValue::Bytea(vec![9, 8]);
        let key_small = BorrowedProbeKey::Many(vec![
            BorrowedProbeValue::Ref(&v_int),
            BorrowedProbeValue::Ref(&v_txt),
            BorrowedProbeValue::Ref(&v_bytes),
        ]);
        key_small.write_into_key(&mut pooled[0]);
        assert_eq!(pooled[0].0[0], RelationalValue::BigInt(7));
        match &pooled[0].0[1] {
            RelationalValue::Text(s) => {
                assert_eq!(s, "next");
                assert_eq!(s.as_ptr(), short_text_ptr);
            }
            other => panic!("expected reused Text, got {other:?}"),
        }
        match &pooled[0].0[2] {
            RelationalValue::Bytea(b) => {
                assert_eq!(b, &[9, 8]);
                assert_eq!(b.as_ptr(), short_bytea_ptr);
            }
            other => panic!("expected reused Bytea, got {other:?}"),
        }
        key_small.write_into_key(&mut pooled[1]);
        assert_eq!(pooled[1].0[1], RelationalValue::Text("next".to_string()));
        assert_eq!(pooled[1].0[2], RelationalValue::Bytea(vec![9, 8]));

        // Scalar-only fast recycle skips varlen scrubbing entirely.
        let mut scalar_only = vec![RelationalKey(vec![RelationalValue::BigInt(5)])];
        let mut scalar_active = 1;
        recycle_unique_keys(&mut scalar_only, &mut scalar_active, false);
        assert_eq!(scalar_active, 0);
        assert_eq!(scalar_only[0].0[0], RelationalValue::BigInt(5));

        // Multi-batch SQL regression: Text, Bytea, and wide 4-column composite keys
        // with repeated flush-and-reuse, NULLs, and oversized Text keys (> 64 B).
        let big_a = "bigkey-a-".repeat(12);
        let big_b = "bigkey-b-".repeat(12);
        let mut state = exec_ddl(
            RelationalState::default(),
            &[
                "CREATE TABLE txt_dim (k TEXT PRIMARY KEY, v BIGINT NOT NULL)",
                "CREATE TABLE txt_fact (id BIGINT PRIMARY KEY, k TEXT, tag BIGINT NOT NULL)",
                "CREATE TABLE bin_dim (k BYTEA PRIMARY KEY, v BIGINT NOT NULL)",
                "CREATE TABLE bin_fact (id BIGINT PRIMARY KEY, k BYTEA, tag BIGINT NOT NULL)",
                "CREATE TABLE wide_dim (k1 BIGINT, k2 BIGINT, k3 BIGINT, k4 TEXT, v TEXT NOT NULL, PRIMARY KEY (k1, k2, k3, k4))",
                "CREATE TABLE wide_fact (id BIGINT PRIMARY KEY, k1 BIGINT, k2 BIGINT, k3 BIGINT, k4 TEXT, tag BIGINT NOT NULL)",
                &format!("INSERT INTO txt_dim (k, v) VALUES ('alpha', 1), ('beta', 2), ('gamma', 3), ('{big_a}', 4), ('{big_b}', 5)"),
                &format!("INSERT INTO txt_fact (id, k, tag) VALUES \
                    (1, '{big_a}', 1), (2, 'alpha', 2), (3, 'beta', 3), (4, '{big_b}', 4), \
                    (5, 'gamma', 5), (6, NULL, 6), (7, 'alpha', 7), (8, '{big_a}', 8), \
                    (9, 'missing', 9), (10, 'beta', 10)"),
                "INSERT INTO wide_dim (k1, k2, k3, k4, v) VALUES \
                    (1, 2, 3, 'w1', 'one'), (4, 5, 6, 'w2', 'two'), (7, 8, 9, 'w3', 'three')",
                "INSERT INTO wide_fact (id, k1, k2, k3, k4, tag) VALUES \
                    (1, 1, 2, 3, 'w1', 1), (2, 4, 5, 6, 'w2', 2), (3, 7, 8, 9, 'w3', 3), \
                    (4, 1, 2, NULL, 'w1', 4), (5, 4, 5, 6, 'w2', 5), (6, 1, 2, 3, 'w1', 6), \
                    (7, 7, 8, 9, 'w3', 7), (8, 9, 9, 9, 'miss', 8)",
            ],
        );
        let exec_params = |st: RelationalState, sql: &str, params: &[Value]| {
            let tx = compile_relational_statement_sql(sql, params, &st).expect("compile param sql");
            st.stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage param sql")
        };
        let big_bin = vec![0xabu8; MAX_POOLED_VARLEN_KEY_CAPACITY + 16];
        for (bytes, val) in [
            (vec![1u8, 2], 11i64),
            (vec![3u8, 4], 22),
            (vec![5u8, 6], 33),
            (big_bin.clone(), 44),
        ] {
            state = exec_params(
                state,
                "INSERT INTO bin_dim (k, v) VALUES ($1, $2)",
                &[Value::Binary(bytes), Value::Int(val)],
            );
        }
        for (id, bytes) in [
            (1i64, Some(big_bin)),
            (2, Some(vec![1u8, 2])),
            (3, Some(vec![3u8, 4])),
            (4, None),
            (5, Some(vec![5u8, 6])),
            (6, Some(vec![1u8, 2])),
            (7, Some(vec![9u8, 9])),
            (8, Some(vec![5u8, 6])),
        ] {
            let k_param = bytes.map_or(Value::Null, Value::Binary);
            state = exec_params(
                state,
                "INSERT INTO bin_fact (id, k, tag) VALUES ($1, $2, $3)",
                &[Value::Int(id), k_param, Value::Int(id)],
            );
        }
        let single_batch = ExecutionMemoryConfig::default();
        let multi_batch = ExecutionMemoryConfig {
            batch_rows: NonZeroUsize::new(2).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        for (name, sql) in [
            (
                "txt_left",
                "SELECT f.id, d.v FROM txt_fact f LEFT JOIN txt_dim d ON d.k = f.k AND f.tag <> 999 ORDER BY f.id",
            ),
            (
                "bin_left",
                "SELECT f.id, d.v FROM bin_fact f LEFT JOIN bin_dim d ON d.k = f.k AND f.tag <> 999 ORDER BY f.id",
            ),
            (
                "wide_left",
                "SELECT f.id, d.v FROM wide_fact f LEFT JOIN wide_dim d ON d.k1 = f.k1 AND d.k2 = f.k2 AND d.k3 = f.k3 AND d.k4 = f.k4 AND f.tag <> 999 ORDER BY f.id",
            ),
        ] {
            let expected = run_sql(&state, sql, &single_batch).expect(name);
            let actual = run_sql(&state, sql, &multi_batch).expect(name);
            assert!(
                actual.operator_cardinality_profiles.iter().any(|p| matches!(
                    p.operator,
                    RelationalOperatorKind::BatchedIndexNestedLoopJoin
                        | RelationalOperatorKind::BatchedIndexNestedLoopLeftJoin
                )),
                "expected BatchedIndex join plan for {name}, got {:?}",
                actual.operator_cardinality_profiles
            );
            assert_eq!(actual.rows, expected.rows, "mismatch for {name}");
        }

        // Tight batch_payload_bytes across multiple flushes rejects oversized
        // batch cache cleanly while preserving valid multi-batch execution.
        let tight_err = run_sql(
            &state,
            "SELECT f.id, d.v FROM txt_fact f LEFT JOIN txt_dim d ON d.k = f.k AND f.tag <> 999 ORDER BY f.id",
            &ExecutionMemoryConfig {
                batch_rows: NonZeroUsize::new(2).expect("non-zero"),
                batch_payload_bytes: NonZeroUsize::new(512).expect("non-zero"),
                ..ExecutionMemoryConfig::default()
            },
        )
        .expect_err("tight payload budget must fail closed on oversized Text batch");
        assert!(
            tight_err.to_string().contains("RelationalBatchedIndexJoin"),
            "{tight_err}"
        );

        // Payload-driven flush on a large Text key followed by smaller keys still
        // succeeds when batch_payload_bytes fits one row/key at a time.
        let tight_ok = run_sql(
            &state,
            "SELECT f.id, d.v FROM txt_fact f LEFT JOIN txt_dim d ON d.k = f.k AND f.tag <> 999 ORDER BY f.id",
            &ExecutionMemoryConfig {
                batch_rows: NonZeroUsize::new(2).expect("non-zero"),
                batch_payload_bytes: NonZeroUsize::new(4096).expect("non-zero"),
                ..ExecutionMemoryConfig::default()
            },
        )
        .expect("payload-bounded multi-batch text join");
        let full_txt = run_sql(
            &state,
            "SELECT f.id, d.v FROM txt_fact f LEFT JOIN txt_dim d ON d.k = f.k AND f.tag <> 999 ORDER BY f.id",
            &single_batch,
        )
        .expect("single-batch text join");
        assert_eq!(tight_ok.rows, full_txt.rows);
    }

    #[test]
    fn batched_index_join_flat_locators_cover_covering_non_covering_dups_and_left_null() {
        let state = exec_ddl(
            RelationalState::default(),
            &[
                "CREATE TABLE lf (id BIGINT PRIMARY KEY, k BIGINT, tag BIGINT)",
                "CREATE TABLE rd (id BIGINT PRIMARY KEY, k BIGINT, v TEXT)",
                "CREATE INDEX idx_rd_k ON rd (k)",
                "CREATE INDEX idx_rd_k_cov ON rd (k, v)",
                "INSERT INTO lf (id, k, tag) VALUES (1, 10, 1), (2, NULL, 1), (3, 10, 1), (4, 99, 1), (5, 20, 1)",
                "INSERT INTO rd (id, k, v) VALUES (100, 10, 'a'), (101, 10, 'b'), (102, 20, 'c'), (103, 30, 'd')",
            ],
        );
        let single = ExecutionMemoryConfig {
            batch_rows: NonZeroUsize::new(16).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        let multi = ExecutionMemoryConfig {
            batch_rows: NonZeroUsize::new(2).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        for query in [
            // Non-covering secondary index (reads rd.id, rd.k, rd.v) with duplicate keys & LEFT/NULL.
            "SELECT lf.id, rd.id AS rid, rd.v FROM lf LEFT JOIN rd ON rd.k = lf.k AND lf.tag <> 999 ORDER BY lf.id, rid",
            // Covering secondary index (reads only rd.k, rd.v) with duplicate keys & INNER.
            "SELECT lf.id, rd.v FROM lf JOIN rd ON rd.k = lf.k AND lf.tag <> 999 ORDER BY lf.id, rd.v",
            // Unmatched batch (total_locators == 0) under LEFT JOIN.
            "SELECT lf.id, rd.id AS rid FROM lf LEFT JOIN rd ON rd.k = lf.k AND lf.tag <> 999 WHERE lf.k = 99 ORDER BY lf.id",
        ] {
            let a = run_sql(&state, query, &single).expect("single batch");
            let b = run_sql(&state, query, &multi).expect("multi batch");
            assert_eq!(a.rows, b.rows, "mismatch for {query}");
        }
    }

    #[test]
    fn batched_index_join_borrowed_predicates_and_left_row_move_cover_all_paths() {
        let state = exec_ddl(
            RelationalState::default(),
            &[
                "CREATE TABLE lf (id BIGINT PRIMARY KEY, k BIGINT, tag BIGINT)",
                "CREATE TABLE rd (id BIGINT PRIMARY KEY, k BIGINT, bonus BIGINT, v TEXT)",
                "CREATE INDEX idx_rd_k ON rd (k)",
                // Covers NULL key (1), missing probe key (2), all-filtered (3, k=10 tag=0),
                // partial match keeping last row (4, k=10 tag=5), keeping non-last row (5, k=20),
                // and PK join match + miss.
                "INSERT INTO lf (id, k, tag) VALUES (1, NULL, 5), (2, 999, 5), (3, 10, 0), (4, 10, 5), (5, 20, 5), (6, 100, 5), (7, 101, 5)",
                "INSERT INTO rd (id, k, bonus, v) VALUES (100, 10, 1, 'drop'), (101, 10, 7, 'keep'), (102, 20, 8, 'first'), (103, 20, 0, 'last')",
            ],
        );
        let single = ExecutionMemoryConfig {
            batch_rows: NonZeroUsize::new(16).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        let multi = ExecutionMemoryConfig {
            batch_rows: NonZeroUsize::new(2).expect("non-zero"),
            ..ExecutionMemoryConfig::default()
        };
        for (query, expected_len) in [
            // Cross-table residual predicate over secondary index with LEFT JOIN covering
            // NULL key, absent index key, all-rejected candidates, last-row match, and non-last match.
            (
                "SELECT lf.id, rd.id AS rid, rd.v FROM lf LEFT JOIN rd ON rd.k = lf.k AND lf.tag + rd.bonus > 10 ORDER BY lf.id, rid",
                7,
            ),
            // Same with INNER JOIN.
            (
                "SELECT lf.id, rd.id AS rid FROM lf JOIN rd ON rd.k = lf.k AND lf.tag + rd.bonus > 10 ORDER BY lf.id, rid",
                2,
            ),
            // Primary-key batched index join (rows.len() == 1) with LEFT JOIN and residual predicate.
            (
                "SELECT lf.id, rd.id AS rid FROM lf LEFT JOIN rd ON rd.id = lf.k AND lf.tag + rd.bonus > 10 ORDER BY lf.id",
                7,
            ),
            // Early stop via LIMIT across multiple flushes.
            (
                "SELECT lf.id, rd.id AS rid FROM lf LEFT JOIN rd ON rd.k = lf.k AND lf.tag + rd.bonus > 10 ORDER BY lf.id LIMIT 3",
                3,
            ),
        ] {
            let a = run_sql(&state, query, &single).expect("single batch");
            let b = run_sql(&state, query, &multi).expect("multi batch");
            assert_eq!(a.rows.len(), expected_len, "len mismatch for {query}");
            assert_eq!(a.rows, b.rows, "batch mismatch for {query}");
        }
    }
}
