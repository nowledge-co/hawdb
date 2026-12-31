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

use super::access::{
    hash_relational_value_ref, resolve_probe_join_columns, resolve_probe_join_key, ProbeJoinKey,
    ResolvedProbeJoinColumn,
};
use super::{
    null_extended_tree_row, predicate_truth, typed_row_set_locator,
    visit_prepared_physical_join_plan_node, with_typed_locator_bound_row_for_scan,
    with_typed_locator_bound_row_for_scan_with_metas, BindingMetaTable, BoundRow, DefaultHasher,
    ExecutorBinding, Hash, Hasher, HawDBError, RefCell, RelationalEquiJoinKeys, RelationalKey,
    RelationalLocatorLayout, RelationalOperatorId, RelationalPhysicalJoinNode,
    RelationalPhysicalOutputSchema, RelationalPhysicalRelation, RelationalPipelineState,
    RelationalRowRuntime, RelationalRowSetLocator, RelationalState, RelationalTableSchema, Result,
    SqlJoinKind, SqlPredicate, Value,
};
use hawdb_core::RuntimeTaskContext;
use hawdb_executor::blocking::{
    AdmittedHashJoin, AdmittedHashJoinAdapter, AdmittedHashJoinCandidate, AdmittedHashJoinControl,
    AdmittedHashJoinRecord, AdmittedHashJoinSide,
};
use hawdb_executor::kernel::OperatorMemoryTracker;
use hawdb_executor::pipeline::runtime_checkpoint;
use hawdb_executor::{
    BlockingOperatorMemoryReport, ExecutionMemoryConfig, QueryMemoryAccount, QueryMemoryClass,
    QueryMemoryLedger,
};
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::BuildHasher;

pub(super) const HASH_JOIN_SPILL_BINDING_NAME: &str = "__hawdb_relational_hash_locator";
const HASH_JOIN_OPERATOR_NAME: &str = "RelationalHashJoin";

pub(super) fn hash_join_spill_locator(
    binding: &ExecutorBinding,
) -> Result<RelationalRowSetLocator> {
    if !binding.nodes.is_empty() || !binding.relationships.is_empty() || binding.values.len() != 1 {
        return Err(HawDBError::StorageIntegrity(
            "hash join spill record has an invalid binding shape".to_string(),
        ));
    }
    let Some(Value::Binary(payload)) = binding.values.get(HASH_JOIN_SPILL_BINDING_NAME) else {
        return Err(HawDBError::StorageIntegrity(
            "hash join spill record has no typed relational locator".to_string(),
        ));
    };
    RelationalRowSetLocator::decode_hash_spill_record(payload)
}

#[inline]
fn combine_bound_rows<'a>(left_row: &BoundRow<'a>, right_row: &BoundRow<'a>) -> BoundRow<'a> {
    BoundRow::combine(left_row, right_row)
}

pub(super) fn visit_hash_join_candidate<'a>(
    context: &HashJoinCandidateContext<'_>,
    pipeline: &RefCell<&mut RelationalPipelineState<'_>>,
    left_row: &BoundRow<'a>,
    right_row: &BoundRow<'a>,
    matched: &mut bool,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
    pipeline.borrow_mut().account_candidate_work()?;
    let combined = combine_bound_rows(left_row, right_row);
    for predicate in context.predicates {
        if predicate_truth(predicate, &combined, context.parameters)? != Some(true) {
            return Ok(true);
        }
    }
    *matched = true;
    pipeline
        .borrow_mut()
        .account_operator_row(context.operator_id)?;
    visit(combined)
}

pub(super) struct HashJoinCandidateContext<'a> {
    pub(super) operator_id: RelationalOperatorId,
    pub(super) predicates: &'a [SqlPredicate],
    pub(super) parameters: &'a [Value],
}

pub(super) fn visit_hash_join_unmatched<'a>(
    operator_id: RelationalOperatorId,
    pipeline: &RefCell<&mut RelationalPipelineState<'_>>,
    left_row: &BoundRow<'a>,
    null_right: &BoundRow<'a>,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
    let combined = combine_bound_rows(left_row, null_right);
    pipeline.borrow_mut().account_operator_row(operator_id)?;
    visit(combined)
}

pub(super) fn relational_physical_relation_locator_layout<'a>(
    state: &'a RelationalState,
    relation: &'a RelationalPhysicalRelation,
) -> Result<RelationalLocatorLayout<'a>> {
    let schema = state.table_schema(&relation.table).ok_or_else(|| {
        HawDBError::Semantic(format!("unknown relational table {}", relation.table))
    })?;
    RelationalLocatorLayout::from_bindings([(
        relation.binding,
        relation.table.as_str(),
        relation.qualifier.as_str(),
        schema,
    )])
}

trait RelationalJoinKeyHash {
    fn hash_as_relational_key(&self, state: &mut impl Hasher);
}

impl RelationalJoinKeyHash for RelationalKey {
    #[inline]
    fn hash_as_relational_key(&self, state: &mut impl Hasher) {
        self.hash(state);
    }
}

fn relational_hash_join_hash(key: &impl RelationalJoinKeyHash) -> u64 {
    let mut hasher = DefaultHasher::new();
    key.hash_as_relational_key(&mut hasher);
    hasher.finish()
}

fn relational_hash_join_hash_probe(key: &ProbeJoinKey<'_>) -> u64 {
    let mut hasher = DefaultHasher::new();
    key.hash_into(&mut hasher);
    hasher.finish()
}

#[inline]
fn relational_hash_join_hash_build(key: &BuildJoinKey<'_>) -> u64 {
    let mut hasher = DefaultHasher::new();
    key.hash_into(&mut hasher);
    hasher.finish()
}

// Only the outer bucket index uses this identity hasher; keys are pre-hashed
// with a per-join `RandomState` and full key equality guards every lookup.
#[derive(Default)]
struct U64IdentityHasher(u64);

impl Hasher for U64IdentityHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(byte);
        }
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

#[derive(Default)]
struct U64IdentityBuildHasher;

impl BuildHasher for U64IdentityBuildHasher {
    type Hasher = U64IdentityHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        U64IdentityHasher::default()
    }
}

fn resolve_build_join_positions(
    schema: &RelationalTableSchema,
    keys: &RelationalEquiJoinKeys,
) -> Vec<Option<usize>> {
    keys.columns
        .iter()
        .map(|(column, _)| schema.column_position(column))
        .collect()
}

/// Compact owned build-side bucket key bounded to `<= size_of::<RelationalKey>()`
/// (`24 B` on 64-bit targets) so `KeyedBuildBucket` never grows `HashMap` slots.
///
/// Single-column scalars are stored inline with zero heap allocation;
/// single-column `Text`/`Bytea` drop the `56 B` `Vec<RelationalValue>` wrapper.
/// `Timestamp*` payloads are stored as little-endian `[u8; 16]` bytes so `i128`
/// alignment does not widen the enum to `32 B`.
#[derive(Debug, Clone)]
enum BuildBucketKey {
    Null,
    Boolean(bool),
    BigInt(i64),
    DoublePrecision(u64),
    Decimal(hawdb_core::Decimal),
    Uuid(hawdb_core::Uuid),
    Timestamp([u8; 16]),
    TimestampTz([u8; 16]),
    Text(Box<str>),
    Bytea(Box<[u8]>),
    Full(Box<[hawdb_storage::relational::RelationalValue]>),
}

#[cfg(target_pointer_width = "64")]
const _: () =
    assert!(std::mem::size_of::<BuildBucketKey>() <= std::mem::size_of::<RelationalKey>());

impl BuildBucketKey {
    #[inline]
    fn from_single_value(value: &hawdb_storage::relational::RelationalValue) -> Self {
        use hawdb_storage::relational::RelationalValue as V;
        match value {
            V::Null => Self::Null,
            V::Boolean(v) => Self::Boolean(*v),
            V::BigInt(v) => Self::BigInt(*v),
            // Preserve bit-exact equality (-0.0/+0.0 and distinct NaN payloads)
            // matching `RelationalValue::eq` and `f64::total_cmp`.
            V::DoublePrecision(v) => Self::DoublePrecision(v.to_bits()),
            V::Decimal(v) => Self::Decimal(*v),
            V::Uuid(v) => Self::Uuid(*v),
            V::Timestamp(v) => Self::Timestamp(v.get().to_le_bytes()),
            V::TimestampTz(v) => Self::TimestampTz(v.get().to_le_bytes()),
            V::Text(v) => Self::Text(v.as_str().into()),
            V::Bytea(v) => Self::Bytea(v.as_slice().into()),
            V::Vector(_) | V::Overflow(_) => Self::Full(Box::new([value.clone()])),
        }
    }

    #[cfg(test)]
    #[inline]
    fn from_relational_key(key: RelationalKey) -> Self {
        if key.0.len() == 1 {
            let single = Self::from_single_value(&key.0[0]);
            if !matches!(single, Self::Full(_)) {
                return single;
            }
        }
        Self::Full(key.0.into_boxed_slice())
    }

    #[inline]
    fn matches_single_value(&self, value: &hawdb_storage::relational::RelationalValue) -> bool {
        use hawdb_storage::relational::RelationalValue as V;
        match (self, value) {
            (Self::Null, V::Null) => true,
            (Self::Boolean(l), V::Boolean(r)) => l == r,
            (Self::BigInt(l), V::BigInt(r)) => l == r,
            (Self::DoublePrecision(l), V::DoublePrecision(r)) => *l == r.to_bits(),
            (Self::Decimal(l), V::Decimal(r)) => l == r,
            (Self::Uuid(l), V::Uuid(r)) => l == r,
            (Self::Timestamp(l), V::Timestamp(r)) => *l == r.get().to_le_bytes(),
            (Self::TimestampTz(l), V::TimestampTz(r)) => *l == r.get().to_le_bytes(),
            (Self::Text(l), V::Text(r)) => l.as_ref() == r.as_str(),
            (Self::Bytea(l), V::Bytea(r)) => l.as_ref() == r.as_slice(),
            (Self::Full(k), r) => k.len() == 1 && k[0] == *r,
            _ => false,
        }
    }

    #[inline]
    fn matches_probe_value(&self, probe: &super::access::ProbeValue<'_>) -> bool {
        use hawdb_storage::relational::RelationalValueRef as V;
        match (self, probe) {
            (Self::BigInt(l), super::access::ProbeValue::BigInt(r)) => l == r,
            (Self::Decimal(l), super::access::ProbeValue::Decimal(r)) => l == r,
            (Self::Null, super::access::ProbeValue::Ref(V::Null)) => true,
            (Self::Boolean(l), super::access::ProbeValue::Ref(V::Boolean(r))) => l == r,
            (Self::BigInt(l), super::access::ProbeValue::Ref(V::BigInt(r))) => l == r,
            (Self::DoublePrecision(l), super::access::ProbeValue::Ref(V::DoublePrecision(r))) => {
                *l == r.to_bits()
            }
            (Self::Decimal(l), super::access::ProbeValue::Ref(V::Decimal(r))) => l == r,
            (Self::Uuid(l), super::access::ProbeValue::Ref(V::Uuid(r))) => l == r,
            (Self::Timestamp(l), super::access::ProbeValue::Ref(V::Timestamp(r))) => {
                *l == r.get().to_le_bytes()
            }
            (Self::TimestampTz(l), super::access::ProbeValue::Ref(V::TimestampTz(r))) => {
                *l == r.get().to_le_bytes()
            }
            (Self::Text(l), super::access::ProbeValue::Ref(V::Text(r))) => l.as_ref() == *r,
            (Self::Bytea(l), super::access::ProbeValue::Ref(V::Bytea(r))) => l.as_ref() == *r,
            (Self::Full(k), super::access::ProbeValue::Ref(r)) => {
                k.len() == 1 && k[0].as_ref() == *r
            }
            (Self::Full(k), super::access::ProbeValue::Decimal(r)) => {
                k.len() == 1 && k[0].as_ref() == V::Decimal(*r)
            }
            (Self::Full(k), super::access::ProbeValue::BigInt(r)) => {
                k.len() == 1 && k[0].as_ref() == V::BigInt(*r)
            }
            _ => false,
        }
    }

    #[inline]
    fn matches_probe(&self, key: &ProbeJoinKey<'_>) -> bool {
        let slice = key.as_slice();
        match (self, slice) {
            (Self::Full(k), _) => {
                use hawdb_storage::relational::RelationalValueRef as V;
                k.len() == slice.len()
                    && k.iter().zip(slice).all(|(owned, probe)| match probe {
                        super::access::ProbeValue::Ref(r) => owned.as_ref() == *r,
                        super::access::ProbeValue::Decimal(r) => owned.as_ref() == V::Decimal(*r),
                        super::access::ProbeValue::BigInt(r) => owned.as_ref() == V::BigInt(*r),
                    })
            }
            (single, [value]) => single.matches_probe_value(value),
            _ => false,
        }
    }

    #[cfg(test)]
    #[inline]
    fn matches_relational_key(&self, key: &RelationalKey) -> bool {
        match (self, key.0.as_slice()) {
            (Self::Full(k), _) => k.as_ref() == key.0.as_slice(),
            (single, [value]) => single.matches_single_value(value),
            _ => false,
        }
    }
}

#[cfg(test)]
impl PartialEq<RelationalKey> for BuildBucketKey {
    fn eq(&self, other: &RelationalKey) -> bool {
        self.matches_relational_key(other)
    }
}

impl RelationalJoinKeyHash for BuildBucketKey {
    fn hash_as_relational_key(&self, state: &mut impl Hasher) {
        use hawdb_storage::relational::RelationalValue as V;
        match self {
            Self::Null => std::slice::from_ref(&V::Null).hash(state),
            Self::Boolean(v) => std::slice::from_ref(&V::Boolean(*v)).hash(state),
            Self::BigInt(v) => std::slice::from_ref(&V::BigInt(*v)).hash(state),
            Self::DoublePrecision(bits) => {
                std::slice::from_ref(&V::DoublePrecision(f64::from_bits(*bits))).hash(state)
            }
            Self::Decimal(v) => std::slice::from_ref(&V::Decimal(*v)).hash(state),
            Self::Uuid(v) => std::slice::from_ref(&V::Uuid(*v)).hash(state),
            Self::Timestamp(bytes) => {
                std::slice::from_ref(&V::Timestamp(i128::from_le_bytes(*bytes).into())).hash(state)
            }
            Self::TimestampTz(bytes) => {
                std::slice::from_ref(&V::TimestampTz(i128::from_le_bytes(*bytes).into()))
                    .hash(state)
            }
            // Spill-only path: hash via `hash_relational_value_ref` (same slice
            // prefix + variant discriminant as `RelationalKey`) with zero alloc.
            Self::Text(v) => {
                1usize.hash(state);
                hash_relational_value_ref(
                    hawdb_storage::relational::RelationalValueRef::Text(v.as_ref()),
                    state,
                );
            }
            Self::Bytea(v) => {
                1usize.hash(state);
                hash_relational_value_ref(
                    hawdb_storage::relational::RelationalValueRef::Bytea(v.as_ref()),
                    state,
                );
            }
            Self::Full(values) => values.as_ref().hash(state),
        }
    }
}

/// Compact borrowed build-side equi-join key referencing `&RelationalValue`
/// directly from the build `BoundRow` with no cross-domain coercion overhead.
enum BuildJoinKey<'a> {
    One(&'a hawdb_storage::relational::RelationalValue),
    Two([&'a hawdb_storage::relational::RelationalValue; 2]),
    Many(Vec<&'a hawdb_storage::relational::RelationalValue>),
}

impl<'a> BuildJoinKey<'a> {
    #[inline]
    fn hash_into(&self, state: &mut impl Hasher) {
        match self {
            Self::One(value) => {
                1usize.hash(state);
                hash_relational_value_ref(value.as_ref(), state);
            }
            Self::Two([left, right]) => {
                2usize.hash(state);
                hash_relational_value_ref(left.as_ref(), state);
                hash_relational_value_ref(right.as_ref(), state);
            }
            Self::Many(values) => {
                values.len().hash(state);
                for value in values {
                    hash_relational_value_ref(value.as_ref(), state);
                }
            }
        }
    }

    #[inline]
    fn matches_bucket(&self, key: &BuildBucketKey) -> bool {
        match (self, key) {
            (Self::One(value), bucket) => bucket.matches_single_value(value),
            (Self::Two([left, right]), BuildBucketKey::Full(k)) => {
                k.len() == 2 && k[0] == **left && k[1] == **right
            }
            (Self::Many(values), BuildBucketKey::Full(k)) => {
                values.len() == k.len()
                    && values
                        .iter()
                        .zip(k.iter())
                        .all(|(left, right)| **left == *right)
            }
            _ => false,
        }
    }

    #[cfg(test)]
    #[inline]
    fn matches_owned(&self, key: &RelationalKey) -> bool {
        match self {
            Self::One(value) => key.0.len() == 1 && key.0[0] == **value,
            Self::Two([left, right]) => {
                key.0.len() == 2 && key.0[0] == **left && key.0[1] == **right
            }
            Self::Many(values) => {
                values.len() == key.0.len()
                    && values
                        .iter()
                        .zip(key.0.iter())
                        .all(|(left, right)| **left == *right)
            }
        }
    }

    #[inline]
    fn estimated_memory_bytes(&self) -> usize {
        let (len, payload) = match self {
            Self::One(value) => (1usize, value.estimated_payload_bytes()),
            Self::Two([left, right]) => (
                2usize,
                left.estimated_payload_bytes()
                    .saturating_add(right.estimated_payload_bytes()),
            ),
            Self::Many(values) => (
                values.len(),
                values.iter().fold(0usize, |acc, value| {
                    acc.saturating_add(value.estimated_payload_bytes())
                }),
            ),
        };
        std::mem::size_of::<RelationalKey>()
            .saturating_add(len.saturating_mul(std::mem::size_of::<
                hawdb_storage::relational::RelationalValue,
            >()))
            .saturating_add(payload)
    }

    #[inline]
    fn to_owned_key(&self) -> RelationalKey {
        match self {
            Self::One(value) => RelationalKey(vec![(*value).clone()]),
            Self::Two([left, right]) => RelationalKey(vec![(*left).clone(), (*right).clone()]),
            Self::Many(values) => {
                RelationalKey(values.iter().map(|value| (*value).clone()).collect())
            }
        }
    }

    #[inline]
    fn to_bucket_key(&self) -> BuildBucketKey {
        match self {
            Self::One(value) => BuildBucketKey::from_single_value(value),
            Self::Two([left, right]) => {
                BuildBucketKey::Full(Box::new([(*left).clone(), (*right).clone()]))
            }
            Self::Many(values) => {
                BuildBucketKey::Full(values.iter().map(|value| (*value).clone()).collect())
            }
        }
    }
}

#[inline]
fn resolve_build_join_key<'a>(
    row: &'a BoundRow<'_>,
    relation: &RelationalPhysicalRelation,
    keys: &RelationalEquiJoinKeys,
    positions: &[Option<usize>],
) -> Result<Option<BuildJoinKey<'a>>> {
    let binding = row
        .bindings
        .iter()
        .find(|binding| binding.binding() == relation.binding)
        .ok_or_else(|| {
            HawDBError::Execution(format!(
                "equi-join relation {} is missing from its row",
                relation.qualifier
            ))
        })?;
    let missing_col = |column: &str| {
        HawDBError::Semantic(format!(
            "equi-join relation {} has no column {column}",
            relation.table
        ))
    };
    match keys.columns.len() {
        1 => {
            let position = positions[0].ok_or_else(|| missing_col(&keys.columns[0].0))?;
            let value = binding.value(position)?;
            if matches!(value, hawdb_storage::relational::RelationalValue::Null) {
                return Ok(None);
            }
            Ok(Some(BuildJoinKey::One(value)))
        }
        2 => {
            let pos0 = positions[0].ok_or_else(|| missing_col(&keys.columns[0].0))?;
            let v0 = binding.value(pos0)?;
            if matches!(v0, hawdb_storage::relational::RelationalValue::Null) {
                return Ok(None);
            }
            let pos1 = positions[1].ok_or_else(|| missing_col(&keys.columns[1].0))?;
            let v1 = binding.value(pos1)?;
            if matches!(v1, hawdb_storage::relational::RelationalValue::Null) {
                return Ok(None);
            }
            Ok(Some(BuildJoinKey::Two([v0, v1])))
        }
        _ => {
            let mut values = Vec::with_capacity(keys.columns.len());
            for ((column, _), position) in keys.columns.iter().zip(positions.iter().copied()) {
                let position = position.ok_or_else(|| missing_col(column))?;
                let value = binding.value(position)?;
                if matches!(value, hawdb_storage::relational::RelationalValue::Null) {
                    return Ok(None);
                }
                values.push(value);
            }
            Ok(Some(BuildJoinKey::Many(values)))
        }
    }
}

#[inline]
fn probe_value_matches_relational(
    probe: &super::access::ProbeValue<'_>,
    build: &hawdb_storage::relational::RelationalValue,
) -> bool {
    use hawdb_storage::relational::RelationalValueRef as V;
    match probe {
        super::access::ProbeValue::Ref(r) => build.as_ref() == *r,
        super::access::ProbeValue::Decimal(r) => build.as_ref() == V::Decimal(*r),
        super::access::ProbeValue::BigInt(r) => build.as_ref() == V::BigInt(*r),
    }
}

#[inline]
fn probe_key_matches_build(left: &ProbeJoinKey<'_>, right: &BuildJoinKey<'_>) -> bool {
    let slice = left.as_slice();
    match right {
        BuildJoinKey::One(value) => {
            slice.len() == 1 && probe_value_matches_relational(&slice[0], value)
        }
        BuildJoinKey::Two([v0, v1]) => {
            slice.len() == 2
                && probe_value_matches_relational(&slice[0], v0)
                && probe_value_matches_relational(&slice[1], v1)
        }
        BuildJoinKey::Many(values) => {
            slice.len() == values.len()
                && slice
                    .iter()
                    .zip(values.iter())
                    .all(|(probe, build)| probe_value_matches_relational(probe, build))
        }
    }
}

#[cfg(test)]
fn relational_key_memory_bytes(key: &RelationalKey) -> usize {
    key.0.iter().fold(
        std::mem::size_of::<RelationalKey>().saturating_add(key.0.len().saturating_mul(
            std::mem::size_of::<hawdb_storage::relational::RelationalValue>(),
        )),
        |acc, value| acc.saturating_add(value.estimated_payload_bytes()),
    )
}

fn bound_row_memory_bytes(row: &BoundRow<'_>) -> usize {
    row.bindings.iter().fold(
        std::mem::size_of::<BoundRow<'_>>().saturating_add(
            row.bindings
                .extra_capacity()
                .saturating_mul(std::mem::size_of::<super::Binding<'_>>()),
        ),
        |acc, binding| {
            acc.saturating_add(binding.row.as_ref().map_or(
                0,
                crate::row_runtime::RelationalRowSource::estimated_memory_bytes,
            ))
        },
    )
}

const NONE_ROW: u32 = u32::MAX;
const SINGLE_ROW_TAG: u32 = u32::MAX;
const DUP_VEC_TAG: u32 = u32::MAX - 1;
const SMALL_CHUNK_COUNT: usize = 5;
const SMALL_CHUNK_TOTAL: usize = 64;
const LARGE_CHUNK_SHIFT: usize = 6;
const LARGE_CHUNK_CAP: usize = 1 << LARGE_CHUNK_SHIFT;
const LARGE_CHUNK_MASK: usize = LARGE_CHUNK_CAP - 1;

#[inline]
const fn chunk_capacity(chunk_index: usize) -> usize {
    match chunk_index {
        0 | 1 => 4,
        2 => 8,
        3 => 16,
        4 => 32,
        _ => LARGE_CHUNK_CAP,
    }
}

#[inline]
const fn locate_row(index: u32) -> (usize, usize) {
    let idx = index as usize;
    if idx < SMALL_CHUNK_TOTAL {
        if idx < 4 {
            (0, idx)
        } else if idx < 8 {
            (1, idx - 4)
        } else if idx < 16 {
            (2, idx - 8)
        } else if idx < 32 {
            (3, idx - 16)
        } else {
            (4, idx - 32)
        }
    } else {
        let tail = idx - SMALL_CHUNK_TOTAL;
        (
            SMALL_CHUNK_COUNT + (tail >> LARGE_CHUNK_SHIFT),
            tail & LARGE_CHUNK_MASK,
        )
    }
}

/// Arena slot sized identically to `(BoundRow<'a>, usize)` by reusing
/// `Option<BoundRow<'a>>`'s `Vec` niche and sharing the `usize` word between
/// `row_payload_charge` (when occupied) and the intrusive freelist link (when
/// vacated by promotion to a contiguous duplicate `Vec`).
struct BuildRowEntry<'a> {
    row: Option<BoundRow<'a>>,
    payload_or_next_free: usize,
}

impl<'a> BuildRowEntry<'a> {
    #[inline]
    fn store(&mut self, row: BoundRow<'a>, row_payload_charge: usize) {
        self.row = Some(row);
        self.payload_or_next_free = row_payload_charge;
    }
}

struct BuildRowArena<'a> {
    chunks: Vec<Vec<BuildRowEntry<'a>>>,
    len: usize,
    live_len: usize,
    free_head: u32,
    capacity_charge: usize,
}

struct DupBucket<'a> {
    rows: Vec<(BoundRow<'a>, usize)>,
    capacity_charge: usize,
}

const BUCKET_ROW_SLOT_BYTES: usize = std::mem::size_of::<(BoundRow<'static>, usize)>();
const BUILD_ROW_SLOT_BYTES: usize = std::mem::size_of::<BuildRowEntry<'static>>();
const BUILD_ARENA_CHUNK_SLOT_BYTES: usize = std::mem::size_of::<Vec<BuildRowEntry<'static>>>();
const DUP_BUCKET_SLOT_BYTES: usize = std::mem::size_of::<DupBucket<'static>>();
const COLLISION_BUCKET_SLOT_BYTES: usize = std::mem::size_of::<KeyedBuildBucket>();
// Conservative per-slot allowance covering `(K, V)` storage plus HashMap
// control metadata and alignment overhead.
const HASH_MAP_SLOT_BYTES: usize = std::mem::size_of::<(u64, HashJoinSlot)>().saturating_add(16);

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(std::mem::size_of::<Option<BoundRow<'_>>>() == std::mem::size_of::<BoundRow<'_>>());
    assert!(std::mem::size_of::<BuildRowEntry<'_>>() == BUCKET_ROW_SLOT_BYTES);
    assert!(std::mem::size_of::<KeyedBuildBucket>() == 40);
    assert!(std::mem::size_of::<HashJoinSlot>() == 40);
};

impl<'a> BuildRowArena<'a> {
    fn new() -> Self {
        Self {
            chunks: Vec::new(),
            len: 0,
            live_len: 0,
            free_head: NONE_ROW,
            capacity_charge: 0,
        }
    }

    #[inline]
    fn is_full(&self) -> bool {
        self.free_head == NONE_ROW && self.len >= NONE_ROW as usize
    }

    #[inline]
    fn growth_bytes_for_push(&self) -> usize {
        if self.free_head != NONE_ROW || self.is_full() {
            return 0;
        }
        let (chunk_idx, _) = locate_row(self.len as u32);
        if chunk_idx < self.chunks.len() {
            return 0;
        }
        let outer_growth = if self.chunks.len() == self.chunks.capacity() {
            next_vec_capacity(self.chunks.capacity())
                .saturating_sub(self.chunks.capacity())
                .saturating_mul(BUILD_ARENA_CHUNK_SLOT_BYTES)
        } else {
            0
        };
        let inner_growth = chunk_capacity(chunk_idx).saturating_mul(BUILD_ROW_SLOT_BYTES);
        outer_growth.saturating_add(inner_growth)
    }

    #[cfg(any(test, debug_assertions))]
    fn required_capacity_charge(&self) -> usize {
        self.chunks
            .capacity()
            .saturating_mul(BUILD_ARENA_CHUNK_SLOT_BYTES)
            .saturating_add(self.chunks.iter().fold(0usize, |acc, chunk| {
                acc.saturating_add(chunk.capacity().saturating_mul(BUILD_ROW_SLOT_BYTES))
            }))
    }

    #[inline]
    fn alloc_slot(&mut self, arena_growth: usize) -> (u32, &mut BuildRowEntry<'a>) {
        if self.free_head != NONE_ROW {
            debug_assert_eq!(arena_growth, 0);
            let row_id = self.free_head;
            let (chunk_idx, slot_idx) = locate_row(row_id);
            let entry = &mut self.chunks[chunk_idx][slot_idx];
            debug_assert!(entry.row.is_none());
            self.free_head = entry.payload_or_next_free as u32;
            entry.payload_or_next_free = 0;
            self.live_len = self.live_len.saturating_add(1);
            return (row_id, entry);
        }
        let row_index = self.len;
        debug_assert!(row_index < NONE_ROW as usize);
        let row_id = row_index as u32;
        let (chunk_idx, slot_idx) = locate_row(row_id);
        if chunk_idx == self.chunks.len() {
            if self.chunks.len() == self.chunks.capacity() {
                let additional = next_vec_capacity(self.chunks.capacity())
                    .saturating_sub(self.chunks.capacity());
                self.chunks.reserve_exact(additional);
            }
            self.chunks
                .push(Vec::with_capacity(chunk_capacity(chunk_idx)));
        }
        self.capacity_charge = self.capacity_charge.saturating_add(arena_growth);
        let chunk = &mut self.chunks[chunk_idx];
        debug_assert_eq!(chunk.len(), slot_idx);
        chunk.push(BuildRowEntry {
            row: None,
            payload_or_next_free: 0,
        });
        self.len = row_index + 1;
        self.live_len = self.live_len.saturating_add(1);
        #[cfg(any(test, debug_assertions))]
        debug_assert!(self.capacity_charge >= self.required_capacity_charge());
        (
            row_id,
            self.chunks[chunk_idx]
                .last_mut()
                .expect("pushed build row entry"),
        )
    }

    #[inline]
    fn take_and_free(&mut self, row_id: u32) -> (BoundRow<'a>, usize, usize) {
        let (chunk_idx, slot_idx) = locate_row(row_id);
        let entry = &mut self.chunks[chunk_idx][slot_idx];
        let row = entry.row.take().expect("live build row entry");
        let payload = entry.payload_or_next_free;
        entry.payload_or_next_free = self.free_head as usize;
        self.free_head = row_id;
        self.live_len = self.live_len.saturating_sub(1);
        let released = if self.live_len == 0 {
            let freed = self.capacity_charge;
            self.chunks = Vec::new();
            self.len = 0;
            self.free_head = NONE_ROW;
            self.capacity_charge = 0;
            freed
        } else {
            0
        };
        (row, payload, released)
    }

    #[inline]
    fn entry(&self, row_id: u32) -> &BuildRowEntry<'a> {
        let (chunk_idx, slot_idx) = locate_row(row_id);
        &self.chunks[chunk_idx][slot_idx]
    }

    #[inline]
    fn entry_mut(&mut self, row_id: u32) -> &mut BuildRowEntry<'a> {
        let (chunk_idx, slot_idx) = locate_row(row_id);
        &mut self.chunks[chunk_idx][slot_idx]
    }
}

fn next_vec_capacity(current: usize) -> usize {
    if current == 0 {
        1
    } else {
        current.saturating_mul(2)
    }
}

fn next_hash_map_capacity(current: usize) -> usize {
    current.saturating_mul(2).saturating_add(1).max(7)
}

#[cfg(test)]
struct EntryCharges {
    key: usize,
    table_growth: usize,
    arena_growth: usize,
    dup_outer_growth: usize,
    dup_vec_growth: usize,
    collision_growth: usize,
    row_payload: usize,
}

#[cfg(test)]
impl EntryCharges {
    fn total(&self) -> usize {
        self.key
            .saturating_add(self.table_growth)
            .saturating_add(self.arena_growth)
            .saturating_add(self.dup_outer_growth)
            .saturating_add(self.dup_vec_growth)
            .saturating_add(self.collision_growth)
            .saturating_add(self.row_payload)
    }
}

/// Native in-memory build table bucket storing a compact `BuildBucketKey` and
/// a tagged row handle:
/// - `row_tag == SINGLE_ROW_TAG`: single row at `build_rows[row_ref]` (zero
///   per-bucket `Vec` heap allocation).
/// - `row_tag == DUP_VEC_TAG`: duplicate rows stored contiguously in
///   `dup_buckets[row_ref]` for sequential cache-friendly probe scans.
///
/// Both `KeyedBuildBucket` and `HashJoinSlot` stay `40 B` on 64-bit targets.
struct KeyedBuildBucket {
    key: BuildBucketKey,
    key_charge: usize,
    row_ref: u32,
    row_tag: u32,
}

enum HashJoinSlot {
    Single(KeyedBuildBucket),
    Collided {
        buckets: Vec<KeyedBuildBucket>,
        capacity_charge: usize,
    },
}

impl HashJoinSlot {
    #[inline]
    fn find_build_index(&self, key: &BuildJoinKey<'_>) -> Option<usize> {
        match self {
            Self::Single(bucket) => key.matches_bucket(&bucket.key).then_some(0),
            Self::Collided { buckets, .. } => buckets
                .iter()
                .position(|bucket| key.matches_bucket(&bucket.key)),
        }
    }

    fn find_probe(&self, key: &ProbeJoinKey<'_>) -> Option<&KeyedBuildBucket> {
        match self {
            Self::Single(bucket) => bucket.key.matches_probe(key).then_some(bucket),
            Self::Collided { buckets, .. } => {
                buckets.iter().find(|bucket| bucket.key.matches_probe(key))
            }
        }
    }
}

enum BuildSlot<'b, 'a> {
    Arena(&'b mut BuildRowEntry<'a>),
    Dup(&'b mut Vec<(BoundRow<'a>, usize)>),
    Spill(RelationalKey),
}

impl<'a> BuildSlot<'_, 'a> {
    #[inline]
    fn store(self, row: BoundRow<'a>, row_payload: usize) {
        match self {
            Self::Arena(entry) => entry.store(row, row_payload),
            Self::Dup(rows) => rows.push((row, row_payload)),
            Self::Spill(_) => unreachable!(),
        }
    }
}

fn insert_colliding_bucket(
    slot: &mut HashJoinSlot,
    key: BuildBucketKey,
    key_charge: usize,
    collision_growth: usize,
) -> &mut KeyedBuildBucket {
    match slot {
        HashJoinSlot::Single(_) => {
            let placeholder = HashJoinSlot::Collided {
                buckets: Vec::with_capacity(2),
                capacity_charge: collision_growth,
            };
            let HashJoinSlot::Single(existing) = std::mem::replace(slot, placeholder) else {
                unreachable!()
            };
            let HashJoinSlot::Collided { buckets, .. } = slot else {
                unreachable!()
            };
            buckets.push(existing);
            buckets.push(KeyedBuildBucket {
                key,
                key_charge,
                row_ref: NONE_ROW,
                row_tag: SINGLE_ROW_TAG,
            });
            buckets.last_mut().expect("pushed collision bucket")
        }
        HashJoinSlot::Collided {
            buckets,
            capacity_charge,
        } => {
            if buckets.len() == buckets.capacity() {
                let additional =
                    next_vec_capacity(buckets.capacity()).saturating_sub(buckets.capacity());
                buckets.reserve_exact(additional);
            }
            *capacity_charge = capacity_charge.saturating_add(collision_growth);
            buckets.push(KeyedBuildBucket {
                key,
                key_charge,
                row_ref: NONE_ROW,
                row_tag: SINGLE_ROW_TAG,
            });
            buckets.last_mut().expect("pushed collision bucket")
        }
    }
}

/// In-memory build-side hash table that retains single-row buckets directly in
/// a progressive chunked arena (`[4, 4, 8, 16, 32, 64, ...]`) and promotes
/// duplicate keys (`>= 2` rows) to contiguous `Vec`s in `dup_buckets` (#2205).
/// When memory admission or soft pressure requests spilling, callers drain all
/// rows incrementally into `AdmittedHashJoin` while keeping every backing
/// buffer admitted until dropped.
struct InMemoryHashJoinBuild<'a> {
    hasher: RandomState,
    table: HashMap<u64, HashJoinSlot, U64IdentityBuildHasher>,
    table_capacity_charge: usize,
    build_rows: BuildRowArena<'a>,
    dup_buckets: Vec<DupBucket<'a>>,
    dup_buckets_outer_charge: usize,
    tracker: OperatorMemoryTracker,
    account: QueryMemoryAccount,
    budget_bytes: usize,
    max_spill_bytes: u64,
    max_spill_runs: usize,
    input_rows: usize,
    candidate_rows: usize,
}

impl<'a> InMemoryHashJoinBuild<'a> {
    fn new(memory: &ExecutionMemoryConfig, memory_ledger: &QueryMemoryLedger) -> Self {
        let in_memory_budget = AdmittedHashJoin::in_memory_build_budget(memory);
        let account = memory_ledger.account(
            QueryMemoryClass::BlockingState,
            HASH_JOIN_OPERATOR_NAME,
            in_memory_budget,
        );
        let tracker = OperatorMemoryTracker::with_account(in_memory_budget, account.clone());
        Self {
            hasher: RandomState::new(),
            table: HashMap::with_hasher(U64IdentityBuildHasher),
            table_capacity_charge: 0,
            build_rows: BuildRowArena::new(),
            dup_buckets: Vec::new(),
            dup_buckets_outer_charge: 0,
            tracker,
            account,
            budget_bytes: memory.blocking_operator_bytes.get(),
            max_spill_bytes: memory.max_spill_bytes.get(),
            max_spill_runs: memory.max_spill_runs.get(),
            input_rows: 0,
            candidate_rows: 0,
        }
    }

    #[inline]
    fn hash_build_key(&self, key: &BuildJoinKey<'_>) -> u64 {
        let mut state = self.hasher.build_hasher();
        key.hash_into(&mut state);
        state.finish()
    }

    #[inline]
    fn hash_probe_key(&self, key: &ProbeJoinKey<'_>) -> u64 {
        let mut state = self.hasher.build_hasher();
        key.hash_into(&mut state);
        state.finish()
    }

    #[inline]
    fn get_probe(&self, key: &ProbeJoinKey<'_>) -> Option<&KeyedBuildBucket> {
        let hash = self.hash_probe_key(key);
        self.table.get(&hash)?.find_probe(key)
    }

    #[inline]
    fn dup_outer_growth(&self) -> usize {
        if self.dup_buckets.len() == self.dup_buckets.capacity() {
            next_vec_capacity(self.dup_buckets.capacity())
                .saturating_sub(self.dup_buckets.capacity())
                .saturating_mul(DUP_BUCKET_SLOT_BYTES)
        } else {
            0
        }
    }

    #[inline]
    fn promote_bucket_to_dup<'b>(
        bucket: &mut KeyedBuildBucket,
        build_rows: &mut BuildRowArena<'a>,
        dup_buckets: &'b mut Vec<DupBucket<'a>>,
        dup_buckets_outer_charge: &mut usize,
        tracker: &mut OperatorMemoryTracker,
        dup_outer_growth: usize,
        dup_vec_growth: usize,
    ) -> &'b mut Vec<(BoundRow<'a>, usize)> {
        let old_row_id = bucket.row_ref;
        let (first_row, first_payload, arena_released) = build_rows.take_and_free(old_row_id);
        if arena_released > 0 {
            tracker.release(arena_released);
        }
        if dup_buckets.len() == dup_buckets.capacity() {
            let additional =
                next_vec_capacity(dup_buckets.capacity()).saturating_sub(dup_buckets.capacity());
            dup_buckets.reserve_exact(additional);
        }
        *dup_buckets_outer_charge = dup_buckets_outer_charge.saturating_add(dup_outer_growth);
        let dup_idx = dup_buckets.len() as u32;
        let mut rows = Vec::with_capacity(2);
        rows.push((first_row, first_payload));
        dup_buckets.push(DupBucket {
            rows,
            capacity_charge: dup_vec_growth,
        });
        bucket.row_ref = dup_idx;
        bucket.row_tag = DUP_VEC_TAG;
        &mut dup_buckets
            .last_mut()
            .expect("pushed duplicate bucket")
            .rows
    }

    #[inline]
    fn grow_dup_bucket(
        &mut self,
        dup_idx: usize,
        dup_vec_growth: usize,
    ) -> &mut Vec<(BoundRow<'a>, usize)> {
        let dup = &mut self.dup_buckets[dup_idx];
        if dup.rows.len() == dup.rows.capacity() {
            let additional =
                next_vec_capacity(dup.rows.capacity()).saturating_sub(dup.rows.capacity());
            dup.rows.reserve_exact(additional);
        }
        dup.capacity_charge = dup.capacity_charge.saturating_add(dup_vec_growth);
        debug_assert!(
            dup.capacity_charge >= dup.rows.capacity().saturating_mul(BUCKET_ROW_SLOT_BYTES)
        );
        &mut dup.rows
    }

    /// Performs a single hash-table entry lookup, validates memory admission,
    /// charges the exact delta (charging `key: 0` on duplicate hits), stores
    /// single-row buckets in the progressive chunked arena, and promotes
    /// duplicate keys (`>= 2` rows) into contiguous `Vec`s in `dup_buckets`.
    #[inline]
    fn reserve_build_slot<'b>(
        &'b mut self,
        key_hash: u64,
        key: &BuildJoinKey<'_>,
        row_payload: usize,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<BuildSlot<'b, 'a>> {
        use std::collections::hash_map::Entry;
        let table_len = self.table.len();
        let table_cap = self.table.capacity();
        let table_capacity_charge = self.table_capacity_charge;
        let dup_outer_growth = self.dup_outer_growth();
        let slot = match self.table.entry(key_hash) {
            Entry::Occupied(entry) => {
                if let Some(bucket_index) = entry.get().find_build_index(key) {
                    let bucket = match entry.get() {
                        HashJoinSlot::Single(bucket) => bucket,
                        HashJoinSlot::Collided { buckets, .. } => &buckets[bucket_index],
                    };
                    if bucket.row_tag == DUP_VEC_TAG {
                        let dup_idx = bucket.row_ref as usize;
                        let dup = &self.dup_buckets[dup_idx];
                        let dup_vec_growth = if dup.rows.len() == dup.rows.capacity() {
                            next_vec_capacity(dup.rows.capacity())
                                .saturating_sub(dup.rows.capacity())
                                .saturating_mul(BUCKET_ROW_SLOT_BYTES)
                        } else {
                            0
                        };
                        let total = dup_vec_growth.saturating_add(row_payload);
                        if self.tracker.should_spill(total, task_context)
                            || !self.account.can_reserve(total)
                        {
                            return Ok(BuildSlot::Spill(key.to_owned_key()));
                        }
                        self.tracker.try_charge(total)?;
                        self.input_rows = self.input_rows.saturating_add(1);
                        return Ok(BuildSlot::Dup(
                            self.grow_dup_bucket(dup_idx, dup_vec_growth),
                        ));
                    }
                    // Promote single-row bucket to a contiguous `Vec::with_capacity(2)`.
                    if self.dup_buckets.len() >= NONE_ROW as usize {
                        return Ok(BuildSlot::Spill(key.to_owned_key()));
                    }
                    let dup_vec_growth = 2usize.saturating_mul(BUCKET_ROW_SLOT_BYTES);
                    let total = dup_outer_growth
                        .saturating_add(dup_vec_growth)
                        .saturating_add(row_payload);
                    if self.tracker.should_spill(total, task_context)
                        || !self.account.can_reserve(total)
                    {
                        return Ok(BuildSlot::Spill(key.to_owned_key()));
                    }
                    self.tracker.try_charge(total)?;
                    let bucket = match entry.into_mut() {
                        HashJoinSlot::Single(bucket) => bucket,
                        HashJoinSlot::Collided { buckets, .. } => &mut buckets[bucket_index],
                    };
                    self.input_rows = self.input_rows.saturating_add(1);
                    let rows = Self::promote_bucket_to_dup(
                        bucket,
                        &mut self.build_rows,
                        &mut self.dup_buckets,
                        &mut self.dup_buckets_outer_charge,
                        &mut self.tracker,
                        dup_outer_growth,
                        dup_vec_growth,
                    );
                    return Ok(BuildSlot::Dup(rows));
                }
                if self.build_rows.is_full() {
                    return Ok(BuildSlot::Spill(key.to_owned_key()));
                }
                let arena_growth = self.build_rows.growth_bytes_for_push();
                let key_charge = key.estimated_memory_bytes();
                let collision_growth = match entry.get() {
                    HashJoinSlot::Single(_) => 2usize.saturating_mul(COLLISION_BUCKET_SLOT_BYTES),
                    HashJoinSlot::Collided { buckets, .. } => {
                        if buckets.len() == buckets.capacity() {
                            next_vec_capacity(buckets.capacity())
                                .saturating_sub(buckets.capacity())
                                .saturating_mul(COLLISION_BUCKET_SLOT_BYTES)
                        } else {
                            0
                        }
                    }
                };
                let total = key_charge
                    .saturating_add(collision_growth)
                    .saturating_add(arena_growth)
                    .saturating_add(row_payload);
                if self.tracker.should_spill(total, task_context)
                    || !self.account.can_reserve(total)
                {
                    return Ok(BuildSlot::Spill(key.to_owned_key()));
                }
                self.tracker.try_charge(total)?;
                let owned_key = key.to_bucket_key();
                let bucket = insert_colliding_bucket(
                    entry.into_mut(),
                    owned_key,
                    key_charge,
                    collision_growth,
                );
                let (row_id, row_entry) = self.build_rows.alloc_slot(arena_growth);
                bucket.row_ref = row_id;
                bucket.row_tag = SINGLE_ROW_TAG;
                row_entry
            }
            Entry::Vacant(entry) => {
                if self.build_rows.is_full() {
                    return Ok(BuildSlot::Spill(key.to_owned_key()));
                }
                let arena_growth = self.build_rows.growth_bytes_for_push();
                let key_charge = key.estimated_memory_bytes();
                let table_growth = if table_len == table_cap {
                    next_hash_map_capacity(table_cap)
                        .saturating_mul(HASH_MAP_SLOT_BYTES)
                        .saturating_sub(table_capacity_charge)
                } else {
                    0
                };
                let total = key_charge
                    .saturating_add(table_growth)
                    .saturating_add(arena_growth)
                    .saturating_add(row_payload);
                if self.tracker.should_spill(total, task_context)
                    || !self.account.can_reserve(total)
                {
                    return Ok(BuildSlot::Spill(key.to_owned_key()));
                }
                self.tracker.try_charge(total)?;
                self.table_capacity_charge =
                    self.table_capacity_charge.saturating_add(table_growth);
                let owned_key = key.to_bucket_key();
                let (row_id, row_entry) = self.build_rows.alloc_slot(arena_growth);
                entry.insert(HashJoinSlot::Single(KeyedBuildBucket {
                    key: owned_key,
                    key_charge,
                    row_ref: row_id,
                    row_tag: SINGLE_ROW_TAG,
                }));
                row_entry
            }
        };
        self.input_rows = self.input_rows.saturating_add(1);
        Ok(BuildSlot::Arena(slot))
    }

    #[cfg(test)]
    fn inspect_build_entry(
        &self,
        key_hash: u64,
        key: &BuildJoinKey<'_>,
        row: &BoundRow<'a>,
    ) -> (EntryCharges, Option<usize>) {
        let row_payload = bound_row_memory_bytes(row);
        if let Some(slot) = self.table.get(&key_hash) {
            if let Some(bucket_index) = slot.find_build_index(key) {
                let bucket = match slot {
                    HashJoinSlot::Single(bucket) => bucket,
                    HashJoinSlot::Collided { buckets, .. } => &buckets[bucket_index],
                };
                if bucket.row_tag == DUP_VEC_TAG {
                    let dup = &self.dup_buckets[bucket.row_ref as usize];
                    let dup_vec_growth = if dup.rows.len() == dup.rows.capacity() {
                        next_vec_capacity(dup.rows.capacity())
                            .saturating_sub(dup.rows.capacity())
                            .saturating_mul(BUCKET_ROW_SLOT_BYTES)
                    } else {
                        0
                    };
                    return (
                        EntryCharges {
                            key: 0,
                            table_growth: 0,
                            arena_growth: 0,
                            dup_outer_growth: 0,
                            dup_vec_growth,
                            collision_growth: 0,
                            row_payload,
                        },
                        Some(bucket_index),
                    );
                }
                return (
                    EntryCharges {
                        key: 0,
                        table_growth: 0,
                        arena_growth: 0,
                        dup_outer_growth: self.dup_outer_growth(),
                        dup_vec_growth: 2usize.saturating_mul(BUCKET_ROW_SLOT_BYTES),
                        collision_growth: 0,
                        row_payload,
                    },
                    Some(bucket_index),
                );
            }
            let key_charge = key.estimated_memory_bytes();
            let collision_growth = match slot {
                HashJoinSlot::Single(_) => 2usize.saturating_mul(COLLISION_BUCKET_SLOT_BYTES),
                HashJoinSlot::Collided { buckets, .. } => {
                    if buckets.len() == buckets.capacity() {
                        next_vec_capacity(buckets.capacity())
                            .saturating_sub(buckets.capacity())
                            .saturating_mul(COLLISION_BUCKET_SLOT_BYTES)
                    } else {
                        0
                    }
                }
            };
            return (
                EntryCharges {
                    key: key_charge,
                    table_growth: 0,
                    arena_growth: self.build_rows.growth_bytes_for_push(),
                    dup_outer_growth: 0,
                    dup_vec_growth: 0,
                    collision_growth,
                    row_payload,
                },
                None,
            );
        }
        let key_charge = key.estimated_memory_bytes();
        let table_growth = if self.table.len() == self.table.capacity() {
            next_hash_map_capacity(self.table.capacity())
                .saturating_mul(HASH_MAP_SLOT_BYTES)
                .saturating_sub(self.table_capacity_charge)
        } else {
            0
        };
        (
            EntryCharges {
                key: key_charge,
                table_growth,
                arena_growth: self.build_rows.growth_bytes_for_push(),
                dup_outer_growth: 0,
                dup_vec_growth: 0,
                collision_growth: 0,
                row_payload,
            },
            None,
        )
    }

    #[cfg(test)]
    fn can_insert(&mut self, bytes: usize, task_context: Option<&RuntimeTaskContext>) -> bool {
        !self.build_rows.is_full()
            && self.dup_buckets.len() < NONE_ROW as usize
            && !self.tracker.should_spill(bytes, task_context)
            && self.account.can_reserve(bytes)
    }

    fn should_spill_before_probe(&mut self, task_context: Option<&RuntimeTaskContext>) -> bool {
        self.tracker.should_spill(0, task_context)
    }

    #[cfg(test)]
    fn insert_prechecked(
        &mut self,
        key_hash: u64,
        existing_index: Option<usize>,
        new_key: Option<RelationalKey>,
        row: BoundRow<'a>,
        charges: EntryCharges,
    ) -> Result<()> {
        self.tracker.try_charge(charges.total())?;
        self.table_capacity_charge = self
            .table_capacity_charge
            .saturating_add(charges.table_growth);
        match (existing_index, self.table.entry(key_hash)) {
            (Some(bucket_index), std::collections::hash_map::Entry::Occupied(entry)) => {
                debug_assert!(new_key.is_none());
                let bucket = match entry.into_mut() {
                    HashJoinSlot::Single(bucket) => {
                        debug_assert_eq!(bucket_index, 0);
                        bucket
                    }
                    HashJoinSlot::Collided { buckets, .. } => &mut buckets[bucket_index],
                };
                if bucket.row_tag == DUP_VEC_TAG {
                    let dup_idx = bucket.row_ref as usize;
                    let rows = self.grow_dup_bucket(dup_idx, charges.dup_vec_growth);
                    rows.push((row, charges.row_payload));
                } else {
                    let rows = Self::promote_bucket_to_dup(
                        bucket,
                        &mut self.build_rows,
                        &mut self.dup_buckets,
                        &mut self.dup_buckets_outer_charge,
                        &mut self.tracker,
                        charges.dup_outer_growth,
                        charges.dup_vec_growth,
                    );
                    rows.push((row, charges.row_payload));
                }
            }
            (None, std::collections::hash_map::Entry::Vacant(entry)) => {
                let key = BuildBucketKey::from_relational_key(
                    new_key.expect("new hash join bucket requires an owned key"),
                );
                let (row_id, row_entry) = self.build_rows.alloc_slot(charges.arena_growth);
                row_entry.store(row, charges.row_payload);
                entry.insert(HashJoinSlot::Single(KeyedBuildBucket {
                    key,
                    key_charge: charges.key,
                    row_ref: row_id,
                    row_tag: SINGLE_ROW_TAG,
                }));
            }
            (None, std::collections::hash_map::Entry::Occupied(entry)) => {
                let key = BuildBucketKey::from_relational_key(
                    new_key.expect("colliding hash join bucket requires an owned key"),
                );
                let bucket = insert_colliding_bucket(
                    entry.into_mut(),
                    key,
                    charges.key,
                    charges.collision_growth,
                );
                let (row_id, row_entry) = self.build_rows.alloc_slot(charges.arena_growth);
                row_entry.store(row, charges.row_payload);
                bucket.row_ref = row_id;
                bucket.row_tag = SINGLE_ROW_TAG;
            }
            (Some(_), std::collections::hash_map::Entry::Vacant(_)) => {
                unreachable!("inspected existing hash join bucket disappeared")
            }
        }
        debug_assert!(
            self.table_capacity_charge >= self.table.capacity().saturating_mul(HASH_MAP_SLOT_BYTES)
        );
        self.input_rows = self.input_rows.saturating_add(1);
        Ok(())
    }

    #[cfg(test)]
    fn hash_owned_key(&self, key: &RelationalKey) -> u64 {
        let mut state = self.hasher.build_hasher();
        super::access::hash_relational_key_for_probe(key, &mut state);
        state.finish()
    }

    #[cfg(test)]
    fn entry_charges(
        &self,
        key_hash: u64,
        key: &RelationalKey,
        row: &BoundRow<'a>,
    ) -> EntryCharges {
        let build_key = match key.0.as_slice() {
            [one] => BuildJoinKey::One(one),
            [left, right] => BuildJoinKey::Two([left, right]),
            many => BuildJoinKey::Many(many.iter().collect()),
        };
        self.inspect_build_entry(key_hash, &build_key, row).0
    }

    #[cfg(test)]
    fn insert(
        &mut self,
        key_hash: u64,
        key: RelationalKey,
        row: BoundRow<'a>,
        charges: EntryCharges,
    ) -> Result<()> {
        let existing_index = self.table.get(&key_hash).and_then(|slot| match slot {
            HashJoinSlot::Single(bucket) => bucket.key.matches_relational_key(&key).then_some(0),
            HashJoinSlot::Collided { buckets, .. } => buckets
                .iter()
                .position(|bucket| bucket.key.matches_relational_key(&key)),
        });
        let new_key = existing_index.is_none().then_some(key);
        self.insert_prechecked(key_hash, existing_index, new_key, row, charges)
    }

    fn report(&self) -> BlockingOperatorMemoryReport {
        BlockingOperatorMemoryReport {
            operator: HASH_JOIN_OPERATOR_NAME.to_string(),
            budget_bytes: self.budget_bytes,
            peak_tracked_bytes: self.tracker.peak_bytes,
            input_rows: self.input_rows,
            candidate_rows: self.candidate_rows,
            replay_rows: 0,
            repartitions: 0,
            max_spill_bytes: self.max_spill_bytes,
            max_spill_runs: self.max_spill_runs,
            spilled_bytes: 0,
            spill_run_count: 0,
            spilled_rows: 0,
        }
    }
}

struct RelationalHashJoinAdapter<'state, 'context, 'runtime, 'pipeline> {
    operator_id: RelationalOperatorId,
    kind: SqlJoinKind,
    predicates: &'context [SqlPredicate],
    equi_join_keys: &'context RelationalEquiJoinKeys,
    probe_columns: &'context [ResolvedProbeJoinColumn<'context>],
    build_positions: &'context [Option<usize>],
    right_relation: &'context RelationalPhysicalRelation,
    right_schema: &'state RelationalTableSchema,
    left_locator_layout: &'context RelationalLocatorLayout<'state>,
    right_locator_layout: &'context RelationalLocatorLayout<'state>,
    parameters: &'context [Value],
    row_runtime: &'context RelationalRowRuntime<'state>,
    binding_metas: &'state BindingMetaTable<'state>,
    pipeline: &'context RefCell<&'pipeline mut RelationalPipelineState<'runtime>>,
    visit: &'context mut dyn FnMut(BoundRow<'state>) -> Result<bool>,
    null_right: Option<BoundRow<'state>>,
}

impl<'state, 'context, 'runtime, 'pipeline>
    RelationalHashJoinAdapter<'state, 'context, 'runtime, 'pipeline>
{
    fn record_for_probe(&self, row: &BoundRow<'state>) -> Result<Option<AdmittedHashJoinRecord>> {
        self.pipeline.borrow_mut().account_candidate_work()?;
        let Some(key) = resolve_probe_join_key(row, self.probe_columns, &self.right_schema.name)?
        else {
            return Ok(None);
        };
        let hash = relational_hash_join_hash_probe(&key);
        drop(key);
        self.record_with_hash(hash, typed_row_set_locator(row)?)
    }

    fn record_with_hash(
        &self,
        hash: u64,
        locator: RelationalRowSetLocator,
    ) -> Result<Option<AdmittedHashJoinRecord>> {
        Ok(Some(AdmittedHashJoinRecord {
            hash,
            binding: ExecutorBinding::scalar(
                HASH_JOIN_SPILL_BINDING_NAME,
                Value::Binary(locator.encode_hash_spill_record()?),
            ),
        }))
    }

    fn locator(&self, binding: &ExecutorBinding) -> Result<RelationalRowSetLocator> {
        hash_join_spill_locator(binding)
    }

    fn hash_for_locator(
        &self,
        side: AdmittedHashJoinSide,
        locator: &RelationalRowSetLocator,
    ) -> Result<u64> {
        match side {
            AdmittedHashJoinSide::Build => with_typed_locator_bound_row_for_scan(
                locator,
                self.right_locator_layout,
                self.row_runtime,
                |row| {
                    let key = resolve_build_join_key(
                        row,
                        self.right_relation,
                        self.equi_join_keys,
                        self.build_positions,
                    )?
                    .ok_or_else(|| {
                        HawDBError::StorageIntegrity(
                            "hash join spill build row has a null join key".to_string(),
                        )
                    })?;
                    Ok(relational_hash_join_hash_build(&key))
                },
            ),
            AdmittedHashJoinSide::Probe => with_typed_locator_bound_row_for_scan(
                locator,
                self.left_locator_layout,
                self.row_runtime,
                |row| {
                    let key =
                        resolve_probe_join_key(row, self.probe_columns, &self.right_schema.name)?
                            .ok_or_else(|| {
                            HawDBError::StorageIntegrity(
                                "hash join spill probe row has a null join key".to_string(),
                            )
                        })?;
                    Ok(relational_hash_join_hash_probe(&key))
                },
            ),
        }
    }

    fn visit_unmatched_row(&mut self, left_row: &BoundRow<'state>) -> Result<bool> {
        let Some(null_right) = &self.null_right else {
            return Ok(true);
        };
        visit_hash_join_unmatched(
            self.operator_id,
            self.pipeline,
            left_row,
            null_right,
            self.visit,
        )
    }

    fn spill_build_to_admitted<'mem>(
        &self,
        build: InMemoryHashJoinBuild<'state>,
        pending: Option<(RelationalKey, BoundRow<'state>)>,
        memory: &'mem ExecutionMemoryConfig,
        memory_ledger: &'mem QueryMemoryLedger,
        task_context: Option<&'mem RuntimeTaskContext>,
    ) -> Result<(AdmittedHashJoin<'mem>, usize)> {
        let InMemoryHashJoinBuild {
            mut table,
            table_capacity_charge,
            mut build_rows,
            mut dup_buckets,
            dup_buckets_outer_charge,
            mut tracker,
            ..
        } = build;
        let mut transition_peak_bytes = tracker.peak_bytes;
        let mut join =
            AdmittedHashJoin::new(HASH_JOIN_OPERATOR_NAME, memory, memory_ledger, task_context);
        // Open the build spill writer while `tracker` still holds all remaining
        // in-memory charges, stream each key/row directly to disk, and retain
        // chunked-arena, duplicate-table, and HashMap capacity charges until
        // each backing allocation is actually dropped.
        join.begin_build_spill()?;
        let drain_bucket = |bucket: KeyedBuildBucket,
                            build_rows: &mut BuildRowArena<'state>,
                            dup_buckets: &mut [DupBucket<'state>],
                            tracker: &mut OperatorMemoryTracker,
                            join: &mut AdmittedHashJoin<'mem>,
                            peak: &mut usize|
         -> Result<()> {
            let hash = relational_hash_join_hash(&bucket.key);
            drop(bucket.key);
            tracker.release(bucket.key_charge);
            if bucket.row_tag == DUP_VEC_TAG {
                let dup = &mut dup_buckets[bucket.row_ref as usize];
                for (row, row_payload_charge) in dup.rows.drain(..) {
                    let locator = typed_row_set_locator(&row)?;
                    drop(row);
                    tracker.release(row_payload_charge);
                    if let Some(record) = self.record_with_hash(hash, locator)? {
                        join.push_build(record)?;
                    }
                    *peak = (*peak).max(
                        tracker
                            .used_bytes
                            .saturating_add(join.current_tracked_bytes()),
                    );
                }
                let vec_cap = dup.capacity_charge;
                dup.capacity_charge = 0;
                dup.rows = Vec::new();
                tracker.release(vec_cap);
                *peak = (*peak).max(
                    tracker
                        .used_bytes
                        .saturating_add(join.current_tracked_bytes()),
                );
            } else {
                let entry = build_rows.entry_mut(bucket.row_ref);
                let row_payload_charge = entry.payload_or_next_free;
                let row = entry.row.take().expect("live build row entry");
                let locator = typed_row_set_locator(&row)?;
                drop(row);
                // Only the row's heap payload has been freed; `build_rows`
                // retains its chunked backing buffers until dropped below.
                tracker.release(row_payload_charge);
                if let Some(record) = self.record_with_hash(hash, locator)? {
                    join.push_build(record)?;
                }
                *peak = (*peak).max(
                    tracker
                        .used_bytes
                        .saturating_add(join.current_tracked_bytes()),
                );
            }
            Ok(())
        };
        let record_combined_peak =
            |peak: &mut usize, build_used: usize, join: &AdmittedHashJoin<'_>| {
                *peak = (*peak).max(build_used.saturating_add(join.current_tracked_bytes()));
            };
        record_combined_peak(&mut transition_peak_bytes, tracker.used_bytes, &join);
        for (_, slot) in table.drain() {
            match slot {
                HashJoinSlot::Single(bucket) => drain_bucket(
                    bucket,
                    &mut build_rows,
                    &mut dup_buckets,
                    &mut tracker,
                    &mut join,
                    &mut transition_peak_bytes,
                )?,
                HashJoinSlot::Collided {
                    mut buckets,
                    capacity_charge,
                } => {
                    for bucket in buckets.drain(..) {
                        drain_bucket(
                            bucket,
                            &mut build_rows,
                            &mut dup_buckets,
                            &mut tracker,
                            &mut join,
                            &mut transition_peak_bytes,
                        )?;
                    }
                    drop(buckets);
                    tracker.release(capacity_charge);
                    record_combined_peak(&mut transition_peak_bytes, tracker.used_bytes, &join);
                }
            }
        }
        // Keep `dup_buckets_outer_charge`, `rows_capacity_charge`, and
        // `table_capacity_charge` live until their backing buffers are dropped.
        let rows_capacity_charge = build_rows.capacity_charge;
        debug_assert_eq!(
            tracker.used_bytes,
            table_capacity_charge
                .saturating_add(rows_capacity_charge)
                .saturating_add(dup_buckets_outer_charge)
        );
        drop(dup_buckets);
        tracker.release(dup_buckets_outer_charge);
        drop(build_rows);
        tracker.release(rows_capacity_charge);
        debug_assert_eq!(tracker.used_bytes, table_capacity_charge);
        drop(table);
        tracker.release(table_capacity_charge);
        debug_assert_eq!(tracker.used_bytes, 0);
        record_combined_peak(&mut transition_peak_bytes, tracker.used_bytes, &join);
        drop(tracker);
        if let Some((key, row)) = pending {
            let hash = relational_hash_join_hash(&key);
            drop(key);
            let locator = typed_row_set_locator(&row)?;
            drop(row);
            if let Some(record) = self.record_with_hash(hash, locator)? {
                join.push_build(record)?;
            }
            record_combined_peak(&mut transition_peak_bytes, 0, &join);
        }
        Ok((join, transition_peak_bytes))
    }
}

impl AdmittedHashJoinAdapter for RelationalHashJoinAdapter<'_, '_, '_, '_> {
    fn validate_spill_record(
        &mut self,
        side: AdmittedHashJoinSide,
        hash: u64,
        binding: &ExecutorBinding,
    ) -> Result<()> {
        let locator = self.locator(binding)?;
        if self.hash_for_locator(side, &locator)? != hash {
            return Err(HawDBError::StorageIntegrity(
                "hash join spill key does not match its recorded hash".to_string(),
            ));
        }
        Ok(())
    }

    fn visit_candidate(
        &mut self,
        probe: &ExecutorBinding,
        build: &ExecutorBinding,
    ) -> Result<AdmittedHashJoinCandidate> {
        let probe_locator = self.locator(probe)?;
        let build_locator = self.locator(build)?;
        with_typed_locator_bound_row_for_scan_with_metas(
            &probe_locator,
            self.left_locator_layout,
            self.row_runtime,
            self.binding_metas,
            |left_row| {
                let left_key =
                    resolve_probe_join_key(left_row, self.probe_columns, &self.right_schema.name)?
                        .ok_or_else(|| {
                            HawDBError::StorageIntegrity(
                                "hash join spill probe row has a null join key".to_string(),
                            )
                        })?;
                with_typed_locator_bound_row_for_scan_with_metas(
                    &build_locator,
                    self.right_locator_layout,
                    self.row_runtime,
                    self.binding_metas,
                    |right_row| {
                        let right_key = resolve_build_join_key(
                            right_row,
                            self.right_relation,
                            self.equi_join_keys,
                            self.build_positions,
                        )?
                        .ok_or_else(|| {
                            HawDBError::StorageIntegrity(
                                "hash join spill build row has a null join key".to_string(),
                            )
                        })?;
                        if !probe_key_matches_build(&left_key, &right_key) {
                            return Ok(AdmittedHashJoinCandidate::rejected());
                        }
                        let mut matched = false;
                        let keep_going = visit_hash_join_candidate(
                            &HashJoinCandidateContext {
                                operator_id: self.operator_id,
                                predicates: self.predicates,
                                parameters: self.parameters,
                            },
                            self.pipeline,
                            left_row,
                            right_row,
                            &mut matched,
                            self.visit,
                        )?;
                        Ok(AdmittedHashJoinCandidate {
                            matched,
                            control: if keep_going {
                                AdmittedHashJoinControl::Continue
                            } else {
                                AdmittedHashJoinControl::Stop
                            },
                        })
                    },
                )
            },
        )
    }

    fn visit_unmatched(&mut self, probe: &ExecutorBinding) -> Result<AdmittedHashJoinControl> {
        let locator = self.locator(probe)?;
        let keep_going = with_typed_locator_bound_row_for_scan_with_metas(
            &locator,
            self.left_locator_layout,
            self.row_runtime,
            self.binding_metas,
            |left_row| self.visit_unmatched_row(left_row),
        )?;
        Ok(if keep_going {
            AdmittedHashJoinControl::Continue
        } else {
            AdmittedHashJoinControl::Stop
        })
    }

    fn requires_complete_probe_match(&self) -> bool {
        self.kind == SqlJoinKind::Left
    }
}

pub(super) struct HashJoinSpec<'a, 'b> {
    pub(super) operator_id: RelationalOperatorId,
    pub(super) kind: SqlJoinKind,
    pub(super) predicates: &'b [SqlPredicate],
    pub(super) equi_join_keys: &'b RelationalEquiJoinKeys,
    pub(super) left: &'a RelationalPhysicalJoinNode,
    pub(super) right: &'a RelationalPhysicalJoinNode,
    pub(super) output_schema: &'b RelationalPhysicalOutputSchema,
}

pub(super) fn visit_hash_join<'a>(
    spec: HashJoinSpec<'a, '_>,
    outer: Option<&BoundRow<'a>>,
    context: super::PhysicalJoinTreeContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
    let HashJoinSpec {
        operator_id,
        kind,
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
        binding_metas,
        pipeline,
        row_runtime,
        ..
    } = context;
    if outer.is_some() {
        return Err(HawDBError::Execution(
            "hash join cannot run below a probe input".to_string(),
        ));
    }
    let (
        RelationalPhysicalJoinNode::Relation(left_relation),
        RelationalPhysicalJoinNode::Relation(right_relation),
    ) = (left, right)
    else {
        return Err(HawDBError::Execution(
            "hash join requires two relation inputs".to_string(),
        ));
    };
    let right_schema = state.table_schema(&right_relation.table).ok_or_else(|| {
        HawDBError::Semantic(format!("unknown relational table {}", right_relation.table))
    })?;
    // Validate the join output schema once upfront rather than on every match (#2205).
    output_schema.ensure_matches([left_relation, right_relation].into_iter().map(|relation| {
        crate::physical_plan::RelationalPhysicalOutputBindingRef {
            binding: relation.binding,
            table: relation.table.as_str(),
            qualifier: relation.qualifier.as_str(),
        }
    }))?;
    let left_locator_layout = relational_physical_relation_locator_layout(state, left_relation)?;
    let right_locator_layout = relational_physical_relation_locator_layout(state, right_relation)?;
    let task_context = pipeline.borrow().task_context;
    let null_right = (kind == SqlJoinKind::Left)
        .then(|| null_extended_tree_row(right, state, binding_metas))
        .transpose()?;

    let probe_columns = resolve_probe_join_columns(right_schema, &equi_join_keys.columns);
    let build_positions = resolve_build_join_positions(right_schema, equi_join_keys);
    let mut adapter = RelationalHashJoinAdapter {
        operator_id,
        kind,
        predicates,
        equi_join_keys,
        probe_columns: &probe_columns,
        build_positions: &build_positions,
        right_relation,
        right_schema,
        left_locator_layout: &left_locator_layout,
        right_locator_layout: &right_locator_layout,
        parameters,
        row_runtime,
        binding_metas,
        pipeline,
        visit,
        null_right,
    };

    let mut in_memory = Some(InMemoryHashJoinBuild::new(
        execution.memory,
        execution.memory_ledger,
    ));
    let mut spilled: Option<AdmittedHashJoin<'_>> = None;
    let mut transition_peak_bytes = 0usize;

    visit_prepared_physical_join_plan_node(right, None, context, &mut |row| {
        if let Some(mem) = in_memory.as_mut() {
            runtime_checkpoint(task_context)?;
            let row_payload;
            let pending_key = {
                let slot = {
                    let Some(key) = resolve_build_join_key(
                        &row,
                        right_relation,
                        equi_join_keys,
                        &build_positions,
                    )?
                    else {
                        return Ok(true);
                    };
                    let key_hash = mem.hash_build_key(&key);
                    row_payload = bound_row_memory_bytes(&row);
                    mem.reserve_build_slot(key_hash, &key, row_payload, task_context)?
                };
                match slot {
                    BuildSlot::Spill(owned_key) => owned_key,
                    ready => {
                        ready.store(row, row_payload);
                        debug_assert!(
                            mem.table_capacity_charge
                                >= mem.table.capacity().saturating_mul(HASH_MAP_SLOT_BYTES)
                        );
                        return Ok(true);
                    }
                }
            };
            let mem = in_memory
                .take()
                .expect("in-memory build exists before spilling");
            let (join, peak) = adapter.spill_build_to_admitted(
                mem,
                Some((pending_key, row)),
                execution.memory,
                execution.memory_ledger,
                task_context,
            )?;
            transition_peak_bytes = transition_peak_bytes.max(peak);
            spilled = Some(join);
            return Ok(true);
        }
        let hash = {
            let Some(key) =
                resolve_build_join_key(&row, right_relation, equi_join_keys, &build_positions)?
            else {
                return Ok(true);
            };
            relational_hash_join_hash_build(&key)
        };
        let join = spilled
            .as_mut()
            .expect("spilled hash join initialized after leaving in-memory mode");
        if let Some(record) = adapter.record_with_hash(hash, typed_row_set_locator(&row)?)? {
            join.push_build(record)?;
        }
        Ok(true)
    })?;

    if let Some(mem) = in_memory.as_mut()
        && mem.should_spill_before_probe(task_context)
    {
        let mem = in_memory.take().expect("checked above");
        let (join, peak) = adapter.spill_build_to_admitted(
            mem,
            None,
            execution.memory,
            execution.memory_ledger,
            task_context,
        )?;
        transition_peak_bytes = transition_peak_bytes.max(peak);
        spilled = Some(join);
    }

    if let Some(mut mem) = in_memory {
        let candidate_context = HashJoinCandidateContext {
            operator_id,
            predicates,
            parameters,
        };
        let fully_consumed =
            visit_prepared_physical_join_plan_node(left, None, context, &mut |left_row| {
                runtime_checkpoint(task_context)?;
                pipeline.borrow_mut().account_candidate_work()?;
                mem.input_rows = mem.input_rows.saturating_add(1);
                let mut matched = false;
                {
                    let Some(left_key) =
                        resolve_probe_join_key(&left_row, &probe_columns, &right_schema.name)?
                    else {
                        return adapter.visit_unmatched_row(&left_row);
                    };
                    let mut local_candidates = 0usize;
                    if let Some(bucket) = mem.get_probe(&left_key) {
                        if bucket.row_tag == DUP_VEC_TAG {
                            for (right_row, _) in &mem.dup_buckets[bucket.row_ref as usize].rows {
                                runtime_checkpoint(task_context)?;
                                local_candidates = local_candidates.saturating_add(1);
                                let keep_going = visit_hash_join_candidate(
                                    &candidate_context,
                                    adapter.pipeline,
                                    &left_row,
                                    right_row,
                                    &mut matched,
                                    adapter.visit,
                                )?;
                                if !keep_going {
                                    mem.candidate_rows =
                                        mem.candidate_rows.saturating_add(local_candidates);
                                    return Ok(false);
                                }
                            }
                        } else {
                            runtime_checkpoint(task_context)?;
                            let right_row = mem
                                .build_rows
                                .entry(bucket.row_ref)
                                .row
                                .as_ref()
                                .expect("live build row entry");
                            local_candidates = local_candidates.saturating_add(1);
                            let keep_going = visit_hash_join_candidate(
                                &candidate_context,
                                adapter.pipeline,
                                &left_row,
                                right_row,
                                &mut matched,
                                adapter.visit,
                            )?;
                            if !keep_going {
                                mem.candidate_rows =
                                    mem.candidate_rows.saturating_add(local_candidates);
                                return Ok(false);
                            }
                        }
                    }
                    mem.candidate_rows = mem.candidate_rows.saturating_add(local_candidates);
                }
                if !matched {
                    return adapter.visit_unmatched_row(&left_row);
                }
                Ok(true)
            })?;
        let report = mem.report();
        drop(mem);
        drop(adapter);
        execution.reports.borrow_mut().push(report);
        return Ok(fully_consumed);
    }

    let mut join = spilled.expect("either in-memory or spilled hash join is active");
    join.finish_build()?;
    let fully_consumed =
        visit_prepared_physical_join_plan_node(left, None, context, &mut |left_row| {
            let Some(record) = adapter.record_for_probe(&left_row)? else {
                return adapter.visit_unmatched_row(&left_row);
            };
            Ok(join.push_probe(record, &mut adapter)? == AdmittedHashJoinControl::Continue)
        })?;
    let completed = if fully_consumed {
        join.finish(&mut adapter)? == AdmittedHashJoinControl::Continue
    } else {
        false
    };
    drop(adapter);
    let mut report = join.report();
    report.peak_tracked_bytes = report.peak_tracked_bytes.max(transition_peak_bytes);
    execution.reports.borrow_mut().push(report);
    Ok(completed)
}

#[cfg(test)]
mod in_memory_tests;

#[cfg(test)]
mod build_bucket_key_tests {
    use super::*;
    use hawdb_storage::relational::RelationalValue as V;

    #[test]
    fn build_bucket_key_matches_relational_key_eq_hash_size_and_spill() {
        #[cfg(target_pointer_width = "64")]
        {
            assert!(std::mem::size_of::<BuildBucketKey>() <= std::mem::size_of::<RelationalKey>());
            assert_eq!(std::mem::size_of::<BuildBucketKey>(), 24);
        }

        let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan_b = f64::from_bits(0x7ff8_0000_0000_0002);
        let decimal = hawdb_core::Decimal::new(12345, 2).unwrap();
        let uuid = hawdb_core::Uuid::from_bytes([0xab; 16]);
        let ts_min = hawdb_core::sql_timestamp::min_micros().into();
        let ts_max = hawdb_core::sql_timestamp::max_micros().into();
        let vector = hawdb_core::Vector::new(&[1.0, 2.5]).unwrap();
        let big_text = "x".repeat(512);

        let keys = vec![
            RelationalKey(vec![V::Null]),
            RelationalKey(vec![V::Boolean(false)]),
            RelationalKey(vec![V::Boolean(true)]),
            RelationalKey(vec![V::BigInt(-42)]),
            RelationalKey(vec![V::BigInt(42)]),
            RelationalKey(vec![V::DoublePrecision(-0.0)]),
            RelationalKey(vec![V::DoublePrecision(0.0)]),
            RelationalKey(vec![V::DoublePrecision(nan_a)]),
            RelationalKey(vec![V::DoublePrecision(nan_b)]),
            RelationalKey(vec![V::Decimal(decimal)]),
            RelationalKey(vec![V::Uuid(uuid)]),
            RelationalKey(vec![V::Timestamp(ts_min)]),
            RelationalKey(vec![V::TimestampTz(ts_max)]),
            RelationalKey(vec![V::Text("region-7".to_string())]),
            RelationalKey(vec![V::Text(big_text)]),
            RelationalKey(vec![V::Bytea(vec![0, 1, 127, 255])]),
            RelationalKey(vec![V::Vector(vector)]),
            RelationalKey(vec![V::BigInt(7), V::Text("multi".to_string())]),
            RelationalKey(Vec::new()),
        ];

        let buckets: Vec<BuildBucketKey> = keys
            .iter()
            .cloned()
            .map(BuildBucketKey::from_relational_key)
            .collect();

        for (i, (key, bucket)) in keys.iter().zip(&buckets).enumerate() {
            // Spill hash parity must be bit-identical for every variant.
            assert_eq!(
                relational_hash_join_hash(bucket),
                relational_hash_join_hash(key),
                "spill hash mismatch for key {i}: {key:?}"
            );
            // BuildJoinKey::to_bucket_key parity for single & multi-col keys.
            let from_build = match key.0.as_slice() {
                [one] => BuildJoinKey::One(one).to_bucket_key(),
                [a, b] => BuildJoinKey::Two([a, b]).to_bucket_key(),
                many => BuildJoinKey::Many(many.iter().collect()).to_bucket_key(),
            };
            assert_eq!(
                relational_hash_join_hash(&from_build),
                relational_hash_join_hash(key)
            );
            assert!(from_build.matches_relational_key(key));

            // Full pairwise equality check (including -0.0 vs +0.0 and distinct NaNs).
            for (j, other) in keys.iter().enumerate() {
                assert_eq!(
                    bucket.matches_relational_key(other),
                    i == j,
                    "eq mismatch for ({i}, {j}): {key:?} vs {other:?}"
                );
            }

            // ProbeJoinKey parity for <= 4 columns.
            if key.0.len() <= 4 {
                let mut inline = [crate::query::access::ProbeValue::Ref(
                    hawdb_storage::relational::RelationalValueRef::Null,
                ); 4];
                for (slot, val) in inline.iter_mut().zip(&key.0) {
                    *slot = crate::query::access::ProbeValue::Ref(val.as_ref());
                }
                let probe = ProbeJoinKey::from_inline(inline, key.0.len());
                assert!(bucket.matches_probe(&probe), "probe mismatch for {key:?}");
                let build_key = match key.0.as_slice() {
                    [one] => BuildJoinKey::One(one),
                    [a, b] => BuildJoinKey::Two([a, b]),
                    many => BuildJoinKey::Many(many.iter().collect()),
                };
                assert_eq!(
                    relational_hash_join_hash_build(&build_key),
                    relational_hash_join_hash(key),
                    "build hash mismatch for {key:?}"
                );
                assert_eq!(
                    relational_hash_join_hash_probe(&probe),
                    relational_hash_join_hash(key),
                    "probe hash mismatch for {key:?}"
                );
                assert!(
                    probe_key_matches_build(&probe, &build_key),
                    "probe_key_matches_build mismatch for {key:?}"
                );
                for (j, other_bucket) in buckets.iter().enumerate() {
                    assert_eq!(
                        other_bucket.matches_probe(&probe),
                        i == j,
                        "probe pairwise mismatch for ({i}, {j})"
                    );
                }
                for (j, other_key) in keys.iter().enumerate() {
                    let other_build = match other_key.0.as_slice() {
                        [one] => BuildJoinKey::One(one),
                        [a, b] => BuildJoinKey::Two([a, b]),
                        many => BuildJoinKey::Many(many.iter().collect()),
                    };
                    assert_eq!(
                        probe_key_matches_build(&probe, &other_build),
                        i == j,
                        "probe_key_matches_build pairwise mismatch for ({i}, {j})"
                    );
                }
            }
        }

        // Cross-type coerced ProbeValue::BigInt / ProbeValue::Decimal parity.
        let int_val = V::BigInt(42);
        let dec_val = V::Decimal(decimal);
        let probe_int = ProbeJoinKey::from_inline(
            [
                crate::query::access::ProbeValue::BigInt(42),
                crate::query::access::ProbeValue::Ref(
                    hawdb_storage::relational::RelationalValueRef::Null,
                ),
                crate::query::access::ProbeValue::Ref(
                    hawdb_storage::relational::RelationalValueRef::Null,
                ),
                crate::query::access::ProbeValue::Ref(
                    hawdb_storage::relational::RelationalValueRef::Null,
                ),
            ],
            1,
        );
        assert!(probe_key_matches_build(
            &probe_int,
            &BuildJoinKey::One(&int_val)
        ));
        assert!(!probe_key_matches_build(
            &probe_int,
            &BuildJoinKey::One(&dec_val)
        ));
        assert_eq!(
            relational_hash_join_hash_probe(&probe_int),
            relational_hash_join_hash_build(&BuildJoinKey::One(&int_val))
        );
        let probe_dec = ProbeJoinKey::from_inline(
            [
                crate::query::access::ProbeValue::Decimal(decimal),
                crate::query::access::ProbeValue::Ref(
                    hawdb_storage::relational::RelationalValueRef::Null,
                ),
                crate::query::access::ProbeValue::Ref(
                    hawdb_storage::relational::RelationalValueRef::Null,
                ),
                crate::query::access::ProbeValue::Ref(
                    hawdb_storage::relational::RelationalValueRef::Null,
                ),
            ],
            1,
        );
        assert!(probe_key_matches_build(
            &probe_dec,
            &BuildJoinKey::One(&dec_val)
        ));
        assert!(!probe_key_matches_build(
            &probe_dec,
            &BuildJoinKey::One(&int_val)
        ));
        assert_eq!(
            relational_hash_join_hash_probe(&probe_dec),
            relational_hash_join_hash_build(&BuildJoinKey::One(&dec_val))
        );
    }

    #[test]
    fn spilled_hash_join_borrowed_keys_preserve_multi_col_left_join_and_dup_buckets() {
        use hawdb_storage::relational::{
            RelationalColumnSchema, RelationalHydrationBudget, RelationalIndexReadLimits,
            RelationalInsertMode, RelationalMutationLimits, RelationalOverflowConfig,
            RelationalRow, RelationalRowPageSnapshotReadLimits, RelationalScalarType,
            RelationalState, RelationalTableSchema, RelationalTransaction, RelationalWrite,
        };
        let col = |name: &str, ty: RelationalScalarType, nullable: bool| RelationalColumnSchema {
            name: name.into(),
            scalar_type: ty,
            nullable,
            default: None,
        };
        let left_table = RelationalTableSchema {
            materialized_view: None,
            name: "l".into(),
            columns: vec![
                col("id", RelationalScalarType::BigInt, false),
                col("k1", RelationalScalarType::Text, true),
                col("k2", RelationalScalarType::BigInt, true),
                col("k3", RelationalScalarType::Bytea, true),
            ],
            primary_key: vec!["id".into()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        };
        let right_table = RelationalTableSchema {
            name: "r".into(),
            ..left_table.clone()
        };
        let mut l_rows = Vec::new();
        let mut r_rows = Vec::new();
        for i in 0..80_i64 {
            let key = format!("tenant-key-{:02}-{}", i % 16, "x".repeat(48));
            let bin = vec![(i % 16) as u8; 16];
            l_rows.push(RelationalRow::new(vec![
                V::BigInt(i),
                if i % 19 == 0 {
                    V::Null
                } else {
                    V::Text(key.clone())
                },
                V::BigInt(i % 4),
                V::Bytea(bin.clone()),
            ]));
            // Duplicate build keys + unmatched left keys (i % 16 >= 12 skipped on right).
            if i % 16 < 12 {
                r_rows.push(RelationalRow::new(vec![
                    V::BigInt(i),
                    V::Text(key),
                    V::BigInt(i % 4),
                    V::Bytea(bin),
                ]));
            }
        }
        let state = RelationalState::default()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(left_table),
                        RelationalWrite::CreateTable(right_table),
                        RelationalWrite::Insert {
                            table: "l".into(),
                            rows: l_rows,
                            mode: RelationalInsertMode::Error,
                        },
                        RelationalWrite::Insert {
                            table: "r".into(),
                            rows: r_rows,
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .unwrap();
        let run = |sql: &str, blocking_bytes: usize| {
            let spill_dir = std::env::temp_dir().join(format!(
                "hawdb_join_hash_spill_test_{}_{}",
                std::process::id(),
                blocking_bytes
            ));
            let _ = std::fs::create_dir_all(&spill_dir);
            let memory = ExecutionMemoryConfig {
                blocking_operator_bytes: std::num::NonZeroUsize::new(blocking_bytes).unwrap(),
                query_memory_bytes: std::num::NonZeroUsize::new(32 * 1024 * 1024).unwrap(),
                batch_payload_bytes: std::num::NonZeroUsize::new(8 * 1024 * 1024).unwrap(),
                max_spill_runs: std::num::NonZeroUsize::new(512).unwrap(),
                min_spill_free_bytes: std::num::NonZeroU64::MIN,
                spill_directory: spill_dir.clone(),
                ..Default::default()
            };
            let mut row_read = RelationalRowPageSnapshotReadLimits::default();
            row_read.demand.max_rows = std::num::NonZeroUsize::new(100_000).unwrap();
            let limits = crate::query::RelationalQueryLimits {
                max_output_rows: 100_000,
                max_intermediate_rows: 100_000,
                max_output_payload_bytes: 32 * 1024 * 1024,
                max_candidate_work: 200_000,
                index_read: RelationalIndexReadLimits::default(),
                row_read,
                hydration: RelationalHydrationBudget::default(),
            };
            let out = crate::query::execute_relational_query_sql_with_runtime(
                sql,
                &[],
                &state,
                crate::query::RelationalQueryReadModes::new(
                    crate::index_access::RelationalIndexReadMode::Materialized,
                    crate::row_access::RelationalRowReadMode::CanonicalMemory,
                ),
                limits,
                &memory,
                None,
            )
            .unwrap();
            let _ = std::fs::remove_dir_all(&spill_dir);
            let spilled = out
                .blocking_operator_memory_reports
                .iter()
                .any(|r| r.spill_run_count > 0);
            let mut rows = out.rows.into_rows();
            rows.sort_by_key(|r| format!("{r:?}"));
            (rows, spilled)
        };

        for sql in [
            "SELECT l.id, r.id AS rid FROM l INNER JOIN r ON l.k1 = r.k1",
            "SELECT l.id, r.id AS rid FROM l LEFT JOIN r ON l.k1 = r.k1",
            "SELECT l.id, r.id AS rid FROM l INNER JOIN r ON l.k1 = r.k1 AND l.k2 = r.k2",
            "SELECT l.id, r.id AS rid FROM l LEFT JOIN r ON l.k1 = r.k1 AND l.k2 = r.k2 AND l.k3 = r.k3",
        ] {
            let (mem_rows, mem_spilled) = run(sql, 16 * 1024 * 1024);
            assert!(!mem_spilled, "expected in-memory for {sql}");
            let (spill_rows, spilled) = run(sql, 24 * 1024);
            assert!(spilled, "expected spill for {sql}");
            assert_eq!(spill_rows, mem_rows, "spill/mem mismatch for {sql}");
        }
    }
}
