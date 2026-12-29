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
    hash_relational_key_for_probe, resolve_probe_join_columns, resolve_probe_join_key,
    ProbeJoinKey, ProbeValue, ResolvedProbeJoinColumn,
};
use super::{
    null_extended_tree_row, predicate_truth, typed_row_set_locator,
    visit_prepared_physical_join_plan_node, with_typed_locator_bound_row_for_scan, BoundRow,
    DefaultHasher, ExecutorBinding, Hash, Hasher, HawDBError, RefCell, RelationalEquiJoinKeys,
    RelationalKey, RelationalLocatorLayout, RelationalOperatorId, RelationalPhysicalJoinNode,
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

fn combine_bound_rows<'a>(left_row: &BoundRow<'a>, right_row: &BoundRow<'a>) -> BoundRow<'a> {
    let mut bindings = Vec::with_capacity(left_row.bindings.len() + right_row.bindings.len());
    bindings.extend(left_row.bindings.iter().cloned());
    bindings.extend(right_row.bindings.iter().cloned());
    BoundRow { bindings }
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

fn relational_hash_join_hash(key: &RelationalKey) -> u64 {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

fn relational_hash_join_hash_probe(key: &ProbeJoinKey<'_>) -> u64 {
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

fn bound_relation_join_key_with_positions(
    row: &BoundRow<'_>,
    relation: &RelationalPhysicalRelation,
    keys: &RelationalEquiJoinKeys,
    positions: &[Option<usize>],
) -> Result<Option<RelationalKey>> {
    let binding = row
        .bindings
        .iter()
        .find(|binding| binding.binding == relation.binding)
        .ok_or_else(|| {
            HawDBError::Execution(format!(
                "equi-join relation {} is missing from its row",
                relation.qualifier
            ))
        })?;
    let mut values = Vec::with_capacity(keys.columns.len());
    for ((column, _), position) in keys.columns.iter().zip(positions.iter().copied()) {
        let position = position.ok_or_else(|| {
            HawDBError::Semantic(format!(
                "equi-join relation {} has no column {column}",
                relation.table
            ))
        })?;
        let value = binding.value(position)?.clone();
        if matches!(value, hawdb_storage::relational::RelationalValue::Null) {
            return Ok(None);
        }
        values.push(value);
    }
    Ok(Some(RelationalKey(values)))
}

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
                .len()
                .saturating_mul(std::mem::size_of::<super::Binding<'_>>()),
        ),
        |acc, binding| {
            acc.saturating_add(binding.row.as_ref().map_or(
                0,
                crate::row_runtime::RelationalReadRow::estimated_memory_bytes,
            ))
        },
    )
}

const BUCKET_ROW_SLOT_BYTES: usize = std::mem::size_of::<(BoundRow<'static>, usize)>();
const COLLISION_BUCKET_SLOT_BYTES: usize = std::mem::size_of::<KeyedBuildBucket<'static>>();
// Conservative per-slot allowance covering `(K, V)` storage plus HashMap
// control metadata and alignment overhead.
const HASH_MAP_SLOT_BYTES: usize =
    std::mem::size_of::<(u64, HashJoinSlot<'static>)>().saturating_add(16);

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

struct EntryCharges {
    key: usize,
    table_growth: usize,
    vec_growth: usize,
    collision_growth: usize,
    row_payload: usize,
}

impl EntryCharges {
    fn total(&self) -> usize {
        self.key
            .saturating_add(self.table_growth)
            .saturating_add(self.vec_growth)
            .saturating_add(self.collision_growth)
            .saturating_add(self.row_payload)
    }
}

/// Native in-memory build table bucket storing projected `BoundRow`s directly
/// keyed by `RelationalKey` within the admitted `blocking_operator_bytes` budget.
///
/// Row heap payloads (`rows[i].1`) and the `Vec` backing allocation
/// (`vec_capacity_charge`) are tracked separately so container capacity remains
/// charged until `drop(bucket.rows)` actually frees the buffer.
struct KeyedBuildBucket<'a> {
    key: RelationalKey,
    key_charge: usize,
    vec_capacity_charge: usize,
    rows: Vec<(BoundRow<'a>, usize)>,
}

enum HashJoinSlot<'a> {
    Single(KeyedBuildBucket<'a>),
    Collided {
        buckets: Vec<KeyedBuildBucket<'a>>,
        capacity_charge: usize,
    },
}

impl<'a> HashJoinSlot<'a> {
    fn find(&self, key: &RelationalKey) -> Option<&KeyedBuildBucket<'a>> {
        match self {
            Self::Single(bucket) => (&bucket.key == key).then_some(bucket),
            Self::Collided { buckets, .. } => buckets.iter().find(|bucket| &bucket.key == key),
        }
    }

    fn find_probe(&self, key: &ProbeJoinKey<'_>) -> Option<&KeyedBuildBucket<'a>> {
        match self {
            Self::Single(bucket) => key.matches_owned(&bucket.key).then_some(bucket),
            Self::Collided { buckets, .. } => {
                buckets.iter().find(|bucket| key.matches_owned(&bucket.key))
            }
        }
    }

    fn find_mut(&mut self, key: &RelationalKey) -> Option<&mut KeyedBuildBucket<'a>> {
        match self {
            Self::Single(bucket) => (&bucket.key == key).then_some(bucket),
            Self::Collided { buckets, .. } => buckets.iter_mut().find(|bucket| &bucket.key == key),
        }
    }
}

/// In-memory build-side hash table that retains `BoundRow` values directly
/// (#2205). When memory admission or soft pressure requests spilling, callers
/// drain the accumulated rows incrementally into `AdmittedHashJoin` while
/// keeping every un-spilled key, row payload, `Vec` buffer, and the `HashMap`
/// backing table admitted until their respective allocations are dropped.
struct InMemoryHashJoinBuild<'a> {
    hasher: RandomState,
    table: HashMap<u64, HashJoinSlot<'a>, U64IdentityBuildHasher>,
    table_capacity_charge: usize,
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
    fn hash_owned_key(&self, key: &RelationalKey) -> u64 {
        let mut state = self.hasher.build_hasher();
        hash_relational_key_for_probe(key, &mut state);
        state.finish()
    }

    #[inline]
    fn get_probe(&self, key: &ProbeJoinKey<'_>) -> Option<&KeyedBuildBucket<'a>> {
        let mut state = self.hasher.build_hasher();
        key.hash_into(&mut state);
        let hash = state.finish();
        self.table.get(&hash)?.find_probe(key)
    }

    fn entry_charges(
        &self,
        key_hash: u64,
        key: &RelationalKey,
        row: &BoundRow<'a>,
    ) -> EntryCharges {
        let row_payload = bound_row_memory_bytes(row);
        if let Some(slot) = self.table.get(&key_hash) {
            if let Some(bucket) = slot.find(key) {
                let vec_growth = if bucket.rows.len() == bucket.rows.capacity() {
                    next_vec_capacity(bucket.rows.capacity())
                        .saturating_sub(bucket.rows.capacity())
                        .saturating_mul(BUCKET_ROW_SLOT_BYTES)
                } else {
                    0
                };
                return EntryCharges {
                    key: 0,
                    table_growth: 0,
                    vec_growth,
                    collision_growth: 0,
                    row_payload,
                };
            }
            let key_charge = relational_key_memory_bytes(key);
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
            let vec_growth = next_vec_capacity(0).saturating_mul(BUCKET_ROW_SLOT_BYTES);
            return EntryCharges {
                key: key_charge,
                table_growth: 0,
                vec_growth,
                collision_growth,
                row_payload,
            };
        }
        let key_charge = relational_key_memory_bytes(key);
        let table_growth = if self.table.len() == self.table.capacity() {
            next_hash_map_capacity(self.table.capacity())
                .saturating_mul(HASH_MAP_SLOT_BYTES)
                .saturating_sub(self.table_capacity_charge)
        } else {
            0
        };
        let vec_growth = next_vec_capacity(0).saturating_mul(BUCKET_ROW_SLOT_BYTES);
        EntryCharges {
            key: key_charge,
            table_growth,
            vec_growth,
            collision_growth: 0,
            row_payload,
        }
    }

    fn can_insert(&mut self, bytes: usize, task_context: Option<&RuntimeTaskContext>) -> bool {
        !self.tracker.should_spill(bytes, task_context) && self.account.can_reserve(bytes)
    }

    fn should_spill_before_probe(&mut self, task_context: Option<&RuntimeTaskContext>) -> bool {
        self.tracker.should_spill(0, task_context)
    }

    fn insert(
        &mut self,
        key_hash: u64,
        key: RelationalKey,
        row: BoundRow<'a>,
        charges: EntryCharges,
    ) -> Result<()> {
        self.tracker.try_charge(charges.total())?;
        self.table_capacity_charge = self
            .table_capacity_charge
            .saturating_add(charges.table_growth);
        let bucket = match self.table.entry(key_hash) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                let slot = entry.insert(HashJoinSlot::Single(KeyedBuildBucket {
                    key,
                    key_charge: charges.key,
                    vec_capacity_charge: 0,
                    rows: Vec::new(),
                }));
                let HashJoinSlot::Single(bucket) = slot else {
                    unreachable!()
                };
                bucket
            }
            std::collections::hash_map::Entry::Occupied(entry) => {
                let slot = entry.into_mut();
                if slot.find(&key).is_some() {
                    slot.find_mut(&key).expect("matched bucket exists")
                } else {
                    match slot {
                        HashJoinSlot::Single(_) => {
                            let placeholder = HashJoinSlot::Collided {
                                buckets: Vec::with_capacity(2),
                                capacity_charge: charges.collision_growth,
                            };
                            let HashJoinSlot::Single(existing) =
                                std::mem::replace(slot, placeholder)
                            else {
                                unreachable!()
                            };
                            let HashJoinSlot::Collided { buckets, .. } = slot else {
                                unreachable!()
                            };
                            buckets.push(existing);
                            buckets.push(KeyedBuildBucket {
                                key,
                                key_charge: charges.key,
                                vec_capacity_charge: 0,
                                rows: Vec::new(),
                            });
                            buckets.last_mut().expect("pushed collision bucket")
                        }
                        HashJoinSlot::Collided {
                            buckets,
                            capacity_charge,
                        } => {
                            if buckets.len() == buckets.capacity() {
                                let additional = next_vec_capacity(buckets.capacity())
                                    .saturating_sub(buckets.capacity());
                                buckets.reserve_exact(additional);
                            }
                            *capacity_charge =
                                capacity_charge.saturating_add(charges.collision_growth);
                            buckets.push(KeyedBuildBucket {
                                key,
                                key_charge: charges.key,
                                vec_capacity_charge: 0,
                                rows: Vec::new(),
                            });
                            buckets.last_mut().expect("pushed collision bucket")
                        }
                    }
                }
            }
        };
        if bucket.rows.len() == bucket.rows.capacity() {
            let additional =
                next_vec_capacity(bucket.rows.capacity()).saturating_sub(bucket.rows.capacity());
            bucket.rows.reserve_exact(additional);
        }
        bucket.vec_capacity_charge = bucket
            .vec_capacity_charge
            .saturating_add(charges.vec_growth);
        debug_assert!(
            bucket.vec_capacity_charge
                >= bucket.rows.capacity().saturating_mul(BUCKET_ROW_SLOT_BYTES)
        );
        bucket.rows.push((row, charges.row_payload));
        debug_assert!(
            self.table_capacity_charge >= self.table.capacity().saturating_mul(HASH_MAP_SLOT_BYTES)
        );
        self.input_rows = self.input_rows.saturating_add(1);
        Ok(())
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

    fn record(
        &self,
        key: RelationalKey,
        locator: RelationalRowSetLocator,
    ) -> Result<Option<AdmittedHashJoinRecord>> {
        self.record_with_hash(relational_hash_join_hash(&key), locator)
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

    fn key_for_locator(
        &self,
        side: AdmittedHashJoinSide,
        locator: &RelationalRowSetLocator,
    ) -> Result<RelationalKey> {
        match side {
            AdmittedHashJoinSide::Build => with_typed_locator_bound_row_for_scan(
                locator,
                self.right_locator_layout,
                self.row_runtime,
                |row| {
                    bound_relation_join_key_with_positions(
                        row,
                        self.right_relation,
                        self.equi_join_keys,
                        self.build_positions,
                    )?
                    .ok_or_else(|| {
                        HawDBError::StorageIntegrity(
                            "hash join spill build row has a null join key".to_string(),
                        )
                    })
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
                    Ok(RelationalKey(
                        key.as_slice()
                            .iter()
                            .map(|value| match value {
                                ProbeValue::Ref(borrowed) => borrowed.to_owned_value(),
                                ProbeValue::Decimal(value) => {
                                    hawdb_storage::relational::RelationalValue::Decimal(*value)
                                }
                                ProbeValue::BigInt(value) => {
                                    hawdb_storage::relational::RelationalValue::BigInt(*value)
                                }
                            })
                            .collect(),
                    ))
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
            mut tracker,
            ..
        } = build;
        let mut transition_peak_bytes = tracker.peak_bytes;
        let mut join =
            AdmittedHashJoin::new(HASH_JOIN_OPERATOR_NAME, memory, memory_ledger, task_context);
        // Open the build spill writer while `tracker` still holds all remaining
        // in-memory charges, stream each key/row directly to disk, and retain
        // Vec and HashMap capacity charges until each backing allocation is
        // actually dropped.
        join.begin_build_spill()?;
        let drain_bucket = |mut bucket: KeyedBuildBucket<'state>,
                            tracker: &mut OperatorMemoryTracker,
                            join: &mut AdmittedHashJoin<'mem>,
                            peak: &mut usize|
         -> Result<()> {
            let hash = relational_hash_join_hash(&bucket.key);
            drop(bucket.key);
            tracker.release(bucket.key_charge);
            for (row, row_payload_charge) in bucket.rows.drain(..) {
                let locator = typed_row_set_locator(&row)?;
                drop(row);
                // Only the row's heap payload has been freed; `bucket.rows`
                // retains its backing buffer until dropped after this loop.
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
            drop(bucket.rows);
            tracker.release(bucket.vec_capacity_charge);
            *peak = (*peak).max(
                tracker
                    .used_bytes
                    .saturating_add(join.current_tracked_bytes()),
            );
            Ok(())
        };
        let record_combined_peak =
            |peak: &mut usize, build_used: usize, join: &AdmittedHashJoin<'_>| {
                *peak = (*peak).max(build_used.saturating_add(join.current_tracked_bytes()));
            };
        record_combined_peak(&mut transition_peak_bytes, tracker.used_bytes, &join);
        for (_, slot) in table.drain() {
            match slot {
                HashJoinSlot::Single(bucket) => {
                    drain_bucket(bucket, &mut tracker, &mut join, &mut transition_peak_bytes)?
                }
                HashJoinSlot::Collided {
                    mut buckets,
                    capacity_charge,
                } => {
                    for bucket in buckets.drain(..) {
                        drain_bucket(bucket, &mut tracker, &mut join, &mut transition_peak_bytes)?;
                    }
                    drop(buckets);
                    tracker.release(capacity_charge);
                    record_combined_peak(&mut transition_peak_bytes, tracker.used_bytes, &join);
                }
            }
        }
        // `table.drain()` retains the HashMap allocation until `table` itself
        // is dropped; keep `table_capacity_charge` live until after `drop(table)`.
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
        if relational_hash_join_hash(&self.key_for_locator(side, &locator)?) != hash {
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
        with_typed_locator_bound_row_for_scan(
            &probe_locator,
            self.left_locator_layout,
            self.row_runtime,
            |left_row| {
                let left_key =
                    resolve_probe_join_key(left_row, self.probe_columns, &self.right_schema.name)?
                        .ok_or_else(|| {
                            HawDBError::StorageIntegrity(
                                "hash join spill probe row has a null join key".to_string(),
                            )
                        })?;
                with_typed_locator_bound_row_for_scan(
                    &build_locator,
                    self.right_locator_layout,
                    self.row_runtime,
                    |right_row| {
                        let right_key = bound_relation_join_key_with_positions(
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
                        if !left_key.matches_owned(&right_key) {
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
        let keep_going = with_typed_locator_bound_row_for_scan(
            &locator,
            self.left_locator_layout,
            self.row_runtime,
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
        .then(|| null_extended_tree_row(right, state))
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
        let Some(key) = bound_relation_join_key_with_positions(
            &row,
            right_relation,
            equi_join_keys,
            &build_positions,
        )?
        else {
            return Ok(true);
        };
        if let Some(mem) = in_memory.as_mut() {
            runtime_checkpoint(task_context)?;
            let key_hash = mem.hash_owned_key(&key);
            let charges = mem.entry_charges(key_hash, &key, &row);
            if mem.can_insert(charges.total(), task_context) {
                mem.insert(key_hash, key, row, charges)?;
                return Ok(true);
            }
            let mem = in_memory
                .take()
                .expect("in-memory build exists before spilling");
            let (join, peak) = adapter.spill_build_to_admitted(
                mem,
                Some((key, row)),
                execution.memory,
                execution.memory_ledger,
                task_context,
            )?;
            transition_peak_bytes = transition_peak_bytes.max(peak);
            spilled = Some(join);
            return Ok(true);
        }
        let join = spilled
            .as_mut()
            .expect("spilled hash join initialized after leaving in-memory mode");
        if let Some(record) = adapter.record(key, typed_row_set_locator(&row)?)? {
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
                        for (right_row, _) in &bucket.rows {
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
