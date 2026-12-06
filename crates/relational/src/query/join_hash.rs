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

use super::{
    bound_join_key, bound_relation_join_key, null_extended_tree_row, predicate_truth,
    typed_row_set_locator, visit_prepared_physical_join_plan_node,
    with_typed_locator_bound_row_for_scan, BindingId, BoundRow, DefaultHasher, ExecutorBinding,
    Hash, Hasher, HawDBError, RefCell, RelationalEquiJoinKeys, RelationalIndexRuntime,
    RelationalKey, RelationalLocatorLayout, RelationalOperatorId, RelationalPhysicalJoinExecution,
    RelationalPhysicalJoinNode, RelationalPhysicalOutputSchema, RelationalPhysicalRelation,
    RelationalPipelineState, RelationalRowRuntime, RelationalRowSetLocator, RelationalState,
    RelationalTableSchema, Result, SqlJoinKind, SqlPredicate, Value,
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
use std::collections::HashMap;

pub(super) const HASH_JOIN_SPILL_BINDING_NAME: &str = "__hawdb_relational_hash_locator";
const HASH_JOIN_OPERATOR_NAME: &str = "RelationalHashJoin";

pub(super) fn hash_join_spill_locator(binding: ExecutorBinding) -> Result<RelationalRowSetLocator> {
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
// Conservative per-slot allowance covering `(K, V)` storage plus HashMap
// control metadata and alignment overhead.
const HASH_MAP_SLOT_BYTES: usize =
    std::mem::size_of::<(RelationalKey, InMemoryBuildBucket<'static>)>().saturating_add(16);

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

/// Native in-memory build table bucket storing projected `BoundRow`s directly
/// keyed by `RelationalKey` within the admitted `blocking_operator_bytes` budget.
///
/// Row heap payloads (`rows[i].1`) and the `Vec` backing allocation
/// (`vec_capacity_charge`) are tracked separately so container capacity remains
/// charged until `drop(bucket.rows)` actually frees the buffer.
struct InMemoryBuildBucket<'a> {
    key_charge: usize,
    vec_capacity_charge: usize,
    rows: Vec<(BoundRow<'a>, usize)>,
}

/// In-memory build-side hash table that retains `BoundRow` values directly
/// (#2205). When memory admission or soft pressure requests spilling, callers
/// drain the accumulated rows incrementally into `AdmittedHashJoin` while
/// keeping every un-spilled key, row payload, `Vec` buffer, and the `HashMap`
/// backing table admitted until their respective allocations are dropped.
struct InMemoryHashJoinBuild<'a> {
    table: HashMap<RelationalKey, InMemoryBuildBucket<'a>>,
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
            table: HashMap::new(),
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

    fn entry_charges(
        &self,
        key: &RelationalKey,
        row: &BoundRow<'a>,
    ) -> (usize, usize, usize, usize) {
        let row_payload_charge = bound_row_memory_bytes(row);
        if let Some(bucket) = self.table.get(key) {
            let vec_growth_charge = if bucket.rows.len() == bucket.rows.capacity() {
                next_vec_capacity(bucket.rows.capacity())
                    .saturating_sub(bucket.rows.capacity())
                    .saturating_mul(BUCKET_ROW_SLOT_BYTES)
            } else {
                0
            };
            (0, 0, vec_growth_charge, row_payload_charge)
        } else {
            let key_charge = relational_key_memory_bytes(key);
            let table_growth_charge = if self.table.len() == self.table.capacity() {
                next_hash_map_capacity(self.table.capacity())
                    .saturating_mul(HASH_MAP_SLOT_BYTES)
                    .saturating_sub(self.table_capacity_charge)
            } else {
                0
            };
            let vec_growth_charge = next_vec_capacity(0).saturating_mul(BUCKET_ROW_SLOT_BYTES);
            (
                key_charge,
                table_growth_charge,
                vec_growth_charge,
                row_payload_charge,
            )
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
        key: RelationalKey,
        row: BoundRow<'a>,
        key_charge: usize,
        table_growth_charge: usize,
        vec_growth_charge: usize,
        row_payload_charge: usize,
    ) -> Result<()> {
        let total = key_charge
            .saturating_add(table_growth_charge)
            .saturating_add(vec_growth_charge)
            .saturating_add(row_payload_charge);
        self.tracker.try_charge(total)?;
        self.table_capacity_charge = self
            .table_capacity_charge
            .saturating_add(table_growth_charge);
        let bucket = self
            .table
            .entry(key)
            .or_insert_with(|| InMemoryBuildBucket {
                key_charge,
                vec_capacity_charge: 0,
                rows: Vec::new(),
            });
        if bucket.rows.len() == bucket.rows.capacity() {
            let additional =
                next_vec_capacity(bucket.rows.capacity()).saturating_sub(bucket.rows.capacity());
            bucket.rows.reserve_exact(additional);
        }
        bucket.vec_capacity_charge = bucket.vec_capacity_charge.saturating_add(vec_growth_charge);
        debug_assert!(
            bucket.vec_capacity_charge
                >= bucket.rows.capacity().saturating_mul(BUCKET_ROW_SLOT_BYTES)
        );
        bucket.rows.push((row, row_payload_charge));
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
        let Some(key) = bound_join_key(row, self.right_schema, &self.equi_join_keys.columns)?
        else {
            return Ok(None);
        };
        self.record(key, typed_row_set_locator(row)?)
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
        hash_join_spill_locator(binding.clone())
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
                    bound_relation_join_key(row, self.right_relation, self.equi_join_keys)?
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
                    bound_join_key(row, self.right_schema, &self.equi_join_keys.columns)?
                        .ok_or_else(|| {
                            HawDBError::StorageIntegrity(
                                "hash join spill probe row has a null join key".to_string(),
                            )
                        })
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
        let mut record_combined_peak = |build_used: usize, join: &AdmittedHashJoin<'_>| {
            transition_peak_bytes =
                transition_peak_bytes.max(build_used.saturating_add(join.current_tracked_bytes()));
        };
        record_combined_peak(tracker.used_bytes, &join);
        for (key, mut bucket) in table.drain() {
            let hash = relational_hash_join_hash(&key);
            drop(key);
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
                record_combined_peak(tracker.used_bytes, &join);
            }
            drop(bucket.rows);
            tracker.release(bucket.vec_capacity_charge);
            record_combined_peak(tracker.used_bytes, &join);
        }
        // `table.drain()` retains the HashMap allocation until `table` itself
        // is dropped; keep `table_capacity_charge` live until after `drop(table)`.
        debug_assert_eq!(tracker.used_bytes, table_capacity_charge);
        drop(table);
        tracker.release(table_capacity_charge);
        debug_assert_eq!(tracker.used_bytes, 0);
        record_combined_peak(tracker.used_bytes, &join);
        drop(tracker);
        if let Some((key, row)) = pending {
            let hash = relational_hash_join_hash(&key);
            drop(key);
            let locator = typed_row_set_locator(&row)?;
            drop(row);
            if let Some(record) = self.record_with_hash(hash, locator)? {
                join.push_build(record)?;
            }
            record_combined_peak(0, &join);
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
                    bound_join_key(left_row, self.right_schema, &self.equi_join_keys.columns)?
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
                        let right_key = bound_relation_join_key(
                            right_row,
                            self.right_relation,
                            self.equi_join_keys,
                        )?
                        .ok_or_else(|| {
                            HawDBError::StorageIntegrity(
                                "hash join spill build row has a null join key".to_string(),
                            )
                        })?;
                        if right_key != left_key {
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

#[allow(clippy::too_many_arguments)]
pub(super) fn visit_hash_join<'a>(
    operator_id: RelationalOperatorId,
    kind: SqlJoinKind,
    predicates: &[SqlPredicate],
    equi_join_keys: &RelationalEquiJoinKeys,
    left: &'a RelationalPhysicalJoinNode,
    right: &'a RelationalPhysicalJoinNode,
    output_schema: &RelationalPhysicalOutputSchema,
    outer: Option<&BoundRow<'a>>,
    parameters: &[Value],
    state: &'a RelationalState,
    profiled_base_binding: BindingId,
    execution: &RelationalPhysicalJoinExecution<'a>,
    pipeline: &RefCell<&mut RelationalPipelineState<'_>>,
    index_runtime: &RelationalIndexRuntime<
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    row_runtime: &RelationalRowRuntime<'a>,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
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

    let mut adapter = RelationalHashJoinAdapter {
        operator_id,
        kind,
        predicates,
        equi_join_keys,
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

    visit_prepared_physical_join_plan_node(
        right,
        None,
        parameters,
        state,
        profiled_base_binding,
        execution,
        pipeline,
        index_runtime,
        row_runtime,
        &mut |row| {
            let Some(key) = bound_relation_join_key(&row, right_relation, equi_join_keys)? else {
                return Ok(true);
            };
            if let Some(mem) = in_memory.as_mut() {
                runtime_checkpoint(task_context)?;
                let (key_charge, table_growth_charge, vec_growth_charge, row_payload_charge) =
                    mem.entry_charges(&key, &row);
                let needed = key_charge
                    .saturating_add(table_growth_charge)
                    .saturating_add(vec_growth_charge)
                    .saturating_add(row_payload_charge);
                if mem.can_insert(needed, task_context) {
                    mem.insert(
                        key,
                        row,
                        key_charge,
                        table_growth_charge,
                        vec_growth_charge,
                        row_payload_charge,
                    )?;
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
        },
    )?;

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
        let fully_consumed = visit_prepared_physical_join_plan_node(
            left,
            None,
            parameters,
            state,
            profiled_base_binding,
            execution,
            pipeline,
            index_runtime,
            row_runtime,
            &mut |left_row| {
                runtime_checkpoint(task_context)?;
                pipeline.borrow_mut().account_candidate_work()?;
                mem.input_rows = mem.input_rows.saturating_add(1);
                let Some(left_key) =
                    bound_join_key(&left_row, right_schema, &equi_join_keys.columns)?
                else {
                    return adapter.visit_unmatched_row(&left_row);
                };
                let mut matched = false;
                if let Some(bucket) = mem.table.get(&left_key) {
                    for (right_row, _) in &bucket.rows {
                        runtime_checkpoint(task_context)?;
                        mem.candidate_rows = mem.candidate_rows.saturating_add(1);
                        let keep_going = visit_hash_join_candidate(
                            &candidate_context,
                            adapter.pipeline,
                            &left_row,
                            right_row,
                            &mut matched,
                            adapter.visit,
                        )?;
                        if !keep_going {
                            return Ok(false);
                        }
                    }
                }
                if !matched {
                    return adapter.visit_unmatched_row(&left_row);
                }
                Ok(true)
            },
        )?;
        let report = mem.report();
        drop(mem);
        drop(adapter);
        execution.reports.borrow_mut().push(report);
        return Ok(fully_consumed);
    }

    let mut join = spilled.expect("either in-memory or spilled hash join is active");
    join.finish_build()?;
    let fully_consumed = visit_prepared_physical_join_plan_node(
        left,
        None,
        parameters,
        state,
        profiled_base_binding,
        execution,
        pipeline,
        index_runtime,
        row_runtime,
        &mut |left_row| {
            let Some(record) = adapter.record_for_probe(&left_row)? else {
                return adapter.visit_unmatched_row(&left_row);
            };
            Ok(join.push_probe(record, &mut adapter)? == AdmittedHashJoinControl::Continue)
        },
    )?;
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
