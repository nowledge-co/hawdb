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

//! Bounded graph equi-join over owned bindings and the shared spill pool.

use super::*;
use crate::binding::GraphSlotPairPool;
use hawdb_plan_cypher::HashJoinKey;
use hawdb_storage_contracts::{NodeRecord, RelRecord};
use std::hash::BuildHasher;

const OPERATOR: &str = "HashJoinExec";

fn merge_hash_join_bindings(
    left: &Binding,
    right: &Binding,
    node_pair_pool: &mut GraphSlotPairPool<NodeRecord>,
    rel_pair_pool: &mut GraphSlotPairPool<RelRecord>,
) -> Binding {
    let mut values = left.values.clone();
    if !right.values.is_empty() {
        values.extend(
            right
                .values
                .iter()
                .map(|(name, value)| (name.clone(), value.clone())),
        );
    }
    let mut nodes = left.nodes.clone();
    nodes.extend_shared_pooled(&right.nodes, node_pair_pool);
    let mut relationships = left.relationships.clone();
    relationships.extend_shared_pooled(&right.relationships, rel_pair_pool);
    Binding {
        values,
        nodes,
        relationships,
    }
}

struct HashJoinOutput {
    operator: &'static str,
    batch_rows: usize,
    execution_limit: ExecutionLimit,
    batch: BindingBatch,
    emitted: usize,
    tracker: OperatorMemoryTracker,
    spare_slot_bytes: usize,
    node_pair_pool: GraphSlotPairPool<NodeRecord>,
    rel_pair_pool: GraphSlotPairPool<RelRecord>,
}

impl HashJoinOutput {
    fn new(
        operator: &'static str,
        batch_rows: usize,
        memory_budget: NonZeroUsize,
        account: QueryMemoryAccount,
        execution_limit: ExecutionLimit,
    ) -> Self {
        Self {
            operator,
            batch_rows,
            execution_limit,
            batch: Vec::new(),
            emitted: 0,
            tracker: OperatorMemoryTracker::with_account(memory_budget, account),
            spare_slot_bytes: 0,
            node_pair_pool: GraphSlotPairPool::new(),
            rel_pair_pool: GraphSlotPairPool::new(),
        }
    }

    fn push(
        &mut self,
        left: &Binding,
        right: &Binding,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let reserved_bytes = binding_memory_bytes(left).saturating_add(binding_memory_bytes(right));
        ensure_operator_item_fits(self.operator, reserved_bytes, &self.tracker)?;
        let mut net_reserved =
            crate::pipeline::net_binding_row_bytes(reserved_bytes, self.spare_slot_bytes);
        if self.tracker.would_exceed(net_reserved)
            && !self.batch.is_empty()
            && self.emit(true, emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        net_reserved =
            crate::pipeline::net_binding_row_bytes(reserved_bytes, self.spare_slot_bytes);
        if let Err(error) = self.tracker.try_charge(net_reserved) {
            if matches!(
                error,
                HawDBError::ResourceBudgetExceeded(ref cause)
                    if cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
            ) && !self.batch.is_empty()
            {
                if self.emit(true, emit)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
                net_reserved =
                    crate::pipeline::net_binding_row_bytes(reserved_bytes, self.spare_slot_bytes);
                self.tracker.try_charge(net_reserved)?;
            } else {
                return Err(error);
            }
        }
        let binding = merge_hash_join_bindings(
            left,
            right,
            &mut self.node_pair_pool,
            &mut self.rel_pair_pool,
        );
        let actual_bytes = binding_memory_bytes(&binding);
        self.tracker
            .release(reserved_bytes.saturating_sub(actual_bytes));
        let used_row_bytes = self.tracker.used_bytes;
        crate::pipeline::consume_or_grow_binding_slot_for_tracker(
            &mut self.batch,
            self.batch_rows,
            self.tracker.budget_bytes,
            used_row_bytes,
            &mut self.tracker,
            &mut self.spare_slot_bytes,
        );
        self.batch.push(binding);
        self.emitted = self.emitted.saturating_add(1);
        let complete = self.is_complete();
        if self.batch.len() == self.batch_rows && self.emit(!complete, emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        Ok(if complete {
            BatchControl::Stop
        } else {
            BatchControl::Continue
        })
    }

    fn finish(
        &mut self,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let control = if self.batch.is_empty() {
            Ok(BatchControl::Continue)
        } else {
            self.emit(false, emit)
        };
        self.node_pair_pool.clear();
        self.rel_pair_pool.clear();
        control
    }

    fn emit(
        &mut self,
        reclaim: bool,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let outgoing = std::mem::take(&mut self.batch);
        self.tracker.reset();
        self.spare_slot_bytes = 0;
        let node_pending = reclaim
            .then(|| {
                self.node_pair_pool
                    .track_batch(outgoing.iter().map(|b| &b.nodes))
            })
            .flatten();
        let rel_pending = reclaim
            .then(|| {
                self.rel_pair_pool
                    .track_batch(outgoing.iter().map(|b| &b.relationships))
            })
            .flatten();
        let result = emit(outgoing);
        match result {
            Ok(BatchControl::Continue) => {
                if let Some(pending) = node_pending {
                    self.node_pair_pool.reclaim_batch(pending);
                }
                if let Some(pending) = rel_pending {
                    self.rel_pair_pool.reclaim_batch(pending);
                }
                Ok(BatchControl::Continue)
            }
            other => {
                self.node_pair_pool.clear();
                self.rel_pair_pool.clear();
                other
            }
        }
    }

    fn is_complete(&self) -> bool {
        self.execution_limit.is_reached(self.emitted)
    }
}

fn join_key<'a>(binding: &'a Binding, key: &HashJoinKey) -> Option<&'a Value> {
    binding_property(binding, &key.variable, &key.property).filter(|value| **value != Value::Null)
}

pub type HashJoinPairFilter<'a> = &'a mut dyn FnMut(&Binding, &Binding) -> Result<bool>;

struct GraphHashJoinAdapter<'a, 'output, 'filter> {
    keys: (&'a HashJoinKey, &'a HashJoinKey),
    hash_state: RandomState,
    pair_filter: Option<HashJoinPairFilter<'filter>>,
    output: &'output mut HashJoinOutput,
    emit: &'output mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
}

impl GraphHashJoinAdapter<'_, '_, '_> {
    fn record(&self, binding: Binding, key: &HashJoinKey) -> Option<AdmittedHashJoinRecord> {
        let hash = self.hash_state.hash_one(join_key(&binding, key)?);
        Some(AdmittedHashJoinRecord { hash, binding })
    }
}

impl AdmittedHashJoinAdapter for GraphHashJoinAdapter<'_, '_, '_> {
    fn validate_spill_record(
        &mut self,
        side: AdmittedHashJoinSide,
        hash: u64,
        binding: &Binding,
    ) -> Result<()> {
        let key = match side {
            AdmittedHashJoinSide::Build => self.keys.1,
            AdmittedHashJoinSide::Probe => self.keys.0,
        };
        if join_key(binding, key).map(|value| self.hash_state.hash_one(value)) != Some(hash) {
            return Err(HawDBError::StorageIntegrity(
                "HashJoinExec spill key does not match its recorded hash".into(),
            ));
        }
        Ok(())
    }

    fn visit_candidate(
        &mut self,
        probe: &Binding,
        build: &Binding,
    ) -> Result<AdmittedHashJoinCandidate> {
        if join_key(probe, self.keys.0) != join_key(build, self.keys.1) {
            return Ok(AdmittedHashJoinCandidate::rejected());
        }
        if let Some(pair_filter) = self.pair_filter.as_deref_mut()
            && !pair_filter(probe, build)?
        {
            return Ok(AdmittedHashJoinCandidate::rejected());
        }
        let control = self.output.push(probe, build, self.emit)?;
        Ok(AdmittedHashJoinCandidate::matched(match control {
            BatchControl::Continue => AdmittedHashJoinControl::Continue,
            BatchControl::Stop => AdmittedHashJoinControl::Stop,
        }))
    }
}

pub fn stream_hash_join_batches(
    plan: &PhysicalPlan,
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_hash_join_batches_filtered(plan, source, context, execution_limit, None, emit)
}

/// Executes `HashJoinExec`, optionally evaluating `pair_filter(probe, build)`
/// on key-matched candidates before charging `CartesianOutput` or allocating
/// merged `GraphSlots` storage (#2341).
pub fn stream_hash_join_batches_filtered(
    plan: &PhysicalPlan,
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    pair_filter: Option<HashJoinPairFilter<'_>>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    execute_hash_join(plan, source, context, execution_limit, pair_filter, emit)
        .map(|(control, _)| control)
}

fn execute_hash_join(
    plan: &PhysicalPlan,
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    pair_filter: Option<HashJoinPairFilter<'_>>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<(BatchControl, AdmittedHashJoinWork)> {
    let PhysicalPlan::HashJoinExec {
        left_key,
        right_key,
        left,
        right,
    } = plan
    else {
        return Err(HawDBError::Execution(
            "expected HashJoinExec plan".to_string(),
        ));
    };
    if execution_limit.is_reached(0) {
        return Ok((BatchControl::Stop, AdmittedHashJoinWork::default()));
    }
    let mut join = AdmittedHashJoin::new(
        OPERATOR,
        context.memory,
        context.memory_ledger,
        context.task_context,
    );
    let output_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "HashJoinExec output",
        context.memory.batch_payload_bytes,
    );
    let mut output = HashJoinOutput::new(
        "HashJoinExec output",
        context.memory.batch_rows.get(),
        context.memory.batch_payload_bytes,
        output_account,
        execution_limit,
    );
    let control = {
        let mut adapter = GraphHashJoinAdapter {
            keys: (left_key, right_key),
            hash_state: RandomState::new(),
            pair_filter,
            output: &mut output,
            emit,
        };
        source.execute(right, ExecutionLimit::unlimited(), &mut |batch| {
            join.push_build_batch(batch, |binding| {
                join_key(binding, right_key).map(|value| adapter.hash_state.hash_one(value))
            })?;
            Ok(BatchControl::Continue)
        })?;
        join.finish_build()?;
        let source_control = source.execute(left, ExecutionLimit::unlimited(), &mut |batch| {
            for binding in batch {
                let Some(record) = adapter.record(binding, left_key) else {
                    continue;
                };
                if join.push_probe(record, &mut adapter)? == AdmittedHashJoinControl::Stop {
                    return Ok(BatchControl::Stop);
                }
            }
            Ok(BatchControl::Continue)
        })?;
        if source_control == BatchControl::Stop {
            BatchControl::Stop
        } else {
            match join.finish(&mut adapter)? {
                AdmittedHashJoinControl::Continue => BatchControl::Continue,
                AdmittedHashJoinControl::Stop => BatchControl::Stop,
            }
        }
    };
    context
        .observer
        .record_blocking_memory_report(join.report());
    let control = if output.finish(emit)? == BatchControl::Stop {
        BatchControl::Stop
    } else {
        control
    };
    Ok((control, join.work()))
}

#[cfg(test)]
mod tests;
