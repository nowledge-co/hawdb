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

const PARTIAL_AGGREGATE_VALUE: &str = "__hawdb_partial_aggregate";

fn partial_state_width_mismatch_error() -> HawDBError {
    HawDBError::Execution("AggregateExec partial state width mismatch".to_string())
}

enum PartialStates {
    Empty,
    Count(usize),
    SumInt(i64),
    SumFloat(f64),
    Avg { sum: f64, count: usize },
    Many(Vec<AggregateState>),
}

impl PartialStates {
    fn from_state(state: AggregateState) -> Self {
        match state {
            AggregateState::Count {
                count,
                distinct: None,
            } => Self::Count(count),
            AggregateState::Sum(SumTotal::Int(total)) => Self::SumInt(total),
            AggregateState::Sum(SumTotal::Float(total)) => Self::SumFloat(total),
            AggregateState::Avg { sum, count } => Self::Avg { sum, count },
            other => Self::Many(vec![other]),
        }
    }

    fn from_vec(mut states: Vec<AggregateState>) -> Self {
        match states.len() {
            0 => Self::Empty,
            1 => Self::from_state(states.pop().expect("len checked to be 1")),
            _ => Self::Many(states),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Count(_) | Self::SumInt(_) | Self::SumFloat(_) | Self::Avg { .. } => 1,
            Self::Many(states) => states.len(),
        }
    }

    fn payload_bytes(&self) -> usize {
        match self {
            Self::Empty
            | Self::Count(_)
            | Self::SumInt(_)
            | Self::SumFloat(_)
            | Self::Avg { .. } => 0,
            Self::Many(states) => states.iter().fold(0usize, |total, state| {
                total.saturating_add(state.partial_memory_bytes())
            }),
        }
    }

    fn into_single_state(self) -> Option<AggregateState> {
        match self {
            Self::Count(count) => Some(AggregateState::Count {
                count,
                distinct: None,
            }),
            Self::SumInt(total) => Some(AggregateState::Sum(SumTotal::Int(total))),
            Self::SumFloat(total) => Some(AggregateState::Sum(SumTotal::Float(total))),
            Self::Avg { sum, count } => Some(AggregateState::Avg { sum, count }),
            Self::Empty | Self::Many(_) => None,
        }
    }

    fn update_all(
        &mut self,
        items: &[Aggregation],
        catalog: &Catalog,
        binding: &Binding,
        graph: Option<&ExpressionGraph<'_>>,
        tracker: &mut OperatorMemoryTracker,
    ) -> Result<()> {
        match self {
            Self::Empty => Ok(()),
            Self::Many(states) => {
                for (state, item) in states.iter_mut().zip(items) {
                    state.update(item, catalog, binding, graph)?;
                }
                Ok(())
            }
            inline => {
                debug_assert_eq!(items.len(), 1);
                let mut state = std::mem::replace(inline, Self::Empty)
                    .into_single_state()
                    .expect("non-empty inline PartialStates converts to AggregateState");
                state.update(&items[0], catalog, binding, graph)?;
                let next = Self::from_state(state);
                let added = next.payload_bytes();
                if added > 0 {
                    tracker.try_charge(added)?;
                }
                *inline = next;
                Ok(())
            }
        }
    }
}

enum PartialStatesIntoIter {
    Empty,
    Single(Option<AggregateState>),
    Many(std::vec::IntoIter<AggregateState>),
}

impl Iterator for PartialStatesIntoIter {
    type Item = AggregateState;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Empty => None,
            Self::Single(state) => state.take(),
            Self::Many(iter) => iter.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = match self {
            Self::Empty => 0,
            Self::Single(state) => usize::from(state.is_some()),
            Self::Many(iter) => iter.len(),
        };
        (len, Some(len))
    }
}

impl ExactSizeIterator for PartialStatesIntoIter {}

impl IntoIterator for PartialStates {
    type Item = AggregateState;
    type IntoIter = PartialStatesIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::Empty => PartialStatesIntoIter::Empty,
            Self::Many(states) => PartialStatesIntoIter::Many(states.into_iter()),
            inline => PartialStatesIntoIter::Single(inline.into_single_state()),
        }
    }
}

struct PartialGroup {
    ordinal: u64,
    states: PartialStates,
}

impl PartialGroup {
    fn memory_bytes(&self, key: &[GroupKeyValue]) -> usize {
        partial_group_payload_bytes(key, &self.states)
    }
}

struct PartialRunRow {
    key: GroupKey,
    ordinal: u64,
    states: PartialStates,
}

impl PartialRunRow {
    fn memory_bytes(&self) -> usize {
        partial_group_memory_bytes(&self.key, &self.states)
    }
}

pub(super) fn partial_aggregation_is_mergeable(item: &Aggregation) -> bool {
    match item.function {
        // DISTINCT cannot change an extreme value, so it keeps the same state.
        AggregateFunction::Min | AggregateFunction::Max => true,
        AggregateFunction::Count | AggregateFunction::Sum | AggregateFunction::Avg => {
            !item.distinct
        }
        AggregateFunction::Collect => false,
    }
}

fn partial_group_memory_bytes(key: &[GroupKeyValue], states: &PartialStates) -> usize {
    partial_group_base_memory_bytes().saturating_add(partial_group_payload_bytes(key, states))
}

fn partial_key_payload_bytes(key: &[GroupKeyValue]) -> usize {
    match key {
        [] => 0,
        // `GroupKey::Single` lives inline inside `GroupEntry<GroupKey, PartialGroup>`;
        // charge only heap or shared-record bytes outside `size_of::<GroupKeyValue>()`.
        [GroupKeyValue::Value(value)] => {
            value_memory_bytes(value).saturating_sub(std::mem::size_of::<Value>())
        }
        [_] => group_key_memory_bytes(key).saturating_sub(std::mem::size_of::<GroupKeyValue>()),
        many => group_key_memory_bytes(many),
    }
}

fn partial_borrowed_key_payload_bytes(
    group_keys: &[Projection],
    key: &BorrowedGroupKey<'_>,
    binding: &Binding,
) -> usize {
    match group_keys {
        [] => 0,
        // Only `ProjectionExpression::Variable` produces an entity slot in
        // `try_borrowed_group_by_identity`; every other single key is a Value/Int.
        [single] if matches!(single.expression, ProjectionExpression::Variable { .. }) => key
            .memory_bytes(Some(binding))
            .saturating_sub(std::mem::size_of::<GroupKeyValue>()),
        [_] => key
            .memory_bytes(Some(binding))
            .saturating_sub(std::mem::size_of::<Value>()),
        _many => key.memory_bytes(Some(binding)),
    }
}

fn partial_group_payload_bytes(key: &[GroupKeyValue], states: &PartialStates) -> usize {
    partial_key_payload_bytes(key).saturating_add(states.payload_bytes())
}

fn partial_group_base_memory_bytes() -> usize {
    // `PartialGroup` already contains `PartialStates`, and `HashGroups::array_bytes`
    // accounts for `GroupEntry<GroupKey, PartialGroup>` itself. Do not double-charge
    // `size_of::<PartialStates>()` or inline `GroupKey::Single` / `PartialStates` slots.
    std::mem::size_of::<PartialGroup>()
        .saturating_add(std::mem::size_of::<GroupKey>())
        .saturating_add(std::mem::size_of::<usize>() * 6)
}

fn partial_states_payload_bytes_after_merge(
    states: &PartialStates,
    incoming: &[AggregateState],
) -> Result<usize> {
    if states.len() != incoming.len() {
        return Err(partial_state_width_mismatch_error());
    }
    match states {
        PartialStates::Empty => Ok(0),
        PartialStates::Many(current) => {
            current
                .iter()
                .zip(incoming)
                .try_fold(0usize, |total, (state, incoming)| {
                    Ok(total.saturating_add(state.partial_memory_bytes_after_merge(incoming)?))
                })
        }
        inline => {
            let mut merged = match inline {
                PartialStates::Count(count) => AggregateState::Count {
                    count: *count,
                    distinct: None,
                },
                PartialStates::SumInt(total) => AggregateState::Sum(SumTotal::Int(*total)),
                PartialStates::SumFloat(total) => AggregateState::Sum(SumTotal::Float(*total)),
                PartialStates::Avg { sum, count } => AggregateState::Avg {
                    sum: *sum,
                    count: *count,
                },
                PartialStates::Empty | PartialStates::Many(_) => unreachable!(),
            };
            let _ = merged.partial_memory_bytes_after_merge(&incoming[0])?;
            merged.merge_partial(incoming[0].clone())?;
            Ok(PartialStates::from_state(merged).payload_bytes())
        }
    }
}

#[cfg(test)]
fn partial_group_payload_bytes_after_merge(
    key: &[GroupKeyValue],
    states: &PartialStates,
    incoming: &[AggregateState],
) -> Result<usize> {
    Ok(partial_key_payload_bytes(key)
        .saturating_add(partial_states_payload_bytes_after_merge(states, incoming)?))
}

#[cfg(test)]
fn partial_group_memory_bytes_after_merge(
    key: &[GroupKeyValue],
    states: &PartialStates,
    incoming: &[AggregateState],
) -> Result<usize> {
    Ok(
        partial_group_base_memory_bytes().saturating_add(partial_group_payload_bytes_after_merge(
            key, states, incoming,
        )?),
    )
}

fn partial_states_for_binding(
    items: &[Aggregation],
    catalog: &Catalog,
    binding: &Binding,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<PartialStates> {
    match items {
        [] => Ok(PartialStates::Empty),
        [item] => {
            let mut state = AggregateState::new(item);
            state.update(item, catalog, binding, graph)?;
            Ok(PartialStates::from_state(state))
        }
        _ => items
            .iter()
            .map(|item| {
                let mut state = AggregateState::new(item);
                state.update(item, catalog, binding, graph)?;
                Ok(state)
            })
            .collect::<Result<Vec<_>>>()
            .map(PartialStates::Many),
    }
}

fn merge_partial_states(
    states: &mut PartialStates,
    incoming: impl IntoIterator<Item = AggregateState, IntoIter: ExactSizeIterator>,
) -> Result<()> {
    merge_partial_states_drain(states, incoming.into_iter())
}

fn merge_partial_states_drain(
    states: &mut PartialStates,
    mut incoming: impl ExactSizeIterator<Item = AggregateState>,
) -> Result<()> {
    if states.len() != incoming.len() {
        return Err(partial_state_width_mismatch_error());
    }
    match states {
        PartialStates::Empty => Ok(()),
        PartialStates::Many(current) => {
            for (state, incoming) in current.iter_mut().zip(incoming) {
                state.merge_partial(incoming)?;
            }
            Ok(())
        }
        inline => {
            let mut state = std::mem::replace(inline, PartialStates::Empty)
                .into_single_state()
                .expect("non-empty inline PartialStates converts to AggregateState");
            let next = incoming.next().expect("len checked to be 1");
            state.merge_partial(next)?;
            *inline = PartialStates::from_state(state);
            Ok(())
        }
    }
}

pub(super) fn stream_partial_aggregate_batches(
    input: &PhysicalPlan,
    source: &mut dyn BindingBatchSource,
    context: AggregateExecutionContext<'_>,
    memory: &ExecutionMemoryConfig,
    observer: &dyn ExecutionObserver,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let group_keys = context.group_keys;
    let items = context.items;
    let blocking_account = context.memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "AggregateExec partial state",
        memory.blocking_operator_bytes,
    );
    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        memory.blocking_operator_bytes,
        blocking_account.clone(),
    );
    let key_memory = KeyMemory::new(
        &blocking_account,
        memory.query_memory_bytes,
        hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
        "AggregateExec expressions",
        "AggregateExec keys",
    );
    let mut spill_budget =
        SpillBudgetTracker::with_ledger("AggregateExec", memory, context.memory_ledger);
    let mut groups = HashGroups::<GroupKey, PartialGroup>::default();
    let key_hasher = RandomState::new();
    let mut runs = Vec::<spill::SpillRun>::new();
    let mut ordinal = 0u64;
    let partial_item_limit = memory
        .blocking_operator_bytes
        .get()
        .saturating_div(3)
        .max(1);

    let all_fixed_size = items.iter().all(|item| {
        matches!(
            item.function,
            AggregateFunction::Count | AggregateFunction::Sum | AggregateFunction::Avg
        )
    });
    let mut scratch_states = Vec::<AggregateState>::new();

    let insert_new_partial_group = |key: HashedKey<GroupKey>,
                                    mut allocation: crate::QueryMemoryLease,
                                    binding: &Binding,
                                    groups: &mut HashGroups<GroupKey, PartialGroup>,
                                    tracker: &mut OperatorMemoryTracker,
                                    runs: &mut Vec<spill::SpillRun>,
                                    spill_budget: &mut SpillBudgetTracker,
                                    ordinal: u64|
     -> Result<()> {
        let incoming =
            partial_states_for_binding(items, context.catalog, binding, context.graph.as_ref())?;
        let bytes = partial_group_memory_bytes(&key.key, &incoming);
        if bytes > partial_item_limit {
            return Err(partial_item_limit_error(tracker, bytes, partial_item_limit));
        }
        let payload_bytes = partial_group_payload_bytes(&key.key, &incoming);
        let insert_bytes = groups.insertion_bytes(payload_bytes);
        if tracker.should_spill(insert_bytes, context.task_context) && !groups.is_empty() {
            runs.push(spill_partial_group_run(
                groups,
                spill_budget,
                context.task_context,
            )?);
            tracker.reset();
        }
        if let super::super::hash_key::PreparedInsertAttempt::Rejected(error, key, partial) = groups
            .try_insert_prepared(
                key,
                PartialGroup {
                    ordinal,
                    states: incoming,
                },
                payload_bytes,
                tracker,
                Some(&mut allocation),
            )
        {
            if blocking_account.is_elastic()
                && !groups.is_empty()
                && matches!(error, HawDBError::ResourceBudgetExceeded(_))
            {
                runs.push(spill_partial_group_run(
                    groups,
                    spill_budget,
                    context.task_context,
                )?);
                tracker.reset();
                insert_partial_group(
                    groups,
                    key,
                    partial.ordinal,
                    partial.states,
                    tracker,
                    &mut allocation,
                    partial_item_limit,
                )?;
            } else {
                return Err(error);
            }
        }
        Ok(())
    };

    let update_existing_partial_group = |group_index: usize,
                                         key_payload_bytes: usize,
                                         binding: &Binding,
                                         scratch_states: &mut Vec<AggregateState>,
                                         groups: &mut HashGroups<GroupKey, PartialGroup>,
                                         tracker: &mut OperatorMemoryTracker,
                                         runs: &mut Vec<spill::SpillRun>,
                                         spill_budget: &mut SpillBudgetTracker|
     -> Result<bool> {
        scratch_states.clear();
        for item in items {
            let mut state = AggregateState::new(item);
            state.update(item, context.catalog, binding, context.graph.as_ref())?;
            scratch_states.push(state);
        }
        let group = groups.value(group_index);
        let previous_bytes = key_payload_bytes.saturating_add(group.states.payload_bytes());
        let next_payload_bytes = key_payload_bytes.saturating_add(
            partial_states_payload_bytes_after_merge(&group.states, scratch_states)?,
        );
        let next_bytes = partial_group_base_memory_bytes().saturating_add(next_payload_bytes);
        if next_bytes > partial_item_limit {
            return Err(partial_item_limit_error(
                tracker,
                next_bytes,
                partial_item_limit,
            ));
        }
        let delta = MemoryDelta::between(previous_bytes, next_payload_bytes);
        let needs_spill = tracker.should_spill(delta.added_bytes, context.task_context)
            || (delta.added_bytes > 0
                && match tracker.try_charge(delta.added_bytes) {
                    Ok(()) => false,
                    Err(HawDBError::ResourceBudgetExceeded(_))
                        if !groups.is_empty() && blocking_account.is_elastic() =>
                    {
                        true
                    }
                    Err(error) => return Err(error),
                });
        if needs_spill {
            runs.push(spill_partial_group_run(
                groups,
                spill_budget,
                context.task_context,
            )?);
            tracker.reset();
            return Ok(true);
        }
        // Reserve growth before replacing retained Min/Max values;
        // release shrinkage only after the in-place merge.
        merge_partial_states_drain(
            &mut groups.value_mut(group_index).states,
            scratch_states.drain(..),
        )?;
        tracker.release(delta.released_bytes);
        Ok(false)
    };

    source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
        runtime_checkpoint(context.task_context)?;
        for binding in batch {
            if let Some(borrowed_key) = key_memory.try_borrowed_group_by_identity(
                group_keys,
                &binding,
                context.task_context,
            )? {
                let hash = key_hasher.hash_one(&borrowed_key);
                if let Some(group_index) =
                    groups.find_with_hash(hash, |owned| borrowed_key.matches(owned))
                {
                    if all_fixed_size {
                        groups.value_mut(group_index).states.update_all(
                            items,
                            context.catalog,
                            &binding,
                            context.graph.as_ref(),
                            &mut tracker,
                        )?;
                    } else {
                        let key_payload_bytes =
                            partial_borrowed_key_payload_bytes(group_keys, &borrowed_key, &binding);
                        if update_existing_partial_group(
                            group_index,
                            key_payload_bytes,
                            &binding,
                            &mut scratch_states,
                            &mut groups,
                            &mut tracker,
                            &mut runs,
                            &mut spill_budget,
                        )? {
                            let PreparedKey {
                                mut allocation,
                                values,
                            } = key_memory.materialize_borrowed_group_key(
                                &borrowed_key,
                                Some(&binding),
                                context.task_context,
                            )?;
                            let incoming =
                                PartialStates::from_vec(std::mem::take(&mut scratch_states));
                            insert_partial_group(
                                &mut groups,
                                HashedKey::with_hash(values, hash),
                                ordinal,
                                incoming,
                                &mut tracker,
                                &mut allocation,
                                partial_item_limit,
                            )?;
                        }
                    }
                } else {
                    let PreparedKey { allocation, values } = key_memory
                        .materialize_borrowed_group_key(
                            &borrowed_key,
                            Some(&binding),
                            context.task_context,
                        )?;
                    insert_new_partial_group(
                        HashedKey::with_hash(values, hash),
                        allocation,
                        &binding,
                        &mut groups,
                        &mut tracker,
                        &mut runs,
                        &mut spill_budget,
                        ordinal,
                    )?;
                }
                ordinal = ordinal.saturating_add(1);
                continue;
            }
            let PreparedKey {
                mut allocation,
                values,
            } = key_memory.group_by_identity(
                group_keys,
                context.catalog,
                &binding,
                context.task_context,
                context.graph.as_ref(),
            )?;
            let key = HashedKey::new(values, &key_hasher);

            if let Some(group_index) = groups.find_index(&key) {
                if all_fixed_size {
                    groups.value_mut(group_index).states.update_all(
                        items,
                        context.catalog,
                        &binding,
                        context.graph.as_ref(),
                        &mut tracker,
                    )?;
                } else {
                    let key_payload_bytes = partial_key_payload_bytes(&key.key);
                    if update_existing_partial_group(
                        group_index,
                        key_payload_bytes,
                        &binding,
                        &mut scratch_states,
                        &mut groups,
                        &mut tracker,
                        &mut runs,
                        &mut spill_budget,
                    )? {
                        let incoming = PartialStates::from_vec(std::mem::take(&mut scratch_states));
                        insert_partial_group(
                            &mut groups,
                            key,
                            ordinal,
                            incoming,
                            &mut tracker,
                            &mut allocation,
                            partial_item_limit,
                        )?;
                    }
                }
            } else {
                insert_new_partial_group(
                    key,
                    allocation,
                    &binding,
                    &mut groups,
                    &mut tracker,
                    &mut runs,
                    &mut spill_budget,
                    ordinal,
                )?;
            }
            ordinal = ordinal.saturating_add(1);
        }
        Ok(BatchControl::Continue)
    })?;

    if runs.is_empty() {
        observer.record_blocking_memory_report(in_memory_report(
            "AggregateExec",
            &tracker,
            tracker.peak_bytes,
            ordinal as usize,
            memory,
        ));
        return emit_partial_groups(groups, tracker, context, emit);
    }
    if !groups.is_empty() {
        runs.push(spill_partial_group_run(
            &mut groups,
            &mut spill_budget,
            context.task_context,
        )?);
        tracker.reset();
    }
    runs = compact_partial_runs(
        runs,
        items,
        memory,
        &spill_budget,
        &blocking_account,
        context.task_context,
    )?;
    observer.record_blocking_memory_report(spill_backed_report(
        "AggregateExec",
        &tracker,
        tracker.peak_bytes,
        ordinal as usize,
        &spill_budget,
        ordinal as usize,
    ));
    merge_partial_runs(&runs, &spill_budget, &blocking_account, context, emit)
}

fn partial_item_limit_error(
    tracker: &OperatorMemoryTracker,
    bytes: usize,
    limit: usize,
) -> HawDBError {
    tracker.limit_error(bytes, 0, limit, format!(
        "AggregateExec partial state uses {bytes} bytes, exceeding its bounded merge allowance {limit}"
    ))
}

fn insert_partial_group(
    groups: &mut HashGroups<GroupKey, PartialGroup>,
    key: HashedKey<GroupKey>,
    ordinal: u64,
    states: PartialStates,
    tracker: &mut OperatorMemoryTracker,
    key_allocation: &mut crate::QueryMemoryLease,
    partial_item_limit: usize,
) -> Result<()> {
    let bytes = partial_group_memory_bytes(&key.key, &states);
    if bytes > partial_item_limit {
        return Err(partial_item_limit_error(tracker, bytes, partial_item_limit));
    }
    let payload_bytes = partial_group_payload_bytes(&key.key, &states);
    if tracker.would_exceed(groups.insertion_bytes(payload_bytes)) {
        return Err(tracker.state_error(
            groups.insertion_bytes(payload_bytes),
            format!(
                "AggregateExec partial state exceeds blocking_operator_bytes {}",
                tracker.budget_bytes
            ),
        ));
    }
    groups.insert_prepared(
        key,
        PartialGroup { ordinal, states },
        payload_bytes,
        tracker,
        Some(key_allocation),
    )
}

fn finish_partial_group(
    key: GroupKey,
    states: PartialStates,
    context: &AggregateExecutionContext<'_>,
    slot_keys: &mut GroupSlotKeyCache,
) -> Binding {
    finish_group_cached(
        GroupOutput {
            group_keys: context.group_keys,
            items: context.items,
            graph_keys: context.graph_keys,
            catalog: context.catalog,
        },
        key,
        states,
        slot_keys,
    )
}

fn emit_partial_groups(
    groups: HashGroups<GroupKey, PartialGroup>,
    mut group_tracker: OperatorMemoryTracker,
    context: AggregateExecutionContext<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut output = AccountedBindingBatch::with_ledger(
        "AggregateExec",
        context.batch_rows,
        context.output_memory_budget,
        context.memory_ledger,
    );
    let mut slot_keys = GroupSlotKeyCache::new(if context.graph_keys.retains_slots() {
        context.group_keys.len()
    } else {
        0
    });
    let mut emitted = 0usize;
    let (groups, released_bytes) = groups.into_output_order(context.graph_keys);
    group_tracker.release(released_bytes);
    for (key, group) in groups {
        runtime_checkpoint(context.task_context)?;
        let group_bytes = group.memory_bytes(&key);
        let binding = finish_partial_group(key, group.states, &context, &mut slot_keys);
        if output.transfer_from(&mut group_tracker, group_bytes, binding, emit)?
            == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        emitted = emitted.saturating_add(1);
        if flush_aggregate_batch(&mut output, emitted, context.execution_limit, emit)?
            == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
    }
    if !output.is_empty() && output.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(BatchControl::Continue)
}

fn encode_partial_binding(key: GroupKey, states: PartialStates) -> Result<Binding> {
    let mut binding = Binding::values(BTreeMap::new());
    let mut encoded = Vec::with_capacity(states.len().saturating_add(1));
    encoded.push(compact::encode_group_key(key.into_vec(), &mut binding));
    for state in states {
        let value = match state {
            AggregateState::Count {
                count,
                distinct: None,
            } => Value::Int(count as i64),
            AggregateState::Min(value) | AggregateState::Max(value) => value.unwrap_or(Value::Null),
            AggregateState::Sum(total) => total.value(),
            AggregateState::Avg { sum, count } => {
                Value::List(vec![Value::Float(sum), Value::Int(count as i64)])
            }
            _ => {
                return Err(HawDBError::Execution(
                    "AggregateExec cannot encode an unmergeable partial state".to_string(),
                ));
            }
        };
        encoded.push(value);
    }
    binding
        .values
        .insert(PARTIAL_AGGREGATE_VALUE.to_string(), Value::List(encoded));
    Ok(binding)
}

fn invalid_partial_row(reason: &str) -> HawDBError {
    HawDBError::Execution(format!("AggregateExec partial spill record {reason}"))
}

fn decode_partial_binding(
    ordinal: u64,
    mut binding: Binding,
    items: &[Aggregation],
) -> Result<PartialRunRow> {
    if binding.values.len() != 1 {
        return Err(HawDBError::Execution(
            "AggregateExec partial spill record has an invalid shape".to_string(),
        ));
    }
    let Some(Value::List(encoded)) = binding.values.remove(PARTIAL_AGGREGATE_VALUE) else {
        return Err(HawDBError::Execution(
            "AggregateExec partial spill record is missing its state".to_string(),
        ));
    };
    let mut encoded = encoded.into_iter();
    let Some(Value::List(key)) = encoded.next() else {
        return Err(HawDBError::Execution(
            "AggregateExec partial spill record is missing its group key".to_string(),
        ));
    };
    let mut states = Vec::with_capacity(items.len());
    for item in items {
        let Some(value) = encoded.next() else {
            return Err(HawDBError::Execution(
                "AggregateExec partial spill record has too few states".to_string(),
            ));
        };
        let state = match (&item.function, value) {
            (AggregateFunction::Count, Value::Int(count)) if count >= 0 && !item.distinct => {
                AggregateState::Count {
                    count: usize::try_from(count).map_err(|_| {
                        HawDBError::Execution(
                            "AggregateExec partial count does not fit in memory".to_string(),
                        )
                    })?,
                    distinct: None,
                }
            }
            (AggregateFunction::Min, Value::Null) => AggregateState::Min(None),
            (AggregateFunction::Min, value) => AggregateState::Min(Some(value)),
            (AggregateFunction::Max, Value::Null) => AggregateState::Max(None),
            (AggregateFunction::Max, value) => AggregateState::Max(Some(value)),
            (AggregateFunction::Sum, Value::Int(total)) if !item.distinct => {
                AggregateState::Sum(SumTotal::Int(total))
            }
            (AggregateFunction::Sum, Value::Float(total)) if !item.distinct => {
                AggregateState::Sum(SumTotal::Float(total))
            }
            (AggregateFunction::Avg, Value::List(values)) if values.len() == 2 => {
                let mut values = values.into_iter();
                let (Some(Value::Float(sum)), Some(Value::Int(count))) =
                    (values.next(), values.next())
                else {
                    return Err(HawDBError::Execution(
                        "AggregateExec partial average has an invalid state".to_string(),
                    ));
                };
                if count < 0 {
                    return Err(HawDBError::Execution(
                        "AggregateExec partial average has a negative count".to_string(),
                    ));
                }
                AggregateState::Avg {
                    sum,
                    count: usize::try_from(count).map_err(|_| {
                        HawDBError::Execution(
                            "AggregateExec partial average count does not fit in memory"
                                .to_string(),
                        )
                    })?,
                }
            }
            _ => {
                return Err(HawDBError::Execution(
                    "AggregateExec partial spill record has an incompatible state".to_string(),
                ));
            }
        };
        states.push(state);
    }
    if encoded.next().is_some() {
        return Err(HawDBError::Execution(
            "AggregateExec partial spill record has too many states".to_string(),
        ));
    }
    Ok(PartialRunRow {
        key: GroupKey::from_vec(compact::decode_group_key(
            key,
            &binding,
            invalid_partial_row,
        )?),
        ordinal,
        states: PartialStates::from_vec(states),
    })
}

fn spill_partial_group_run(
    groups: &mut HashGroups<GroupKey, PartialGroup>,
    spill_budget: &mut SpillBudgetTracker,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<spill::SpillRun> {
    runtime_checkpoint(task_context)?;
    let (run, mut writer) = spill_budget.create_run("aggregate-partial")?;
    let (sorted, _) = std::mem::take(groups).into_sorted();
    for (key, group) in sorted {
        runtime_checkpoint(task_context)?;
        writer.note_merge_record_bytes(partial_group_memory_bytes(&key, &group.states));
        let binding = encode_partial_binding(key, group.states)?;
        writer.write(group.ordinal, &binding, spill_budget)?;
    }
    writer.finish()?;
    Ok(run)
}

fn read_partial_row(
    reader: &mut spill::SpillReader,
    items: &[Aggregation],
    memory_budget: NonZeroUsize,
    spill_budget: &SpillBudgetTracker,
    tracker: &mut OperatorMemoryTracker,
) -> Result<Option<PartialRunRow>> {
    let limit = memory_budget.get().saturating_div(3).max(1);
    reader
        .read_binding_record(memory_budget.get(), spill_budget)?
        .map(|record| {
            record.try_map(
                "AggregateExec partial merge",
                limit,
                tracker,
                |ordinal, binding| decode_partial_binding(ordinal, binding, items),
                PartialRunRow::memory_bytes,
            )
        })
        .transpose()
}

fn compact_partial_runs(
    runs: Vec<spill::SpillRun>,
    items: &[Aggregation],
    memory: &ExecutionMemoryConfig,
    spill_budget: &SpillBudgetTracker,
    blocking_account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<Vec<spill::SpillRun>> {
    spill::compact_runs_with_memory(
        runs,
        NonZeroUsize::new(2).expect("two-way merge fan-in"),
        spill::CompactionMemory {
            blocking: blocking_account,
            spill: spill_budget,
            worker_limit: spill::default_compaction_worker_limit(),
        },
        task_context,
        |left, right, blocking_account, spill_budget| {
            merge_partial_run_pair(
                left,
                right,
                items,
                memory.blocking_operator_bytes,
                spill_budget,
                blocking_account,
                task_context,
            )
        },
    )
}

fn merge_partial_run_pair(
    left: &spill::SpillRun,
    right: &spill::SpillRun,
    items: &[Aggregation],
    memory_budget: NonZeroUsize,
    spill_budget: &SpillBudgetTracker,
    blocking_account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<spill::SpillRun> {
    let workspace =
        spill::workspace::MergeWorkspace::new(spill_budget, [left, right].into_iter(), true)?;
    let mut left_reader = workspace.reader(left)?;
    let mut right_reader = workspace.reader(right)?;
    let mut tracker =
        OperatorMemoryTracker::with_blocking_account(memory_budget, blocking_account.clone());
    let mut left_row = read_partial_row(
        &mut left_reader,
        items,
        memory_budget,
        spill_budget,
        &mut tracker,
    )?;
    let mut right_row = read_partial_row(
        &mut right_reader,
        items,
        memory_budget,
        spill_budget,
        &mut tracker,
    )?;
    let (run, mut writer) = workspace.create_run(spill_budget, "aggregate-partial-merge")?;
    while left_row.is_some() || right_row.is_some() {
        runtime_checkpoint(task_context)?;
        let Some(selection) = take_next_partial_row(&mut left_row, &mut right_row)? else {
            break;
        };
        let PartialRowSelection {
            row,
            advance_left,
            advance_right,
            released_bytes,
        } = selection;
        writer.note_merge_record_bytes(row.memory_bytes());
        let binding = encode_partial_binding(row.key, row.states)?;
        writer.write(row.ordinal, &binding, spill_budget)?;
        tracker.release(released_bytes);
        if advance_left {
            left_row = read_partial_row(
                &mut left_reader,
                items,
                memory_budget,
                spill_budget,
                &mut tracker,
            )?;
        }
        if advance_right {
            right_row = read_partial_row(
                &mut right_reader,
                items,
                memory_budget,
                spill_budget,
                &mut tracker,
            )?;
        }
    }
    writer.finish()?;
    Ok(run)
}

fn merge_partial_runs(
    runs: &[spill::SpillRun],
    spill_budget: &SpillBudgetTracker,
    blocking_account: &QueryMemoryAccount,
    context: AggregateExecutionContext<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let workspace = spill::workspace::MergeWorkspace::new(spill_budget, runs.iter(), false)?;
    let mut readers = runs
        .iter()
        .map(|run| workspace.reader(run))
        .collect::<Result<Vec<_>>>()?;
    if readers.len() > 2 {
        return Err(HawDBError::Execution(
            "AggregateExec partial merge fan-in exceeds two runs".to_string(),
        ));
    }
    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        context.memory_budget,
        blocking_account.clone(),
    );
    let mut left = if let Some(reader) = readers.get_mut(0) {
        read_partial_row(
            reader,
            context.items,
            context.memory_budget,
            spill_budget,
            &mut tracker,
        )?
    } else {
        None
    };
    let mut right = if let Some(reader) = readers.get_mut(1) {
        read_partial_row(
            reader,
            context.items,
            context.memory_budget,
            spill_budget,
            &mut tracker,
        )?
    } else {
        None
    };
    let mut output = AccountedBindingBatch::with_ledger(
        "AggregateExec",
        context.batch_rows,
        context.output_memory_budget,
        context.memory_ledger,
    );
    let mut slot_keys = GroupSlotKeyCache::new(if context.graph_keys.retains_slots() {
        context.group_keys.len()
    } else {
        0
    });
    let mut emitted = 0usize;
    while left.is_some() || right.is_some() {
        runtime_checkpoint(context.task_context)?;
        let Some(selection) = take_next_partial_row(&mut left, &mut right)? else {
            break;
        };
        let PartialRowSelection {
            row,
            advance_left,
            advance_right,
            released_bytes,
        } = selection;
        let binding = finish_partial_group(row.key, row.states, &context, &mut slot_keys);
        if output.transfer_from(&mut tracker, released_bytes, binding, emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        emitted = emitted.saturating_add(1);
        if flush_aggregate_batch(&mut output, emitted, context.execution_limit, emit)?
            == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        if advance_left {
            left = read_partial_row(
                &mut readers[0],
                context.items,
                context.memory_budget,
                spill_budget,
                &mut tracker,
            )?;
        }
        if advance_right {
            right = read_partial_row(
                &mut readers[1],
                context.items,
                context.memory_budget,
                spill_budget,
                &mut tracker,
            )?;
        }
    }
    if !output.is_empty() && output.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(BatchControl::Continue)
}

struct PartialRowSelection {
    row: PartialRunRow,
    advance_left: bool,
    advance_right: bool,
    released_bytes: usize,
}

fn take_next_partial_row(
    left: &mut Option<PartialRunRow>,
    right: &mut Option<PartialRunRow>,
) -> Result<Option<PartialRowSelection>> {
    let ordering = match (left.as_ref(), right.as_ref()) {
        (None, None) => return Ok(None),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (Some(left), Some(right)) => left.key.cmp(&right.key),
    };
    let selection = match ordering {
        Ordering::Less => {
            let row = left.take().expect("left partial row exists");
            let released_bytes = row.memory_bytes();
            PartialRowSelection {
                row,
                advance_left: true,
                advance_right: false,
                released_bytes,
            }
        }
        Ordering::Greater => {
            let row = right.take().expect("right partial row exists");
            let released_bytes = row.memory_bytes();
            PartialRowSelection {
                row,
                advance_left: false,
                advance_right: true,
                released_bytes,
            }
        }
        Ordering::Equal => {
            let mut row = left.take().expect("left partial row exists");
            let mut other = right.take().expect("right partial row exists");
            let released_bytes = row.memory_bytes().saturating_add(other.memory_bytes());
            // The group keeps the first row's key, and so its graph record.
            if other.ordinal < row.ordinal {
                std::mem::swap(&mut row.key, &mut other.key);
            }
            row.ordinal = row.ordinal.min(other.ordinal);
            merge_partial_states(&mut row.states, other.states)?;
            PartialRowSelection {
                row,
                advance_left: true,
                advance_right: true,
                released_bytes,
            }
        }
    };
    Ok(Some(selection))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observer::NoopExecutionObserver;

    #[test]
    fn partial_merge_memory_preflight_matches_materialized_merge() {
        let key = vec![GroupKeyValue::Value(Value::String("group".to_string()))];
        let states = PartialStates::from_vec(vec![
            AggregateState::Count {
                count: 3,
                distinct: None,
            },
            AggregateState::Min(Some(Value::String("z".repeat(8)))),
            AggregateState::Max(Some(Value::String("a".repeat(128)))),
            AggregateState::Avg {
                sum: 12.0,
                count: 3,
            },
        ]);
        let incoming = vec![
            AggregateState::Count {
                count: 2,
                distinct: None,
            },
            AggregateState::Min(Some(Value::String("a".repeat(128)))),
            AggregateState::Max(Some(Value::String("z".repeat(8)))),
            AggregateState::Avg {
                sum: 20.0,
                count: 2,
            },
        ];

        let expected = partial_group_memory_bytes_after_merge(&key, &states, &incoming).unwrap();
        let mut materialized = PartialStates::from_vec(states.into_iter().collect());
        merge_partial_states(&mut materialized, incoming).unwrap();

        assert_eq!(expected, partial_group_memory_bytes(&key, &materialized));
    }

    #[test]
    fn partial_merge_memory_preflight_preserves_budget_boundary() {
        let key = vec![GroupKeyValue::Value(Value::Int(1))];
        let states = PartialStates::from_vec(vec![AggregateState::Min(Some(Value::String(
            "z".repeat(8),
        )))]);
        let incoming = vec![AggregateState::Min(Some(Value::String("a".repeat(128))))];
        let previous_bytes = partial_group_memory_bytes(&key, &states);
        let next_bytes = partial_group_memory_bytes_after_merge(&key, &states, &incoming).unwrap();
        let delta = MemoryDelta::between(previous_bytes, next_bytes);
        assert!(next_bytes > previous_bytes);

        let mut exact = OperatorMemoryTracker::new(NonZeroUsize::new(next_bytes).unwrap());
        exact.try_charge(previous_bytes).unwrap();
        exact.try_charge(delta.added_bytes).unwrap();
        exact.release(delta.released_bytes);
        assert_eq!(exact.used_bytes, next_bytes);

        let mut insufficient =
            OperatorMemoryTracker::new(NonZeroUsize::new(next_bytes - 1).unwrap());
        insufficient.try_charge(previous_bytes).unwrap();
        let error = insufficient.try_charge(delta.added_bytes).unwrap_err();
        assert!(error.to_string().contains("exceeding its"));
    }

    #[test]
    fn partial_merge_memory_preflight_rejects_incompatible_states() {
        let states = PartialStates::from_vec(vec![AggregateState::Min(None)]);
        let incoming = vec![AggregateState::Max(None)];

        let error = partial_group_memory_bytes_after_merge(&[], &states, &incoming).unwrap_err();

        assert!(error.to_string().contains("incompatible partial states"));
    }

    #[test]
    fn partial_states_inlines_empty_and_single_and_preserves_merge_accounting() {
        assert!(std::mem::size_of::<PartialStates>() <= 32);
        assert!(matches!(
            PartialStates::from_vec(Vec::new()),
            PartialStates::Empty
        ));
        let mut single = PartialStates::from_vec(vec![AggregateState::Count {
            count: 3,
            distinct: None,
        }]);
        assert!(matches!(single, PartialStates::Count(3)));
        assert_eq!(
            partial_group_payload_bytes(&[GroupKeyValue::Value(Value::Int(1))], &single),
            0
        );
        let incoming = PartialStates::from_vec(vec![AggregateState::Count {
            count: 4,
            distinct: None,
        }]);
        merge_partial_states(&mut single, incoming).unwrap();
        let collected = single.into_iter().collect::<Vec<_>>();
        assert!(matches!(
            collected.as_slice(),
            [AggregateState::Count {
                count: 7,
                distinct: None
            }]
        ));
        let many = PartialStates::from_vec(vec![
            AggregateState::Count {
                count: 1,
                distinct: None,
            },
            AggregateState::Min(Some(Value::Int(2))),
        ]);
        assert!(matches!(many, PartialStates::Many(_)));
        assert_eq!(many.len(), 2);
    }

    struct VecBatchSource(Vec<Vec<Binding>>);

    impl BindingBatchSource for VecBatchSource {
        fn execute(
            &mut self,
            _plan: &PhysicalPlan,
            _execution_limit: ExecutionLimit,
            emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            for batch in self.0.clone() {
                if emit(batch)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
            }
            Ok(BatchControl::Continue)
        }
    }

    fn run_partial(
        rows: Vec<Binding>,
        group_keys: &[Projection],
        items: &[Aggregation],
        blocking_bytes: usize,
    ) -> Vec<BTreeMap<String, Value>> {
        let catalog = Catalog::default();
        let spill_dir = std::env::temp_dir().join(format!(
            "hawdb_partial_borrowed_test_{}_{}",
            std::process::id(),
            blocking_bytes
        ));
        let _ = std::fs::create_dir_all(&spill_dir);
        let memory = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(blocking_bytes).unwrap(),
            spill_directory: spill_dir.clone(),
            ..ExecutionMemoryConfig::default()
        };
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let observer = NoopExecutionObserver;
        let mut source = VecBatchSource(vec![rows]);
        let mut out = Vec::new();
        let context = AggregateExecutionContext {
            catalog: &catalog,
            group_keys,
            items,
            graph_keys: GraphGroupKeys::Values,
            batch_rows: 16,
            memory_budget: memory.blocking_operator_bytes,
            output_memory_budget: memory.batch_payload_bytes,
            memory_ledger: &ledger,
            task_context: None,
            execution_limit: ExecutionLimit::unlimited(),
            graph: None,
        };
        stream_partial_aggregate_batches(
            &PhysicalPlan::EmptyExec,
            &mut source,
            context,
            &memory,
            &observer,
            &mut |batch| {
                for binding in batch {
                    out.push(binding.values);
                }
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        assert_eq!(ledger.snapshot().used_bytes, 0);
        let _ = std::fs::remove_dir_all(&spill_dir);
        out
    }

    #[test]
    fn borrowed_key_payload_bytes_matches_owned_key() {
        let catalog = Catalog::default();
        let memory = ExecutionMemoryConfig::default();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let account = ledger.account(
            QueryMemoryClass::BlockingState,
            "partial-test",
            memory.blocking_operator_bytes,
        );
        let key_memory = KeyMemory::new(
            &account,
            memory.query_memory_bytes,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            "test-eval",
            "test-keys",
        );
        let binding = Binding::values(BTreeMap::from([
            ("c".to_string(), Value::String("city_01".to_string())),
            ("i".to_string(), Value::Int(42)),
        ]));
        let cases = [
            vec![],
            vec![Projection {
                name: "c".to_string(),
                expression: ProjectionExpression::Column("c".to_string()),
            }],
            vec![Projection {
                name: "i".to_string(),
                expression: ProjectionExpression::Column("i".to_string()),
            }],
            vec![
                Projection {
                    name: "c".to_string(),
                    expression: ProjectionExpression::Column("c".to_string()),
                },
                Projection {
                    name: "i".to_string(),
                    expression: ProjectionExpression::Column("i".to_string()),
                },
            ],
        ];
        for group_keys in &cases {
            let borrowed = key_memory
                .try_borrowed_group_by_identity(group_keys, &binding, None)
                .unwrap()
                .expect("borrowed key supported");
            let owned = key_memory
                .group_by_identity(group_keys, &catalog, &binding, None, None)
                .unwrap();
            assert_eq!(
                partial_borrowed_key_payload_bytes(group_keys, &borrowed, &binding),
                partial_key_payload_bytes(owned.values.as_slice())
            );
        }
    }

    #[test]
    fn borrowed_partial_aggregate_handles_fixed_minmax_and_spill_with_zero_ledger_leak() {
        let group_keys = vec![Projection {
            name: "city".to_string(),
            expression: ProjectionExpression::Column("city".to_string()),
        }];
        let fixed_items = vec![
            Aggregation {
                name: "n".to_string(),
                function: AggregateFunction::Count,
                target: AggregateTarget::All,
                distinct: false,
            },
            Aggregation {
                name: "s".to_string(),
                function: AggregateFunction::Sum,
                target: AggregateTarget::Column("score".to_string()),
                distinct: false,
            },
        ];
        let minmax_items = vec![
            Aggregation {
                name: "lo".to_string(),
                function: AggregateFunction::Min,
                target: AggregateTarget::Column("name".to_string()),
                distinct: false,
            },
            Aggregation {
                name: "hi".to_string(),
                function: AggregateFunction::Max,
                target: AggregateTarget::Column("name".to_string()),
                distinct: false,
            },
        ];
        let rows: Vec<Binding> = (0..40)
            .map(|i| {
                // Force string growth/shrink on existing-group Min/Max updates.
                let name = if i % 4 == 0 {
                    format!("a_{:03}_{}", i, "x".repeat(96))
                } else {
                    format!("z_{i:03}")
                };
                Binding::values(BTreeMap::from([
                    ("city".to_string(), Value::String(format!("city_{}", i % 5))),
                    ("score".to_string(), Value::Int(i)),
                    ("name".to_string(), Value::String(name)),
                ]))
            })
            .collect();

        let fixed_out = run_partial(rows.clone(), &group_keys, &fixed_items, 64 * 1024);
        assert_eq!(fixed_out.len(), 5);
        assert_eq!(fixed_out[0].get("n"), Some(&Value::Int(8)));
        assert_eq!(fixed_out[0].get("s"), Some(&Value::Int(140)));

        let minmax_mem = run_partial(rows.clone(), &group_keys, &minmax_items, 64 * 1024);
        let minmax_spill = run_partial(rows, &group_keys, &minmax_items, 2 * 1024);
        assert_eq!(minmax_spill, minmax_mem);
    }
}
