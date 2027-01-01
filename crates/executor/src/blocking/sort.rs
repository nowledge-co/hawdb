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
use crate::binding::ResidentKeys;

mod encoded;

fn retryable_shared_memory(error: &HawDBError) -> bool {
    matches!(error, HawDBError::ResourceBudgetExceeded(cause)
        if cause.retryable
            && cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
            && cause.scope == hawdb_core::ResourceBudgetScope::SharedPool)
}

// Sample at most once per resident run. The producer may need an input
// row and its projection before the sort can react to pressure again.
#[derive(Default)]
struct InputHeadroom {
    run_target: Option<(usize, usize)>,
}

impl InputHeadroom {
    fn needs_flush(
        &mut self,
        account: &QueryMemoryAccount,
        task: Option<&RuntimeTaskContext>,
        run: usize,
        resident: usize,
        rows: usize,
    ) -> bool {
        let Some(task) = task else {
            return false;
        };
        if rows == 0 || !account.is_elastic() {
            return false;
        }
        let target = match self.run_target {
            Some((sampled, target)) if sampled == run => target,
            _ => {
                let budget = account.query_budget_bytes().get();
                let projected = task.memory_benefit_target(budget as u64);
                let target = if projected < budget as u64
                    && projected < task.working_memory_target(budget as u64)
                {
                    let used = budget.saturating_sub(account.query_available_bytes());
                    // Protect a minimum resident floor so transient short-query
                    // waves cannot collapse a sort into tiny per-batch runs.
                    let min_resident =
                        (crate::spill::SPILL_IO_BUFFER_BYTES * 2).min(account.budget_bytes().get());
                    (projected as usize)
                        .saturating_sub(used.saturating_sub(resident))
                        .max(min_resident)
                } else {
                    usize::MAX
                };
                self.run_target = Some((run, target));
                target
            }
        };
        target != usize::MAX
            && resident.saturating_add(resident.div_ceil(rows).saturating_mul(2)) > target
    }

    fn after_flush(
        &mut self,
        rows: usize,
        runs: &mut Vec<spill::SpillRun>,
        items: &[SortItem],
        spill: &SpillBudgetTracker,
        account: &QueryMemoryAccount,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        // Consolidation can bring the run count back to a previous value.
        self.run_target = None;
        if rows <= 2 && runs.len() >= 8 && !has_expression_key(items) {
            encoded::Merge::new(items, spill, task).compact_small_runs(runs, account)?;
        }
        Ok(())
    }
}

fn has_expression_key(items: &[SortItem]) -> bool {
    items
        .iter()
        .any(|item| matches!(item.key, hawdb_plan_cypher::SortKey::Expression(_)))
}

struct SortRunRow {
    sort_values: ResidentKeys,
    ordinal: u64,
    binding: Binding,
}

struct SortOperator<'plan, 'runtime> {
    items: &'plan [SortItem],
    catalog: &'runtime Catalog,
    memory: &'runtime ExecutionMemoryConfig,
    memory_ledger: &'runtime QueryMemoryLedger,
    task_context: Option<&'runtime RuntimeTaskContext>,
    observer: &'runtime dyn ExecutionObserver,
    blocking_account: QueryMemoryAccount,
    resident_slot_bytes: usize,
    key_memory: KeyMemory,
    spill_budget: SpillBudgetTracker,
    rows: Vec<SortRunRow>,
    tracker: OperatorMemoryTracker,
    runs: Vec<spill::SpillRun>,
    input_rows: u64,
}

impl SortRunRow {
    fn new(
        catalog: &Catalog,
        items: &[SortItem],
        ordinal: u64,
        binding: Binding,
        key_memory: &KeyMemory,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<PreparedKey<Self>> {
        let PreparedKey {
            allocation,
            values: sort_values,
        } = key_memory.sort(items, catalog, &binding, task_context)?;
        Ok(PreparedKey {
            values: Self {
                sort_values,
                ordinal,
                binding,
            },
            allocation,
        })
    }

    fn cmp_key(&self, other: &Self) -> Ordering {
        match (&self.sort_values, &other.sort_values) {
            #[cfg(target_pointer_width = "64")]
            (ResidentKeys::Integer(a, direction), ResidentKeys::Integer(b, _)) => {
                directed(*direction, a.cmp(b))
            }
            #[cfg(target_pointer_width = "64")]
            (ResidentKeys::Float(a, direction), ResidentKeys::Float(b, _)) => {
                directed(*direction, a.total_cmp(b))
            }
            (ResidentKeys::Owned(a, _), ResidentKeys::Owned(b, _)) => compare_sort_values(a, b),
            #[cfg(target_pointer_width = "64")]
            (a, b) => a.with_slice(|left| b.with_slice(|right| compare_sort_values(left, right))),
        }
        .then_with(|| self.ordinal.cmp(&other.ordinal))
    }

    fn memory_bytes(&self) -> usize {
        binding_memory_bytes(&self.binding).saturating_add(self.sort_values.memory_bytes())
    }
}

// A common prefix contributes no ordering information. Cache the next four
// bytes in the resident key header. Different ranks decide the first column
// without following heap pointers. Equal ranks are definitive only for short,
// equal-width suffixes (zero padding could otherwise hide embedded NULs).
fn sort_resident_rows(rows: &mut [SortRunRow]) {
    if rows.len() >= 64 && sort_text_run(rows) {
        return;
    }
    rows.sort_unstable_by(SortRunRow::cmp_key);
}

fn first_text(row: &SortRunRow) -> Option<(&[u8], SortDirection, bool)> {
    match &row.sort_values {
        ResidentKeys::Owned(keys, _) => match keys.first()? {
            (Value::String(text), direction) => Some((
                text.as_bytes(),
                *direction,
                matches!(keys.get(1), Some((Value::Int(_), _))),
            )),
            _ => None,
        },
        #[cfg(target_pointer_width = "64")]
        _ => None,
    }
}

fn sort_text_run(rows: &mut [SortRunRow]) -> bool {
    let Some((first, direction, mut integer_tail)) = first_text(&rows[0]) else {
        return false;
    };
    // Bound the work on identical large strings. Prefix collisions always
    // fall back to the full keys when the prefix is not conclusive.
    let mut common = first.len().min(64);
    let mut fixed_width = true;
    for row in &rows[1..] {
        let Some((text, _, has_integer)) = first_text(row) else {
            return false;
        };
        integer_tail &= has_integer;
        fixed_width &= text.len() == first.len();
        common = common.min(text.len());
        if first[..common] != text[..common] {
            common = first[..common]
                .iter()
                .zip(text)
                .take_while(|(a, b)| a == b)
                .count();
        }
    }
    let width = first.len() - common;
    let exact = fixed_width && width <= 4;
    let tail_mask = if integer_tail && exact && width < 4 {
        i64::from(u32::MAX >> (width * 8))
    } else {
        0
    };
    for row in rows.iter_mut() {
        match &mut row.sort_values {
            ResidentKeys::Owned(keys, prefix) => {
                let Value::String(text) = &keys[0].0 else {
                    unreachable!("validated text key")
                };
                let suffix = &text.as_bytes()[common..];
                let mut bytes = [0; 4];
                let count = suffix.len().min(4);
                bytes[..count].copy_from_slice(&suffix[..count]);
                *prefix = u32::from_be_bytes(bytes);
                // Fill spare low bytes with a monotone secondary rank. The
                // common direction is applied by the comparator. Clamped
                // extremes still compare the original integer on ties.
                if tail_mask != 0
                    && let (Value::Int(n), order) = &keys[1]
                {
                    let rank = if direction == *order { *n } else { !*n };
                    *prefix |= rank.saturating_add((tail_mask + 1) / 2).clamp(0, tail_mask) as u32;
                }
            }
            #[cfg(target_pointer_width = "64")]
            _ => unreachable!("validated text key"),
        }
    }
    rows.sort_unstable_by(|a, b| match (&a.sort_values, &b.sort_values) {
        (ResidentKeys::Owned(left, x), ResidentKeys::Owned(right, y)) => {
            directed(direction, x.cmp(y))
                .then_with(|| {
                    let skip = usize::from(exact);
                    compare_sort_values(&left[skip..], &right[skip..])
                })
                .then_with(|| a.ordinal.cmp(&b.ordinal))
        }
        #[cfg(target_pointer_width = "64")]
        _ => unreachable!("validated text run"),
    });
    true
}

impl PartialEq for SortRunRow {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_key(other) == Ordering::Equal
    }
}
impl Eq for SortRunRow {}
impl Ord for SortRunRow {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_key(other)
    }
}
impl PartialOrd for SortRunRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn directed(direction: SortDirection, ordering: Ordering) -> Ordering {
    match direction {
        SortDirection::Asc => ordering,
        SortDirection::Desc => ordering.reverse(),
    }
}

fn compare_sort_values(
    left: &[(Value, SortDirection)],
    right: &[(Value, SortDirection)],
) -> Ordering {
    for ((left, direction), (right, other_direction)) in left.iter().zip(right) {
        debug_assert_eq!(direction, other_direction);
        // openCypher NULL placement; see `SortDirection::compare`.
        let ordering = match (left, right) {
            (Value::String(a), Value::String(b)) => directed(*direction, a.cmp(b)),
            (Value::Int(a), Value::Int(b)) => directed(*direction, a.cmp(b)),
            _ => direction.compare(left, right),
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    Ordering::Equal
}

struct SortMergeEntry {
    row: SortRunRow,
    run_index: usize,
}

impl PartialEq for SortMergeEntry {
    fn eq(&self, other: &Self) -> bool {
        self.row.cmp_key(&other.row) == Ordering::Equal && self.run_index == other.run_index
    }
}

impl Eq for SortMergeEntry {}

impl Ord for SortMergeEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .row
            .cmp_key(&self.row)
            .then_with(|| other.run_index.cmp(&self.run_index))
    }
}

impl PartialOrd for SortMergeEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub fn stream_sort_batches(
    input: &PhysicalPlan,
    items: &[SortItem],
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut operator = SortOperator::new(items, context);
    runtime_checkpoint(operator.task_context)?;
    let mut headroom = InputHeadroom::default();
    source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
        runtime_checkpoint(operator.task_context)?;
        for binding in batch {
            operator.push(binding)?;
        }
        if headroom.needs_flush(
            &operator.blocking_account,
            operator.task_context,
            operator.runs.len(),
            operator.tracker.used_bytes,
            operator.rows.len(),
        ) {
            let rows = operator.rows.len();
            operator.spill_rows()?;
            headroom.after_flush(
                rows,
                &mut operator.runs,
                operator.items,
                &operator.spill_budget,
                &operator.blocking_account,
                operator.task_context,
            )?;
        }
        Ok(BatchControl::Continue)
    })?;
    operator.finish(execution_limit, emit)
}

impl<'plan, 'runtime> SortOperator<'plan, 'runtime> {
    fn new(items: &'plan [SortItem], context: BlockingExecutionContext<'runtime>) -> Self {
        let blocking_account = context.operator_account("SortExec");
        let key_memory = KeyMemory::new(
            &blocking_account,
            context.memory.query_memory_bytes,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            "SortExec expressions",
            "SortExec keys",
        );
        let tracker = OperatorMemoryTracker::with_blocking_account(
            context.memory.blocking_operator_bytes,
            blocking_account.clone(),
        );
        Self {
            items,
            catalog: context.catalog,
            memory: context.memory,
            memory_ledger: context.memory_ledger,
            task_context: context.task_context,
            observer: context.observer,
            resident_slot_bytes: if blocking_account.is_elastic() {
                std::mem::size_of::<TopNBinding>()
            } else {
                0
            },
            blocking_account,
            key_memory,
            tracker,
            spill_budget: SpillBudgetTracker::with_ledger(
                "SortExec",
                context.memory,
                context.memory_ledger,
            ),
            rows: Vec::new(),
            runs: Vec::new(),
            input_rows: 0,
        }
    }

    fn push(&mut self, binding: Binding) -> Result<()> {
        let PreparedKey {
            mut allocation,
            values: row,
        } = SortRunRow::new(
            self.catalog,
            self.items,
            self.input_rows,
            binding,
            &self.key_memory,
            self.task_context,
        )?;
        let bytes = row.memory_bytes() - inline_row_bytes(self.resident_slot_bytes);
        ensure_operator_item_fits("SortExec", bytes, &self.tracker)?;
        if self.tracker.should_spill(bytes, self.task_context) {
            self.spill_rows()?;
        }
        if let Err(error) = self.reserve_row_slot(bytes) {
            if self.rows.is_empty() || !matches!(error, HawDBError::ResourceBudgetExceeded(_)) {
                return Err(error);
            }
            self.spill_rows()?;
            self.reserve_row_slot(bytes)?;
        }
        if let Err(error) = self.tracker.try_charge_from(&mut allocation, bytes) {
            if self.rows.is_empty() || !retryable_shared_memory(&error) {
                return Err(error);
            }
            // A failed transfer preserves the incoming key lease. Flush only
            // resident rows, then acquire the new backing and retry once.
            self.spill_rows()?;
            self.reserve_row_slot(bytes)?;
            self.tracker.try_charge_from(&mut allocation, bytes)?;
        }
        self.rows.push(row);
        self.input_rows = self.input_rows.saturating_add(1);
        Ok(())
    }

    fn reserve_row_slot(&mut self, row_bytes: usize) -> Result<()> {
        let capacity = self.rows.capacity();
        reserve_resident_slots(
            &mut self.tracker,
            self.resident_slot_bytes,
            self.rows.len(),
            capacity,
            usize::MAX,
            row_bytes,
            |additional| {
                self.rows.try_reserve_exact(additional)?;
                Ok(self.rows.capacity())
            },
        )
    }

    fn spill_rows(&mut self) -> Result<()> {
        self.runs.push(spill_sort_run(
            &mut self.rows,
            &mut self.spill_budget,
            self.task_context,
        )?);
        // Elastic custody includes the backing buffer until it is freed.
        if self.resident_slot_bytes != 0 {
            self.rows = Vec::new();
        }
        self.tracker.reset();
        if self.resident_slot_bytes == 0
            && self.task_context.is_some_and(|task| {
                task.working_memory_target(self.tracker.budget_bytes as u64)
                    < self.tracker.budget_bytes as u64
            })
        {
            self.rows = Vec::new();
        }
        Ok(())
    }

    fn finish(
        mut self,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if self.runs.is_empty() {
            runtime_checkpoint(self.task_context)?;
            self.record_memory_report(0);
            sort_resident_rows(&mut self.rows);
            let inline_bytes = inline_row_bytes(self.resident_slot_bytes);
            return emit_sorted_output(
                self.rows
                    .into_iter()
                    .map(|row| resident_output(row.binding, row.sort_values, inline_bytes)),
                &mut self.tracker,
                AccountedBindingBatch::with_ledger(
                    "SortExec",
                    self.memory.batch_rows.get(),
                    self.memory.batch_payload_bytes,
                    self.memory_ledger,
                ),
                0,
                execution_limit.output_rows.unwrap_or(usize::MAX),
                self.task_context,
                emit,
            );
        }
        if !self.rows.is_empty() {
            self.runs.push(spill_sort_run(
                &mut self.rows,
                &mut self.spill_budget,
                self.task_context,
            )?);
        }
        // Release backing before surrendering its slot charge.
        self.rows = Vec::new();
        self.tracker.reset();
        let (runs, replay) = prepare_sort_output(
            self.runs,
            self.items,
            self.catalog,
            self.memory,
            &self.spill_budget,
            &self.blocking_account,
            self.task_context,
        )?;
        self.runs = runs;
        self.record_memory_report(self.input_rows as usize);
        merge_sort_runs_with_output(
            replay,
            &self.runs,
            SortRunMergeContext {
                items: self.items,
                catalog: self.catalog,
                spill_budget: &self.spill_budget,
                key_memory: &self.key_memory,
                task_context: self.task_context,
            },
            OperatorMemoryTracker::with_blocking_account(
                self.memory.blocking_operator_bytes,
                self.blocking_account.clone(),
            ),
            AccountedBindingBatch::with_ledger(
                "SortExec",
                self.memory.batch_rows.get(),
                self.memory.batch_payload_bytes,
                self.memory_ledger,
            ),
            SortMergeWindow {
                skip_rows: 0,
                output_rows: execution_limit.output_rows.unwrap_or(usize::MAX),
            },
            emit,
        )
    }

    fn record_memory_report(&self, spilled_rows: usize) {
        self.observer
            .record_blocking_memory_report(spill_backed_report(
                "SortExec",
                &self.tracker,
                self.tracker.peak_bytes,
                self.input_rows as usize,
                &self.spill_budget,
                spilled_rows,
            ));
    }
}

#[allow(clippy::too_many_arguments)]
pub fn stream_top_n_batches<P>(
    input: &P,
    items: &[SortItem],
    offset: usize,
    limit: usize,
    source: &mut dyn BindingBatchSource<P>,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let retained = offset.saturating_add(limit);
    if retained == 0 {
        return Ok(BatchControl::Continue);
    }
    let mut operator = TopNOperator::new(items, offset, limit, context);
    runtime_checkpoint(operator.task_context)?;
    let mut headroom = InputHeadroom::default();
    source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
        runtime_checkpoint(operator.task_context)?;
        for binding in batch {
            operator.push(binding)?;
        }
        // A full heap already has a cutoff. Keep it for rejected input.
        if operator.heap.len() < operator.retained
            && headroom.needs_flush(
                &operator.blocking_account,
                operator.task_context,
                operator.runs.len(),
                operator.tracker.used_bytes,
                operator.heap.len(),
            )
        {
            let rows = operator.heap.len();
            operator.spill_heap()?;
            headroom.after_flush(
                rows,
                &mut operator.runs,
                operator.items,
                &operator.spill_budget,
                &operator.blocking_account,
                operator.task_context,
            )?;
        }
        Ok(BatchControl::Continue)
    })?;
    operator.finish(execution_limit, emit)
}

struct TopNOperator<'plan, 'runtime> {
    items: &'plan [SortItem],
    offset: usize,
    limit: usize,
    retained: usize,
    catalog: &'runtime Catalog,
    memory: &'runtime ExecutionMemoryConfig,
    memory_ledger: &'runtime QueryMemoryLedger,
    task_context: Option<&'runtime RuntimeTaskContext>,
    observer: &'runtime dyn ExecutionObserver,
    blocking_account: QueryMemoryAccount,
    resident_slot_bytes: usize,
    key_memory: KeyMemory,
    spill_budget: SpillBudgetTracker,
    runs: Vec<spill::SpillRun>,
    heap: BinaryHeap<SortRunRow>,
    tracker: OperatorMemoryTracker,
    input_rows: u64,
    spilled_rows: usize,
}

impl<'plan, 'runtime> TopNOperator<'plan, 'runtime> {
    fn new(
        items: &'plan [SortItem],
        offset: usize,
        limit: usize,
        context: BlockingExecutionContext<'runtime>,
    ) -> Self {
        let blocking_account = context.operator_account("TopNExec");
        let key_memory = KeyMemory::new(
            &blocking_account,
            context.memory.query_memory_bytes,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            "TopNExec expressions",
            "TopNExec keys",
        );
        let tracker = OperatorMemoryTracker::with_blocking_account(
            context.memory.blocking_operator_bytes,
            blocking_account.clone(),
        );
        Self {
            items,
            offset,
            limit,
            retained: offset.saturating_add(limit),
            catalog: context.catalog,
            memory: context.memory,
            memory_ledger: context.memory_ledger,
            task_context: context.task_context,
            observer: context.observer,
            resident_slot_bytes: if blocking_account.is_elastic() {
                std::mem::size_of::<TopNBinding>()
            } else {
                0
            },
            blocking_account,
            key_memory,
            tracker,
            spill_budget: SpillBudgetTracker::with_ledger(
                "TopNExec",
                context.memory,
                context.memory_ledger,
            ),
            runs: Vec::new(),
            heap: BinaryHeap::new(),
            input_rows: 0,
            spilled_rows: 0,
        }
    }

    fn push(&mut self, binding: Binding) -> Result<()> {
        let inline_bytes = inline_row_bytes(self.resident_slot_bytes);
        // When the heap is already full and all keys are infallible lookups,
        // compare borrowed keys against the current cutoff before allocating
        // `Vec<(Value, SortDirection)>` or cloning wide key payloads (#2341).
        if self.heap.len() >= self.retained
            && !has_expression_key(self.items)
            && let Some(worst) = self.heap.peek()
            && !self.key_memory.sort_beats_worst(
                self.items,
                &binding,
                &worst.sort_values,
                self.task_context,
            )?
        {
            let equivalent_bytes = binding_memory_bytes(&binding)
                .saturating_add(KeyMemory::borrowed_sort_values_memory_bytes(
                    self.items, &binding,
                ))
                .saturating_sub(inline_bytes);
            if equivalent_bytes <= self.tracker.budget_bytes {
                self.input_rows = self.input_rows.saturating_add(1);
                return Ok(());
            }
        }
        let PreparedKey {
            mut allocation,
            values: sort_values,
        } = self
            .key_memory
            .sort(self.items, self.catalog, &binding, self.task_context)?;
        let candidate = SortRunRow {
            sort_values,
            ordinal: self.input_rows,
            binding,
        };
        self.input_rows = self.input_rows.saturating_add(1);
        let bytes = candidate.memory_bytes() - inline_bytes;
        ensure_operator_item_fits("TopNExec", bytes, &self.tracker)?;
        // TopN already bounds its state by retained. Soft-pressure spills would
        // discard its cutoff and write otherwise rejected input repeatedly.
        if self.heap.len() < self.retained {
            if self.tracker.would_exceed(bytes) {
                self.spill_heap()?;
            }
            if let Err(error) = self.reserve_heap_slot(bytes) {
                if self.heap.is_empty() || !matches!(error, HawDBError::ResourceBudgetExceeded(_)) {
                    return Err(error);
                }
                self.spill_heap()?;
                self.reserve_heap_slot(bytes)?;
            }
        } else if self.heap.peek().is_some_and(|worst| candidate < *worst) {
            let worst_bytes = self.heap.peek().unwrap().memory_bytes() - inline_bytes;
            if self
                .tracker
                .used_bytes
                .saturating_sub(worst_bytes)
                .saturating_add(bytes)
                > self.tracker.budget_bytes
            {
                self.spill_heap()?;
                self.reserve_heap_slot(bytes)?;
            } else {
                self.heap.pop();
                self.tracker.release(worst_bytes);
            }
        } else {
            return Ok(());
        }
        if let Err(error) = self.tracker.try_charge_from(&mut allocation, bytes) {
            if self.heap.is_empty() || !retryable_shared_memory(&error) {
                return Err(error);
            }
            self.spill_heap()?;
            self.reserve_heap_slot(bytes)?;
            self.tracker.try_charge_from(&mut allocation, bytes)?;
        }
        self.heap.push(candidate);
        Ok(())
    }

    fn reserve_heap_slot(&mut self, row_bytes: usize) -> Result<()> {
        let capacity = self.heap.capacity();
        reserve_resident_slots(
            &mut self.tracker,
            self.resident_slot_bytes,
            self.heap.len(),
            capacity,
            self.retained,
            row_bytes,
            |additional| {
                self.heap.try_reserve_exact(additional)?;
                Ok(self.heap.capacity())
            },
        )
    }

    fn spill_heap(&mut self) -> Result<()> {
        self.spilled_rows = self.spilled_rows.saturating_add(self.heap.len());
        self.runs.push(spill_resident_run(
            "topn",
            &mut std::mem::take(&mut self.heap).into_vec(),
            &mut self.spill_budget,
            self.task_context,
        )?);
        self.tracker.reset();
        Ok(())
    }

    fn finish(
        mut self,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if !self.runs.is_empty() {
            if !self.heap.is_empty() {
                self.spill_heap()?;
            }
            let (runs, replay) = prepare_sort_output(
                self.runs,
                self.items,
                self.catalog,
                self.memory,
                &self.spill_budget,
                &self.blocking_account,
                self.task_context,
            )?;
            self.runs = runs;
            self.record_memory_report();
            return merge_sort_runs_with_output(
                replay,
                &self.runs,
                SortRunMergeContext {
                    items: self.items,
                    catalog: self.catalog,
                    spill_budget: &self.spill_budget,
                    key_memory: &self.key_memory,
                    task_context: self.task_context,
                },
                OperatorMemoryTracker::with_blocking_account(
                    self.memory.blocking_operator_bytes,
                    self.blocking_account.clone(),
                ),
                AccountedBindingBatch::with_ledger(
                    "TopNExec",
                    self.memory.batch_rows.get(),
                    self.memory.batch_payload_bytes,
                    self.memory_ledger,
                ),
                SortMergeWindow {
                    skip_rows: self.offset,
                    output_rows: self
                        .limit
                        .min(execution_limit.output_rows.unwrap_or(usize::MAX)),
                },
                emit,
            );
        }
        self.record_memory_report();
        let mut selected = self.heap.into_vec();
        sort_resident_rows(&mut selected);
        let inline_bytes = inline_row_bytes(self.resident_slot_bytes);
        emit_sorted_output(
            selected
                .into_iter()
                .map(|entry| resident_output(entry.binding, entry.sort_values, inline_bytes)),
            &mut self.tracker,
            AccountedBindingBatch::with_ledger(
                "TopNExec",
                self.memory.batch_rows.get(),
                self.memory.batch_payload_bytes,
                self.memory_ledger,
            ),
            self.offset,
            self.limit
                .min(execution_limit.output_rows.unwrap_or(usize::MAX)),
            self.task_context,
            emit,
        )
    }

    fn record_memory_report(&self) {
        self.observer
            .record_blocking_memory_report(spill_backed_report(
                "TopNExec",
                &self.tracker,
                self.tracker.peak_bytes,
                self.input_rows as usize,
                &self.spill_budget,
                self.spilled_rows,
            ));
    }
}

fn inline_row_bytes(slot_bytes: usize) -> usize {
    if slot_bytes == 0 {
        return 0;
    }
    std::mem::size_of::<Binding>() + std::mem::size_of::<Vec<(Value, SortDirection)>>()
}

fn reserve_resident_slots(
    tracker: &mut OperatorMemoryTracker,
    slot_bytes: usize,
    len: usize,
    capacity: usize,
    limit: usize,
    row_bytes: usize,
    reserve: impl FnOnce(usize) -> std::result::Result<usize, std::collections::TryReserveError>,
) -> Result<()> {
    if slot_bytes == 0 || len < capacity {
        return Ok(());
    }
    debug_assert!(limit > len);
    let doubled = capacity.saturating_mul(2).max(1).min(limit);
    // Near the end of a run, another doubling can force a spill even if
    // the final rows fit. Estimate their width while the old buffer is
    // still small enough to admit the replacement alongside it.
    let target = if len > 0 && tracker.used_bytes >= tracker.budget_bytes / 3 {
        let row_width = tracker.used_bytes.div_ceil(len);
        let projected = tracker.budget_bytes / row_width;
        let available = tracker
            .budget_bytes
            .saturating_sub(tracker.used_bytes)
            .saturating_sub(row_bytes);
        projected
            .min(limit)
            .min(available / slot_bytes)
            .max(len + 1)
    } else {
        doubled
    };
    let old_bytes = capacity.saturating_mul(slot_bytes);
    let requested = target.saturating_mul(slot_bytes);
    if tracker.would_exceed(requested.saturating_add(row_bytes)) {
        return Err(tracker.state_error(
            requested.saturating_add(row_bytes),
            "resident sort growth exceeds blocking budget".into(),
        ));
    }
    // Charge the full replacement before reallocating while the old backing
    // is live. Occupied slots are accounted here, separately from row payloads.
    let target = match tracker.try_charge(requested) {
        Ok(()) => target,
        Err(HawDBError::ResourceBudgetExceeded(_)) if target > doubled => {
            tracker.try_charge(doubled * slot_bytes)?;
            doubled
        }
        Err(error) => return Err(error),
    };
    let requested = target * slot_bytes;
    let actual_capacity = match reserve(target - len) {
        Ok(actual_capacity) => actual_capacity,
        Err(error) => {
            tracker.release(requested);
            return Err(HawDBError::Execution(format!(
                "resident sort allocation failed: {error}"
            )));
        }
    };
    let actual = actual_capacity.saturating_mul(slot_bytes);
    tracker.release(old_bytes.saturating_add(requested.saturating_sub(actual)));
    if actual > requested {
        tracker.try_charge(actual - requested)?;
    }
    Ok(())
}

fn resident_output(
    binding: Binding,
    sort_values: ResidentKeys,
    inline_bytes: usize,
) -> (usize, usize, Binding) {
    let binding_bytes = binding_memory_bytes(&binding);
    let key_bytes = sort_values.memory_bytes();
    let source_bytes = binding_bytes.saturating_add(key_bytes) - inline_bytes;
    (source_bytes, binding_bytes, binding)
}

fn emit_sorted_output(
    rows: impl IntoIterator<Item = (usize, usize, Binding)>,
    tracker: &mut OperatorMemoryTracker,
    mut output: AccountedBindingBatch,
    offset: usize,
    limit: usize,
    task_context: Option<&RuntimeTaskContext>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut emitted = 0usize;
    for (ordinal, (source_bytes, binding_bytes, binding)) in rows.into_iter().enumerate() {
        runtime_checkpoint(task_context)?;
        if ordinal < offset {
            drop(binding);
            tracker.release(source_bytes);
            continue;
        }
        if emitted == limit {
            break;
        }
        if output.transfer_sized_from(tracker, source_bytes, binding_bytes, binding, emit)?
            == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        emitted += 1;
        if emitted == limit {
            break;
        }
        if output.is_full() && output.emit(emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
    }
    // The for-loop has destroyed its iterator, including rows beyond the
    // result cap. Release their old retention charges before the final batch
    // asks a parent transform to admit its output.
    tracker.reset();
    runtime_checkpoint(task_context)?;
    output.emit(emit)
}

fn spill_sort_run(
    rows: &mut Vec<SortRunRow>,
    spill_budget: &mut SpillBudgetTracker,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<spill::SpillRun> {
    spill_resident_run("sort", rows, spill_budget, task_context)
}

fn spill_resident_run(
    name: &'static str,
    rows: &mut Vec<SortRunRow>,
    spill_budget: &mut SpillBudgetTracker,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<spill::SpillRun> {
    runtime_checkpoint(task_context)?;
    // The ordinal already orders ties, so stable sort's scratch is unnecessary.
    sort_resident_rows(rows);
    let (run, mut writer) = spill_budget.create_run(name)?;
    for row in rows.drain(..) {
        runtime_checkpoint(task_context)?;
        writer.note_merge_record_bytes(row.memory_bytes());
        writer.note_sort_key_bytes(row.sort_values.memory_bytes());
        writer.write(row.ordinal, &row.binding, spill_budget)?;
    }
    runtime_checkpoint(task_context)?;
    writer.finish()?;
    Ok(run)
}

pub fn spill_top_n_run(
    heap: &mut BinaryHeap<TopNBinding>,
    spill_budget: &mut SpillBudgetTracker,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<spill::SpillRun> {
    runtime_checkpoint(task_context)?;
    let mut rows = std::mem::take(heap).into_vec();
    rows.sort_unstable();
    let (run, mut writer) = spill_budget.create_run("topn")?;
    for row in rows {
        runtime_checkpoint(task_context)?;
        writer.note_merge_record_bytes(row.memory_bytes());
        writer.note_sort_key_bytes(crate::binding::sort_values_memory_bytes(&row.sort_values));
        writer.write(row.ordinal, &row.binding, spill_budget)?;
    }
    runtime_checkpoint(task_context)?;
    writer.finish()?;
    Ok(run)
}

fn prepare_sort_output(
    runs: Vec<spill::SpillRun>,
    items: &[SortItem],
    catalog: &Catalog,
    memory: &ExecutionMemoryConfig,
    spill_budget: &SpillBudgetTracker,
    blocking_account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<(Vec<spill::SpillRun>, Option<encoded::Replay>)> {
    if !has_expression_key(items) {
        return encoded::Merge::new(items, spill_budget, task_context).prepare_output(
            runs,
            memory.blocking_operator_bytes,
            blocking_account,
        );
    }
    compact_sort_runs(
        runs,
        items,
        catalog,
        memory,
        spill_budget,
        blocking_account,
        task_context,
    )
    .map(|runs| (runs, None))
}

pub fn compact_sort_runs(
    runs: Vec<spill::SpillRun>,
    items: &[SortItem],
    catalog: &Catalog,
    memory: &ExecutionMemoryConfig,
    spill_budget: &SpillBudgetTracker,
    blocking_account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<Vec<spill::SpillRun>> {
    if has_expression_key(items) {
        // Record-size child allowances cannot bound expression scratch space.
        // Share the query root serially until merges can reserve both separately.
        return spill::compact_runs_serial(
            runs,
            spill_budget,
            NonZeroUsize::new(2).unwrap(),
            task_context,
            |left, right| {
                merge_sort_run_pair(
                    left,
                    right,
                    SortRunPairMergeContext {
                        items,
                        catalog,
                        memory,
                        spill_budget,
                        blocking_account,
                        task_context,
                    },
                )
            },
        );
    }
    encoded::Merge::new(items, spill_budget, task_context).compact_levels(
        runs,
        memory.blocking_operator_bytes,
        blocking_account,
    )
}

#[derive(Clone, Copy)]
struct SortRunPairMergeContext<'a> {
    items: &'a [SortItem],
    catalog: &'a Catalog,
    memory: &'a ExecutionMemoryConfig,
    spill_budget: &'a SpillBudgetTracker,
    blocking_account: &'a QueryMemoryAccount,
    task_context: Option<&'a RuntimeTaskContext>,
}

#[derive(Clone, Copy)]
struct SortRunMergeContext<'a> {
    items: &'a [SortItem],
    catalog: &'a Catalog,
    spill_budget: &'a SpillBudgetTracker,
    key_memory: &'a KeyMemory,
    task_context: Option<&'a RuntimeTaskContext>,
}

#[derive(Clone, Copy)]
struct SortMergeWindow {
    skip_rows: usize,
    output_rows: usize,
}

#[derive(Clone, Copy)]
struct SortMergeEntryBudget {
    max_record_bytes: usize,
    max_item_bytes: usize,
}

fn merge_sort_run_pair(
    left: &spill::SpillRun,
    right: &spill::SpillRun,
    context: SortRunPairMergeContext<'_>,
) -> Result<spill::SpillRun> {
    let SortRunPairMergeContext {
        items,
        catalog,
        memory,
        spill_budget,
        blocking_account,
        task_context,
    } = context;
    runtime_checkpoint(task_context)?;
    if !has_expression_key(items) {
        return encoded::Merge::new(items, spill_budget, task_context).compact(
            &[left, right],
            OperatorMemoryTracker::with_blocking_account(
                memory.blocking_operator_bytes,
                blocking_account.clone(),
            ),
        );
    }
    let mut readers = [left.reader()?, right.reader()?];
    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        memory.blocking_operator_bytes,
        blocking_account.clone(),
    );
    let mut heap = BinaryHeap::new();
    let key_memory = KeyMemory::new(
        blocking_account,
        memory.query_memory_bytes,
        hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
        "SortExec merge expressions",
        "SortExec merge keys",
    );
    let merge_context = SortRunMergeContext {
        items,
        catalog,
        spill_budget,
        key_memory: &key_memory,
        task_context,
    };
    let entry_budget = SortMergeEntryBudget {
        max_record_bytes: memory.blocking_operator_bytes.get(),
        max_item_bytes: memory.blocking_operator_bytes.get() / 2,
    };
    for (run_index, reader) in readers.iter_mut().enumerate() {
        if let Some(entry) =
            read_sort_merge_entry(reader, run_index, entry_budget, merge_context, &mut tracker)?
        {
            heap.push(entry);
        }
    }
    let (run, mut writer) = spill_budget.create_run("sort-merge")?;
    while let Some(entry) = heap.pop() {
        runtime_checkpoint(task_context)?;
        let run_index = entry.run_index;
        writer.note_merge_record_bytes(entry.row.memory_bytes());
        writer.write(entry.row.ordinal, &entry.row.binding, spill_budget)?;
        let bytes = entry.row.memory_bytes();
        drop(entry);
        tracker.release(bytes);
        if let Some(next) = read_sort_merge_entry(
            &mut readers[run_index],
            run_index,
            entry_budget,
            merge_context,
            &mut tracker,
        )? {
            heap.push(next);
        }
    }
    writer.finish()?;
    Ok(run)
}

#[allow(clippy::too_many_arguments)]
pub fn merge_sort_runs(
    runs: &[spill::SpillRun],
    items: &[SortItem],
    catalog: &Catalog,
    memory_budget: NonZeroUsize,
    spill_budget: &SpillBudgetTracker,
    blocking_account: &QueryMemoryAccount,
    batch_rows: usize,
    skip_rows: usize,
    output_rows: usize,
    task_context: Option<&RuntimeTaskContext>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    // Preserve the existing entrypoint's single budget parameter while keeping
    // output separate from merge state and charged to the caller's query root.
    runtime_checkpoint(task_context)?;
    let output = AccountedBindingBatch::with_account(
        "SortExec",
        batch_rows,
        memory_budget,
        blocking_account.sibling(
            QueryMemoryClass::PipelineBatch,
            "SortExec output batch",
            memory_budget,
        ),
    );
    let key_memory = KeyMemory::new(
        blocking_account,
        memory_budget,
        hawdb_core::ResourceBudgetOption::MergeSortRunsMemoryBudget,
        "SortExec merge expressions",
        "SortExec merge keys",
    );
    merge_sort_runs_with_output(
        None,
        runs,
        SortRunMergeContext {
            items,
            catalog,
            spill_budget,
            key_memory: &key_memory,
            task_context,
        },
        OperatorMemoryTracker::with_account(memory_budget, blocking_account.clone()),
        output,
        SortMergeWindow {
            skip_rows,
            output_rows,
        },
        emit,
    )
}

fn merge_sort_runs_with_output(
    replay: Option<encoded::Replay>,
    runs: &[spill::SpillRun],
    context: SortRunMergeContext<'_>,
    mut tracker: OperatorMemoryTracker,
    mut output: AccountedBindingBatch,
    window: SortMergeWindow,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let SortRunMergeContext {
        items,
        spill_budget,
        task_context,
        ..
    } = context;
    let SortMergeWindow {
        skip_rows,
        output_rows,
    } = window;
    runtime_checkpoint(task_context)?;
    if !has_expression_key(items) {
        return encoded::Merge::new(items, spill_budget, task_context).emit(
            runs,
            tracker,
            output,
            (skip_rows, output_rows),
            replay,
            emit,
        );
    }
    let mut readers = runs
        .iter()
        .map(spill::SpillRun::reader)
        .collect::<Result<Vec<_>>>()?;
    let memory_budget = tracker.budget_bytes;
    let entry_budget = SortMergeEntryBudget {
        max_record_bytes: memory_budget,
        max_item_bytes: memory_budget,
    };
    let mut heap = BinaryHeap::new();
    for (run_index, reader) in readers.iter_mut().enumerate() {
        runtime_checkpoint(task_context)?;
        if let Some(entry) =
            read_sort_merge_entry(reader, run_index, entry_budget, context, &mut tracker)?
        {
            heap.push(entry);
        }
    }
    if output_rows == 0 {
        return Ok(BatchControl::Continue);
    }
    let mut skipped = 0usize;
    let mut emitted = 0usize;
    while let Some(entry) = heap.pop() {
        runtime_checkpoint(task_context)?;
        let run_index = entry.run_index;
        let bytes = entry.row.memory_bytes();
        if skipped < skip_rows {
            drop(entry);
            tracker.release(bytes);
            skipped = skipped.saturating_add(1);
        } else {
            let SortRunRow {
                sort_values,
                binding,
                ..
            } = entry.row;
            drop(sort_values);
            if output.transfer_from(&mut tracker, bytes, binding, emit)? == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
            emitted = emitted.saturating_add(1);
        }
        if let Some(next) = read_sort_merge_entry(
            &mut readers[run_index],
            run_index,
            entry_budget,
            context,
            &mut tracker,
        )? {
            heap.push(next);
        }
        if (output.is_full() || emitted == output_rows) && output.emit(emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        if emitted == output_rows {
            return Ok(BatchControl::Stop);
        }
    }
    runtime_checkpoint(task_context)?;
    if !output.is_empty() && output.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(BatchControl::Continue)
}

fn read_sort_merge_entry(
    reader: &mut spill::SpillReader,
    run_index: usize,
    budget: SortMergeEntryBudget,
    context: SortRunMergeContext<'_>,
    tracker: &mut OperatorMemoryTracker,
) -> Result<Option<SortMergeEntry>> {
    reader
        .read_binding_record(budget.max_record_bytes, context.spill_budget)?
        .map(|record| {
            record.try_map_with_key_memory(
                "SortExec merge",
                budget.max_item_bytes,
                tracker,
                |ordinal, binding| {
                    let PreparedKey {
                        allocation,
                        values: row,
                    } = SortRunRow::new(
                        context.catalog,
                        context.items,
                        ordinal,
                        binding,
                        context.key_memory,
                        context.task_context,
                    )?;
                    Ok((SortMergeEntry { row, run_index }, Some(allocation)))
                },
                |entry| entry.row.memory_bytes(),
            )
        })
        .transpose()
}

#[cfg(test)]
mod tests;
