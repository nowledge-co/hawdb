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

//! Streaming pipeline control and batch emission helpers.

use crate::binding::{binding_memory_bytes, Binding};
use crate::kernel::OperatorMemoryTracker;
use crate::observer::ExecutionObserver;
use crate::{
    ExecutionLimit, ExecutionMemoryConfig, QueryMemoryAccount, QueryMemoryClass, QueryMemoryLease,
    QueryMemoryLedger,
};
use hawdb_core::{Catalog, HawDBError, Result, RuntimeTaskContext};
use hawdb_plan_cypher::PhysicalPlan;
use std::num::NonZeroUsize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchControl {
    Continue,
    Stop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FilteredBatchControl {
    Accepted,
    Rejected,
    Stop,
}

pub type BindingBatch = Vec<Binding>;

pub(crate) fn batch_row_budget_error(bytes: usize, budget: usize) -> HawDBError {
    hawdb_core::ResourceBudgetError {
        resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
        scope: hawdb_core::ResourceBudgetScope::Operator,
        owner: "intermediate row".into(),
        memory_class: Some(hawdb_core::MemoryClass::PipelineBatch),
        requested: bytes as u64,
        used: 0,
        budget: budget as u64,
        budget_option: hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBatchPayloadBytes,
        message: format!(
            "intermediate row uses {bytes} bytes, exceeding batch_payload_bytes {budget}"
        ),
        retryable: false,
    }
    .into()
}

pub(crate) const BINDING_SLOT_BYTES: usize = std::mem::size_of::<Binding>();
const BINDING_BATCH_INITIAL_CHUNK: usize = 16;

pub(crate) fn net_binding_row_bytes(bytes: usize, spare_slot_bytes: usize) -> usize {
    if spare_slot_bytes >= BINDING_SLOT_BYTES {
        bytes.saturating_sub(BINDING_SLOT_BYTES)
    } else {
        bytes
    }
}

/// Computes the next bounded geometric `BindingBatch` capacity when
/// `current_len == capacity`.
///
/// Starts at `1` slot so single-row outputs (`LIMIT 1`, point lookups, exact
/// single-row budgets) allocate zero spare slots, then jumps to
/// `BINDING_BATCH_INITIAL_CHUNK` (16) and doubles thereafter (`1 -> 16 -> 32
/// -> 64 -> 128 -> 256 -> ...`), bounded by `max_rows` and by the estimated
/// remaining rows that fit in `batch_budget_bytes`.
fn target_binding_batch_capacity(
    current_len: usize,
    max_rows: usize,
    used_row_bytes: usize,
    batch_budget_bytes: usize,
) -> usize {
    let next_len = current_len.saturating_add(1);
    if current_len == 0 {
        return 1;
    }
    let geometric = if current_len < BINDING_BATCH_INITIAL_CHUNK {
        BINDING_BATCH_INITIAL_CHUNK
    } else {
        current_len.saturating_mul(2)
    };
    let row_cap = geometric.min(max_rows.max(next_len));
    let remaining_budget = batch_budget_bytes.saturating_sub(used_row_bytes);
    let avg_row_bytes = (used_row_bytes / next_len).max(BINDING_SLOT_BYTES);
    let estimated_future_rows = remaining_budget / avg_row_bytes;
    let budget_cap = next_len
        .saturating_add(estimated_future_rows)
        .min((batch_budget_bytes / BINDING_SLOT_BYTES).max(next_len));
    row_cap.min(budget_cap).max(next_len)
}

/// Consumes a pre-admitted spare slot or grows a full `BindingBatch` whose
/// current row has already been charged to `tracker`, admitting any geometric
/// spare slots from `tracker` before allocating. Returns the number of newly
/// charged spare-slot bytes added to `tracker`.
pub(crate) fn consume_or_grow_binding_slot_for_tracker(
    bindings: &mut BindingBatch,
    batch_rows: usize,
    batch_payload_bytes: usize,
    used_row_bytes: usize,
    tracker: &mut OperatorMemoryTracker,
    spare_slot_bytes: &mut usize,
) -> usize {
    if bindings.len() < bindings.capacity() {
        *spare_slot_bytes = spare_slot_bytes.saturating_sub(BINDING_SLOT_BYTES);
        return 0;
    }
    debug_assert_eq!(*spare_slot_bytes, 0);
    let len = bindings.len();
    let next_len = len.saturating_add(1);
    if len == 0 {
        bindings.reserve_exact(1);
        return 0;
    }
    let effective_budget = batch_payload_bytes.min(tracker.budget_bytes);
    let desired_cap =
        target_binding_batch_capacity(len, batch_rows, used_row_bytes, effective_budget);
    let desired_spare_slots = desired_cap.saturating_sub(next_len);
    let batch_avail_slots = effective_budget.saturating_sub(used_row_bytes) / BINDING_SLOT_BYTES;
    let max_spare_slots = desired_spare_slots.min(batch_avail_slots);
    let avg_row_bytes = (used_row_bytes / next_len).max(BINDING_SLOT_BYTES);
    let headroom_bytes = avg_row_bytes.saturating_mul(2);
    let granted_spare_slots = if max_spare_slots > 0 {
        tracker.try_charge_up_to_units(max_spare_slots, BINDING_SLOT_BYTES, headroom_bytes)
    } else {
        0
    };
    bindings.reserve_exact(1usize.saturating_add(granted_spare_slots));
    let added_spare_bytes = granted_spare_slots.saturating_mul(BINDING_SLOT_BYTES);
    *spare_slot_bytes = added_spare_bytes;
    added_spare_bytes
}

/// Consumes a pre-admitted spare slot or grows a full `BindingBatch` whose row
/// bytes are owned by `output_lease` and tracked in `output_bytes`, admitting
/// any geometric spare slots from `output_lease` before allocating.
pub(crate) fn consume_or_grow_binding_slot_for_lease(
    bindings: &mut BindingBatch,
    batch_rows: usize,
    batch_payload_bytes: usize,
    output_bytes: &mut usize,
    output_lease: &mut QueryMemoryLease,
    spare_slot_bytes: &mut usize,
) {
    if bindings.len() < bindings.capacity() {
        *spare_slot_bytes = spare_slot_bytes.saturating_sub(BINDING_SLOT_BYTES);
        return;
    }
    debug_assert_eq!(*spare_slot_bytes, 0);
    let len = bindings.len();
    let next_len = len.saturating_add(1);
    if len == 0 {
        bindings.reserve_exact(1);
        return;
    }
    let used_row_bytes = *output_bytes;
    let desired_cap =
        target_binding_batch_capacity(len, batch_rows, used_row_bytes, batch_payload_bytes);
    let desired_spare_slots = desired_cap.saturating_sub(next_len);
    let batch_avail_slots = batch_payload_bytes.saturating_sub(used_row_bytes) / BINDING_SLOT_BYTES;
    let max_spare_slots = desired_spare_slots.min(batch_avail_slots);
    let avg_row_bytes = (used_row_bytes / next_len).max(BINDING_SLOT_BYTES);
    let headroom_bytes = avg_row_bytes.saturating_mul(2);
    let granted_spare_slots = if max_spare_slots > 0 {
        output_lease.grow_up_to_units(max_spare_slots, BINDING_SLOT_BYTES, headroom_bytes)
    } else {
        0
    };
    let spare_bytes = granted_spare_slots.saturating_mul(BINDING_SLOT_BYTES);
    *output_bytes = output_bytes.saturating_add(spare_bytes);
    bindings.reserve_exact(1usize.saturating_add(granted_spare_slots));
    *spare_slot_bytes = spare_bytes;
}

/// Grows a `BindingBatch` whose entire batch budget (`prepaid_budget_bytes`)
/// has already been reserved on the ledger.
pub(crate) fn grow_binding_batch_prepaid(
    bindings: &mut BindingBatch,
    batch_rows: usize,
    used_row_bytes: usize,
    prepaid_budget_bytes: usize,
) {
    if bindings.len() < bindings.capacity() {
        return;
    }
    let len = bindings.len();
    let desired_cap =
        target_binding_batch_capacity(len, batch_rows, used_row_bytes, prepaid_budget_bytes);
    bindings.reserve_exact(desired_cap.saturating_sub(len).max(1));
}

/// Recursively executes an input while honoring the requested row cap and
/// propagating consumer stop/error without emitting subsequent batches.
///
/// Generic over the plan-node type `P` so a caller that does not walk a
/// `hawdb_plan_cypher::PhysicalPlan` tree (e.g. `hawdb-relational`, which drives its
/// own row sources) can implement this against a zero-sized marker instead of
/// fabricating a placeholder graph plan node. Graph call sites are unaffected
/// by the default.
pub trait BindingBatchSource<P = PhysicalPlan> {
    fn execute(
        &mut self,
        input: &P,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl>;

    /// Whether this source executes `input` directly against the context's
    /// graph store and permits grouped `AggregateExec` to fuse a resident
    /// node scan instead of materializing intermediate `BindingBatch` rows.
    #[doc(hidden)]
    fn allows_fused_resident_node_scan(&self) -> bool {
        false
    }
}

#[derive(Clone, Copy)]
pub struct BatchExecutionContext<'a> {
    pub catalog: &'a Catalog,
    pub memory: &'a ExecutionMemoryConfig,
    pub memory_ledger: &'a QueryMemoryLedger,
    pub task_context: Option<&'a RuntimeTaskContext>,
    pub observer: &'a dyn ExecutionObserver,
    /// The graph snapshot that expressions such as pattern predicates read.
    /// Kernels over plain value rows leave it `None`; such expressions then
    /// fail rather than read anything else.
    pub graph: Option<&'a dyn crate::store::GraphExecutionRead>,
}

impl<'a> BatchExecutionContext<'a> {
    /// Graph access for expressions evaluated under this context.
    pub(crate) fn expression_graph(&self) -> Option<crate::expression::ExpressionGraph<'a>> {
        self.graph
            .map(|store| crate::expression::ExpressionGraph::new(store, *self))
    }

    pub(crate) fn source_account(&self, operator: &'static str) -> QueryMemoryAccount {
        self.source_account_retaining(operator, self.operator_account(operator))
    }

    pub(crate) fn source_account_retaining(
        &self,
        operator: &'static str,
        retained: QueryMemoryAccount,
    ) -> QueryMemoryAccount {
        self.memory_ledger
            .account_static_with_budget_option(
                QueryMemoryClass::ExternalRead,
                operator,
                self.memory.query_memory_bytes,
                hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            )
            .with_retained_state(retained)
    }

    pub fn operator_account(&self, operator: &'static str) -> QueryMemoryAccount {
        self.memory_ledger.account_static_with_budget_option(
            QueryMemoryClass::BlockingState,
            operator,
            self.memory.blocking_operator_bytes,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
        )
    }

    pub fn operator_tracker(&self, operator: &'static str) -> OperatorMemoryTracker {
        OperatorMemoryTracker::with_account(
            self.memory.blocking_operator_bytes,
            self.operator_account(operator),
        )
    }
}

pub struct AccountedBindingBatch {
    operator: &'static str,
    bindings: BindingBatch,
    batch_rows: usize,
    tracker: OperatorMemoryTracker,
    spare_slot_bytes: usize,
}

/// Fixed queries pre-admit the configured payload budget. Elastic queries
/// admit known row footprints incrementally, including spare slots; unknown
/// footprints still require the complete configured budget before allocation.
pub struct TransformBatchBuilder {
    bindings: BindingBatch,
    batch_rows: usize,
    payload_bytes: usize,
    used_payload_bytes: usize,
    reservation: QueryMemoryLease,
    elastic_quantum: usize,
    elastic_closed: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

fn is_batch_memory_refusal(error: &HawDBError) -> bool {
    matches!(error, HawDBError::ResourceBudgetExceeded(cause)
        if cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes)
}

impl TransformBatchBuilder {
    pub fn new(
        operator: &'static str,
        batch_rows: usize,
        memory_budget: NonZeroUsize,
        memory_ledger: &QueryMemoryLedger,
    ) -> Result<Self> {
        let account = memory_ledger.account(
            QueryMemoryClass::PipelineBatch,
            format!("{operator} output batch"),
            memory_budget,
        );
        Self::with_account(batch_rows, memory_budget, &account)
    }

    /// Reuses an operator-scoped `PipelineBatch` account across batches so
    /// long streaming pipelines keep `QueryMemoryLedgerState.accounts` O(operators).
    pub fn with_account(
        batch_rows: usize,
        memory_budget: NonZeroUsize,
        account: &QueryMemoryAccount,
    ) -> Result<Self> {
        let (elastic_quantum, elastic_closed) = account
            .elastic_batch_policy()
            .map_or((0, None), |(quantum, closed)| (quantum, Some(closed)));
        let reservation = account.reserve(if elastic_quantum != 0 {
            0
        } else {
            memory_budget.get()
        })?;
        Ok(Self {
            bindings: Vec::new(),
            batch_rows: batch_rows
                .max(1)
                .min((memory_budget.get() / std::mem::size_of::<Binding>()).max(1)),
            payload_bytes: memory_budget.get(),
            used_payload_bytes: 0,
            reservation,
            elastic_quantum,
            elastic_closed,
        })
    }

    fn spare_slot_bytes_after_next_row(&self) -> usize {
        self.bindings
            .capacity()
            .saturating_sub(self.bindings.len().saturating_add(1))
            .saturating_mul(BINDING_SLOT_BYTES)
    }

    /// Must be called before allocating data for the next output row when the
    /// row's footprint is not yet known.
    pub fn reserve_before_allocation(&mut self) -> Result<()> {
        self.reserve_before_allocation_with_hint(None)
    }

    /// Must be called before allocating data for a next output row whose exact
    /// (or upper-bound) payload footprint is already known, so geometric slot
    /// growth never allocates spare slots that push row payloads plus spare
    /// capacity above `payload_bytes`.
    pub fn reserve_before_allocation_for_row(&mut self, next_row_bytes: usize) -> Result<()> {
        self.reserve_before_allocation_with_hint(Some(next_row_bytes))
    }

    fn reserve_before_allocation_with_hint(&mut self, next_row_bytes: Option<usize>) -> Result<()> {
        if self.elastic_quantum != 0
            && let Some(bytes) = next_row_bytes
        {
            return self.reserve_elastic_row(bytes);
        }
        if self
            .elastic_closed
            .as_ref()
            .is_some_and(|closed| closed.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(HawDBError::Execution(
                "elastic query memory owner is closed".into(),
            ));
        }
        if self.reservation.bytes() < self.payload_bytes {
            self.reservation
                .grow(self.payload_bytes - self.reservation.bytes())?;
        }
        let len = self.bindings.len();
        let next_len = len
            .checked_add(1)
            .ok_or_else(|| HawDBError::Execution("transform batch capacity overflow".into()))?;
        let slots = next_len
            .checked_mul(BINDING_SLOT_BYTES)
            .ok_or_else(|| HawDBError::Execution("transform batch capacity overflow".into()))?;
        if slots > self.payload_bytes {
            return Err(HawDBError::Execution(format!(
                "transform batch row storage uses {slots} bytes, exceeding batch_payload_bytes {}",
                self.payload_bytes
            )));
        }
        if len < self.bindings.capacity() {
            return Ok(());
        }
        let estimated_next_row = next_row_bytes.unwrap_or_else(|| {
            self.used_payload_bytes
                .checked_div(len)
                .unwrap_or(BINDING_SLOT_BYTES)
                .max(BINDING_SLOT_BYTES)
        });
        let used_after_next = self.used_payload_bytes.saturating_add(estimated_next_row);
        let desired_cap = target_binding_batch_capacity(
            len,
            self.batch_rows,
            used_after_next,
            self.payload_bytes,
        );
        self.bindings
            .reserve_exact(desired_cap.saturating_sub(len).max(1));
        Ok(())
    }

    fn reserve_elastic_row(&mut self, bytes: usize) -> Result<()> {
        let len = self.bindings.len();
        let next_len = len
            .checked_add(1)
            .ok_or_else(|| batch_row_budget_error(usize::MAX, self.payload_bytes))?;
        let used = self
            .used_payload_bytes
            .checked_add(bytes)
            .ok_or_else(|| batch_row_budget_error(usize::MAX, self.payload_bytes))?;
        let minimum_capacity = self.bindings.capacity().max(next_len);
        let required = |capacity: usize| {
            used.saturating_add(
                capacity
                    .saturating_sub(next_len)
                    .saturating_mul(BINDING_SLOT_BYTES),
            )
        };
        let minimum = required(minimum_capacity);
        if minimum > self.payload_bytes {
            return Err(batch_row_budget_error(minimum, self.payload_bytes));
        }
        let desired_capacity = if len == self.bindings.capacity() {
            target_binding_batch_capacity(len, self.batch_rows, used, self.payload_bytes)
                .max(next_len)
        } else {
            minimum_capacity
        };
        let required_capacity = required(desired_capacity);
        // Batch-local credit avoids a ledger lock for every small row. The
        // quantum is the same bounded credit already used by the query root.
        let quantum = self.elastic_quantum;
        let rounding_bound = required_capacity.saturating_add(quantum - 1);
        let rounded = if quantum.is_power_of_two() {
            rounding_bound & !(quantum - 1)
        } else {
            rounding_bound / quantum * quantum
        };
        let desired = rounded.max(required_capacity).min(self.payload_bytes);
        let held = self.reservation.bytes();
        // Geometric spare slots are optional. On refusal admit the exact next
        // row before allocating either slots or owned values.
        let capacity = if desired <= held {
            desired_capacity
        } else {
            if self
                .elastic_closed
                .as_ref()
                .is_some_and(|closed| closed.load(std::sync::atomic::Ordering::Acquire))
            {
                return Err(HawDBError::Execution(
                    "elastic query memory owner is closed".into(),
                ));
            }
            match self.reservation.grow(desired - held) {
                Ok(()) => desired_capacity,
                Err(error) if is_batch_memory_refusal(&error) && desired > minimum => {
                    if minimum > held {
                        self.reservation.grow(minimum - held)?;
                    }
                    minimum_capacity
                }
                Err(error) => return Err(error),
            }
        };
        if capacity > self.bindings.capacity() {
            self.bindings.reserve_exact(capacity - len);
        }
        Ok(())
    }

    /// Admit the complete row before cloning or constructing its owned values.
    /// A byte boundary completes the existing batch before allocating the next
    /// row, so downstream Stop prevents that row's payload copies.
    pub fn reserve_row_before_allocation(
        &mut self,
        bytes: usize,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if bytes > self.payload_bytes {
            return Err(batch_row_budget_error(bytes, self.payload_bytes));
        }
        if self.would_exceed_payload(bytes)
            && !self.bindings.is_empty()
            && self.emit(emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        if let Err(error) = self.reserve_before_allocation_for_row(bytes) {
            if self.elastic_quantum == 0
                || self.bindings.is_empty()
                || !is_batch_memory_refusal(&error)
            {
                return Err(error);
            }
            if self.emit(emit)? == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
            self.reserve_before_allocation_for_row(bytes)?;
        }
        Ok(BatchControl::Continue)
    }

    pub(crate) fn would_exceed_payload(&self, bytes: usize) -> bool {
        self.used_payload_bytes
            .saturating_add(bytes)
            .saturating_add(self.spare_slot_bytes_after_next_row())
            > self.payload_bytes
    }

    /// Pushes a row whose `binding_memory_bytes` the caller already computed
    /// for its admission, without walking the row again (#1615).
    pub(crate) fn push_admitted(&mut self, binding: Binding, bytes: usize) {
        debug_assert_eq!(binding_memory_bytes(&binding), bytes);
        debug_assert!(
            self.reservation.bytes()
                >= if self.elastic_quantum != 0 {
                    self.used_payload_bytes
                        .saturating_add(bytes)
                        .saturating_add(self.spare_slot_bytes_after_next_row())
                } else {
                    self.payload_bytes
                }
        );
        self.used_payload_bytes = self.used_payload_bytes.saturating_add(bytes);
        self.bindings.push(binding);
        let spare_slot_bytes = self
            .bindings
            .capacity()
            .saturating_sub(self.bindings.len())
            .saturating_mul(BINDING_SLOT_BYTES);
        debug_assert!(
            self.used_payload_bytes.saturating_add(spare_slot_bytes) <= self.payload_bytes
        );
    }

    pub fn push(&mut self, binding: Binding) {
        debug_assert!(
            self.reservation.bytes()
                >= if self.elastic_quantum != 0 {
                    self.used_payload_bytes
                        .saturating_add(binding_memory_bytes(&binding))
                        .saturating_add(self.spare_slot_bytes_after_next_row())
                } else {
                    self.payload_bytes
                }
        );
        self.used_payload_bytes = self
            .used_payload_bytes
            .saturating_add(binding_memory_bytes(&binding));
        self.bindings.push(binding);
        let spare_slot_bytes = self
            .bindings
            .capacity()
            .saturating_sub(self.bindings.len())
            .saturating_mul(BINDING_SLOT_BYTES);
        debug_assert!(
            self.used_payload_bytes.saturating_add(spare_slot_bytes) <= self.payload_bytes
        );
    }

    pub fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }

    pub fn len(&self) -> usize {
        self.bindings.len()
    }

    pub fn is_full(&self) -> bool {
        self.bindings.len() >= self.batch_rows || self.used_payload_bytes >= self.payload_bytes
    }

    pub fn emit(
        &mut self,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if self.bindings.is_empty() {
            return Ok(BatchControl::Continue);
        }
        self.reservation.reset();
        self.used_payload_bytes = 0;
        emit(std::mem::take(&mut self.bindings))
    }
}

impl AccountedBindingBatch {
    pub fn with_ledger(
        operator: &'static str,
        batch_rows: usize,
        memory_budget: NonZeroUsize,
        memory_ledger: &QueryMemoryLedger,
    ) -> Self {
        Self::with_account(
            operator,
            batch_rows,
            memory_budget,
            memory_ledger.account(
                QueryMemoryClass::PipelineBatch,
                format!("{operator} output batch"),
                memory_budget,
            ),
        )
    }

    pub fn with_account(
        operator: &'static str,
        batch_rows: usize,
        memory_budget: NonZeroUsize,
        account: QueryMemoryAccount,
    ) -> Self {
        Self {
            operator,
            bindings: Vec::new(),
            batch_rows: batch_rows.max(1),
            tracker: OperatorMemoryTracker::with_account(memory_budget, account),
            spare_slot_bytes: 0,
        }
    }

    fn consume_or_grow_slot(&mut self) {
        let used_row_bytes = self.tracker.used_bytes;
        consume_or_grow_binding_slot_for_tracker(
            &mut self.bindings,
            self.batch_rows,
            self.tracker.budget_bytes,
            used_row_bytes,
            &mut self.tracker,
            &mut self.spare_slot_bytes,
        );
    }

    pub(crate) fn transfer_from(
        &mut self,
        source: &mut OperatorMemoryTracker,
        source_bytes: usize,
        binding: Binding,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let target_bytes = binding_memory_bytes(&binding);
        self.transfer_sized_from(source, source_bytes, target_bytes, binding, emit)
    }

    /// Reuse a size computed from this owned, unchanged binding. Sorting already
    /// needs it to release the source charge; do not traverse nested values twice.
    pub(crate) fn transfer_sized_from(
        &mut self,
        source: &mut OperatorMemoryTracker,
        source_bytes: usize,
        target_bytes: usize,
        binding: Binding,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        debug_assert_eq!(target_bytes, binding_memory_bytes(&binding));
        self.check_row_size(target_bytes)?;
        let net_target_bytes = net_binding_row_bytes(target_bytes, self.spare_slot_bytes);
        if self.tracker.would_exceed(net_target_bytes)
            && !self.bindings.is_empty()
            && self.emit(emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        let net_target_bytes = net_binding_row_bytes(target_bytes, self.spare_slot_bytes);
        if let Err(error) = source.transfer_to(source_bytes, &mut self.tracker, net_target_bytes) {
            if is_batch_memory_refusal(&error) && !self.bindings.is_empty() {
                if self.emit(emit)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
                let net_target_bytes = net_binding_row_bytes(target_bytes, self.spare_slot_bytes);
                source
                    .transfer_to(source_bytes, &mut self.tracker, net_target_bytes)
                    .map_err(|error| HawDBError::or_stop(&error, || HawDBError::Execution(format!(
                        "{} output batch could not take ownership of a {target_bytes}-byte binding: {error}",
                        self.operator
                    ))))?;
            } else {
                return Err(HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!(
                    "{} output batch could not take ownership of a {target_bytes}-byte binding: {error}",
                    self.operator
                ))
                }));
            }
        }
        self.consume_or_grow_slot();
        self.bindings.push(binding);
        Ok(BatchControl::Continue)
    }

    pub fn push(
        &mut self,
        binding: Binding,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if self.reserve_row(binding_memory_bytes(&binding), emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        self.consume_or_grow_slot();
        self.bindings.push(binding);
        Ok(BatchControl::Continue)
    }

    pub(crate) fn push_cloned(
        &mut self,
        binding: &Binding,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if self.reserve_row(binding_memory_bytes(binding), emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        self.consume_or_grow_slot();
        self.bindings.push(binding.clone());
        Ok(BatchControl::Continue)
    }

    /// The caller previews the final row while values remain borrowed. Never
    /// invoke the ownership conversion before its complete output admission.
    pub(crate) fn push_generated(
        &mut self,
        bytes: usize,
        create: impl FnOnce() -> Binding,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if self.reserve_row(bytes, emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        let binding = create();
        debug_assert_eq!(binding_memory_bytes(&binding), bytes);
        self.consume_or_grow_slot();
        self.bindings.push(binding);
        Ok(BatchControl::Continue)
    }

    /// The caller previews the final row while values remain borrowed. Never
    /// invoke the ownership conversion before its complete output admission.
    /// When `accept` rejects the row or fails, the owned row is dropped and its
    /// reserved output bytes are released without consuming a batch slot.
    pub(crate) fn push_generated_if(
        &mut self,
        bytes: usize,
        create: impl FnOnce() -> Binding,
        accept: impl FnOnce(&Binding) -> Result<bool>,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<FilteredBatchControl> {
        self.check_row_size(bytes)?;
        let net_bytes = net_binding_row_bytes(bytes, self.spare_slot_bytes);
        if self.tracker.would_exceed(net_bytes)
            && !self.bindings.is_empty()
            && self.emit(emit)? == BatchControl::Stop
        {
            return Ok(FilteredBatchControl::Stop);
        }
        let net_bytes = net_binding_row_bytes(bytes, self.spare_slot_bytes);
        if let Err(error) = self.tracker.try_charge(net_bytes) {
            if is_batch_memory_refusal(&error) && !self.bindings.is_empty() {
                if self.emit(emit)? == BatchControl::Stop {
                    return Ok(FilteredBatchControl::Stop);
                }
                let net_bytes = net_binding_row_bytes(bytes, self.spare_slot_bytes);
                self.tracker.try_charge(net_bytes)?;
            } else {
                return Err(error);
            }
        }
        let binding = create();
        debug_assert_eq!(binding_memory_bytes(&binding), bytes);
        match accept(&binding) {
            Ok(true) => {
                self.consume_or_grow_slot();
                self.bindings.push(binding);
                Ok(FilteredBatchControl::Accepted)
            }
            Ok(false) => {
                drop(binding);
                self.tracker.release(net_bytes);
                Ok(FilteredBatchControl::Rejected)
            }
            Err(error) => {
                drop(binding);
                self.tracker.release(net_bytes);
                Err(error)
            }
        }
    }

    pub(crate) fn would_exceed_payload(&self, bytes: usize) -> bool {
        self.tracker
            .would_exceed(net_binding_row_bytes(bytes, self.spare_slot_bytes))
    }

    fn reserve_row(
        &mut self,
        bytes: usize,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        self.check_row_size(bytes)?;
        let net_bytes = net_binding_row_bytes(bytes, self.spare_slot_bytes);
        if self.tracker.would_exceed(net_bytes)
            && !self.bindings.is_empty()
            && self.emit(emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        let net_bytes = net_binding_row_bytes(bytes, self.spare_slot_bytes);
        if let Err(error) = self.tracker.try_charge(net_bytes) {
            if is_batch_memory_refusal(&error) && !self.bindings.is_empty() {
                if self.emit(emit)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
                let net_bytes = net_binding_row_bytes(bytes, self.spare_slot_bytes);
                self.tracker.try_charge(net_bytes)?;
            } else {
                return Err(error);
            }
        }
        Ok(BatchControl::Continue)
    }

    pub(crate) fn check_row_size(&self, bytes: usize) -> Result<()> {
        if bytes > self.tracker.budget_bytes {
            return Err(batch_row_budget_error(bytes, self.tracker.budget_bytes));
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.bindings.is_empty()
    }

    pub fn len(&self) -> usize {
        self.bindings.len()
    }

    pub fn is_full(&self) -> bool {
        self.bindings.len() == self.batch_rows
    }

    pub fn emit(
        &mut self,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if self.bindings.is_empty() {
            return Ok(BatchControl::Continue);
        }
        self.tracker.reset();
        self.spare_slot_bytes = 0;
        emit(std::mem::take(&mut self.bindings))
    }
}

pub struct AccountedBindingSet {
    bindings: Vec<Binding>,
    tracker: OperatorMemoryTracker,
}

impl AccountedBindingSet {
    pub(crate) fn new(bindings: Vec<Binding>, tracker: OperatorMemoryTracker) -> Self {
        debug_assert_eq!(
            tracker.used_bytes,
            bindings.iter().fold(0usize, |bytes, binding| {
                bytes.saturating_add(binding_memory_bytes(binding))
            })
        );
        Self { bindings, tracker }
    }

    pub fn emit_batches(
        self,
        batch_rows: usize,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let Self {
            bindings,
            mut tracker,
        } = self;
        emit_owned_binding_batches(bindings, batch_rows, &mut |batch| {
            let bytes = batch.iter().fold(0usize, |bytes, binding| {
                bytes.saturating_add(binding_memory_bytes(binding))
            });
            tracker.release(bytes);
            emit(batch)
        })
    }
}

pub fn runtime_checkpoint(task_context: Option<&RuntimeTaskContext>) -> Result<()> {
    match task_context {
        Some(task_context) => task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped),
        None => Ok(()),
    }
}

/// Emission consumes already-owned rows. Reuse their allocation for a short
/// result, and stage only actual rows for larger results; configured capacity
/// must not amplify an admitted producer's retained allocation.
pub fn emit_owned_binding_batches(
    bindings: Vec<Binding>,
    batch_rows: usize,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    if bindings.is_empty() {
        return Ok(BatchControl::Continue);
    }
    if bindings.len() <= batch_rows.max(1) {
        return emit(bindings);
    }
    emit_binding_iterator(bindings, batch_rows, emit)
}

pub fn emit_binding_iterator(
    bindings: impl IntoIterator<Item = Binding>,
    batch_rows: usize,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut bindings = bindings.into_iter();
    let batch_rows = batch_rows.max(1);
    while let Some(first) = bindings.next() {
        // A lower bound can never reserve more slots than actual remaining
        // input. Allocate the next batch only after the previous emit returns.
        let capacity = batch_rows.min(bindings.size_hint().0.saturating_add(1));
        let mut batch = Vec::with_capacity(capacity);
        batch.push(first);
        batch.extend(bindings.by_ref().take(batch_rows - 1));
        if emit(batch)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
    }
    Ok(BatchControl::Continue)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{QueryMemoryClass, QueryMemoryLedger};
    use std::collections::BTreeMap;
    use std::num::NonZeroUsize;

    fn binding(value: i64) -> Binding {
        Binding {
            values: BTreeMap::from([("value".to_string(), hawdb_core::Value::Int(value))]),
            nodes: BTreeMap::new().into(),
            relationships: BTreeMap::new().into(),
        }
    }

    #[test]
    fn iterator_emits_bounded_batches_and_honors_stop() {
        let mut sizes = Vec::new();
        let control =
            emit_binding_iterator([binding(1), binding(2), binding(3)], 2, &mut |batch| {
                sizes.push(batch.len());
                Ok(BatchControl::Stop)
            })
            .unwrap();

        assert_eq!(control, BatchControl::Stop);
        assert_eq!(sizes, vec![2]);
    }

    #[test]
    fn accounted_set_releases_remaining_rows_after_consumer_stop() {
        let bindings = vec![binding(1), binding(2), binding(3)];
        let budget = NonZeroUsize::new(4096).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let mut tracker = OperatorMemoryTracker::with_account(
            budget,
            ledger.account(QueryMemoryClass::BlockingState, "test rows", budget),
        );
        for binding in &bindings {
            tracker.try_charge(binding_memory_bytes(binding)).unwrap();
        }
        let accounted = AccountedBindingSet::new(bindings, tracker);

        let control = accounted
            .emit_batches(2, &mut |_| Ok(BatchControl::Stop))
            .unwrap();

        assert_eq!(control, BatchControl::Stop);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn accounted_set_capacity_never_amplifies_configured_rows() {
        let budget = NonZeroUsize::new(4096).unwrap();
        for (rows, batch_rows, terminal) in
            [(1, 8192, 0), (3, 2, 0), (3, 2, 1), (3, 2, 2), (0, 8192, 0)]
        {
            let ledger = QueryMemoryLedger::new(budget);
            let bindings = (0..rows).map(binding).collect::<Vec<_>>();
            let mut tracker = OperatorMemoryTracker::with_account(
                budget,
                ledger.account(QueryMemoryClass::BlockingState, "source", budget),
            );
            for row in &bindings {
                tracker.try_charge(binding_memory_bytes(row)).unwrap();
            }
            let mut emitted = 0;
            let result = AccountedBindingSet::new(bindings, tracker).emit_batches(
                batch_rows,
                &mut |batch| {
                    let slots = batch
                        .capacity()
                        .checked_mul(std::mem::size_of::<Binding>())
                        .unwrap();
                    assert!(
                        slots <= budget.get(),
                        "owned-set capacity {slots} exceeds admitted root {}",
                        budget
                    );
                    emitted += batch.len();
                    match terminal {
                        1 => Ok(BatchControl::Stop),
                        2 => Err(HawDBError::Execution("set consumer refused".into())),
                        _ => Ok(BatchControl::Continue),
                    }
                },
            );
            match terminal {
                1 => assert_eq!(result.unwrap(), BatchControl::Stop),
                2 => assert!(result.is_err()),
                _ => assert_eq!(result.unwrap(), BatchControl::Continue),
            }
            assert_eq!(
                emitted,
                if terminal == 0 {
                    rows as usize
                } else {
                    (rows as usize).min(batch_rows)
                }
            );
            assert_eq!(ledger.snapshot().used_bytes, 0);
            assert!(ledger.snapshot().peak_bytes <= budget.get());
        }
    }

    #[test]
    fn accounted_batch_flushes_before_a_byte_budget_overflow() {
        let first = binding(1);
        let second = binding(2);
        let row_bytes = binding_memory_bytes(&first);
        let root_budget = NonZeroUsize::new(row_bytes.saturating_mul(3)).unwrap();
        let output_budget = NonZeroUsize::new(row_bytes.saturating_add(1)).unwrap();
        let ledger = QueryMemoryLedger::new(root_budget);
        let mut source = OperatorMemoryTracker::with_account(
            root_budget,
            ledger.account(QueryMemoryClass::BlockingState, "source", root_budget),
        );
        let mut output = AccountedBindingBatch::with_ledger("test", 8, output_budget, &ledger);
        let mut batch_sizes = Vec::new();
        let mut emit = |batch: BindingBatch| {
            batch_sizes.push(batch.len());
            Ok(BatchControl::Continue)
        };

        source.try_charge(row_bytes).unwrap();
        assert_eq!(
            output
                .transfer_from(&mut source, row_bytes, first, &mut emit)
                .unwrap(),
            BatchControl::Continue
        );
        source.try_charge(row_bytes).unwrap();
        assert_eq!(
            output
                .transfer_from(&mut source, row_bytes, second, &mut emit)
                .unwrap(),
            BatchControl::Continue
        );
        output.emit(&mut emit).unwrap();

        assert_eq!(batch_sizes, vec![1, 1]);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn transform_builder_reserves_before_output_allocation_and_releases_on_emit() {
        let budget = NonZeroUsize::new(4096).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let mut builder = TransformBatchBuilder::new("project", 2, budget, &ledger).unwrap();

        assert_eq!(ledger.snapshot().used_bytes, 4096);
        assert_eq!(builder.bindings.capacity(), 0);
        builder.reserve_before_allocation().unwrap();
        assert_eq!(builder.bindings.capacity(), 1);
        builder.push(binding(1));
        let control = builder
            .emit(&mut |batch| {
                assert_eq!(batch.len(), 1);
                assert_eq!(ledger.snapshot().used_bytes, 0);
                Ok(BatchControl::Continue)
            })
            .unwrap();

        assert_eq!(control, BatchControl::Continue);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn elastic_transform_batches_preserve_rows_under_a_smaller_query_cap() {
        use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
        use std::num::NonZeroU64;
        let row_bytes = binding_memory_bytes(&binding(0));
        let hard = row_bytes * 2;
        for quantum in [1, 16, 17, hard] {
            let n = |v| NonZeroU64::new(v).unwrap();
            let pool = ElasticMemoryPool::new(
                n(hard as u64),
                n(quantum as u64),
                NonZeroUsize::new(1).unwrap(),
            )
            .unwrap();
            let owner = pool
                .request(ElasticMemoryPolicy::new(n(1), n(1), n(hard as u64)).unwrap())
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap();
            let task = owner
                .bind_task_context(hawdb_core::RuntimeTaskContext::default())
                .unwrap();
            let ledger =
                QueryMemoryLedger::for_query(&ExecutionMemoryConfig::default(), Some(&task))
                    .unwrap();
            let budget = NonZeroUsize::new(hard * 16).unwrap();
            let mut builder = TransformBatchBuilder::new("elastic", 256, budget, &ledger).unwrap();
            assert_eq!(ledger.snapshot().used_bytes, 0);
            let mut received = Vec::new();
            for value in 0..33 {
                let row = binding(value);
                let bytes = binding_memory_bytes(&row);
                assert_eq!(
                    builder
                        .reserve_row_before_allocation(bytes, &mut |rows| {
                            received.extend(rows);
                            Ok(BatchControl::Continue)
                        })
                        .unwrap(),
                    BatchControl::Continue
                );
                builder.push_admitted(row, bytes);
                let live = builder.used_payload_bytes
                    + (builder.bindings.capacity() - builder.len()) * BINDING_SLOT_BYTES;
                assert!(ledger.snapshot().used_bytes >= live);
                assert!(pool.snapshot().granted_bytes <= hard as u64);
            }
            builder
                .emit(&mut |rows| {
                    received.extend(rows);
                    Ok(BatchControl::Continue)
                })
                .unwrap();
            assert_eq!(received, (0..33).map(binding).collect::<Vec<_>>());
            assert_eq!(ledger.snapshot().used_bytes, 0);
            // Unknown sizes retain preflight refusal; a wide row cannot evade the
            // query hard cap just because the batch configuration is larger.
            assert!(builder.reserve_before_allocation().is_err());
            assert!(builder.reserve_before_allocation_for_row(hard + 1).is_err());
            assert_eq!(ledger.snapshot().used_bytes, 0);
            assert_eq!(builder.bindings.capacity(), 0);
            builder
                .reserve_before_allocation_for_row(row_bytes)
                .unwrap();
            builder.push_admitted(binding(0), row_bytes);
            let held = ledger.snapshot().used_bytes;
            drop(owner);
            assert!(builder
                .reserve_before_allocation_for_row(row_bytes)
                .unwrap_err()
                .to_string()
                .contains("owner is closed"));
            assert_eq!(ledger.snapshot().used_bytes, held);
            drop((builder, ledger, task));
            assert_eq!(pool.snapshot().granted_bytes, 0);
        }
    }

    #[test]
    fn elastic_transform_refill_honors_consumer_stop_and_error() {
        use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
        use std::num::NonZeroU64;
        for fail in [false, true] {
            let bytes = binding_memory_bytes(&binding(0));
            let n = |v| NonZeroU64::new(v).unwrap();
            let pool = ElasticMemoryPool::new(n(bytes as u64), n(1), NonZeroUsize::new(1).unwrap())
                .unwrap();
            let owner = pool
                .request(ElasticMemoryPolicy::new(n(1), n(1), n(bytes as u64)).unwrap())
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap();
            let task = owner
                .bind_task_context(hawdb_core::RuntimeTaskContext::default())
                .unwrap();
            let ledger =
                QueryMemoryLedger::for_query(&ExecutionMemoryConfig::default(), Some(&task))
                    .unwrap();
            let mut builder = TransformBatchBuilder::new(
                "elastic_stop",
                16,
                NonZeroUsize::new(bytes * 16).unwrap(),
                &ledger,
            )
            .unwrap();
            builder.reserve_before_allocation_for_row(bytes).unwrap();
            builder.push_admitted(binding(0), bytes);
            let mut emitted = 0;
            let outcome = builder.reserve_row_before_allocation(bytes, &mut |rows| {
                assert_eq!(rows, vec![binding(0)]);
                emitted += 1;
                if fail {
                    Err(HawDBError::Execution("consumer failure".into()))
                } else {
                    Ok(BatchControl::Stop)
                }
            });
            if fail {
                assert!(outcome
                    .unwrap_err()
                    .to_string()
                    .contains("consumer failure"));
            } else {
                assert_eq!(outcome.unwrap(), BatchControl::Stop);
            }
            assert_eq!(emitted, 1);
            assert_eq!(ledger.snapshot().used_bytes, 0);
            assert_eq!(builder.bindings.capacity(), 0);
            drop((builder, ledger, task, owner));
            assert_eq!(pool.snapshot().granted_bytes, 0);
        }
    }

    #[test]
    fn transform_builder_fails_before_any_output_allocation_when_root_is_too_small() {
        let root_budget = NonZeroUsize::new(1024).unwrap();
        let output_budget = NonZeroUsize::new(2048).unwrap();
        let ledger = QueryMemoryLedger::new(root_budget);

        let error = TransformBatchBuilder::new("project", 1, output_budget, &ledger)
            .err()
            .expect("undersized root budget must reject before output allocation");

        assert!(error.to_string().contains("query memory ledger would use"));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn accounted_batch_grows_geometrically_with_exact_spare_slot_accounting() {
        for (batch_rows, max_growths) in [(256usize, 6usize), (1024, 8)] {
            let budget = NonZeroUsize::new(16 * 1024 * 1024).unwrap();
            let ledger = QueryMemoryLedger::new(budget);
            let mut batch = AccountedBindingBatch::with_ledger("scan", batch_rows, budget, &ledger);
            let mut growths = 0usize;
            let mut last_cap = 0usize;
            let mut row_bytes_sum = 0usize;
            let mut emitted_rows = 0usize;
            let mut emit = |rows: BindingBatch| {
                emitted_rows += rows.len();
                Ok(BatchControl::Continue)
            };

            for idx in 0..batch_rows {
                let row = binding(idx as i64);
                let row_bytes = binding_memory_bytes(&row);
                assert_eq!(batch.push(row, &mut emit).unwrap(), BatchControl::Continue);
                row_bytes_sum += row_bytes;
                let cap = batch.bindings.capacity();
                if cap != last_cap {
                    growths += 1;
                    last_cap = cap;
                }
                let expected_spare = (cap - batch.len()) * BINDING_SLOT_BYTES;
                assert_eq!(batch.spare_slot_bytes, expected_spare);
                assert_eq!(batch.tracker.used_bytes, row_bytes_sum + expected_spare);
                assert!(cap * BINDING_SLOT_BYTES <= batch.tracker.used_bytes);
                assert!(cap <= batch_rows);
            }

            assert!(
                growths <= max_growths,
                "expected at most {max_growths} capacity growths for {batch_rows} rows, got {growths}"
            );
            assert_eq!(batch.bindings.capacity(), batch_rows);
            assert_eq!(batch.spare_slot_bytes, 0);
            assert_eq!(batch.tracker.used_bytes, row_bytes_sum);
            assert_eq!(batch.emit(&mut emit).unwrap(), BatchControl::Continue);
            assert_eq!(emitted_rows, batch_rows);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }

    #[test]
    fn transform_builder_grows_geometrically_within_payload_budget() {
        for (batch_rows, max_growths) in [(256usize, 6usize), (1024, 8)] {
            let sample_bytes = binding_memory_bytes(&binding(0));
            let budget = NonZeroUsize::new(sample_bytes * batch_rows).unwrap();
            let ledger = QueryMemoryLedger::new(budget);
            let mut builder =
                TransformBatchBuilder::new("project", batch_rows, budget, &ledger).unwrap();
            let mut growths = 0usize;
            let mut last_cap = 0usize;
            let mut emitted_batches = 0usize;
            let mut emitted_rows = 0usize;
            let mut emit = |rows: BindingBatch| {
                emitted_batches += 1;
                emitted_rows += rows.len();
                Ok(BatchControl::Continue)
            };

            for idx in 0..batch_rows {
                let row = binding(idx as i64);
                let bytes = binding_memory_bytes(&row);
                assert_eq!(
                    builder
                        .reserve_row_before_allocation(bytes, &mut emit)
                        .unwrap(),
                    BatchControl::Continue
                );
                let cap = builder.bindings.capacity();
                if cap != last_cap {
                    growths += 1;
                    last_cap = cap;
                }
                builder.push_admitted(row, bytes);
                let live_bytes = builder.used_payload_bytes
                    + (builder.bindings.capacity() - builder.len()) * BINDING_SLOT_BYTES;
                assert!(
                    live_bytes <= budget.get(),
                    "transform builder live bytes {live_bytes} exceeded budget {}",
                    budget.get()
                );
            }

            assert!(
                growths <= max_growths,
                "expected at most {max_growths} capacity growths for {batch_rows} rows, got {growths}"
            );
            assert_eq!(builder.bindings.capacity(), batch_rows);
            assert_eq!(builder.len(), batch_rows);
            assert_eq!(builder.emit(&mut emit).unwrap(), BatchControl::Continue);
            assert_eq!(emitted_batches, 1);
            assert_eq!(emitted_rows, batch_rows);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }

    #[test]
    fn single_row_batches_allocate_no_spare_slots() {
        let row = binding(42);
        let row_bytes = binding_memory_bytes(&row);
        let budget = NonZeroUsize::new(64 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let mut batch = AccountedBindingBatch::with_ledger("limit1", 8192, budget, &ledger);
        let mut emitted = Vec::new();
        batch
            .push(row.clone(), &mut |rows| {
                emitted.push(rows);
                Ok(BatchControl::Continue)
            })
            .unwrap();
        assert_eq!(batch.bindings.capacity(), 1);
        assert_eq!(batch.spare_slot_bytes, 0);
        assert_eq!(batch.tracker.used_bytes, row_bytes);
        assert_eq!(ledger.snapshot().used_bytes, row_bytes);
        batch
            .emit(&mut |rows| {
                assert_eq!(rows.capacity(), 1);
                emitted.push(rows);
                Ok(BatchControl::Continue)
            })
            .unwrap();
        assert_eq!(emitted.len(), 1);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let exact_budget = NonZeroUsize::new(row_bytes).unwrap();
        let exact_ledger = QueryMemoryLedger::new(exact_budget);
        let mut exact_batch =
            AccountedBindingBatch::with_ledger("exact", 256, exact_budget, &exact_ledger);
        exact_batch
            .push(row.clone(), &mut |_| Ok(BatchControl::Continue))
            .unwrap();
        assert_eq!(exact_batch.bindings.capacity(), 1);
        exact_batch
            .emit(&mut |rows| {
                assert_eq!(rows.len(), 1);
                Ok(BatchControl::Continue)
            })
            .unwrap();
        assert_eq!(exact_ledger.snapshot().used_bytes, 0);

        let mut exact_builder =
            TransformBatchBuilder::new("exact_transform", 256, exact_budget, &exact_ledger)
                .unwrap();
        exact_builder
            .reserve_row_before_allocation(row_bytes, &mut |_| Ok(BatchControl::Continue))
            .unwrap();
        exact_builder.push_admitted(row, row_bytes);
        assert_eq!(exact_builder.bindings.capacity(), 1);
        exact_builder
            .emit(&mut |rows| {
                assert_eq!(rows.len(), 1);
                Ok(BatchControl::Continue)
            })
            .unwrap();
        assert_eq!(exact_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn tight_multi_row_budget_avoids_premature_flush_and_preserves_source_headroom() {
        let row_bytes = binding_memory_bytes(&binding(0));
        let five_row_budget = NonZeroUsize::new(row_bytes * 5).unwrap();
        let root_budget = NonZeroUsize::new(row_bytes * 16).unwrap();
        let ledger = QueryMemoryLedger::new(root_budget);
        let mut batch = AccountedBindingBatch::with_ledger("tight5", 256, five_row_budget, &ledger);
        let mut batch_sizes = Vec::new();
        let mut emit = |rows: BindingBatch| {
            batch_sizes.push(rows.len());
            Ok(BatchControl::Continue)
        };

        for idx in 0..5 {
            batch.push(binding(idx), &mut emit).unwrap();
        }
        assert_eq!(batch.bindings.capacity(), 5);
        assert_eq!(batch.len(), 5);
        batch.emit(&mut emit).unwrap();
        assert_eq!(batch_sizes, vec![5]);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Tight shared root leaving exactly 1 row of room for an upstream
        // source must not steal that room for output spare slots.
        let tight_root = NonZeroUsize::new(row_bytes * 3).unwrap();
        let tight_ledger = QueryMemoryLedger::new(tight_root);
        let mut source = OperatorMemoryTracker::with_account(
            tight_root,
            tight_ledger.account(QueryMemoryClass::BlockingState, "source", tight_root),
        );
        let mut output = AccountedBindingBatch::with_ledger("out", 256, tight_root, &tight_ledger);
        for idx in 0..3 {
            source.try_charge(row_bytes).unwrap();
            output
                .transfer_from(&mut source, row_bytes, binding(idx), &mut |_| {
                    Ok(BatchControl::Continue)
                })
                .unwrap();
        }
        assert_eq!(output.len(), 3);
        output.emit(&mut |_| Ok(BatchControl::Continue)).unwrap();
        assert_eq!(tight_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn variable_row_sizes_flush_cleanly_across_spare_slots() {
        let small = binding(1);
        let small_bytes = binding_memory_bytes(&small);
        let large = Binding::scalar("payload", hawdb_core::Value::String("x".repeat(400)));
        let large_bytes = binding_memory_bytes(&large);
        let budget = NonZeroUsize::new(small_bytes * 2 + large_bytes).unwrap();
        let root = NonZeroUsize::new(budget.get() * 4).unwrap();

        let ledger = QueryMemoryLedger::new(root);
        let mut accounted = AccountedBindingBatch::with_ledger("mixed", 64, budget, &ledger);
        let mut received = Vec::new();
        let mut emit = |rows: BindingBatch| {
            received.extend(rows);
            Ok(BatchControl::Continue)
        };
        accounted.push_cloned(&small, &mut emit).unwrap();
        accounted.push_cloned(&small, &mut emit).unwrap();
        assert!(accounted.bindings.capacity() > 2);
        accounted
            .push_generated(large_bytes, || large.clone(), &mut emit)
            .unwrap();
        assert!(accounted.tracker.used_bytes <= budget.get());
        accounted.emit(&mut emit).unwrap();
        assert_eq!(received, vec![small.clone(), small.clone(), large.clone()]);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let mut builder = TransformBatchBuilder::new("mixed_tx", 64, budget, &ledger).unwrap();
        let mut tx_received = Vec::new();
        let mut tx_emit = |rows: BindingBatch| {
            tx_received.extend(rows);
            Ok(BatchControl::Continue)
        };
        for row in [small.clone(), small.clone(), large.clone()] {
            let bytes = binding_memory_bytes(&row);
            builder
                .reserve_row_before_allocation(bytes, &mut tx_emit)
                .unwrap();
            builder.push_admitted(row, bytes);
            let live_bytes = builder.used_payload_bytes
                + (builder.bindings.capacity() - builder.len()) * BINDING_SLOT_BYTES;
            assert!(live_bytes <= budget.get());
        }
        builder.emit(&mut tx_emit).unwrap();
        assert_eq!(tx_received, vec![small, binding(1), large]);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn lease_and_prepaid_growth_helpers_bound_reallocs_and_charge_slots() {
        let budget = NonZeroUsize::new(16 * 1024 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::PipelineBatch, "lease batch", budget);
        let mut lease = account.reserve(0).unwrap();
        let mut output = Vec::new();
        let mut output_bytes = 0usize;
        let mut spare_slot_bytes = 0usize;
        let mut growths = 0usize;
        let mut last_cap = 0usize;

        for idx in 0..256 {
            let row = binding(idx);
            let bytes = binding_memory_bytes(&row);
            let net_bytes = net_binding_row_bytes(bytes, spare_slot_bytes);
            lease.grow(net_bytes).unwrap();
            output_bytes += net_bytes;
            consume_or_grow_binding_slot_for_lease(
                &mut output,
                256,
                budget.get(),
                &mut output_bytes,
                &mut lease,
                &mut spare_slot_bytes,
            );
            output.push(row);
            if output.capacity() != last_cap {
                growths += 1;
                last_cap = output.capacity();
            }
            assert_eq!(lease.bytes(), output_bytes);
            assert!(output.capacity() * BINDING_SLOT_BYTES <= lease.bytes());
        }
        assert!(growths <= 6, "expected <= 6 growths, got {growths}");
        assert_eq!(output.capacity(), 256);
        assert_eq!(spare_slot_bytes, 0);
        lease.reset();
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let prepaid_budget = binding_memory_bytes(&binding(0)) * 256;
        let mut prepaid = Vec::new();
        let mut prepaid_bytes = 0usize;
        let mut prepaid_growths = 0usize;
        let mut prepaid_cap = 0usize;
        for idx in 0..256 {
            let row = binding(idx);
            prepaid_bytes += binding_memory_bytes(&row);
            grow_binding_batch_prepaid(&mut prepaid, 256, prepaid_bytes, prepaid_budget);
            prepaid.push(row);
            if prepaid.capacity() != prepaid_cap {
                prepaid_growths += 1;
                prepaid_cap = prepaid.capacity();
            }
            assert!(prepaid.capacity() * BINDING_SLOT_BYTES <= prepaid_budget);
        }
        assert!(
            prepaid_growths <= 6,
            "expected <= 6 prepaid growths, got {prepaid_growths}"
        );
        assert_eq!(prepaid.capacity(), 256);
    }

    #[test]
    fn transform_batch_builder_variable_size_large_final_row_respects_budget_including_spare_slots()
    {
        let small = binding(1);
        let small_bytes = binding_memory_bytes(&small);
        let large = Binding::values(BTreeMap::from([(
            "payload".into(),
            hawdb_core::Value::String("x".repeat(4096)),
        )]));
        let large_bytes = binding_memory_bytes(&large);
        let budget = NonZeroUsize::new(small_bytes + large_bytes).unwrap();
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(budget.get() * 4).unwrap());
        let mut builder = TransformBatchBuilder::new("test", 32, budget, &ledger).unwrap();

        // First row fills the initial 1-slot capacity.
        assert!(!builder.would_exceed_payload(small_bytes));
        builder
            .reserve_before_allocation_for_row(small_bytes)
            .unwrap();
        builder.push(small);
        assert_eq!(builder.bindings.len(), 1);
        assert_eq!(builder.bindings.capacity(), 1);

        // Second row fills the exact remaining payload budget; knowing its size
        // prevents average-based geometric growth from allocating spare slots.
        assert!(!builder.would_exceed_payload(large_bytes));
        builder
            .reserve_before_allocation_for_row(large_bytes)
            .unwrap();
        builder.push(large);
        let spare_bytes = (builder.bindings.capacity() - builder.bindings.len())
            .saturating_mul(BINDING_SLOT_BYTES);
        assert_eq!(spare_bytes, 0);
        assert!(builder.used_payload_bytes + spare_bytes <= budget.get());
        assert_eq!(builder.bindings.capacity(), 2);

        let mut emitted = Vec::new();
        let control = builder
            .emit(&mut |batch| {
                let footprint = batch.iter().map(binding_memory_bytes).sum::<usize>()
                    + (batch.capacity() - batch.len()) * BINDING_SLOT_BYTES;
                assert!(footprint <= budget.get());
                emitted.push(batch);
                Ok(BatchControl::Stop)
            })
            .unwrap();
        assert_eq!(control, BatchControl::Stop);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].len(), 2);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}
