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

//! Internal memory and spill-budget primitives shared by physical operators.

use crate::binding::{binding_memory_bytes, Binding};
use crate::spill::{SpillPool, SpillRun, SpillWriteReservation, SpillWriter};
use crate::{
    ExecutionMemoryConfig, QueryMemoryAccount, QueryMemoryClass, QueryMemoryLease,
    QueryMemoryLedger,
};
use hawdb_core::{
    HawDBError, ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope, Result,
};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const MEMORY_TARGET_SAMPLE_INTERVAL: u8 = 64;

pub struct OperatorMemoryTracker {
    pub budget_bytes: usize,
    pub used_bytes: usize,
    pub peak_bytes: usize,
    lease: Option<QueryMemoryLease>,
    budget_option: hawdb_core::ResourceBudgetOption,
    soft_target_bytes: usize,
    target_checks_remaining: u8,
}

impl OperatorMemoryTracker {
    pub fn new(budget_bytes: NonZeroUsize) -> Self {
        Self {
            budget_bytes: budget_bytes.get(),
            used_bytes: 0,
            peak_bytes: 0,
            lease: None,
            budget_option: hawdb_core::ResourceBudgetOption::OperatorMemoryTrackerNewBudgetBytes,
            soft_target_bytes: budget_bytes.get(),
            target_checks_remaining: 0,
        }
    }

    pub fn with_account(budget_bytes: NonZeroUsize, account: QueryMemoryAccount) -> Self {
        Self {
            budget_bytes: budget_bytes.get(),
            used_bytes: 0,
            peak_bytes: 0,
            lease: Some(
                account
                    .reserve(0)
                    .expect("zero-byte query memory reservation cannot fail"),
            ),
            budget_option:
                hawdb_core::ResourceBudgetOption::OperatorMemoryTrackerWithAccountBudgetBytes,
            soft_target_bytes: budget_bytes.get(),
            target_checks_remaining: 0,
        }
    }

    pub(crate) fn with_blocking_account(
        budget_bytes: NonZeroUsize,
        account: QueryMemoryAccount,
    ) -> Self {
        Self {
            budget_option:
                hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
            ..Self::with_account(budget_bytes, account)
        }
    }

    pub(crate) fn limit_error(
        &self,
        requested: usize,
        used: usize,
        budget: usize,
        message: String,
    ) -> HawDBError {
        if let Some(lease) = &self.lease {
            return lease.operator_budget_error(
                requested,
                used,
                budget,
                self.budget_option,
                message,
            );
        }
        HawDBError::from(ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Operator,
            owner: "OperatorMemoryTracker".to_string(),
            memory_class: None,
            requested: requested as u64,
            used: used as u64,
            budget: budget as u64,
            budget_option: self.budget_option,
            message,
            retryable: false,
        })
    }

    pub(crate) fn state_error(&self, requested: usize, message: String) -> HawDBError {
        self.limit_error(requested, self.used_bytes, self.budget_bytes, message)
    }

    /// Preserve legacy fixed-mode errors for operators that predate typed limits.
    pub(crate) fn blocking_limit_error(&self, requested: usize, message: String) -> HawDBError {
        if let Some(lease) = &self.lease
            && lease.has_elastic_owner()
        {
            return lease.operator_budget_error(
                requested,
                self.used_bytes,
                self.budget_bytes,
                hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
                message,
            );
        }
        HawDBError::Execution(message)
    }

    pub fn would_exceed(&self, bytes: usize) -> bool {
        self.used_bytes
            .checked_add(bytes)
            .is_none_or(|total| total > self.budget_bytes)
    }

    /// Soft pressure only requests a spill at a caller-owned safe point. Keep
    /// two incoming rows and IO progress room; never spill an empty work area.
    /// Sample shared host feedback once per 64 checks, including checks without
    /// growth (join probes). Hard limits still apply to every allocation.
    #[doc(hidden)]
    pub fn should_spill(
        &mut self,
        bytes: usize,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> bool {
        if self.would_exceed(bytes) {
            return true;
        }
        let Some(task) = task else {
            return false;
        };
        if self.target_checks_remaining == 0 {
            task.reclaim_unused_memory();
            self.soft_target_bytes = task.working_memory_target(self.budget_bytes as u64) as usize;
            self.target_checks_remaining = MEMORY_TARGET_SAMPLE_INTERVAL;
        }
        self.target_checks_remaining -= 1;
        let floor = bytes
            .saturating_mul(2)
            .saturating_add(crate::spill::SPILL_IO_BUFFER_BYTES * 2)
            .min(self.budget_bytes);
        self.used_bytes > 0
            && self.used_bytes.saturating_add(bytes) > self.soft_target_bytes.max(floor)
    }

    fn ensure_charge_fits(&self, bytes: usize, context: &str) -> Result<()> {
        if !self.would_exceed(bytes) {
            return Ok(());
        }
        let message = match self.used_bytes.checked_add(bytes) {
            Some(total) => format!(
                "{context} would use {total} bytes, exceeding its {}-byte budget",
                self.budget_bytes
            ),
            None => format!(
                "{context} byte accounting overflow while adding {bytes} bytes to {} bytes",
                self.used_bytes
            ),
        };
        Err(self.state_error(bytes, message))
    }

    pub fn try_charge(&mut self, bytes: usize) -> Result<()> {
        self.ensure_charge_fits(bytes, "operator state")?;
        if let Some(lease) = self.lease.as_mut() {
            lease.grow(bytes)?;
        }
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        self.peak_bytes = self.peak_bytes.max(self.used_bytes);
        Ok(())
    }

    #[inline]
    pub(crate) fn cached_checks_remaining(&self) -> usize {
        usize::from(self.target_checks_remaining)
    }

    /// Only combine rows inside a sampled pressure window. A miss leaves
    /// both the sampling cadence and the ordinary per-row spill path intact.
    pub(crate) fn try_charge_cached_rows(&mut self, rows: usize, bytes: usize) -> bool {
        if rows > usize::from(self.target_checks_remaining)
            || self.would_exceed(bytes)
            || self.used_bytes + bytes > self.soft_target_bytes
            || !self
                .lease
                .as_mut()
                .is_some_and(|lease| lease.try_grow_from_credit(bytes))
        {
            return false;
        }
        self.target_checks_remaining -= rows as u8;
        self.used_bytes += bytes;
        self.peak_bytes = self.peak_bytes.max(self.used_bytes);
        true
    }

    pub(crate) fn try_charge_up_to_units(
        &mut self,
        max_units: usize,
        unit_bytes: usize,
        reserve_headroom_bytes: usize,
    ) -> usize {
        if max_units == 0 || unit_bytes == 0 {
            return 0;
        }
        let tracker_avail = self.budget_bytes.saturating_sub(self.used_bytes);
        let max_units = max_units.min(tracker_avail / unit_bytes);
        if max_units == 0 {
            return 0;
        }
        let granted = match self.lease.as_mut() {
            Some(lease) => lease.grow_up_to_units(max_units, unit_bytes, reserve_headroom_bytes),
            None => max_units,
        };
        let bytes = granted.saturating_mul(unit_bytes);
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        self.peak_bytes = self.peak_bytes.max(self.used_bytes);
        granted
    }

    pub(crate) fn try_charge_from(
        &mut self,
        source: &mut QueryMemoryLease,
        bytes: usize,
    ) -> Result<()> {
        self.ensure_charge_fits(bytes, "operator state")?;
        let target = self.lease.as_mut().ok_or_else(|| {
            HawDBError::Execution("key admission requires an accounted operator".into())
        })?;
        source.transfer_to(source.bytes(), target, bytes)?;
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        self.peak_bytes = self.peak_bytes.max(self.used_bytes);
        Ok(())
    }

    pub fn release(&mut self, bytes: usize) {
        let released = bytes.min(self.used_bytes);
        if let Some(lease) = self.lease.as_mut() {
            lease.shrink(released);
        }
        self.used_bytes -= released;
    }

    pub fn reset(&mut self) {
        if let Some(lease) = self.lease.as_mut() {
            lease.reset();
        }
        self.used_bytes = 0;
    }

    pub(crate) fn transfer_to(
        &mut self,
        source_bytes: usize,
        target: &mut Self,
        target_bytes: usize,
    ) -> Result<()> {
        if source_bytes > self.used_bytes {
            return Err(HawDBError::Execution(format!(
                "operator memory transfer tried to release {source_bytes} bytes while using {} bytes",
                self.used_bytes
            )));
        }
        target.ensure_charge_fits(target_bytes, "operator memory transfer")?;
        match (&mut self.lease, &mut target.lease) {
            (Some(source), Some(target)) => {
                source.transfer_to(source_bytes, target, target_bytes)?;
            }
            (None, None) => {}
            _ => {
                return Err(HawDBError::Execution(
                    "operator memory transfer cannot cross accounted and unaccounted trackers"
                        .to_string(),
                ));
            }
        }
        self.used_bytes -= source_bytes;
        target.used_bytes = target.used_bytes.saturating_add(target_bytes);
        target.peak_bytes = target.peak_bytes.max(target.used_bytes);
        Ok(())
    }
}

pub struct SpillBudgetTracker {
    operator: &'static str,
    pool: Arc<SpillPoolAdmission>,
    pub max_bytes: u64,
    pub max_runs: usize,
    staging_account: Option<QueryMemoryAccount>,
    elastic_io_account: Option<QueryMemoryAccount>,
    merge_buffers: Option<crate::spill::workspace::MergeBuffers>,
}

struct SpillPoolAdmission {
    memory: ExecutionMemoryConfig,
    file_descriptors: Option<hawdb_storage_contracts::spill_io::SpillIoContext>,
    admitted: Mutex<Option<SpillPool>>,
    used_bytes: AtomicU64,
    run_count: AtomicUsize,
    elastic_io: std::sync::OnceLock<QueryMemoryAccount>,
    elastic_metadata: std::sync::OnceLock<QueryMemoryAccount>,
    completion: Option<SpillCompletion>,
}

struct SpillCompletion {
    operator: &'static str,
    observer: Arc<dyn hawdb_core::RuntimeMemoryController>,
}

impl Drop for SpillPoolAdmission {
    fn drop(&mut self) {
        let Some(completion) = self.completion.take() else {
            return;
        };
        let bytes = self.used_bytes.load(Ordering::Acquire);
        let runs = self.run_count.load(Ordering::Acquire) as u64;
        // A diagnostic callback must not replace the query error during unwind.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            completion
                .observer
                .record_query_operator_spill(completion.operator, bytes, runs);
        }));
    }
}

fn static_spill_staging_owner(operator: &'static str) -> Option<&'static str> {
    match operator {
        "AggregateExec" => Some("AggregateExec spill staging"),
        "DistinctExec" => Some("DistinctExec spill staging"),
        "SortExec" => Some("SortExec spill staging"),
        "TopNExec" => Some("TopNExec spill staging"),
        "NodeCartesianProductExec" => Some("NodeCartesianProductExec spill staging"),
        "HashJoinExec" => Some("HashJoinExec spill staging"),
        "GraphMatchExec hash join" => Some("GraphMatchExec hash join spill staging"),
        "shortestPath external state" => Some("shortestPath external state spill staging"),
        _ => None,
    }
}

/// Stack-only diagnostic scope; fixed execution has no observer or allocation.
pub(crate) struct SpillPass<'a> {
    operator: &'static str,
    observer: Option<&'a dyn hawdb_core::RuntimeMemoryController>,
    completed: bool,
}

impl SpillPass<'_> {
    pub(crate) fn complete(mut self) {
        self.completed = true;
    }
}

impl Drop for SpillPass<'_> {
    fn drop(&mut self) {
        if let Some(observer) = self.observer {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                observer.record_query_operator_spill_pass(self.operator, self.completed);
            }));
        }
    }
}

impl SpillBudgetTracker {
    pub(crate) fn begin_compaction_pass(&self) -> SpillPass<'_> {
        SpillPass {
            operator: self.operator,
            observer: self
                .pool
                .completion
                .as_ref()
                .map(|value| value.observer.as_ref()),
            completed: false,
        }
    }
}

impl SpillPoolAdmission {
    fn get(&self) -> Result<SpillPool> {
        let mut admitted = self
            .admitted
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(pool) = admitted.as_ref() {
            return Ok(pool.clone());
        }
        // Cache only successful admission. A query can retry after another
        // reader releases capacity without retaining a failed resource result.
        let pool = SpillPool::open_with_context(&self.memory, self.file_descriptors.as_ref())?;
        *admitted = Some(pool.clone());
        Ok(pool)
    }
}

impl SpillBudgetTracker {
    pub(crate) fn supports_random_read(&self) -> Result<bool> {
        if cfg!(all(target_arch = "wasm32", target_os = "unknown")) {
            return Ok(false);
        }
        let pool = self.pool.get()?;
        let context = pool.file_descriptors();
        Ok(context.supports_random_read() && context.random_reader_heap_bytes().is_some())
    }

    pub fn used_bytes(&self) -> u64 {
        self.pool.used_bytes.load(Ordering::Acquire)
    }

    pub fn run_count(&self) -> usize {
        self.pool.run_count.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn seed_usage(&self, used_bytes: u64, run_count: usize) {
        self.pool.used_bytes.store(used_bytes, Ordering::Release);
        self.pool.run_count.store(run_count, Ordering::Release);
    }

    pub(crate) fn staging_peak_bytes(&self) -> usize {
        self.staging_account
            .as_ref()
            .map_or(0, QueryMemoryAccount::peak_bytes)
    }

    pub(crate) fn staging_used_bytes(&self) -> usize {
        self.staging_account
            .as_ref()
            .map_or(0, QueryMemoryAccount::used_bytes)
    }

    pub fn new(operator: &'static str, memory: &ExecutionMemoryConfig) -> Self {
        Self::with_file_descriptors(operator, memory, None)
    }

    fn with_file_descriptors(
        operator: &'static str,
        memory: &ExecutionMemoryConfig,
        file_descriptors: Option<hawdb_storage_contracts::spill_io::SpillIoContext>,
    ) -> Self {
        Self {
            operator,
            pool: Arc::new(SpillPoolAdmission {
                memory: memory.clone(),
                file_descriptors,
                admitted: Mutex::new(None),
                used_bytes: AtomicU64::new(0),
                run_count: AtomicUsize::new(0),
                elastic_io: std::sync::OnceLock::new(),
                elastic_metadata: std::sync::OnceLock::new(),
                completion: None,
            }),
            max_bytes: memory.max_spill_bytes.get(),
            max_runs: memory.max_spill_runs.get(),
            staging_account: None,
            elastic_io_account: None,
            merge_buffers: None,
        }
    }

    pub fn with_ledger(
        operator: &'static str,
        memory: &ExecutionMemoryConfig,
        memory_ledger: &QueryMemoryLedger,
    ) -> Self {
        Self::with_ledger_staging_budget(
            operator,
            memory,
            memory_ledger,
            memory.blocking_operator_bytes,
        )
    }

    pub fn with_ledger_staging_budget(
        operator: &'static str,
        memory: &ExecutionMemoryConfig,
        memory_ledger: &QueryMemoryLedger,
        staging_budget: NonZeroUsize,
    ) -> Self {
        let staging_account = match static_spill_staging_owner(operator) {
            Some(owner) => {
                memory_ledger.account_static(QueryMemoryClass::SpillStaging, owner, staging_budget)
            }
            None => memory_ledger.account(
                QueryMemoryClass::SpillStaging,
                format!("{operator} spill staging"),
                staging_budget,
            ),
        };
        let mut tracker = Self {
            staging_account: Some(staging_account),
            ..Self::with_file_descriptors(
                operator,
                memory,
                memory_ledger.file_descriptor_context().cloned(),
            )
        };
        if let Some(observer) = memory_ledger.spill_observer() {
            Arc::get_mut(&mut tracker.pool)
                .expect("new spill admission is private")
                .completion = Some(SpillCompletion { operator, observer });
        }
        tracker
    }

    pub(crate) fn has_prepaid_staging(&self) -> bool {
        self.staging_account
            .as_ref()
            .is_some_and(QueryMemoryAccount::is_prepaid)
    }

    pub(crate) fn staging_budget_bytes(&self) -> usize {
        self.staging_account
            .as_ref()
            .map_or(usize::MAX, |account| account.budget_bytes().get())
    }

    pub(crate) fn for_merge(&self, staging_bytes: NonZeroUsize) -> Result<Self> {
        Ok(Self {
            operator: self.operator,
            pool: self.pool.clone(),
            max_bytes: self.max_bytes,
            max_runs: self.max_runs,
            elastic_io_account: self.elastic_io_account.clone(),
            merge_buffers: None,
            staging_account: self
                .staging_account
                .as_ref()
                .map(|account| account.sub_account(staging_bytes))
                .transpose()?,
        })
    }

    pub(crate) fn merge_buffers(&self) -> Option<&crate::spill::workspace::MergeBuffers> {
        self.merge_buffers.as_ref()
    }

    pub(crate) fn with_merge_buffers(
        mut self,
        buffers: Option<crate::spill::workspace::MergeBuffers>,
    ) -> Self {
        self.merge_buffers = buffers;
        self
    }

    pub(crate) fn with_elastic_io_account(mut self, account: Option<QueryMemoryAccount>) -> Self {
        self.elastic_io_account = account;
        self
    }

    /// Parallel children share the parent's I/O allowance; their staging
    /// subaccounts already own record bytes and must not charge those twice.
    pub(crate) fn elastic_io_account(&self) -> Option<QueryMemoryAccount> {
        self.elastic_io_account.clone().or_else(|| {
            let account = self
                .staging_account
                .as_ref()
                .filter(|account| account.is_elastic())?;
            Some(
                self.pool
                    .elastic_io
                    .get_or_init(|| {
                        account.sibling(
                            QueryMemoryClass::SpillStaging,
                            format!("{} spill IO", self.operator),
                            NonZeroUsize::new(
                                account
                                    .budget_bytes()
                                    .get()
                                    .max(crate::spill::SPILL_IO_BUFFER_BYTES * 2),
                            )
                            .unwrap(),
                        )
                    })
                    .clone(),
            )
        })
    }

    pub(crate) fn reserve_staging(&self, bytes: usize) -> Result<Option<QueryMemoryLease>> {
        self.staging_account
            .as_ref()
            .map(|account| account.reserve(bytes))
            .transpose()
    }

    pub(crate) fn merge_io_account(&self) -> Option<QueryMemoryAccount> {
        self.staging_account.as_ref().map(|account| {
            // Share this allowance across a whole parallel merge wave. A large
            // query root must not multiply full-sized buffers by fan-in/workers.
            let budget = account
                .budget_bytes()
                .get()
                .max(crate::spill::SPILL_IO_BUFFER_BYTES * 2);
            account.sibling(
                QueryMemoryClass::SpillStaging,
                "sort merge IO",
                NonZeroUsize::new(budget).unwrap(),
            )
        })
    }

    pub(crate) fn reserve_merge_descriptors(
        &self,
        count: usize,
    ) -> Result<(
        hawdb_storage_contracts::spill_io::SpillDescriptorReservation,
        hawdb_storage_contracts::spill_io::SpillIoContext,
    )> {
        let pool = self.pool.get().map_err(|error| self.pool_error(error))?;
        let (reservation, context) =
            pool.file_descriptors()
                .reserve_descriptors(count)
                .map_err(|error| {
                    hawdb_core::error::file_descriptor_error(&error).map_or_else(
                        || {
                            HawDBError::Execution(format!(
                                "failed to reserve merge descriptors: {error}"
                            ))
                        },
                        HawDBError::FileDescriptors,
                    )
                })?;
        Ok((reservation, context))
    }

    pub fn create_run(&self, file_operator: &str) -> Result<(SpillRun, SpillWriter)> {
        if let Some(account) = self.elastic_io_account() {
            let metadata = self.reserve_run_metadata(file_operator)?;
            let memory = crate::spill::workspace::SpillWorkspaceMemory::reserve(
                Some(&account),
                1,
                SpillWriter::admission_metadata_bytes(),
                0,
                None,
                4,
            )?;
            return self.create_run_admitted(
                file_operator,
                memory.buffer,
                None,
                Some(memory),
                metadata,
            );
        }
        self.create_run_with_buffer_bytes(
            file_operator,
            NonZeroUsize::new(crate::spill::SPILL_IO_BUFFER_BYTES)
                .expect("spill buffer is non-zero"),
        )
    }

    pub(crate) fn create_run_with_buffer_bytes(
        &self,
        file_operator: &str,
        buffer_bytes: NonZeroUsize,
    ) -> Result<(SpillRun, SpillWriter)> {
        self.create_run_with_context(file_operator, buffer_bytes, None)
    }

    pub(crate) fn create_run_with_context(
        &self,
        file_operator: &str,
        buffer_bytes: NonZeroUsize,
        context: Option<&hawdb_storage_contracts::spill_io::SpillIoContext>,
    ) -> Result<(SpillRun, SpillWriter)> {
        let metadata = self.reserve_run_metadata(file_operator)?;
        self.create_run_admitted(file_operator, buffer_bytes, context, None, metadata)
    }

    fn reserve_run_metadata(&self, operator: &str) -> Result<Option<QueryMemoryLease>> {
        if let Some(account) = self.pool.elastic_metadata.get() {
            let pool = self.pool.get().map_err(|error| self.pool_error(error))?;
            return account
                .reserve(SpillRun::metadata_bytes(&pool, operator))
                .map(Some);
        }
        let Some(account) = self.elastic_io_account() else {
            return Ok(None);
        };
        let pool = self.pool.get().map_err(|error| self.pool_error(error))?;
        self.pool
            .elastic_metadata
            .get_or_init(|| {
                account.sibling(
                    QueryMemoryClass::SpillStaging,
                    format!("{} spill metadata", self.operator),
                    account.query_budget_bytes(),
                )
            })
            .reserve(SpillRun::metadata_bytes(&pool, operator))
            .map(Some)
    }

    pub(crate) fn merge_metadata_headroom(&self) -> Result<usize> {
        if self.pool.elastic_metadata.get().is_none() && self.elastic_io_account().is_none() {
            return Ok(0);
        }
        let pool = self.pool.get().map_err(|error| self.pool_error(error))?;
        Ok(SpillRun::max_metadata_bytes(&pool))
    }

    fn create_run_admitted(
        &self,
        file_operator: &str,
        buffer_bytes: NonZeroUsize,
        context: Option<&hawdb_storage_contracts::spill_io::SpillIoContext>,
        memory: Option<crate::spill::workspace::SpillWorkspaceMemory>,
        metadata: Option<QueryMemoryLease>,
    ) -> Result<(SpillRun, SpillWriter)> {
        let mut pool = self.pool.get().map_err(|error| self.pool_error(error))?;
        if let Some(context) = context {
            pool = pool.with_file_descriptors(context.clone());
        }
        let mut current = self.pool.run_count.load(Ordering::Acquire);
        loop {
            if current >= self.max_runs {
                return Err(HawDBError::from(ResourceBudgetError {
                    resource: ResourceBudgetKind::SpillRuns,
                    scope: ResourceBudgetScope::Operator,
                    owner: self.operator.to_string(),
                    memory_class: None,
                    requested: 1,
                    used: current as u64,
                    budget: self.max_runs as u64,
                    budget_option:
                        hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigMaxSpillRuns,
                    message: format!(
                        "{} exceeded max_spill_runs {}",
                        self.operator, self.max_runs
                    ),
                    retryable: false,
                }));
            }
            match self.pool.run_count.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
        match SpillRun::create_with_admission(pool, file_operator, buffer_bytes, memory, metadata) {
            Ok(run) => Ok(run),
            Err(error) => {
                // A run that never opened must not consume its slot.
                self.pool.run_count.fetch_sub(1, Ordering::AcqRel);
                Err(error)
            }
        }
    }

    /// Reserves one spill write against both the operator byte budget and the
    /// shared pool. The returned guard returns the operator bytes when the
    /// write fails before committing, so concurrent writers cannot double
    /// spend the budget.
    pub(crate) fn reserve_write(
        &self,
        bytes: u64,
    ) -> Result<(SpillWriteReservation, SpillBudgetReservation<'_>)> {
        let mut current = self.pool.used_bytes.load(Ordering::Acquire);
        loop {
            let budget_error = |message| {
                HawDBError::from(ResourceBudgetError {
                    resource: ResourceBudgetKind::SpillBytes,
                    scope: ResourceBudgetScope::Operator,
                    owner: self.operator.to_string(),
                    memory_class: None,
                    requested: bytes,
                    used: current,
                    budget: self.max_bytes,
                    budget_option:
                        hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigMaxSpillBytes,
                    message,
                    retryable: false,
                })
            };
            let next = current.checked_add(bytes).ok_or_else(|| {
                budget_error(format!(
                    "{} exceeded max_spill_bytes {} (byte count overflow)",
                    self.operator, self.max_bytes
                ))
            })?;
            if next > self.max_bytes {
                return Err(budget_error(format!(
                    "{} exceeded max_spill_bytes {} (next total {})",
                    self.operator, self.max_bytes, next
                )));
            }
            match self.pool.used_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
        let pool = match self.pool.get() {
            Ok(pool) => pool,
            Err(error) => {
                self.pool.used_bytes.fetch_sub(bytes, Ordering::AcqRel);
                return Err(self.pool_error(error));
            }
        };
        match pool.reserve_bytes(self.operator, bytes) {
            Ok(reservation) => Ok((
                reservation,
                SpillBudgetReservation {
                    tracker: self,
                    bytes,
                    committed: false,
                },
            )),
            Err(error) => {
                self.pool.used_bytes.fetch_sub(bytes, Ordering::AcqRel);
                Err(error)
            }
        }
    }

    fn pool_error(&self, error: HawDBError) -> HawDBError {
        match error {
            HawDBError::FileDescriptors(_) | HawDBError::ResourceBudgetExceeded(_) => error,
            _ => {
                HawDBError::Execution(format!("{} spill pool unavailable: {error}", self.operator))
            }
        }
    }
}

/// Returns an operator's reserved spill bytes when a write fails before it
/// commits; committing keeps the reservation for the rest of the query.
#[must_use]
pub(crate) struct SpillBudgetReservation<'a> {
    tracker: &'a SpillBudgetTracker,
    bytes: u64,
    committed: bool,
}

impl SpillBudgetReservation<'_> {
    pub(crate) fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for SpillBudgetReservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.tracker
                .pool
                .used_bytes
                .fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}

pub fn ensure_operator_item_fits(
    operator: &str,
    bytes: usize,
    tracker: &OperatorMemoryTracker,
) -> Result<()> {
    if bytes > tracker.budget_bytes {
        return Err(tracker.limit_error(
            bytes,
            0,
            tracker.budget_bytes,
            format!(
                "{operator} item uses {bytes} bytes, exceeding blocking_operator_bytes {}",
                tracker.budget_bytes
            ),
        ));
    }
    Ok(())
}

pub fn push_bounded_operator_binding(
    operator: &str,
    output: &mut Vec<Binding>,
    binding: Binding,
    tracker: &mut OperatorMemoryTracker,
) -> Result<()> {
    let bytes = binding_memory_bytes(&binding);
    ensure_operator_item_fits(operator, bytes, tracker)?;
    if tracker.would_exceed(bytes) {
        return Err(tracker.state_error(
            bytes,
            format!(
                "{operator} state exceeds blocking_operator_bytes {}",
                tracker.budget_bytes
            ),
        ));
    }
    tracker.try_charge(bytes)?;
    output.push(binding);
    Ok(())
}

pub fn collect_bounded_operator_bindings_with_account(
    operator: &str,
    bindings: impl IntoIterator<Item = Binding>,
    memory_budget: NonZeroUsize,
    account: QueryMemoryAccount,
) -> Result<Vec<Binding>> {
    let mut output = Vec::new();
    let mut tracker = OperatorMemoryTracker::with_account(memory_budget, account);
    for binding in bindings {
        push_bounded_operator_binding(operator, &mut output, binding, &mut tracker)?;
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn spill_pass_reports_success_and_unwind_without_allocating_a_run() {
        #[derive(Debug, Default)]
        struct Observer(Mutex<Vec<bool>>);
        impl hawdb_core::RuntimeMemoryController for Observer {
            fn reserve(
                &self,
                _: u64,
                _: u64,
            ) -> std::result::Result<
                Box<dyn hawdb_core::RuntimeMemoryPermit>,
                hawdb_core::RuntimeMemoryError,
            > {
                Err(hawdb_core::RuntimeMemoryError::Closed)
            }
            fn record_query_spill_pass(&self, completed: bool) {
                self.0.lock().unwrap().push(completed);
            }
        }
        let observer = Observer::default();
        SpillPass {
            operator: "test",
            observer: Some(&observer),
            completed: false,
        }
        .complete();
        drop(SpillPass {
            operator: "test",
            observer: Some(&observer),
            completed: false,
        });
        let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _pass = SpillPass {
                operator: "test",
                observer: Some(&observer),
                completed: false,
            };
            panic!("merge failed");
        }));
        assert!(failure.is_err());
        assert_eq!(*observer.0.lock().unwrap(), [true, false, false]);
    }

    #[test]
    fn spill_summary_callback_panic_does_not_replace_worker_unwind() {
        #[derive(Debug)]
        struct Observer;
        impl hawdb_core::RuntimeMemoryController for Observer {
            fn reserve(
                &self,
                _: u64,
                _: u64,
            ) -> std::result::Result<
                Box<dyn hawdb_core::RuntimeMemoryPermit>,
                hawdb_core::RuntimeMemoryError,
            > {
                Err(hawdb_core::RuntimeMemoryError::Closed)
            }

            fn record_query_spill(&self, _: u64, _: u64) {
                panic!("observer panic");
            }
            fn record_query_spill_pass(&self, _: bool) {
                panic!("pass observer panic");
            }
        }
        let failure = std::panic::catch_unwind(|| {
            let _admission = SpillPoolAdmission {
                memory: ExecutionMemoryConfig::default(),
                file_descriptors: None,
                admitted: Mutex::new(None),
                used_bytes: AtomicU64::new(1),
                run_count: AtomicUsize::new(1),
                elastic_io: std::sync::OnceLock::new(),
                elastic_metadata: std::sync::OnceLock::new(),
                completion: Some(SpillCompletion {
                    operator: "test",
                    observer: Arc::new(Observer),
                }),
            };
            let _pass = SpillPass {
                operator: "test",
                observer: _admission
                    .completion
                    .as_ref()
                    .map(|value| value.observer.as_ref()),
                completed: false,
            };
            panic!("original worker panic");
        });
        assert_eq!(
            failure.unwrap_err().downcast_ref::<&str>(),
            Some(&"original worker panic")
        );
    }

    #[test]
    fn soft_target_sampling_bounds_feedback_cost_without_delaying_hard_limits() {
        #[derive(Debug)]
        struct Target {
            polls: AtomicUsize,
            reclaims: AtomicUsize,
            bytes: AtomicU64,
        }
        impl hawdb_core::RuntimeMemoryTarget for Target {
            fn reclaim_unused(&self) -> u64 {
                self.reclaims.fetch_add(1, Ordering::Relaxed);
                0
            }
            fn target_bytes(&self, hard: u64) -> u64 {
                self.polls.fetch_add(1, Ordering::Relaxed);
                self.bytes.load(Ordering::Relaxed).min(hard)
            }
        }
        let target = Arc::new(Target {
            polls: AtomicUsize::new(0),
            reclaims: AtomicUsize::new(0),
            bytes: AtomicU64::new(u64::MAX),
        });
        let task = hawdb_core::RuntimeTaskContext::default().with_memory_target(target.clone());
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(128 * 1024).unwrap());
        tracker.try_charge(64 * 1024).unwrap();
        assert!(!tracker.should_spill(0, Some(&task)));
        target.bytes.store(0, Ordering::Relaxed);
        for _ in 1..MEMORY_TARGET_SAMPLE_INTERVAL {
            assert!(!tracker.should_spill(0, Some(&task)));
            // Hard refusal must not depend on the cached target or poll cadence.
            assert!(tracker.should_spill(128 * 1024, Some(&task)));
        }
        assert_eq!(target.polls.load(Ordering::Relaxed), 1);
        assert!(tracker.should_spill(0, Some(&task)));
        assert_eq!(target.polls.load(Ordering::Relaxed), 2);
        assert_eq!(target.reclaims.load(Ordering::Relaxed), 2);
        tracker.reset();
        assert!(!tracker.should_spill(0, Some(&task)));
        tracker.try_charge(1024).unwrap();
        assert!(!tracker.should_spill(1024, Some(&task)));
    }

    fn refusal(error: HawDBError) -> ResourceBudgetError {
        let HawDBError::ResourceBudgetExceeded(cause) = error else {
            panic!("expected typed memory refusal, got {error}");
        };
        *cause
    }

    #[test]
    fn operator_limit_preserves_constructor_origin_and_exact_boundary() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(32).unwrap());
        let account = ledger.account(
            QueryMemoryClass::BlockingState,
            "custom operator",
            NonZeroUsize::new(16).unwrap(),
        );
        let mut tracker =
            OperatorMemoryTracker::with_account(NonZeroUsize::new(8).unwrap(), account);
        tracker.try_charge(8).unwrap();
        let cause = refusal(tracker.try_charge(1).unwrap_err());
        assert_eq!(cause.resource, ResourceBudgetKind::MemoryBytes);
        assert_eq!(cause.scope, ResourceBudgetScope::Operator);
        assert_eq!(cause.owner, "custom operator");
        assert_eq!(
            cause.memory_class,
            Some(hawdb_core::MemoryClass::BlockingState)
        );
        assert_eq!((cause.requested, cause.used, cause.budget), (1, 8, 8));
        assert_eq!(
            cause.budget_option,
            hawdb_core::ResourceBudgetOption::OperatorMemoryTrackerWithAccountBudgetBytes
        );
        assert_eq!((tracker.used_bytes, tracker.peak_bytes), (8, 8));
        assert_eq!(ledger.snapshot().used_bytes, 8);
        tracker.release(3);
        tracker.reset();
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!((tracker.used_bytes, tracker.peak_bytes), (0, 8));
    }

    #[test]
    fn operator_limit_refuses_overflow_without_changing_usage() {
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(usize::MAX).unwrap());
        tracker.try_charge(usize::MAX).unwrap();
        assert!(tracker.would_exceed(1));
        let cause = refusal(tracker.try_charge(1).unwrap_err());
        assert_eq!(
            cause.budget_option,
            hawdb_core::ResourceBudgetOption::OperatorMemoryTrackerNewBudgetBytes
        );
        assert_eq!(cause.memory_class, None);
        assert_eq!(cause.requested, 1);
        assert!(cause.message.contains("overflow"));
        assert_eq!(cause.used, usize::MAX as u64);
        assert_eq!(cause.budget, usize::MAX as u64);
        assert_eq!(tracker.used_bytes, usize::MAX);
        tracker.reset();
        assert_eq!(tracker.used_bytes, 0);
    }

    #[test]
    fn operator_limit_rejects_transfers_without_releasing_source() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(32).unwrap());
        let source_account = ledger.account(
            QueryMemoryClass::ExternalRead,
            "source",
            NonZeroUsize::new(16).unwrap(),
        );
        let target_account = ledger.account(
            QueryMemoryClass::BlockingState,
            "target",
            NonZeroUsize::new(16).unwrap(),
        );
        let mut source = OperatorMemoryTracker::with_account(
            NonZeroUsize::new(8).unwrap(),
            source_account.clone(),
        );
        let mut target = OperatorMemoryTracker::with_blocking_account(
            NonZeroUsize::new(4).unwrap(),
            target_account,
        );
        source.try_charge(6).unwrap();
        target.try_charge(2).unwrap();
        let cause = refusal(source.transfer_to(4, &mut target, 3).unwrap_err());
        assert_eq!(cause.owner, "target");
        assert_eq!(
            cause.memory_class,
            Some(hawdb_core::MemoryClass::BlockingState)
        );
        assert_eq!((cause.requested, cause.used, cause.budget), (3, 2, 4));
        assert_eq!(
            cause.budget_option,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes
        );
        assert_eq!((source.used_bytes, target.used_bytes), (6, 2));
        assert_eq!(ledger.snapshot().used_bytes, 8);
        let mut key = source_account.reserve(4).unwrap();
        let cause = refusal(target.try_charge_from(&mut key, 3).unwrap_err());
        assert_eq!((cause.requested, cause.used, cause.budget), (3, 2, 4));
        assert_eq!(key.bytes(), 4);
        assert_eq!(target.used_bytes, 2);
        assert_eq!(ledger.snapshot().used_bytes, 12);
        source.transfer_to(4, &mut target, 2).unwrap();
        assert_eq!((source.used_bytes, target.used_bytes), (2, 4));
        assert_eq!(ledger.snapshot().used_bytes, 10);
        drop((source, target, key));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn operator_tracker_rejects_state_beyond_budget() {
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1).unwrap());
        let error = push_bounded_operator_binding(
            "test",
            &mut Vec::new(),
            Binding {
                values: BTreeMap::new(),
                nodes: BTreeMap::new().into(),
                relationships: BTreeMap::new().into(),
            },
            &mut tracker,
        )
        .unwrap_err();

        assert!(error.to_string().contains("blocking_operator_bytes"));
    }

    #[test]
    fn static_spill_staging_owners_match_format_and_completion_fires_on_last_drop() {
        for operator in [
            "AggregateExec",
            "DistinctExec",
            "SortExec",
            "TopNExec",
            "NodeCartesianProductExec",
            "HashJoinExec",
            "GraphMatchExec hash join",
            "shortestPath external state",
        ] {
            assert_eq!(
                static_spill_staging_owner(operator),
                Some(format!("{operator} spill staging").as_str())
            );
        }
        assert_eq!(static_spill_staging_owner("CustomTestOp"), None);

        #[derive(Debug)]
        struct TestPermit(u64);
        impl hawdb_core::RuntimeMemoryPermit for TestPermit {
            fn bytes(&self) -> u64 {
                self.0
            }
        }
        #[derive(Debug, Default)]
        struct RecordingController {
            events: Mutex<Vec<(&'static str, u64, u64)>>,
        }
        impl hawdb_core::RuntimeMemoryController for RecordingController {
            fn reserve(
                &self,
                bytes: u64,
                _: u64,
            ) -> std::result::Result<
                Box<dyn hawdb_core::RuntimeMemoryPermit>,
                hawdb_core::RuntimeMemoryError,
            > {
                Ok(Box::new(TestPermit(bytes)))
            }
            fn record_query_operator_spill(&self, operator: &'static str, bytes: u64, runs: u64) {
                self.events.lock().unwrap().push((operator, bytes, runs));
            }
        }
        #[derive(Debug)]
        struct ObserverTarget(Arc<dyn hawdb_core::RuntimeMemoryController>);
        impl hawdb_core::RuntimeMemoryTarget for ObserverTarget {
            fn target_bytes(&self, hard: u64) -> u64 {
                hard
            }
            fn query_memory_controller(
                &self,
            ) -> Option<(&Arc<dyn hawdb_core::RuntimeMemoryController>, NonZeroUsize)> {
                Some((&self.0, NonZeroUsize::new(1024).unwrap()))
            }
        }

        let memory = ExecutionMemoryConfig::default();
        let plain_ledger = QueryMemoryLedger::new(NonZeroUsize::new(64 * 1024).unwrap());
        let static_tracker =
            SpillBudgetTracker::with_ledger("AggregateExec", &memory, &plain_ledger);
        let static_lease = static_tracker.reserve_staging(1).unwrap().unwrap();
        assert_eq!(
            plain_ledger.test_owner_used_bytes(
                QueryMemoryClass::SpillStaging,
                "AggregateExec spill staging"
            ),
            1
        );
        drop(static_lease);

        // Dynamic fallback path preserves exact formatted owner label.
        let custom = SpillBudgetTracker::with_ledger("CustomTestOp", &memory, &plain_ledger);
        let custom_lease = custom.reserve_staging(1).unwrap().unwrap();
        assert_eq!(
            plain_ledger.test_owner_used_bytes(
                QueryMemoryClass::SpillStaging,
                "CustomTestOp spill staging"
            ),
            1
        );
        drop(custom_lease);

        // Observer completion fires exactly once when the last shared admission handle drops.
        let controller = Arc::new(RecordingController::default());
        let observer: Arc<dyn hawdb_core::RuntimeMemoryController> = controller.clone();
        let task = hawdb_core::RuntimeTaskContext::default()
            .with_memory_target(Arc::new(ObserverTarget(observer)));
        let observed_ledger = QueryMemoryLedger::for_query(&memory, Some(&task)).unwrap();

        let parent = SpillBudgetTracker::with_ledger("AggregateExec", &memory, &observed_ledger);
        let child = parent.for_merge(NonZeroUsize::new(4096).unwrap()).unwrap();
        parent.seed_usage(321, 3);
        assert_eq!((child.used_bytes(), child.run_count()), (321, 3));
        drop(parent);
        assert!(controller.events.lock().unwrap().is_empty());
        drop(child);
        assert_eq!(
            *controller.events.lock().unwrap(),
            vec![("AggregateExec", 321, 3)]
        );
    }
}
