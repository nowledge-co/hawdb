// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Database maintenance implementation behind the embedded facade.

use super::*;

enum PlanningEviction {
    GraphStatistics,
    All,
}

/// How a caller-triggered checkpoint is admitted (#2070).
pub(crate) enum CheckpointAdmission<'a> {
    /// A synchronous schema checkpoint inside commit, recovery or branch
    /// selection: no admission, only its peak working memory is recorded.
    Exempt,
    /// Admit through the runtime governor under this task's admission wait,
    /// before the automatic owner is suspended.
    Admit(&'a hawdb_core::RuntimeTaskContext),
    /// The caller already made the explicit maintenance admission, before
    /// the automatic owner was suspended (the embedded store handle). Its
    /// ceiling is re-estimated on the captured source and raised if needed.
    Admitted(&'a mut hawdb_storage::background::ExplicitCheckpointAdmission),
    /// The permit of an already admitted query running Cypher `CHECKPOINT`:
    /// the checkpoint's memory is charged to this task (its reservation and
    /// controller, at the caller's priority), with no nested admission. Its
    /// I/O stays unmetered as before: the query's own I/O reservation is not
    /// sized for a checkpoint. A task whose memory reservation is below
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`] is refused before any
    /// checkpoint work starts; see [`caller_permit_checkpoint_refusal`].
    PreAdmitted(&'a hawdb_core::RuntimeTaskContext),
}

/// An explicit admission this call made, or one the caller lends it.
pub(crate) enum ExplicitAdmissionRef<'a> {
    Owned(Box<hawdb_storage::background::ExplicitCheckpointAdmission>),
    Borrowed(&'a mut hawdb_storage::background::ExplicitCheckpointAdmission),
}

impl ExplicitAdmissionRef<'_> {
    pub(crate) fn get_mut(
        &mut self,
    ) -> &mut hawdb_storage::background::ExplicitCheckpointAdmission {
        match self {
            Self::Owned(admission) => admission,
            Self::Borrowed(admission) => admission,
        }
    }
}

/// The admitted work an explicit checkpoint prepares under.
pub(crate) enum ExplicitCheckpointWork<'a> {
    /// No runtime governor: prepared as before, uncharged.
    Unadmitted,
    /// An exempt synchronous checkpoint, measured but never refused.
    Measured(hawdb_storage::background::CheckpointMemoryMeter),
    /// Charged to the permit of the admitted query that runs it.
    CallerPermit(hawdb_storage::background::CallerPermitCheckpointWork),
    /// Charged to an explicit maintenance admission, kept alive until
    /// publication completes.
    Admitted(ExplicitAdmissionRef<'a>),
}

impl ExplicitCheckpointWork<'_> {
    pub(crate) fn reclamation_work_context(
        &mut self,
    ) -> hawdb_storage::background::CheckpointWorkContext {
        match self {
            Self::Unadmitted => Default::default(),
            Self::Measured(memory) => memory.work_context(),
            Self::CallerPermit(caller) => caller.work().clone(),
            Self::Admitted(admission) => admission.get_mut().work(),
        }
    }
}

/// Checkpoint working-memory evidence of this handle (#2070): synchronous
/// schema checkpoints and post-publication adopt steps, which are metered but
/// never refused, and the working ceilings of admitted explicit checkpoints.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SynchronousSchemaCheckpointMemoryReport {
    /// Synchronous schema checkpoints measured on this handle.
    pub runs: u64,
    /// Peak charged working memory of the most recent run.
    pub last_peak_bytes: u64,
    /// The largest peak of any run.
    pub max_peak_bytes: u64,
    /// Explicit checkpoint publications whose adopt step was measured. The
    /// adopt step follows manifest publication, so it is never refused.
    pub adopt_runs: u64,
    /// Peak working memory of the most recent adopt step.
    pub adopt_last_peak_bytes: u64,
    /// The largest adopt peak.
    pub adopt_max_peak_bytes: u64,
    /// Admitted explicit checkpoints, backups and compactions.
    pub explicit_runs: u64,
    /// Working ceiling planned before the most recent explicit admission.
    pub explicit_last_planned_ceiling_bytes: u64,
    /// Working ceiling of the most recent explicit run when it finished,
    /// after any raise for a source that grew during the admission wait.
    pub explicit_last_working_ceiling_bytes: u64,
    /// Peak accounted working memory of the most recent explicit run.
    pub explicit_last_peak_bytes: u64,
    /// Explicit runs whose ceiling was raised after admission.
    pub explicit_ceiling_raises: u64,
}

#[derive(Debug, Default)]
pub(crate) struct SynchronousSchemaCheckpointMemoryLedger(
    std::sync::Mutex<SynchronousSchemaCheckpointMemoryReport>,
);

impl SynchronousSchemaCheckpointMemoryLedger {
    fn update(&self, update: impl FnOnce(&mut SynchronousSchemaCheckpointMemoryReport)) {
        update(
            &mut self
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
    }

    fn record(&self, peak_bytes: u64) {
        self.update(|report| {
            report.runs = report.runs.saturating_add(1);
            report.last_peak_bytes = peak_bytes;
            report.max_peak_bytes = report.max_peak_bytes.max(peak_bytes);
        });
    }

    fn record_adopt(&self, peak_bytes: u64) {
        self.update(|report| {
            report.adopt_runs = report.adopt_runs.saturating_add(1);
            report.adopt_last_peak_bytes = peak_bytes;
            report.adopt_max_peak_bytes = report.adopt_max_peak_bytes.max(peak_bytes);
        });
    }

    fn record_explicit(&self, admission: &hawdb_storage::background::ExplicitCheckpointAdmission) {
        let memory = admission.memory_report();
        self.update(|report| {
            report.explicit_runs = report.explicit_runs.saturating_add(1);
            report.explicit_last_planned_ceiling_bytes = admission.planned_ceiling_bytes();
            report.explicit_last_working_ceiling_bytes = memory.working_ceiling_bytes;
            report.explicit_last_peak_bytes = memory.peak_accounted_bytes;
            report.explicit_ceiling_raises = report
                .explicit_ceiling_raises
                .saturating_add(u64::from(admission.ceiling_raises() > 0));
        });
    }

    fn record_caller_permit(&self, ceiling_bytes: u64, peak_bytes: u64) {
        self.update(|report| {
            report.explicit_runs = report.explicit_runs.saturating_add(1);
            report.explicit_last_planned_ceiling_bytes = ceiling_bytes;
            report.explicit_last_working_ceiling_bytes = ceiling_bytes;
            report.explicit_last_peak_bytes = peak_bytes;
        });
    }

    fn report(&self) -> SynchronousSchemaCheckpointMemoryReport {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Database {
    pub fn automatic_checkpoint_report(&self) -> Result<Option<AutomaticCheckpointReport>> {
        let Some(mut report) = self.runtime.automatic_checkpoint_report()? else {
            return Ok(None);
        };
        report.relational_schema_checkpoint_pending = self
            .runtime
            .get()?
            .store
            .relational_row_schema_checkpoint_deferred()
            .map(str::to_string);
        Ok(Some(report))
    }

    /// Memory-stall state of the automatic checkpoint owner, or `None` when
    /// this handle has no automatic owner (#2081). Read-only; takes no
    /// runtime admission.
    pub fn automatic_checkpoint_stall(&self) -> Result<Option<AutomaticCheckpointStall>> {
        self.runtime.automatic_checkpoint_stall()
    }

    /// Keeps the automatic owner from starting an attempt until dropped.
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    pub(crate) fn suspend_automatic_checkpoint_for_test(
        &mut self,
    ) -> Result<Option<impl std::fmt::Debug + use<>>> {
        self.runtime.suspend_automatic_checkpoint()
    }

    /// Reads how many automatic checkpoint suspensions are held, without
    /// any store guard, so it stays readable while the handle is moved into
    /// an embedded store or blocked elsewhere.
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    pub(crate) fn automatic_checkpoint_suspensions_probe_for_test(
        &self,
    ) -> impl Fn() -> usize + Send + Sync + 'static {
        let control = self.runtime.checkpoint_control_for_test();
        move || control.suspensions_for_test()
    }

    /// Freezes the automatic owner's backoff clock at `now`.
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    pub(crate) fn set_automatic_checkpoint_time_for_test(&self, now: std::time::Instant) {
        self.runtime
            .checkpoint_control_for_test()
            .set_frontend_time(now);
    }

    /// Completes a caller-triggered checkpoint of a writable persistent database.
    ///
    /// This synchronous call does not require automatic checkpoint pressure or
    /// background-maintenance admission. It remains available when background
    /// maintenance is disabled, including with `default-features = false`.
    /// Success follows checkpoint publication and its durability barrier; merely
    /// scheduling background work is not success. Read-only handles return an
    /// error. An in-memory database has no persistent checkpoint to publish.
    ///
    /// The call coordinates with the automatic owner and preserves active read
    /// snapshots. Hosts should run this blocking operation on a suitable thread.
    /// Without a runtime governor it is not admitted; hosts then provide their
    /// own admission boundary for caller-triggered work.
    ///
    /// With a runtime governor the checkpoint is admission-controlled
    /// (#2070): it is admitted as Foreground maintenance with a memory
    /// controller, and its allocations are charged as they are made. When the
    /// runtime is busy it waits up to 5 s
    /// ([`hawdb_core::DEFAULT_MAINTENANCE_ADMISSION_WAIT`]) and then returns
    /// the retryable [`HawDBError::RuntimeAdmissionRefused`]; a memory charge
    /// refused partway through returns
    /// [`HawDBError::ResourceBudgetExceeded`]. Neither publishes anything or
    /// poisons the handle. Use [`Self::checkpoint_context`] for a custom
    /// admission wait.
    pub fn checkpoint(&mut self) -> Result<()> {
        self.checkpoint_context(&hawdb_core::RuntimeTaskContext::default())
    }

    /// Runs [`Self::checkpoint`] under the caller's admission wait,
    /// cancellation and deadline.
    ///
    /// An unset admission wait waits up to
    /// [`hawdb_core::DEFAULT_MAINTENANCE_ADMISSION_WAIT`]; an explicit
    /// [`hawdb_core::RuntimeAdmissionWait::Refuse`] refuses at once, and
    /// `Until`/`Unbounded` are honoured. No lock is held while waiting. Do
    /// not call this with an unbounded wait while the same thread holds
    /// another permit of the same governor.
    ///
    /// Ordering (#2070): the call plans on a snapshot and waits for its
    /// admission first, holding no lock and without suspending the automatic
    /// checkpoint owner, so a long or unbounded wait never keeps background
    /// checkpoints suspended. Once admitted it suspends the owner and captures the real
    /// source. If writes during the wait grew that source, the admitted
    /// working ceiling is raised to its new estimate without a second
    /// admission: every allocation is still admitted against the governor,
    /// and only a charge refused at run time returns
    /// [`HawDBError::ResourceBudgetExceeded`].
    ///
    /// Working-memory floor (#2081, #2070): the call needs a runtime
    /// governor memory capacity of at least
    /// [`Self::explicit_checkpoint_capacity_required_bytes`], which is
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`], the same requirement
    /// as an automatic checkpoint round on every handle type. The admission
    /// reserves the fixed 64 KiB owner charge plus the rest of that floor up
    /// front and returns the unused part once the checkpoint is published;
    /// memory beyond the floor is admitted incrementally as it is allocated.
    /// Below that capacity the call is refused at once, before planning and
    /// without waiting, with a non-retryable
    /// [`HawDBError::RuntimeAdmissionRefused`] (`memory_saturated`), holding
    /// nothing; hosts must not run in that state (see
    /// `AutomaticCheckpointStall::capacity_below_checkpoint_floor`). A
    /// refusal because other work holds the memory is retryable. While an
    /// automatic checkpoint is running, an explicit checkpoint needs a second
    /// floor of free governor memory to run concurrently, otherwise it is
    /// refused retryably;
    /// [`Self::explicit_checkpoint_capacity_required_bytes`] remains the
    /// minimum capacity at which it can succeed.
    ///
    /// Invariant: while the call waits for admission it holds no runtime
    /// guard or store lock, and the automatic checkpoint is not suspended.
    /// Anyone changing the admission order must keep that (#2070; pinned by
    /// `unbounded_checkpoint_queued_behind_handoff_memory_completes`).
    pub fn checkpoint_context(&mut self, task: &hawdb_core::RuntimeTaskContext) -> Result<()> {
        task.checkpoint()?;
        self.checkpoint_internal(None, CheckpointAdmission::Admit(task))
    }

    /// The runtime governor memory capacity that [`Self::checkpoint_context`]
    /// and [`Self::settle_pending_schema_checkpoints_context`] need (#2070):
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`] (67,108,864 bytes
    /// with the default configuration), the fixed 64 KiB owner charge plus
    /// the rest of the floor. It is the same requirement as an automatic
    /// checkpoint round's, and the same on [`crate::ConcurrentDatabase`] and
    /// [`crate::EmbeddedStoreHandle`]. With a governor capacity of exactly
    /// this many bytes the call is admitted (when the memory is free); one
    /// byte less and it is refused at once with a non-retryable
    /// [`HawDBError::RuntimeAdmissionRefused`]. Memory a checkpoint needs
    /// beyond the floor is admitted incrementally and is not part of this
    /// requirement. Backup and row-page compaction share the same
    /// requirement; overflow compaction adds its unhydrated closure scan
    /// allowance.
    pub fn explicit_checkpoint_capacity_required_bytes(&self) -> u64 {
        explicit_checkpoint_capacity_required_bytes()
    }

    /// Publishes a pending relational schema checkpoint now, at a time the
    /// caller chooses, and returns whether a checkpoint ran.
    ///
    /// DDL that changes only empty tables (`CREATE TABLE`, a schema
    /// registry, ...) leaves its schema checkpoint pending: the durable WAL
    /// holds it and the next ordinary checkpoint publishes it (#1942). The
    /// row live view cannot serve rows of a table whose schema is not
    /// checkpointed, so if it is still pending, the first commit that writes
    /// a row to such a table runs it synchronously. On a writable durable
    /// database with background maintenance, the automatic checkpoint owner
    /// settles it soon after it appears (after open, DDL or adoption of a
    /// published generation). Without an owner (background maintenance
    /// disabled or unavailable, wasm, read-only or in-memory handles) that
    /// first row-writing commit pays the checkpoint: typically a few
    /// milliseconds on a small store and tens of milliseconds and roughly a
    /// hundred fsyncs on a larger one (#2063). Embedders call this during
    /// their open flow to keep that cost off the request path.
    ///
    /// Returns `Ok(false)` without doing anything when no schema checkpoint
    /// is pending, on any handle. Otherwise it runs one [`Self::checkpoint`]
    /// and returns `Ok(true)` once the pending schema checkpoint is
    /// published. Errors are those of [`Self::checkpoint`]: a read-only
    /// handle with a pending schema checkpoint (one replayed at open) returns
    /// its read-only error; a resource or budget refusal
    /// is returned typed, publishes nothing, leaves the checkpoint pending
    /// and does not poison the handle. A checkpoint that succeeds but leaves
    /// the schema checkpoint pending is a storage integrity error.
    ///
    /// The checkpoint is admitted like [`Self::checkpoint`] (#2070); use
    /// [`Self::settle_pending_schema_checkpoints_context`] for a custom
    /// admission wait.
    pub fn settle_pending_schema_checkpoints(&mut self) -> Result<bool> {
        self.settle_pending_schema_checkpoints_context(&hawdb_core::RuntimeTaskContext::default())
    }

    /// Runs [`Self::settle_pending_schema_checkpoints`] under the caller's
    /// admission wait, cancellation and deadline, admitted exactly like
    /// [`Self::checkpoint_context`], including its ordering: the admission
    /// wait happens before the automatic owner is suspended.
    ///
    /// Working-memory floor (#2081, #2070): the call needs a runtime
    /// governor memory capacity of at least
    /// [`Self::explicit_checkpoint_capacity_required_bytes`], which is
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`], the same requirement
    /// as an automatic checkpoint round on every handle type. The admission
    /// reserves the fixed 64 KiB owner charge plus the rest of that floor up
    /// front and returns the unused part once the checkpoint is published;
    /// memory beyond the floor is admitted incrementally as it is allocated.
    /// Below that capacity the call is refused at once, before planning and
    /// without waiting, with a non-retryable
    /// [`HawDBError::RuntimeAdmissionRefused`] (`memory_saturated`), holding
    /// nothing; hosts must not run in that state (see
    /// `AutomaticCheckpointStall::capacity_below_checkpoint_floor`). A
    /// refusal because other work holds the memory is retryable. While an
    /// automatic checkpoint is running, an explicit checkpoint needs a second
    /// floor of free governor memory to run concurrently, otherwise it is
    /// refused retryably;
    /// [`Self::explicit_checkpoint_capacity_required_bytes`] remains the
    /// minimum capacity at which it can succeed.
    ///
    /// Invariant: while the call waits for admission it holds no runtime
    /// guard or store lock, and the automatic checkpoint is not suspended.
    /// Anyone changing the admission order must keep that (#2070; pinned by
    /// `unbounded_checkpoint_queued_behind_handoff_memory_completes`).
    pub fn settle_pending_schema_checkpoints_context(
        &mut self,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> Result<bool> {
        task.checkpoint()?;
        self.settle_pending_schema_checkpoints_internal(None, CheckpointAdmission::Admit(task))
    }

    pub(crate) fn settle_pending_schema_checkpoints_internal(
        &mut self,
        shadow_admission: Option<crate::store::ColumnarShadowAdmission>,
        admission: CheckpointAdmission<'_>,
    ) -> Result<bool> {
        if !self.relational_row_schema_checkpoint_required()? {
            return Ok(false);
        }
        self.checkpoint_internal(shadow_admission, admission)?;
        self.ensure_schema_checkpoint_settled()?;
        Ok(true)
    }

    /// A checkpoint that succeeded must have published the pending schema
    /// checkpoint; anything else is a storage integrity failure.
    pub(crate) fn ensure_schema_checkpoint_settled(&self) -> Result<()> {
        if !self.relational_row_schema_checkpoint_required()? {
            return Ok(());
        }
        let result = Err(HawDBError::StorageIntegrity(
            "canonical relational row schema checkpoint remained required after an explicit checkpoint"
                .into(),
        ));
        self.runtime.get()?.store.poison_on_storage_error(&result);
        result
    }

    pub fn append_transaction(&mut self, transaction: AppendTransaction) -> Result<u64> {
        self.append_transaction_with_result(transaction)
            .map(|result| result.commit_epoch)
    }

    pub fn append_transaction_with_result(
        &mut self,
        transaction: AppendTransaction,
    ) -> Result<AppendCommitResult> {
        self.ensure_writable()?;
        let summary = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime.store.commit_kernel_write_batch(
                &mut branch_runtime.catalog,
                KernelWriteBatch {
                    append: transaction,
                    ..KernelWriteBatch::default()
                },
                self.config.mutation_limits,
            )
        }?;
        Ok(AppendCommitResult {
            commit_epoch: self.runtime.get()?.store.commit_epoch(),
            mutations: summary.append_mutation_outcomes,
        })
    }

    pub fn commit_kernel_write_batch(
        &mut self,
        batch: KernelWriteBatch,
    ) -> Result<MutationSummary> {
        self.ensure_writable()?;
        {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime.store.commit_kernel_write_batch(
                &mut branch_runtime.catalog,
                batch,
                self.config.mutation_limits,
            )
        }
    }

    pub fn read_append_partition(
        &self,
        table: &str,
        partition: &hawdb_storage::relational::RelationalKey,
        after: Option<&hawdb_storage::relational::RelationalKey>,
        max_rows: usize,
    ) -> Result<AppendSegmentReadOutput> {
        let max_rows = self
            .config
            .read_result_row_limit()
            .map_or(max_rows, |configured| configured.min(max_rows));
        let max_payload_bytes = self
            .config
            .max_read_result_payload_bytes
            .unwrap_or(DEFAULT_MAX_READ_RESULT_PAYLOAD_BYTES);
        self.read_append_partition_bounded(table, partition, after, max_rows, max_payload_bytes)
    }

    pub fn read_append_partition_bounded(
        &self,
        table: &str,
        partition: &hawdb_storage::relational::RelationalKey,
        after: Option<&hawdb_storage::relational::RelationalKey>,
        max_rows: usize,
        max_payload_bytes: usize,
    ) -> Result<AppendSegmentReadOutput> {
        let max_rows = self
            .config
            .read_result_row_limit()
            .map_or(max_rows, |configured| configured.min(max_rows));
        let max_payload_bytes = self
            .config
            .max_read_result_payload_bytes
            .map_or(max_payload_bytes, |configured| {
                configured.min(max_payload_bytes)
            });
        self.runtime.get()?.store.read_append_partition_bounded(
            table,
            partition,
            after,
            max_rows,
            max_payload_bytes,
        )
    }

    /// Returns an owned schema snapshot, valid across background checkpoint
    /// adoption and after this database handle is closed.
    pub fn append_table_schema(&self, table: &str) -> Result<Option<AppendTableSchema>> {
        Ok(self
            .runtime
            .get()?
            .store
            .append_table_schema(table)
            .cloned())
    }

    pub fn append_storage_residency_report(&self) -> Result<crate::AppendStorageResidencyReport> {
        Ok(self.runtime.get()?.store.append_storage_residency_report())
    }

    /// Rewrites sparse physical row-page generations through the ordinary
    /// manifest-last checkpoint boundary, retaining older pinned readers.
    pub fn compact_relational_row_pages(
        &mut self,
        config: crate::store::RelationalRowPageCompactionConfig,
    ) -> Result<crate::store::RelationalRowPageCompactionReport> {
        self.compact_relational_row_pages_context(
            config,
            &hawdb_core::RuntimeTaskContext::default(),
        )
    }

    /// [`Self::compact_relational_row_pages`] under the caller's admission
    /// wait, cancellation and deadline. With a runtime governor the
    /// compaction is admitted as Foreground maintenance with the shared
    /// 64 KiB owner charge and a memory controller, with the ordering of
    /// [`Self::checkpoint_context`]: admission first, without suspending the
    /// automatic owner, then suspension, capture and a ceiling raise if the
    /// source grew. A refusal is the typed `RuntimeAdmissionRefused`; an
    /// enabled columnar shadow acquires its own builder reservation after
    /// publication (#2099).
    ///
    /// Working-memory floor (#2081, #2070, #2099): the admission reserves
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`] up front (owner charge
    /// included), and returns the unused part once the checkpoint is
    /// published. When the floor exceeds the runtime governor's memory
    /// capacity the call is refused at once, before planning and without
    /// waiting, with a non-retryable [`HawDBError::RuntimeAdmissionRefused`]
    /// (`memory_saturated`), holding nothing; hosts must not run in that
    /// state. A refusal because other work holds the memory is retryable.
    ///
    /// Invariant: while the call waits for admission it holds no runtime
    /// guard or store lock, and the automatic checkpoint is not suspended.
    /// Anyone changing the admission order must keep that (#2070; pinned by
    /// `unbounded_checkpoint_queued_behind_handoff_memory_completes`).
    pub fn compact_relational_row_pages_context(
        &mut self,
        config: crate::store::RelationalRowPageCompactionConfig,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> Result<crate::store::RelationalRowPageCompactionReport> {
        self.ensure_writable()?;
        // Admit first (#2070, #2099): a caller waiting for admission must not
        // keep the automatic owner suspended. The owner charge is the same
        // 64 KiB as ordinary explicit checkpoints; transient buffers charge
        // incrementally on the floor and governor.
        let mut admission = self.admit_explicit_before_suspension(task, false, |snapshot| {
            snapshot.relational_row_page_compaction_admission_bytes(config)?;
            Ok(hawdb_storage::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES)
        })?;
        let _suspension = self.runtime.suspend_automatic_checkpoint()?;
        let oldest_reader_epoch = self
            .runtime
            .get()?
            .reader_pins
            .lock()
            .expect("database reader pins lock should not be poisoned")
            .oldest_epoch();
        let caller_admitted = admission.is_some();
        let result = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime.store.compact_relational_row_pages_admitted(
                &branch_runtime.catalog,
                oldest_reader_epoch,
                config,
                task,
                admission.as_mut(),
            )
        };
        self.record_explicit_maintenance(admission.as_ref())?;
        // Release the maintenance permit's CPU/IO slots before the columnar
        // shadow takes its own non-waiting reservation (#2099).
        drop(admission);
        if caller_admitted
            && let Ok(ref report) = result
            && self.config.graph_columnar_shadow_checkpoint
        {
            self.runtime
                .get_mut()?
                .store
                .record_deferred_columnar_shadow_checkpoint(report.source_commit_epoch);
        }
        result
    }

    /// Runs an explicitly admitted full relational-row closure scan and
    /// publishes an exact overflow root through the ordinary manifest-last
    /// checkpoint boundary. Large overflow payloads are not hydrated.
    pub fn compact_relational_overflow(
        &mut self,
        config: crate::store::RelationalOverflowCompactionConfig,
    ) -> Result<crate::store::RelationalOverflowCompactionReport> {
        self.compact_relational_overflow_context(config, &hawdb_core::RuntimeTaskContext::default())
    }

    /// [`Self::compact_relational_overflow`] under the caller's admission
    /// wait, cancellation and deadline, admitted and ordered like
    /// [`Self::compact_relational_row_pages_context`].
    ///
    /// Working-memory floor (#2081, #2070): the admission reserves
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`] up front with the
    /// owner charge, and returns the unused part once the checkpoint is
    /// published. When the owner charge plus the floor exceed the runtime
    /// governor's memory capacity the call is refused at once, before
    /// planning and without waiting, with a non-retryable
    /// [`HawDBError::RuntimeAdmissionRefused`] (`memory_saturated`), holding
    /// nothing; hosts must not run in that state. A refusal because other
    /// work holds the memory is retryable.
    ///
    /// Invariant: while the call waits for admission it holds no runtime
    /// guard or store lock, and the automatic checkpoint is not suspended.
    /// Anyone changing the admission order must keep that (#2070; pinned by
    /// `unbounded_checkpoint_queued_behind_handoff_memory_completes`).
    pub fn compact_relational_overflow_context(
        &mut self,
        config: crate::store::RelationalOverflowCompactionConfig,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> Result<crate::store::RelationalOverflowCompactionReport> {
        self.ensure_writable()?;
        // Admit first (#2070), as row-page compaction does.
        let mut admission =
            self.admit_explicit_before_suspension(task, false, |_| config.admission_bytes())?;
        let _suspension = self.runtime.suspend_automatic_checkpoint()?;
        let oldest_reader_epoch = self
            .runtime
            .get()?
            .reader_pins
            .lock()
            .expect("database reader pins lock should not be poisoned")
            .oldest_epoch();
        let result = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime.store.compact_relational_overflow_admitted(
                &branch_runtime.catalog,
                oldest_reader_epoch,
                config,
                task,
                admission.as_mut(),
            )
        };
        self.record_explicit_maintenance(admission.as_ref())?;
        result
    }

    /// Checkpoint entry for a caller that made the explicit admission itself
    /// (the embedded store handle, #2070). An enabled columnar shadow admits
    /// its own builder reservation after publication, as for the automatic
    /// owner and [`Self::checkpoint_context`].
    pub(crate) fn checkpoint_with_admission(
        &mut self,
        admission: CheckpointAdmission<'_>,
    ) -> Result<()> {
        self.checkpoint_internal(None, admission)
    }

    /// Refuses explicit maintenance on a read-only handle before any
    /// admission is made (#2070).
    #[cfg(feature = "nowledge-integration")]
    pub(crate) fn ensure_explicit_maintenance_writable(&self) -> Result<()> {
        self.ensure_writable()
    }

    /// An owned snapshot of the current store to plan an explicit
    /// checkpoint's working ceiling on without holding any guard (#2070).
    pub(crate) fn explicit_checkpoint_plan_source(&self) -> Result<GraphStore> {
        Ok(self.runtime.get()?.store.checkpoint_source())
    }

    /// Publishes a checkpoint the way an exempt synchronous schema
    /// checkpoint does: metered, never admitted or refused (#2070). Tests use
    /// it to publish a generation on a governor below the working-memory
    /// floor, where every explicit checkpoint is refused.
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    pub(crate) fn checkpoint_exempt_for_test(&mut self) -> Result<()> {
        self.checkpoint_internal(None, CheckpointAdmission::Exempt)
    }

    /// The runtime governor explicit maintenance admits through, if any.
    pub(crate) fn explicit_maintenance_governor(&self) -> Option<hawdb_qos::RuntimeGovernor> {
        self.runtime_governor.clone()
    }

    pub(super) fn checkpoint_internal(
        &mut self,
        shadow_admission: Option<crate::store::ColumnarShadowAdmission>,
        admission: CheckpointAdmission<'_>,
    ) -> Result<()> {
        // Cypher `CHECKPOINT` under an admitted query's permit takes no
        // admission of its own: refuse a permit below the floor before any
        // checkpoint work starts (#2070).
        if let CheckpointAdmission::PreAdmitted(task) = &admission
            && let Some(refusal) = caller_permit_checkpoint_refusal(task)
        {
            return Err(refusal);
        }
        let _descriptor_operation = self.internal_descriptor_operation()?;
        self.ensure_writable()?;
        let started = hawdb_core::time::Instant::now();
        let durable = self.runtime.get()?.store.storage_recovery_report().durable;
        let mut explicit = match admission {
            CheckpointAdmission::Exempt => ExplicitCheckpointWork::Measured(Default::default()),
            CheckpointAdmission::PreAdmitted(task) => ExplicitCheckpointWork::CallerPermit(
                hawdb_storage::background::CallerPermitCheckpointWork::new(task),
            ),
            CheckpointAdmission::Admitted(admission) => {
                ExplicitCheckpointWork::Admitted(ExplicitAdmissionRef::Borrowed(admission))
            }
            // Admit before suspending the automatic owner (#2070).
            CheckpointAdmission::Admit(task) => {
                match self.admit_explicit_before_suspension(task, false, |_| {
                    Ok(hawdb_storage::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES)
                })? {
                    None => ExplicitCheckpointWork::Unadmitted,
                    Some(admission) => ExplicitCheckpointWork::Admitted(
                        ExplicitAdmissionRef::Owned(Box::new(admission)),
                    ),
                }
            }
        };
        // Suspend the automatic owner and capture the real source. An
        // admitted call re-estimates its ceiling on it.
        let source = self.checkpoint_source()?;
        let prepared = source.prepare_with(&mut explicit)?;
        if let ExplicitCheckpointWork::Measured(memory) = &explicit {
            self.synchronous_schema_checkpoint_memory
                .record(memory.peak_bytes());
        }
        let reclamation_work = explicit.reclamation_work_context();
        let result = match prepared {
            Some(prepared) => {
                let (oldest_reader_epoch, pinned_reader_generations) = {
                    let runtime = self.runtime.get()?;
                    let pins = runtime
                        .reader_pins
                        .lock()
                        .expect("database reader pins lock should not be poisoned");
                    (pins.oldest_epoch(), pins.pinned_physical_generations())
                };
                self.runtime
                    .get_mut()?
                    .store
                    .publish_prepared_checkpoint_with_reader_generations(
                        prepared.checkpoint,
                        oldest_reader_epoch,
                        &pinned_reader_generations,
                        shadow_admission,
                    )
            }
            None => {
                let mut runtime = self.runtime.get_mut()?;
                runtime.store.reclaim_version_history();
                // Nothing new to publish: still retry object debt left by an
                // earlier post-publication sweep (#1736).
                runtime
                    .store
                    .retry_pending_object_reclamation_with_work_context(&reclamation_work);
                Ok(())
            }
        };
        match &mut explicit {
            ExplicitCheckpointWork::Admitted(admission) => {
                // Published (or nothing to publish): return the unused part of
                // the up-front floor before the adopt step (#2081).
                admission.get_mut().release_unused_floor();
                self.synchronous_schema_checkpoint_memory
                    .record_explicit(admission.get_mut());
            }
            ExplicitCheckpointWork::CallerPermit(caller) => {
                if let Some((ceiling_bytes, peak_bytes)) = caller.measured_memory() {
                    self.synchronous_schema_checkpoint_memory
                        .record_caller_permit(ceiling_bytes, peak_bytes);
                }
                caller.close();
            }
            _ => {}
        }
        self.record_checkpoint_adopt()?;
        if durable && let Some(telemetry) = &self.telemetry {
            telemetry.record_kernel(KernelTelemetry {
                operation: KernelTelemetryOperation::Checkpoint,
                success: result.is_ok(),
                elapsed_micros: elapsed_micros(started),
                item_count: 1,
                byte_count: 0,
                fsync_micros: 0,
                generation: self.storage_reclamation_watermark()?.checkpoint_epoch,
            });
        }
        result
    }

    pub(super) fn complete_required_relational_row_checkpoint(
        &mut self,
        context: &str,
    ) -> Result<()> {
        if !self.relational_row_schema_checkpoint_required()? {
            return Ok(());
        }
        if self.runtime.get()?.store.wal_sync_group_active() {
            return Ok(());
        }
        // A schema change that only rewrites empty tables is durable in the
        // WAL; the next ordinary checkpoint publishes it (#1942).
        if self
            .runtime
            .get()?
            .store
            .relational_row_schema_checkpoint_can_wait()
        {
            return Ok(());
        }
        // A deferred checkpoint is retried by explicit, automatic and
        // recovery checkpoints, not by every commit (#1593).
        if self
            .runtime
            .get()?
            .store
            .relational_row_schema_checkpoint_deferred()
            .is_some()
        {
            return Ok(());
        }
        // Exempt from explicit admission (#2070): refusing and deferring a
        // synchronous schema checkpoint would add replay on the next open.
        // Its peak working memory is recorded instead.
        let checkpoint = self.checkpoint_internal(None, CheckpointAdmission::Exempt);
        let result = match checkpoint {
            Ok(()) if !self.relational_row_schema_checkpoint_required()? => Ok(()),
            Ok(()) => Err(HawDBError::StorageIntegrity(format!(
                "canonical relational row schema checkpoint remained required after {context}"
            ))),
            Err(
                error @ (HawDBError::StorageIntegrity(_)
                | HawDBError::UnsupportedStorageFormat(_)
                | HawDBError::WalRecoveryIo { .. }),
            ) => Err(HawDBError::StorageIntegrity(format!(
                "canonical relational row schema checkpoint failed after {context}; the durable WAL remains authoritative and writable reopen will retry: {error}"
            ))),
            Err(error) if error.requires_storage_reopen() => Err(error),
            // A resource or budget refusal publishes nothing: the previous
            // checkpoint stays selected and the WAL stays authoritative. The
            // committed operation stands; the checkpoint stays pending
            // without poisoning the handle (#1593).
            Err(error) => {
                self.runtime
                    .get_mut()?
                    .store
                    .defer_relational_row_schema_checkpoint(format!(
                        "schema checkpoint after {context} deferred: {error}"
                    ));
                Ok(())
            }
        };
        self.runtime.get()?.store.poison_on_storage_error(&result);
        result
    }

    pub(crate) fn relational_row_schema_checkpoint_required(&self) -> Result<bool> {
        Ok({
            self.runtime
                .get()?
                .store
                .relational_row_schema_checkpoint_required()
        })
    }

    pub(crate) fn checkpoint_source(&mut self) -> Result<DatabaseCheckpointSource> {
        self.ensure_writable()?;
        let suspension = self.runtime.suspend_automatic_checkpoint()?;
        Ok(DatabaseCheckpointSource {
            catalog: self.runtime.get()?.catalog.clone(),
            store: self.runtime.get()?.store.checkpoint_source(),
            suspension,
            discard_cached_source: !self
                .config
                .checkpoint_generation_retention
                .retains_previous(),
        })
    }

    /// Captures the descriptor reservation, durability flag, current commit
    /// epoch, and immutable COW checkpoint source under a brief exclusive
    /// database borrow so callers can run `source.prepare_with(...)` off-lock
    /// (#2203).
    #[cfg(feature = "nowledge-integration")]
    pub(crate) fn begin_off_lock_checkpoint(
        &mut self,
    ) -> Result<(
        DatabaseCheckpointSource,
        bool,
        u64,
        Option<hawdb_storage::file_descriptors::DescriptorReservation>,
    )> {
        let descriptor_operation = self.internal_descriptor_operation()?;
        self.ensure_writable()?;
        let (durable, commit_epoch) = {
            let runtime = self.runtime.get()?;
            (
                runtime.store.storage_recovery_report().durable,
                runtime.store.commit_epoch(),
            )
        };
        let source = self.checkpoint_source()?;
        Ok((source, durable, commit_epoch, descriptor_operation))
    }

    #[cfg(feature = "nowledge-integration")]
    pub(crate) fn current_commit_epoch(&self) -> Result<u64> {
        Ok(self.runtime.get()?.store.commit_epoch())
    }

    #[cfg(feature = "nowledge-integration")]
    pub(crate) fn finish_noop_checkpoint(
        &mut self,
        reclamation_work: &hawdb_storage::background::CheckpointWorkContext,
    ) -> Result<()> {
        let mut runtime = self.runtime.get_mut()?;
        runtime.store.reclaim_version_history();
        // Nothing new to publish: still retry object debt left by an
        // earlier post-publication sweep (#1736).
        runtime
            .store
            .retry_pending_object_reclamation_with_work_context(reclamation_work);
        Ok(())
    }

    #[cfg(feature = "nowledge-integration")]
    pub(crate) fn record_checkpoint_telemetry(
        &self,
        started: hawdb_core::time::Instant,
        success: bool,
    ) -> Result<()> {
        if let Some(telemetry) = &self.telemetry {
            telemetry.record_kernel(KernelTelemetry {
                operation: KernelTelemetryOperation::Checkpoint,
                success,
                elapsed_micros: elapsed_micros(started),
                item_count: 1,
                byte_count: 0,
                fsync_micros: 0,
                generation: self.storage_reclamation_watermark()?.checkpoint_epoch,
            });
        }
        Ok(())
    }

    pub(crate) fn publish_prepared_checkpoint(
        &mut self,
        prepared: PreparedDatabaseCheckpoint,
    ) -> Result<()> {
        let (oldest_reader_epoch, pinned_reader_generations) = {
            let runtime = self.runtime.get()?;
            let pins = runtime
                .reader_pins
                .lock()
                .expect("database reader pins lock should not be poisoned");
            (pins.oldest_epoch(), pins.pinned_physical_generations())
        };
        self.runtime
            .get_mut()?
            .store
            .publish_prepared_checkpoint_with_reader_generations(
                prepared.checkpoint,
                oldest_reader_epoch,
                &pinned_reader_generations,
                None,
            )
    }

    /// Checkpoints and copies the published generation to `destination`.
    ///
    /// The checkpoint is admitted like [`Self::checkpoint`] (#2070): when
    /// the runtime is busy it waits up to 5 s, then returns the retryable
    /// [`HawDBError::RuntimeAdmissionRefused`]. Use [`Self::backup_to_context`]
    /// for a custom admission wait.
    pub fn backup_to(&mut self, destination: impl AsRef<Path>) -> Result<StorageBackupReport> {
        self.backup_to_context(destination, &hawdb_core::RuntimeTaskContext::default())
    }

    /// Runs [`Self::backup_to`] under the caller's admission wait,
    /// cancellation and deadline, admitted like [`Self::checkpoint_context`],
    /// including its ordering: the admission wait happens before the
    /// automatic owner is suspended, and the ceiling is raised if the source
    /// grew meanwhile.
    ///
    /// Working-memory floor (#2081, #2070): the admission reserves
    /// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`] up front with the
    /// owner charge, and returns the unused part once the checkpoint is
    /// published. When the owner charge plus the floor exceed the runtime
    /// governor's memory capacity the call is refused at once, before
    /// planning and without waiting, with a non-retryable
    /// [`HawDBError::RuntimeAdmissionRefused`] (`memory_saturated`), holding
    /// nothing; hosts must not run in that state. A refusal because other
    /// work holds the memory is retryable.
    ///
    /// Invariant: while the call waits for admission it holds no runtime
    /// guard or store lock, and the automatic checkpoint is not suspended.
    /// Anyone changing the admission order must keep that (#2070; pinned by
    /// `unbounded_checkpoint_queued_behind_handoff_memory_completes`).
    pub fn backup_to_context(
        &mut self,
        destination: impl AsRef<Path>,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> Result<StorageBackupReport> {
        task.checkpoint()?;
        self.ensure_writable()?;
        // Admit first (#2070): the owner stays unsuspended while this waits.
        let mut admission = self.admit_explicit_before_suspension(task, false, |_| {
            Ok(hawdb_storage::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES)
        })?;
        let _suspension = self.runtime.suspend_automatic_checkpoint()?;
        let result = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime.store.backup_to_admitted(
                &branch_runtime.catalog,
                destination,
                admission.as_mut(),
            )
        };
        self.record_explicit_maintenance(admission.as_ref())?;
        result
    }

    /// Plans on a snapshot and admits explicit maintenance (#2070) with no
    /// lock and no automatic checkpoint suspension held, so a long or
    /// unbounded admission wait never keeps background checkpoints
    /// suspended. The wait holds no runtime guard, so the automatic owner
    /// can still adopt its own handoff and retire, refunding the memory a
    /// waiter may queue behind. `None` without a governor.
    fn admit_explicit_before_suspension(
        &mut self,
        task: &hawdb_core::RuntimeTaskContext,
        blocking: bool,
        owner_memory_bytes: impl FnOnce(&GraphStore) -> Result<u64>,
    ) -> Result<Option<hawdb_storage::background::ExplicitCheckpointAdmission>> {
        let Some(governor) = self.explicit_maintenance_governor() else {
            return Ok(None);
        };
        let snapshot = self.explicit_checkpoint_plan_source()?;
        let owner_memory_bytes = owner_memory_bytes(&snapshot)?;
        // Invariant (#2070): no runtime guard, store lock or suspension is held while queued.
        admit_explicit_checkpoint(
            &snapshot,
            &governor,
            task,
            owner_memory_bytes,
            blocking,
            true,
        )
        .map(Some)
    }

    /// Records an explicit run's working ceilings and the peak of its
    /// post-publication adopt step.
    pub(crate) fn record_explicit_maintenance(
        &mut self,
        admission: Option<&hawdb_storage::background::ExplicitCheckpointAdmission>,
    ) -> Result<()> {
        if let Some(admission) = admission {
            self.synchronous_schema_checkpoint_memory
                .record_explicit(admission);
        }
        self.record_checkpoint_adopt()
    }

    fn record_checkpoint_adopt(&mut self) -> Result<()> {
        let peak = self
            .runtime
            .get_mut()?
            .store
            .take_checkpoint_adopt_peak_bytes();
        if let Some(peak) = peak {
            self.synchronous_schema_checkpoint_memory.record_adopt(peak);
        }
        Ok(())
    }

    /// Checkpoint working-memory evidence of this handle (#2070): the peak of
    /// the synchronous schema checkpoints it ran inside commit, recovery or
    /// branch selection (exempt from explicit admission), the peak of each
    /// post-publication adopt step (past the point of no return, so metered,
    /// never refused), and the planned and final working ceilings of
    /// admitted explicit checkpoints, backups and compactions.
    pub fn synchronous_schema_checkpoint_memory_report(
        &self,
    ) -> SynchronousSchemaCheckpointMemoryReport {
        self.synchronous_schema_checkpoint_memory.report()
    }

    pub fn scrub_storage(&mut self) -> Result<StorageScrubReport> {
        self.runtime.get_mut()?.store.scrub_storage()
    }

    pub fn restore_backup(
        backup: impl AsRef<Path>,
        destination: impl AsRef<Path>,
    ) -> Result<StorageRestoreReport> {
        restore_storage_backup(backup, destination)
    }

    pub fn probe_storage(path: impl AsRef<Path>) -> Result<StorageProbe> {
        probe_storage(path)
    }

    /// Pure read-only pre-upgrade status check built on [`Self::probe_storage`] (#2008).
    pub fn upgrade_status(
        path: impl AsRef<Path>,
        backup_dir: Option<&Path>,
    ) -> Result<hawdb_storage::upgrade::StorageUpgradeStatus> {
        hawdb_storage::upgrade::upgrade_status(path, backup_dir)
    }

    /// Verifies a pre-upgrade backup's `COMPLETE` marker, manifest SHA-256,
    /// and every file's checksum (#2008).
    pub fn verify_upgrade_backup(
        backup_path: impl AsRef<Path>,
    ) -> Result<hawdb_storage::upgrade::UpgradeBackupMetadata> {
        hawdb_storage::upgrade::verify_upgrade_backup(backup_path)
    }

    /// Restores a verified pre-upgrade backup to `destination` and runs a
    /// read-only [`Self::scrub_storage`] integrity pass on the restored
    /// directory before returning (#2008).
    pub fn restore_upgrade_backup(
        backup_path: impl AsRef<Path>,
        destination: impl AsRef<Path>,
    ) -> Result<hawdb_storage::upgrade::UpgradeBackupMetadata> {
        let destination = destination.as_ref();
        let metadata = hawdb_storage::upgrade::restore_upgrade_backup(backup_path, destination)?;
        let mut database = Self::open_with_config(
            destination,
            DatabaseConfig {
                read_only: true,
                recovery_mode: RecoveryMode::Strict,
                ..DatabaseConfig::default()
            },
        )?;
        database.scrub_storage()?;
        Ok(metadata)
    }

    /// Shadow write-amplification evidence of the most recent checkpoint,
    /// `None` while `graph_columnar_shadow_checkpoint` is off or before the first
    /// derived shadow checkpoint.
    pub fn columnar_shadow_checkpoint_report(
        &self,
    ) -> Result<Option<crate::store::ColumnarShadowCheckpointReport>> {
        Ok({
            self.runtime
                .get()?
                .store
                .columnar_shadow_checkpoint_report()
        })
    }

    /// Publication evidence for the derived relational index-page store.
    /// `None` while publication is disabled or before its first checkpoint
    /// attempt. The returned report is an owned snapshot; later background
    /// publication does not change a previously returned report.
    pub fn relational_index_shadow_checkpoint_report(
        &self,
    ) -> Result<Option<crate::store::RelationalIndexShadowCheckpointReport>> {
        Ok({
            self.runtime
                .get()?
                .store
                .relational_index_shadow_checkpoint_report()
                .cloned()
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn prepare_hawdb_lightning_bootstrap_export(
        &mut self,
    ) -> Result<HawDBLightningBootstrapExport> {
        let snapshot = self.export_canonical_graph_snapshot_with_persisted_stable_ids()?;
        let relational_state = self.hawdb_lightning_relational_state()?;
        let relational_stream = HawDBLightningRelationalStream::from_state(
            self.runtime.get()?.store.commit_epoch(),
            &relational_state,
        )?;
        let manifest = snapshot.hawdb_lightning_bootstrap_manifest(&relational_stream);
        let graph_stream = snapshot.hawdb_lightning_graph_stream();
        Ok(HawDBLightningBootstrapExport {
            snapshot,
            manifest,
            graph_stream,
            relational_stream,
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_readiness(
        &self,
        manifest: &HawDBLightningBootstrapManifest,
        projection_freshness: Option<&SearchProjectionFreshness>,
    ) -> Result<HawDBLightningInitialImportReadiness> {
        Ok({
            hawdb_lightning_initial_import_readiness(
                manifest,
                self.runtime.get()?.store.commit_epoch(),
                projection_freshness,
            )
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_cutover_catch_up_report(
        &self,
        session: &HawDBLightningInitialImportSessionReport,
        live_projection_freshness: Option<&SearchProjectionFreshness>,
    ) -> Result<HawDBLightningInitialImportCutoverCatchUpReport> {
        Ok({
            hawdb_lightning_initial_import_cutover_catch_up_report(
                session,
                self.runtime.get()?.store.commit_epoch(),
                live_projection_freshness,
            )
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_session_bundle_readiness(
        &self,
        source_bundle: &HawDBLightningInitialImportSourceBundleReadiness,
        session: &HawDBLightningInitialImportSessionReport,
        catch_up: Option<&HawDBLightningInitialImportCutoverCatchUpReport>,
    ) -> HawDBLightningInitialImportSessionBundleReadiness {
        hawdb_lightning_initial_import_session_bundle_readiness(source_bundle, session, catch_up)
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_decode_durable_state(
        &self,
        manifest: &HawDBLightningBootstrapManifest,
        raw: &str,
    ) -> Result<HawDBLightningInitialImportDurableStateCodecReport> {
        hawdb_lightning_initial_import_decode_durable_state(manifest, raw)
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_startup_readiness(
        &self,
        inputs: HawDBLightningInitialImportReadinessInputs<'_>,
        durable_state: Option<&HawDBLightningInitialImportDurableState>,
    ) -> Result<HawDBLightningInitialImportStartupReadinessReport> {
        Ok({
            hawdb_lightning_initial_import_startup_readiness(
                inputs,
                self.runtime.get()?.store.commit_epoch(),
                durable_state,
            )
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_recovery_readiness(
        &self,
        inputs: HawDBLightningInitialImportReadinessInputs<'_>,
        durable_state_payload: Option<&str>,
    ) -> Result<HawDBLightningInitialImportRecoveryReadinessReport> {
        Ok({
            hawdb_lightning_initial_import_recovery_readiness(
                inputs,
                self.runtime.get()?.store.commit_epoch(),
                durable_state_payload,
            )
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_plan(
        &self,
        encoded_graph_stream: &str,
        encoded_relational_stream: &[u8],
        manifest: &HawDBLightningBootstrapManifest,
        projection_freshness: Option<&SearchProjectionFreshness>,
        checkpoint: Option<&HawDBLightningInitialImportCheckpoint>,
    ) -> Result<HawDBLightningInitialImportPlan> {
        Ok({
            hawdb_lightning_initial_import_plan(
                encoded_graph_stream,
                encoded_relational_stream,
                manifest,
                self.runtime.get()?.store.commit_epoch(),
                projection_freshness,
                checkpoint,
            )
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_plan_with_document_identities(
        &self,
        encoded_graph_stream: &str,
        encoded_relational_stream: &[u8],
        manifest: &HawDBLightningBootstrapManifest,
        projection_freshness: Option<&SearchProjectionFreshness>,
        checkpoint: Option<&HawDBLightningInitialImportCheckpoint>,
        document_identities: &[HawDBLightningInitialImportDocumentIdentity],
    ) -> Result<HawDBLightningInitialImportPlan> {
        Ok({
            hawdb_lightning_initial_import_plan_with_document_identities(
                encoded_graph_stream,
                encoded_relational_stream,
                manifest,
                self.runtime.get()?.store.commit_epoch(),
                projection_freshness,
                checkpoint,
                Some(document_identities),
            )
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_apply(
        &mut self,
        encoded_graph_stream: &str,
        encoded_relational_stream: &[u8],
        manifest: &HawDBLightningBootstrapManifest,
        projection_freshness: Option<&SearchProjectionFreshness>,
        checkpoint: Option<&HawDBLightningInitialImportCheckpoint>,
    ) -> Result<HawDBLightningInitialImportApplyReport> {
        self.hawdb_lightning_initial_import_apply_internal(
            encoded_graph_stream,
            encoded_relational_stream,
            manifest,
            projection_freshness,
            checkpoint,
            None,
        )
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_initial_import_apply_with_document_identities(
        &mut self,
        encoded_graph_stream: &str,
        encoded_relational_stream: &[u8],
        manifest: &HawDBLightningBootstrapManifest,
        projection_freshness: Option<&SearchProjectionFreshness>,
        checkpoint: Option<&HawDBLightningInitialImportCheckpoint>,
        document_identities: &[HawDBLightningInitialImportDocumentIdentity],
    ) -> Result<HawDBLightningInitialImportApplyReport> {
        self.hawdb_lightning_initial_import_apply_internal(
            encoded_graph_stream,
            encoded_relational_stream,
            manifest,
            projection_freshness,
            checkpoint,
            Some(document_identities),
        )
    }

    #[cfg(feature = "nowledge-integration")]
    pub(super) fn hawdb_lightning_initial_import_apply_internal(
        &mut self,
        encoded_graph_stream: &str,
        encoded_relational_stream: &[u8],
        manifest: &HawDBLightningBootstrapManifest,
        projection_freshness: Option<&SearchProjectionFreshness>,
        checkpoint: Option<&HawDBLightningInitialImportCheckpoint>,
        document_identities: Option<&[HawDBLightningInitialImportDocumentIdentity]>,
    ) -> Result<HawDBLightningInitialImportApplyReport> {
        self.ensure_writable()?;
        let mut blocker_codes = BTreeSet::new();
        let plan = hawdb_lightning_initial_import_plan_with_document_identities(
            encoded_graph_stream,
            encoded_relational_stream,
            manifest,
            self.runtime.get()?.store.commit_epoch(),
            projection_freshness,
            checkpoint,
            document_identities,
        );
        if !plan.ready_for_database_import {
            blocker_codes.insert("hawdb_lightning_database_streams_not_import_ready".to_string());
        }
        let source_fingerprint = hawdb_lightning_initial_import_source_fingerprint_key(manifest);
        if let Some(imported_source_fingerprint) = self
            .runtime
            .get()?
            .store
            .initial_import_source_fingerprint()
        {
            if imported_source_fingerprint == source_fingerprint && plan.ready_for_database_import {
                let (relational_table_count, relational_row_count) =
                    relational_state_counts(self.runtime.get()?.store.relational_state());
                return Ok(HawDBLightningInitialImportApplyReport {
                    applied: false,
                    ready_for_cutover: plan.ready_for_cutover,
                    database_commit_epoch: self.runtime.get()?.store.commit_epoch(),
                    node_count: self.runtime.get()?.store.basic_statistics().node_count as usize,
                    relationship_count: self
                        .runtime
                        .get()?
                        .store
                        .basic_statistics()
                        .relationship_count as usize,
                    relational_table_count,
                    relational_row_count,
                    plan,
                    blocker_codes: Vec::new(),
                });
            }
            if imported_source_fingerprint != source_fingerprint {
                blocker_codes.insert(
                    "hawdb_lightning_initial_import_source_fingerprint_mismatch".to_string(),
                );
            }
        }
        let statistics = self.runtime.get()?.store.basic_statistics();
        let target_has_only_engine_bootstrap = self.has_only_engine_system_schema_bootstrap()?;
        let relational_target_empty = self.runtime.get()?.store.relational_state().is_empty()
            || target_has_only_engine_bootstrap;
        let target_empty = statistics.node_count == 0
            && statistics.relationship_count == 0
            && relational_target_empty
            && self.runtime.get_mut()?.catalog.is_empty();
        if !target_empty {
            blocker_codes.insert("hawdb_lightning_initial_import_target_not_empty".to_string());
        }
        let snapshot = if blocker_codes.is_empty() {
            Some(parse_hawdb_lightning_graph_stream_export(
                encoded_graph_stream,
                Some(manifest),
            )?)
        } else {
            None
        };
        let relational_state = if blocker_codes.is_empty() {
            Some(
                hawdb_storage::relational::decode_relational_checkpoint(
                    encoded_relational_stream,
                    hawdb_storage::relational::RelationalDecodeLimits::checkpoint(),
                )
                .map_err(|error| HawDBError::Storage(error.to_string()))?
                .state,
            )
        } else {
            None
        };
        if let Some(snapshot) = &snapshot {
            for node in &snapshot.nodes {
                if node.labels.len() != 1 {
                    blocker_codes.insert(
                        "hawdb_lightning_initial_import_multi_label_node_unsupported".to_string(),
                    );
                    break;
                }
            }
        }
        if !blocker_codes.is_empty() {
            let (relational_table_count, relational_row_count) =
                relational_state_counts(self.runtime.get()?.store.relational_state());
            return Ok(HawDBLightningInitialImportApplyReport {
                applied: false,
                ready_for_cutover: false,
                database_commit_epoch: self.runtime.get()?.store.commit_epoch(),
                node_count: self.runtime.get()?.store.basic_statistics().node_count as usize,
                relationship_count: self
                    .runtime
                    .get()?
                    .store
                    .basic_statistics()
                    .relationship_count as usize,
                relational_table_count,
                relational_row_count,
                plan,
                blocker_codes: blocker_codes.into_iter().collect(),
            });
        }
        let snapshot = snapshot.expect("snapshot should be available without import blockers");
        let relational_state =
            relational_state.expect("relational state should be available without import blockers");
        Self::validate_hawdb_lightning_system_schema(&relational_state)?;
        let stable_id_mapping = StoreStableIdMapping {
            node_stable_ids: snapshot
                .nodes
                .iter()
                .filter_map(|node| {
                    node.stable_id
                        .as_ref()
                        .map(|stable_id| (NodeId(node.node_id), stable_id.clone()))
                })
                .collect(),
            relationship_stable_ids: snapshot
                .relationships
                .iter()
                .filter_map(|relationship| {
                    relationship
                        .stable_id
                        .as_ref()
                        .map(|stable_id| (RelId(relationship.relationship_id), stable_id.clone()))
                })
                .collect(),
        };
        let node_rows = snapshot
            .nodes
            .iter()
            .map(|node| {
                Ok((
                    NodeId(node.node_id),
                    single_import_label(node)?,
                    node.properties.clone(),
                ))
            })
            .collect::<Result<Vec<GraphSnapshotNodeImport>>>()?;
        let relationship_rows = snapshot
            .relationships
            .iter()
            .map(|relationship| {
                Ok((
                    RelId(relationship.relationship_id),
                    NodeId(relationship.source_node_id),
                    NodeId(relationship.target_node_id),
                    relationship.rel_type.clone(),
                    relationship.properties.clone(),
                ))
            })
            .collect::<Result<Vec<GraphSnapshotRelationshipImport>>>()?;
        {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime
                .store
                .import_hawdb_snapshot_rows_with_source_fingerprint(
                    &mut branch_runtime.catalog,
                    HawDBSnapshotRowsImport {
                        stable_id_mapping,
                        source_fingerprint,
                        nodes: node_rows,
                        relationships: relationship_rows,
                        relational_state,
                        target_has_only_engine_bootstrap,
                    },
                )
        }?;
        self.complete_required_relational_row_checkpoint("HawDB Lightning initial import")?;
        let updated_plan = hawdb_lightning_initial_import_plan_with_document_identities(
            encoded_graph_stream,
            encoded_relational_stream,
            manifest,
            self.runtime.get()?.store.commit_epoch(),
            projection_freshness,
            checkpoint,
            document_identities,
        );
        let (relational_table_count, relational_row_count) =
            relational_state_counts(self.runtime.get()?.store.relational_state());
        Ok(HawDBLightningInitialImportApplyReport {
            applied: true,
            ready_for_cutover: updated_plan.ready_for_cutover,
            database_commit_epoch: self.runtime.get()?.store.commit_epoch(),
            node_count: self.runtime.get()?.store.basic_statistics().node_count as usize,
            relationship_count: self
                .runtime
                .get()?
                .store
                .basic_statistics()
                .relationship_count as usize,
            relational_table_count,
            relational_row_count,
            plan: updated_plan,
            blocker_codes: Vec::new(),
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn hawdb_lightning_bootstrap_export_background_work_plan(
        &self,
        hint: BackgroundWorkHint,
    ) -> Result<Option<BackgroundWorkPlan>> {
        Ok({
            let estimated_operations =
                self.hawdb_lightning_bootstrap_export_estimated_operations()?;
            if estimated_operations == 0 {
                return Ok(None);
            }
            Some(BackgroundWorkPlan::background(
                WorkClass::Import,
                estimated_operations,
                hint,
            ))
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn prepare_background_hawdb_lightning_bootstrap_export(
        &mut self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
    ) -> Result<HawDBLightningBootstrapExport> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let estimated_operations = self.hawdb_lightning_bootstrap_export_estimated_operations()?;
        if estimated_operations == 0 {
            return self.prepare_hawdb_lightning_bootstrap_export();
        }
        let request = WorkRequest::background(WorkClass::Import, estimated_operations);
        policy.admit_or_refuse(state, &request)?;
        self.prepare_hawdb_lightning_bootstrap_export()
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn prepare_scheduled_background_hawdb_lightning_bootstrap_export(
        &mut self,
    ) -> Result<HawDBLightningBootstrapExport> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let estimated_operations = self.hawdb_lightning_bootstrap_export_estimated_operations()?;
        if estimated_operations == 0 {
            return self.prepare_hawdb_lightning_bootstrap_export();
        }
        let scheduler = self.local_qos_scheduler_for_work();
        let permit = scheduler.try_start_or_refuse(WorkRequest::background(
            WorkClass::Import,
            estimated_operations,
        ))?;

        let result = self.prepare_hawdb_lightning_bootstrap_export();
        permit.finish_with_outcome(result.is_ok());
        result
    }

    #[cfg(feature = "nowledge-integration")]
    pub(super) fn hawdb_lightning_bootstrap_export_estimated_operations(&self) -> Result<usize> {
        Ok({
            let runtime = self.runtime.get()?;
            let statistics = runtime.store.basic_statistics();
            let graph_total = statistics
                .node_count
                .saturating_add(statistics.relationship_count);
            let relational_total = runtime
                .store
                .relational_state()
                .table_schemas()
                .map(|schema| {
                    1usize.saturating_add(runtime.store.relational_state().row_count(&schema.name))
                })
                .fold(0usize, usize::saturating_add)
                .saturating_add(runtime.store.relational_state().overflow_segment_count());
            usize::try_from(graph_total)
                .unwrap_or(usize::MAX)
                .saturating_add(relational_total)
        })
    }

    #[cfg(test)]
    pub(crate) fn statistics(&self) -> Result<GraphStatistics> {
        Ok({
            self.runtime
                .get()?
                .store
                .statistics(&self.runtime.get()?.catalog)
        })
    }

    pub fn refresh_optimizer_statistics_external(
        &mut self,
        options: &crate::store::OptimizerStatisticsRefreshOptions,
    ) -> Result<crate::store::OptimizerStatisticsRefreshReport> {
        self.refresh_optimizer_statistics_external_optional(options)?
            .ok_or_else(|| {
                HawDBError::Execution(
                    "optimizer statistics refresh was discarded because the store changed before publication".to_string(),
                )
            })
    }

    /// Computes refreshed optimizer statistics from a pinned read snapshot
    /// without holding the database write guard, then swaps them in under a
    /// short write guard (#2033). Returns `Ok(None)` if concurrent writes
    /// exceeded the bounded dirty-delta window or published newer statistics,
    /// leaving live statistics intact and incrementing
    /// `background_refresh_discarded`.
    fn refresh_optimizer_statistics_external_optional(
        &mut self,
        options: &crate::store::OptimizerStatisticsRefreshOptions,
    ) -> Result<Option<crate::store::OptimizerStatisticsRefreshReport>> {
        self.ensure_writable()?;
        options.validate()?;
        let (snapshot_store, snapshot_dirty_state, catalog, out_of_core, pin) = {
            let branch_runtime = self.runtime.get()?;
            if !branch_runtime.store.has_durable_storage() {
                return Err(HawDBError::Execution(
                    "external optimizer statistics refresh requires durable storage".to_string(),
                ));
            }
            let (_view, pin) = Self::pin_runtime_read_view(&branch_runtime);
            (
                // Read-only statistics scan: physical retention is already held
                // by `pin`, so avoid pinning MVCC conflict history (#2163).
                branch_runtime.store.snapshot_for_read(),
                branch_runtime.store.advanced_statistics_dirty_snapshot(),
                branch_runtime.catalog.clone(),
                branch_runtime.store.is_out_of_core(),
                pin,
            )
        };
        let computed = snapshot_store.compute_optimizer_statistics_external(&catalog, options);
        drop(snapshot_store);
        drop(pin);
        let (statistics, mut report) = computed?;
        let started;
        let outcome = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            started = std::time::Instant::now();
            branch_runtime_access.store.install_refreshed_statistics(
                statistics,
                report.source_commit_epoch,
                snapshot_dirty_state,
            )
        };
        self.runtime
            .get()?
            .store
            .record_optimizer_statistics_refresh_write_guard_hold(started.elapsed());
        let (previous_statistics, previous_dirty_state) = match outcome {
            hawdb_storage::store::StatisticsInstallOutcome::Installed {
                previous_statistics,
                previous_dirty_state,
            } => (previous_statistics, previous_dirty_state),
            hawdb_storage::store::StatisticsInstallOutcome::Discarded => return Ok(None),
        };
        if out_of_core {
            if let Err(error) = self.checkpoint() {
                self.runtime
                    .get_mut()?
                    .store
                    .restore_checkpoint_statistics(*previous_statistics, previous_dirty_state);
                return Err(error);
            }
            report.checkpoint_persisted = true;
        }
        self.evict_planning_caches(PlanningEviction::GraphStatistics)?;
        Ok(Some(report))
    }

    /// Release the selected runtime's shared physical plans, derived schema
    /// and statistics snapshots, graph bindings and SQL templates. Resets
    /// cache counters. Does not modify authoritative statistics, catalog,
    /// prepared handles or private reader caches. Concurrent requests may
    /// repopulate caches during or after the call.
    pub fn clear_query_caches(&self) -> Result<()> {
        self.evict_planning_caches(PlanningEviction::All)
    }

    fn evict_planning_caches(&self, scope: PlanningEviction) -> Result<()> {
        let runtime = self.runtime.get()?;
        {
            let mut planning = runtime.optimizer_planning_cache.borrow_mut();
            match scope {
                PlanningEviction::GraphStatistics => planning.invalidate_statistics(),
                PlanningEviction::All => planning.invalidate(),
            }
        }
        let fresh = PlanCache::with_byte_limits(
            self.config.max_plan_cache_entries,
            Some(self.config.max_physical_plan_cache_bytes),
            Some(self.config.max_physical_plan_cache_entry_bytes),
        );
        // Release potentially large plan trees after releasing the shared guard.
        let retired = std::mem::replace(&mut *runtime.plan_cache.borrow_mut(), fresh);
        drop(retired);
        // Graph statistics affect graph plan cost. SQL templates bind
        // independently against a relational schema epoch and parameter shape.
        if matches!(scope, PlanningEviction::All) {
            runtime.relational_plan_template_cache.clear();
        }
        Ok(())
    }

    /// Recomputes resident optimizer statistics synchronously and publishes
    /// them for planning. Tests and diagnostics use it to remove statistics
    /// lag; production refresh is the background statistics task (#2017).
    #[doc(hidden)]
    pub fn refresh_optimizer_statistics_now(&mut self) -> Result<()> {
        self.ensure_writable()?;
        let started;
        let refreshed = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            started = std::time::Instant::now();
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime
                .store
                .refresh_resident_optimizer_statistics_now(&branch_runtime.catalog)
        };
        self.runtime
            .get()?
            .store
            .record_optimizer_statistics_refresh_write_guard_hold(started.elapsed());
        refreshed?;
        self.evict_planning_caches(PlanningEviction::GraphStatistics)
    }

    /// Which optimizer-statistics path planning uses, the cached
    /// distributions' commit lag and dirty operations, and full
    /// recomputations by caller site (#2017).
    pub fn optimizer_statistics_maintenance_report(
        &self,
    ) -> Result<crate::store::OptimizerStatisticsMaintenanceReport> {
        Ok(self
            .runtime
            .get()?
            .store
            .optimizer_statistics_maintenance_report())
    }

    pub(super) fn optimizer_statistics_refresh_work(
        &self,
    ) -> Result<Option<OptimizerStatisticsRefreshWork>> {
        Ok({
            if self.config.read_only {
                return Ok(None);
            }
            self.runtime
                .get()?
                .store
                .optimizer_statistics_refresh_work(&self.runtime.get()?.catalog)
        })
    }

    /// Background work plan for an optimizer-statistics refresh, admitted
    /// under the database's local QoS policy.
    pub fn optimizer_statistics_refresh_background_work_plan(
        &self,
        hint: BackgroundWorkHint,
    ) -> Result<Option<BackgroundWorkPlan>> {
        let policy = *self.local_qos_scheduler().policy();
        self.optimizer_statistics_refresh_background_work_plan_for(&policy, hint)
    }

    /// A statistics refresh is one whole-graph maintenance pass. Its size is
    /// bounded by its own allowance (`max_input_records` and the refresh
    /// memory budget), not by the per-task operation cap meant for
    /// incremental background units. Its QoS charge is therefore its record
    /// count clamped to `policy`'s per-task cap: a small graph is charged its
    /// records, a large graph one full task slot. Background enablement, the
    /// total and per-class budgets, and memory admission still apply (#2017).
    fn optimizer_statistics_refresh_background_work_plan_for(
        &self,
        policy: &LocalQosPolicy,
        mut hint: BackgroundWorkHint,
    ) -> Result<Option<BackgroundWorkPlan>> {
        let Some(work) = self.optimizer_statistics_refresh_work()? else {
            return Ok(None);
        };
        hint.recent_delta_operations = hint
            .recent_delta_operations
            .max(work.recent_delta_operations);
        hint.source_graph_commit_lag = hint.source_graph_commit_lag.max(work.source_commit_lag);
        let charged_operations = policy
            .max_background_operations
            .map_or(work.estimated_operations, |cap| {
                work.estimated_operations.min(cap.max(1))
            });
        Ok(Some(BackgroundWorkPlan::background(
            WorkClass::Projection,
            charged_operations,
            hint,
        )))
    }

    /// Admits the refresh's declared memory budget with the runtime governor,
    /// if one is bound, without waiting. `None` means memory admission is
    /// unavailable now: the refresh is skipped and counted, and a later
    /// maintenance pass retries.
    fn admit_optimizer_statistics_refresh_memory(
        &self,
        options: &crate::store::OptimizerStatisticsRefreshOptions,
    ) -> Result<Option<Option<hawdb_qos::RuntimePermit>>> {
        let Some(governor) = &self.runtime_governor else {
            return Ok(Some(None));
        };
        match governor.try_admit(
            hawdb_qos::RuntimeWorkRequest::background_maintenance(
                u64::try_from(options.memory_budget_bytes).unwrap_or(u64::MAX),
            )
            .with_label("optimizer_statistics"),
        ) {
            Ok(permit) => Ok(Some(Some(permit))),
            Err(_) => {
                self.runtime
                    .get()?
                    .store
                    .record_optimizer_statistics_refresh_skipped();
                Ok(None)
            }
        }
    }

    fn record_optimizer_statistics_refresh_refusal<T>(&self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.runtime
                .get()?
                .store
                .record_optimizer_statistics_refresh_refused();
        }
        result
    }

    /// Refreshes optimizer statistics as background work admitted by
    /// `policy`. Returns `None` when no refresh is due or memory admission is
    /// unavailable (the skip is counted; it never waits).
    pub fn refresh_background_optimizer_statistics(
        &mut self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        options: &crate::store::OptimizerStatisticsRefreshOptions,
        hint: BackgroundWorkHint,
    ) -> Result<Option<crate::store::OptimizerStatisticsRefreshReport>> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let Some(plan) =
            self.optimizer_statistics_refresh_background_work_plan_for(policy, hint)?
        else {
            return Ok(None);
        };
        self.record_optimizer_statistics_refresh_refusal(
            policy.admit_or_refuse(state, &plan.request),
        )?;
        let Some(_memory) = self.admit_optimizer_statistics_refresh_memory(options)? else {
            return Ok(None);
        };
        self.refresh_optimizer_statistics_external_optional(options)
    }

    /// Like [`Self::refresh_background_optimizer_statistics`], admitted and
    /// tracked by the database's local QoS scheduler.
    pub fn refresh_scheduled_background_optimizer_statistics(
        &mut self,
        options: &crate::store::OptimizerStatisticsRefreshOptions,
        hint: BackgroundWorkHint,
    ) -> Result<Option<crate::store::OptimizerStatisticsRefreshReport>> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let scheduler = self.local_qos_scheduler_for_work();
        let Some(plan) =
            self.optimizer_statistics_refresh_background_work_plan_for(scheduler.policy(), hint)?
        else {
            return Ok(None);
        };
        let permit = self.record_optimizer_statistics_refresh_refusal(
            scheduler.try_start_or_refuse(plan.request),
        )?;
        let Some(_memory) = self.admit_optimizer_statistics_refresh_memory(options)? else {
            permit.finish_with_outcome(true);
            return Ok(None);
        };

        let result = self.refresh_optimizer_statistics_external_optional(options);
        permit.finish_with_outcome(result.is_ok());
        result
    }

    #[cfg(test)]
    pub(crate) fn basic_statistics(&self) -> Result<crate::schema::BasicGraphStatistics> {
        Ok(self.runtime.get()?.store.basic_statistics())
    }

    pub fn basic_statistics_consistency_report(&self) -> Result<BasicStatisticsConsistencyReport> {
        Ok({
            self.runtime
                .get()?
                .store
                .basic_statistics_consistency_report()
        })
    }

    pub fn adjacency_consistency_report(&self) -> Result<AdjacencyConsistencyReport> {
        Ok(self.runtime.get()?.store.adjacency_consistency_report())
    }

    pub fn adjacency_consolidation_plan(&self) -> Result<AdjacencyConsolidationPlan> {
        Ok(self.runtime.get()?.store.adjacency_consolidation_plan())
    }

    /// Corrections of the incrementally maintained adjacency debt
    /// (`StoragePressureSnapshot::adjacency_debt_entries`): each time a
    /// consolidation planning walk found a direction's maintained total
    /// different from the walked value and corrected it, and each time a
    /// write found a direction's total below the value it removed and
    /// saturated it at zero instead of wrapping. Zero unless that maintenance
    /// has a bug; nonzero values are worth reporting (#2112).
    pub fn adjacency_debt_corrections(&self) -> Result<u64> {
        Ok(self.runtime.get()?.store.adjacency_debt_corrections())
    }

    pub fn storage_checkpoint_background_work_plan(
        &self,
        hint: BackgroundWorkHint,
    ) -> Result<Option<BackgroundWorkPlan>> {
        let policy = *self.local_qos_scheduler().policy();
        self.storage_checkpoint_background_work_plan_for(&policy, hint)
    }

    /// A storage checkpoint is one whole-store durability pass whose cost is
    /// bounded by the store's dirty delta and checkpoint working-memory floor,
    /// not by the per-task operation cap meant for incremental background
    /// units. Its QoS charge is therefore the estimated operation count
    /// clamped to `policy`'s per-task cap: a small store is charged its real
    /// count, a large store one full task slot. Background enablement, the
    /// total and per-class budgets, and stricter host limits still apply
    /// (#2034, mirroring #2031).
    fn storage_checkpoint_background_work_plan_for(
        &self,
        policy: &LocalQosPolicy,
        mut hint: BackgroundWorkHint,
    ) -> Result<Option<BackgroundWorkPlan>> {
        if self.config.read_only {
            return Ok(None);
        }
        let pressure = self.storage_pressure_snapshot()?;
        if !pressure.recommends_checkpoint() {
            return Ok(None);
        }
        let estimated_operations = self.runtime.get()?.store.checkpoint_estimated_operations();
        hint.recent_delta_operations = hint.recent_delta_operations.max(estimated_operations);
        hint.source_graph_commit_lag = hint.source_graph_commit_lag.max(
            pressure
                .current_commit_epoch
                .saturating_sub(pressure.checkpoint_commit_epoch),
        );
        hint.staleness_millis = hint.staleness_millis.max(pressure.wal_age_millis);
        let charged_operations = policy
            .max_background_operations
            .map_or(estimated_operations, |cap| {
                estimated_operations.min(cap.max(1))
            });
        Ok(Some(BackgroundWorkPlan::background(
            WorkClass::Mutation,
            charged_operations,
            hint,
        )))
    }

    /// Attempts pressure-triggered checkpoint work under the supplied background
    /// policy. For an explicit App-triggered checkpoint, use [`Self::checkpoint`].
    pub fn checkpoint_background(
        &mut self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        hint: BackgroundWorkHint,
    ) -> Result<()> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let Some(plan) = self.storage_checkpoint_background_work_plan_for(policy, hint)? else {
            return Ok(());
        };
        policy.admit_or_refuse(state, &plan.request)?;
        self.checkpoint()
    }

    /// Attempts pressure-triggered checkpoint work under the local background
    /// scheduler. For an explicit App-triggered checkpoint, use [`Self::checkpoint`].
    pub fn checkpoint_scheduled_background(&mut self, hint: BackgroundWorkHint) -> Result<()> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let scheduler = self.local_qos_scheduler_for_work();
        let Some(plan) =
            self.storage_checkpoint_background_work_plan_for(scheduler.policy(), hint)?
        else {
            return Ok(());
        };
        let permit = scheduler.try_start_or_refuse(plan.request)?;
        let result = self.checkpoint();
        permit.finish_with_outcome(result.is_ok());
        result
    }

    pub fn adjacency_consolidation_background_work_plan(
        &self,
        max_estimated_entries: usize,
        hint: BackgroundWorkHint,
    ) -> Result<Option<BackgroundWorkPlan>> {
        Ok({
            let estimated_entries = self
                .runtime
                .get()?
                .store
                .bounded_adjacency_consolidation_estimated_entries(max_estimated_entries);
            (estimated_entries > 0).then(|| {
                BackgroundWorkPlan::background(WorkClass::Mutation, estimated_entries, hint)
            })
        })
    }

    pub fn consolidate_bounded_adjacency_deltas(
        &mut self,
        max_estimated_entries: usize,
    ) -> Result<AdjacencyConsolidationReport> {
        Ok({
            self.runtime
                .get_mut()?
                .store
                .consolidate_bounded_adjacency_deltas(max_estimated_entries)
        })
    }

    pub fn consolidate_bounded_background_adjacency_deltas(
        &mut self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        max_estimated_entries: usize,
    ) -> Result<AdjacencyConsolidationReport> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let estimated_entries = self
            .runtime
            .get()?
            .store
            .bounded_adjacency_consolidation_estimated_entries(max_estimated_entries);
        if estimated_entries == 0 {
            return self.consolidate_bounded_adjacency_deltas(max_estimated_entries);
        }
        policy.admit_or_refuse(
            state,
            &WorkRequest::background(WorkClass::Mutation, estimated_entries),
        )?;
        self.consolidate_bounded_adjacency_deltas(max_estimated_entries)
    }

    pub fn consolidate_bounded_scheduled_background_adjacency_deltas(
        &mut self,
        max_estimated_entries: usize,
    ) -> Result<AdjacencyConsolidationReport> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let estimated_entries = self
            .runtime
            .get()?
            .store
            .bounded_adjacency_consolidation_estimated_entries(max_estimated_entries);
        if estimated_entries == 0 {
            return self.consolidate_bounded_adjacency_deltas(max_estimated_entries);
        }
        let scheduler = self.local_qos_scheduler_for_work();
        let permit = scheduler.try_start_or_refuse(WorkRequest::background(
            WorkClass::Mutation,
            estimated_entries,
        ))?;

        let result = Ok(self.consolidate_bounded_adjacency_deltas(max_estimated_entries)?);
        permit.finish_with_outcome(result.is_ok());
        result
    }

    pub fn degree_statistics_consistency_report(
        &self,
    ) -> Result<DegreeStatisticsConsistencyReport> {
        Ok({
            self.runtime
                .get()?
                .store
                .degree_statistics_consistency_report()
        })
    }

    pub fn distinct_value_statistics_consistency_report(
        &self,
    ) -> Result<DistinctValueStatisticsConsistencyReport> {
        Ok({
            self.runtime
                .get()?
                .store
                .distinct_value_statistics_consistency_report(&self.runtime.get()?.catalog)
        })
    }

    pub fn property_index_consistency_report(&self) -> Result<PropertyIndexConsistencyReport> {
        Ok({
            self.runtime
                .get()?
                .store
                .property_index_consistency_report(&self.runtime.get()?.catalog)
        })
    }

    #[cfg(test)]
    pub(crate) fn property_indexes(&self) -> Result<Vec<IndexDescriptor>> {
        Ok({
            self.runtime
                .get()?
                .catalog
                .property_indexes()
                .cloned()
                .collect()
        })
    }

    #[cfg(test)]
    pub(crate) fn composite_property_indexes(&self) -> Result<Vec<CompositeIndexDescriptor>> {
        Ok({
            self.runtime
                .get()?
                .catalog
                .composite_property_indexes()
                .cloned()
                .collect()
        })
    }

    pub fn rebuild_bounded_property_index_projections(
        &mut self,
        max_estimated_operations: usize,
    ) -> Result<QueryOutput> {
        Ok({
            property_index_projection_rebuild_output({
                let mut branch_runtime_access = self.runtime.get_mut()?;
                let branch_runtime = &mut *branch_runtime_access;
                branch_runtime
                    .store
                    .rebuild_bounded_property_index_projections(
                        &branch_runtime.catalog,
                        max_estimated_operations,
                    )
            })
        })
    }

    pub fn property_index_projection_background_work_plan(
        &self,
        hint: BackgroundWorkHint,
    ) -> Result<Option<BackgroundWorkPlan>> {
        Ok({
            let estimated_operations = self
                .runtime
                .get()?
                .store
                .property_index_projection_estimated_operations(&self.runtime.get()?.catalog);
            if estimated_operations == 0 {
                return Ok(None);
            }
            Some(BackgroundWorkPlan::background(
                WorkClass::Projection,
                estimated_operations,
                hint,
            ))
        })
    }

    pub fn rebuild_bounded_background_property_index_projections(
        &mut self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        max_estimated_operations: usize,
    ) -> Result<QueryOutput> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let estimated_operations = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime
                .store
                .bounded_property_index_projection_estimated_operations(
                    &branch_runtime.catalog,
                    max_estimated_operations,
                )
        };
        if estimated_operations == 0 {
            return self.rebuild_bounded_property_index_projections(max_estimated_operations);
        }
        let request = WorkRequest::background(WorkClass::Projection, estimated_operations);
        policy.admit_or_refuse(state, &request)?;
        self.rebuild_bounded_property_index_projections(max_estimated_operations)
    }

    pub fn rebuild_bounded_scheduled_background_property_index_projections(
        &mut self,
        max_estimated_operations: usize,
    ) -> Result<QueryOutput> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let estimated_operations = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime
                .store
                .bounded_property_index_projection_estimated_operations(
                    &branch_runtime.catalog,
                    max_estimated_operations,
                )
        };
        if estimated_operations == 0 {
            return self.rebuild_bounded_property_index_projections(max_estimated_operations);
        }
        let scheduler = self.local_qos_scheduler_for_work();
        let permit = scheduler.try_start_or_refuse(WorkRequest::background(
            WorkClass::Projection,
            estimated_operations,
        ))?;

        let result = Ok(self.rebuild_bounded_property_index_projections(max_estimated_operations)?);
        permit.finish_with_outcome(result.is_ok());
        result
    }

    #[cfg(test)]
    pub(crate) fn unique_constraints(&self) -> Result<Vec<ConstraintDescriptor>> {
        Ok({
            self.runtime
                .get()?
                .catalog
                .unique_constraints()
                .cloned()
                .collect()
        })
    }

    #[cfg(test)]
    pub(crate) fn node_property_exists_constraints(&self) -> Result<Vec<ConstraintDescriptor>> {
        Ok({
            self.runtime
                .get()?
                .catalog
                .node_property_exists_constraints()
                .cloned()
                .collect()
        })
    }

    #[cfg(test)]
    pub(crate) fn relationship_property_exists_constraints(
        &self,
    ) -> Result<Vec<ConstraintDescriptor>> {
        Ok({
            self.runtime
                .get()?
                .catalog
                .relationship_property_exists_constraints()
                .cloned()
                .collect()
        })
    }

    #[cfg(test)]
    pub(crate) fn relationship_unique_constraints(&self) -> Result<Vec<ConstraintDescriptor>> {
        Ok({
            self.runtime
                .get()?
                .catalog
                .relationship_unique_constraints()
                .cloned()
                .collect()
        })
    }

    #[cfg(test)]
    pub(crate) fn table_descriptors(&self) -> Result<Vec<TableDescriptor>> {
        Ok({
            self.runtime
                .get()?
                .catalog
                .table_descriptors()
                .cloned()
                .collect()
        })
    }

    #[cfg(test)]
    pub(crate) fn property_descriptors(&self) -> Result<Vec<PropertyDescriptor>> {
        Ok({
            self.runtime
                .get()?
                .catalog
                .property_descriptors()
                .cloned()
                .collect()
        })
    }

    /// Declared property descriptors with their tables, types, states and
    /// defaults, so callers can check them against their own schema files.
    /// A database written before property defaults existed reports
    /// `default: None` for every descriptor.
    pub fn property_schemas(&self) -> Result<Vec<crate::schema::PropertySchema>> {
        Ok(self.runtime.get()?.catalog.property_schemas())
    }

    pub fn plan_schema_maintenance(&self) -> Result<QueryOutput> {
        Ok({
            let rows: Vec<Row> = self
                .runtime
                .get()?
                .store
                .plan_schema_maintenance(&self.runtime.get()?.catalog)
                .into_iter()
                .map(|item| {
                    BTreeMap::from([
                        ("object_type".to_string(), Value::String(item.object_type)),
                        ("object".to_string(), Value::String(item.object)),
                        (
                            "from_state".to_string(),
                            schema_state_value(item.from_state),
                        ),
                        (
                            "to_state".to_string(),
                            item.to_state.map(schema_state_value).unwrap_or(Value::Null),
                        ),
                        ("action".to_string(), Value::String(item.action)),
                        (
                            "estimated_operations".to_string(),
                            Value::Int(
                                i64::try_from(item.estimated_operations).unwrap_or(i64::MAX),
                            ),
                        ),
                    ])
                })
                .collect();
            QueryOutput::from_query_rows(rows.into())
        })
    }

    pub fn schema_maintenance_background_work_plan(
        &self,
        hint: BackgroundWorkHint,
    ) -> Result<Option<BackgroundWorkPlan>> {
        Ok({
            let estimated_operations = self.schema_maintenance_estimated_operations()?;
            if estimated_operations == 0 {
                return Ok(None);
            }
            Some(BackgroundWorkPlan::background(
                WorkClass::Mutation,
                estimated_operations,
                hint,
            ))
        })
    }

    pub fn run_schema_maintenance(&mut self) -> Result<QueryOutput> {
        self.ensure_writable()?;
        let actions = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime
                .store
                .run_schema_maintenance(&mut branch_runtime.catalog)
        }?;
        Ok(schema_maintenance_actions_output(actions))
    }

    pub fn run_bounded_schema_maintenance(
        &mut self,
        max_estimated_operations: usize,
    ) -> Result<QueryOutput> {
        self.ensure_writable()?;
        let actions = {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime.store.run_bounded_schema_maintenance(
                &mut branch_runtime.catalog,
                max_estimated_operations,
            )
        }?;
        Ok(schema_maintenance_actions_output(actions))
    }

    pub fn run_background_schema_maintenance(
        &mut self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        estimated_operations: usize,
    ) -> Result<QueryOutput> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let request = WorkRequest::background(WorkClass::Mutation, estimated_operations);
        policy.admit_or_refuse(state, &request)?;
        self.run_schema_maintenance()
    }

    pub fn run_bounded_background_schema_maintenance(
        &mut self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        max_estimated_operations: usize,
    ) -> Result<QueryOutput> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let estimated_operations =
            self.bounded_schema_maintenance_estimated_operations(max_estimated_operations)?;
        if estimated_operations == 0 {
            return self.run_bounded_schema_maintenance(max_estimated_operations);
        }
        let request = WorkRequest::background(WorkClass::Mutation, estimated_operations);
        policy.admit_or_refuse(state, &request)?;
        self.run_bounded_schema_maintenance(max_estimated_operations)
    }

    pub fn run_planned_background_schema_maintenance(
        &mut self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
    ) -> Result<QueryOutput> {
        self.run_background_schema_maintenance(
            policy,
            state,
            self.schema_maintenance_estimated_operations()?,
        )
    }

    pub fn run_scheduled_background_schema_maintenance(
        &mut self,
        estimated_operations: usize,
    ) -> Result<QueryOutput> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let scheduler = self.local_qos_scheduler_for_work();
        let permit = scheduler.try_start_or_refuse(WorkRequest::background(
            WorkClass::Mutation,
            estimated_operations,
        ))?;

        let result = self.run_schema_maintenance();
        permit.finish_with_outcome(result.is_ok());
        result
    }

    pub fn run_bounded_scheduled_background_schema_maintenance(
        &mut self,
        max_estimated_operations: usize,
    ) -> Result<QueryOutput> {
        self.ensure_runtime_capability(hawdb_core::RuntimeCapability::BackgroundMaintenance)?;
        let estimated_operations =
            self.bounded_schema_maintenance_estimated_operations(max_estimated_operations)?;
        if estimated_operations == 0 {
            return self.run_bounded_schema_maintenance(max_estimated_operations);
        }
        let scheduler = self.local_qos_scheduler_for_work();
        let permit = scheduler.try_start_or_refuse(WorkRequest::background(
            WorkClass::Mutation,
            estimated_operations,
        ))?;

        let result = self.run_bounded_schema_maintenance(max_estimated_operations);
        permit.finish_with_outcome(result.is_ok());
        result
    }

    pub fn run_planned_scheduled_background_schema_maintenance(&mut self) -> Result<QueryOutput> {
        self.run_scheduled_background_schema_maintenance(
            self.schema_maintenance_estimated_operations()?,
        )
    }

    pub(super) fn schema_maintenance_estimated_operations(&self) -> Result<usize> {
        Ok({
            self.runtime
                .get()?
                .store
                .plan_schema_maintenance(&self.runtime.get()?.catalog)
                .into_iter()
                .map(|item| item.estimated_operations)
                .fold(0usize, usize::saturating_add)
        })
    }

    pub(super) fn bounded_schema_maintenance_estimated_operations(
        &self,
        max_estimated_operations: usize,
    ) -> Result<usize> {
        let items = self
            .runtime
            .get()?
            .store
            .plan_schema_maintenance(&self.runtime.get()?.catalog);
        Ok({
            let mut used_estimated_operations = 0usize;
            for item in items {
                let Some(next) = used_estimated_operations.checked_add(item.estimated_operations)
                else {
                    continue;
                };
                if next <= max_estimated_operations {
                    used_estimated_operations = next;
                }
            }
            used_estimated_operations
        })
    }

    #[cfg(test)]
    pub(crate) fn projected_graph_statuses(
        &self,
    ) -> Result<Vec<crate::store::ProjectedGraphStatus>> {
        Ok(self.runtime.get()?.store.projected_graph_statuses())
    }

    pub fn rebuild_projected_graph_artifacts(&mut self) -> Result<()> {
        self.ensure_writable()?;
        let _suspension = self.runtime.suspend_automatic_checkpoint()?;
        // This derived write has no WAL record, so the next candidate must
        // capture the rebuilt runtime rather than reuse the prior source.
        self.runtime.release_suspended_checkpoint_source()?;
        {
            let mut branch_runtime_access = self.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            branch_runtime
                .store
                .rebuild_projected_graph_artifacts(&branch_runtime.catalog)
        }
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn background_maintenance_candidates(
        &self,
        search_index: Option<&SearchIndex>,
        options: BackgroundMaintenanceOptions,
    ) -> Result<Vec<BackgroundMaintenanceCandidate>> {
        let policy = *self.local_qos_scheduler().policy();
        self.background_maintenance_candidates_for(search_index, &policy, options)
    }

    #[cfg(feature = "nowledge-integration")]
    fn background_maintenance_candidates_for(
        &self,
        search_index: Option<&SearchIndex>,
        policy: &LocalQosPolicy,
        options: BackgroundMaintenanceOptions,
    ) -> Result<Vec<BackgroundMaintenanceCandidate>> {
        Ok({
            let mut candidates = Vec::new();

            if options.include_storage_checkpoint
                && let Some(plan) =
                    self.storage_checkpoint_background_work_plan_for(policy, options.hint.clone())?
            {
                candidates.push(BackgroundMaintenanceCandidate::new(
                    BackgroundMaintenanceKind::StorageCheckpoint,
                    plan,
                ));
            }

            if options.include_schema_maintenance
                && let Some(plan) =
                    self.schema_maintenance_background_work_plan(options.hint.clone())?
            {
                candidates.push(BackgroundMaintenanceCandidate::new(
                    BackgroundMaintenanceKind::SchemaMaintenance,
                    plan,
                ));
            }

            if options.include_property_index_projection
                && let Some(plan) =
                    self.property_index_projection_background_work_plan(options.hint.clone())?
            {
                candidates.push(BackgroundMaintenanceCandidate::new(
                    BackgroundMaintenanceKind::PropertyIndexProjection,
                    plan,
                ));
            }

            if options.include_optimizer_statistics_refresh
                && let Some(plan) =
                    self.optimizer_statistics_refresh_background_work_plan(options.hint.clone())?
            {
                candidates.push(BackgroundMaintenanceCandidate::new(
                    BackgroundMaintenanceKind::OptimizerStatisticsRefresh,
                    plan,
                ));
            }

            if let Some(delta_request) = &options.search_projection_graph_delta {
                let plan = match search_index {
                    Some(search_index) => self
                        .search_projection_graph_delta_freshness_background_work_plan(
                            search_index,
                            delta_request,
                            options.hint.clone(),
                        )?,
                    None => self.search_projection_graph_delta_background_work_plan(
                        delta_request,
                        options.hint.clone(),
                    ),
                };
                if let Some(plan) = plan {
                    candidates.push(
                        BackgroundMaintenanceCandidate::new(
                            BackgroundMaintenanceKind::SearchProjectionGraphDelta,
                            plan,
                        )
                        .with_search_projection_graph_delta(delta_request.clone()),
                    );
                }
            } else if options.include_search_projection_graph_delta_freshness
                && let Some(search_index) = search_index
            {
                let executable_request = self
                    .build_search_projection_graph_delta_request_from_freshness(search_index, None)
                    .ok()
                    .flatten();
                if let Some(request) = executable_request {
                    if let Some(plan) = self
                        .search_projection_graph_delta_freshness_background_work_plan(
                            search_index,
                            &request,
                            options.hint.clone(),
                        )?
                    {
                        candidates.push(
                            BackgroundMaintenanceCandidate::new(
                                BackgroundMaintenanceKind::SearchProjectionGraphDelta,
                                plan,
                            )
                            .with_search_projection_graph_delta(request),
                        );
                    }
                } else if let Some(plan) = self
                    .search_projection_freshness_lag_background_work_plan(
                        search_index,
                        options.hint.clone(),
                    )?
                {
                    candidates.push(BackgroundMaintenanceCandidate::new(
                        BackgroundMaintenanceKind::SearchProjectionGraphDelta,
                        plan,
                    ));
                }
            }

            if let Some(search_index) = search_index {
                if options.include_search_projection_rebuild {
                    let mut hint = options.hint.clone();
                    if hint.source_graph_commit_lag == 0 {
                        hint.source_graph_commit_lag = search_projection_commit_lag(
                            search_index,
                            self.runtime
                                .get()?
                                .store
                                .search_projection_changefeed_status()
                                .required_projection_commit_epoch(),
                        );
                    }
                    if let Some(plan) =
                        self.search_projection_rebuild_background_work_plan(search_index, hint)?
                    {
                        candidates.push(BackgroundMaintenanceCandidate::new(
                            BackgroundMaintenanceKind::SearchProjectionRebuild,
                            plan,
                        ));
                    }
                }

                if options.include_search_projection_metadata_repair
                    && let Some(plan) = self
                        .search_projection_metadata_repair_background_work_plan(
                            search_index,
                            options.hint.clone(),
                        )?
                {
                    candidates.push(BackgroundMaintenanceCandidate::new(
                        BackgroundMaintenanceKind::SearchProjectionMetadataRepair,
                        plan,
                    ));
                }
            }

            if options.include_hawdb_lightning_bootstrap_export
                && let Some(plan) = self
                    .hawdb_lightning_bootstrap_export_background_work_plan(options.hint.clone())?
            {
                candidates.push(BackgroundMaintenanceCandidate::new(
                    BackgroundMaintenanceKind::HawDBLightningBootstrapExport,
                    plan,
                ));
            }

            if options.include_external_content_artifact_jobs
                && let Some(plan) = self.external_content_artifact_job_background_work_plan(
                    options.hint,
                    options.external_content_artifact_estimated_operations,
                )
            {
                candidates.push(BackgroundMaintenanceCandidate::new(
                    BackgroundMaintenanceKind::ExternalContentArtifactJob,
                    plan,
                ));
            }

            candidates
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn rank_background_maintenance(
        &self,
        search_index: Option<&SearchIndex>,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        options: BackgroundMaintenanceOptions,
    ) -> Result<Vec<RankedBackgroundMaintenance>> {
        Ok({
            let candidates =
                self.background_maintenance_candidates_for(search_index, policy, options)?;
            let plans = candidates
                .iter()
                .map(|candidate| candidate.plan.clone())
                .collect::<Vec<_>>();
            policy
                .rank_background_work(state, &plans)
                .into_iter()
                .map(|ranked| {
                    let candidate = &candidates[ranked.index];
                    RankedBackgroundMaintenance {
                        kind: candidate.kind,
                        name: candidate.name.clone(),
                        plan: candidate.plan.clone(),
                        decision: ranked.decision,
                        search_projection_graph_delta: candidate
                            .search_projection_graph_delta
                            .clone(),
                    }
                })
                .collect()
        })
    }

    #[cfg(feature = "nowledge-integration")]
    pub fn background_maintenance_summary(
        &self,
        search_index: Option<&SearchIndex>,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        options: BackgroundMaintenanceOptions,
    ) -> Result<BackgroundMaintenanceSummary> {
        Ok({
            let ranked = self.rank_background_maintenance(search_index, policy, state, options)?;
            BackgroundMaintenanceSummary::from_ranked(ranked, policy, state)
        })
    }
}

/// Plans on `snapshot` and admits an explicit checkpoint owner (#2070).
/// The caller holds no runtime guard, no store lock and no automatic
/// checkpoint suspension while this waits: the owner must stay able to adopt
/// its own handoff and retire, refunding memory a waiter may queue behind
/// (pinned by `unbounded_checkpoint_queued_behind_handoff_memory_completes`).
pub(crate) fn admit_explicit_checkpoint(
    snapshot: &GraphStore,
    governor: &hawdb_qos::RuntimeGovernor,
    task: &hawdb_core::RuntimeTaskContext,
    owner_memory_bytes: u64,
    blocking: bool,
    planning_admission: bool,
) -> Result<hawdb_storage::background::ExplicitCheckpointAdmission> {
    let wait = hawdb_storage::background::explicit_maintenance_wait(task);
    snapshot.admit_explicit_checkpoint(
        governor,
        owner_memory_bytes,
        blocking,
        planning_admission,
        task,
        wait,
    )
}

/// The runtime governor memory capacity an explicit checkpoint or schema
/// settle needs (#2070): the fixed 64 KiB owner charge plus the rest of the
/// checkpoint working-memory floor, both admitted up front. Equal to the
/// requirement of an automatic checkpoint round,
/// [`crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`], on every handle.
pub(crate) const fn explicit_checkpoint_capacity_required_bytes() -> u64 {
    hawdb_storage::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES
        + hawdb_storage::background::EXPLICIT_CHECKPOINT_FLOOR_BEYOND_OWNER_BYTES
}
const _: () = assert!(
    explicit_checkpoint_capacity_required_bytes() == crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
);

/// The memory a query permit must carry to run Cypher `CHECKPOINT` under
/// it: the checkpoint working-memory floor (#2070).
pub(crate) const CYPHER_CHECKPOINT_PERMIT_MEMORY_BYTES: u64 =
    crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES;

/// The refusal of Cypher `CHECKPOINT` run under the permit of an already
/// admitted query (#2070) whose memory reservation is below
/// [`CYPHER_CHECKPOINT_PERMIT_MEMORY_BYTES`]. Such a checkpoint takes no
/// admission of its own, so the caller's reservation must fund the floor.
///
/// The permit size is the task's `RuntimeTaskContext::memory_reservation`:
/// the memory the runtime governor admitted for the query. A task that
/// carries resource controllers but no memory reservation (for example
/// only a memory target or an I/O wave controller) reserves no memory, so
/// its size is 0 and it is refused too: running the checkpoint under it
/// would leave the floor unfunded.
///
/// The refusal is a non-retryable query-scoped
/// [`HawDBError::ResourceBudgetExceeded`]: a retry under the same permit
/// cannot widen it. Checked before any checkpoint work starts.
pub(crate) fn caller_permit_checkpoint_refusal(
    task: &hawdb_core::RuntimeTaskContext,
) -> Option<HawDBError> {
    let has = task
        .memory_reservation()
        .map_or(0, hawdb_core::RuntimeMemoryReservation::memory_bytes);
    let needed = CYPHER_CHECKPOINT_PERMIT_MEMORY_BYTES;
    (has < needed).then(|| {
        HawDBError::from(hawdb_core::ResourceBudgetError {
            resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
            scope: hawdb_core::ResourceBudgetScope::Query,
            owner: "Cypher CHECKPOINT".to_string(),
            memory_class: Some(hawdb_core::MemoryClass::CheckpointWorkingMemory),
            requested: needed,
            used: 0,
            budget: has,
            budget_option:
                hawdb_core::ResourceBudgetOption::RuntimeTaskContextMemoryReservationMemoryBytes,
            message: format!(
                "a query that runs CHECKPOINT needs a permit with at least {needed} bytes of \
                 memory (has {has}): CHECKPOINT runs under the query's own permit, which must \
                 cover the checkpoint working-memory floor; admit the query with more memory, \
                 or call checkpoint_context instead"
            ),
            retryable: false,
        })
    })
}
