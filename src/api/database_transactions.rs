// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Database transactions implementation behind the embedded facade.

use super::*;

impl Database {
    /// Begins a transaction after recovering the selected branch. Admission
    /// failure leaves the project handle available for retry or SQL selection.
    ///
    /// Beginning takes the automatic checkpoint's publication barrier. A
    /// writer fenced there while a checkpoint drains waits as long as the
    /// drain makes progress, up to 30 s in total, and then returns the
    /// retryable `BranchBusy { resource: "automatic checkpoint capacity",
    /// .. }` with no transaction open. To bound that wait by the caller's
    /// own deadline, use [`Self::begin_transaction_with_context`].
    pub fn begin_transaction(&mut self) -> Result<DatabaseTransaction<'_>> {
        self.begin_transaction_inner_with_options(&TransactionOptions::default(), None)
    }

    /// Begins a transaction with explicit typed [`TransactionOptions`] (for
    /// example, a custom cumulative authoritative relational index read
    /// budget). The begin-time wait is bounded as for
    /// [`Self::begin_transaction`].
    pub fn begin_transaction_with_options(
        &mut self,
        options: TransactionOptions,
    ) -> Result<DatabaseTransaction<'_>> {
        self.begin_transaction_inner_with_options(&options, None)
    }

    /// Begins a transaction with explicit typed [`TransactionOptions`] and
    /// cooperative host cancellation.
    pub fn begin_transaction_with_options_and_context(
        &mut self,
        options: TransactionOptions,
        task_context: &hawdb_core::RuntimeTaskContext,
    ) -> Result<DatabaseTransaction<'_>> {
        self.begin_transaction_inner_with_options(&options, Some(task_context.clone()))
    }

    /// Begins a transaction with explicit isolation and retained-evidence
    /// limits. The begin-time wait is bounded as for
    /// [`Self::begin_transaction`].
    pub fn begin_transaction_with_isolation(
        &mut self,
        isolation: TransactionIsolation,
        limits: TransactionReadDependencyLimits,
    ) -> Result<DatabaseTransaction<'_>> {
        self.begin_transaction_with_isolation_inner(isolation, limits, None)
    }

    /// Begins an explicitly isolated transaction with cooperative host
    /// cancellation. The task bounds the begin-time wait as described on
    /// [`Self::begin_transaction_with_context`].
    pub fn begin_transaction_with_isolation_and_context(
        &mut self,
        isolation: TransactionIsolation,
        limits: TransactionReadDependencyLimits,
        task_context: &hawdb_core::RuntimeTaskContext,
    ) -> Result<DatabaseTransaction<'_>> {
        self.begin_transaction_with_isolation_inner(isolation, limits, Some(task_context))
    }

    fn begin_transaction_with_isolation_inner(
        &mut self,
        isolation: TransactionIsolation,
        limits: TransactionReadDependencyLimits,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<DatabaseTransaction<'_>> {
        query_runtime::query_runtime_checkpoint(task_context)?;
        self.runtime.get_mut_for_task(task_context)?;
        let state =
            DatabaseTransactionState::from_database_with_isolation(self, isolation, limits)?;
        let runtime = DatabaseTransactionRuntime::from_database(self)?;
        Ok(DatabaseTransaction {
            db: self,
            runtime,
            state,
            task_context: task_context.cloned(),
        })
    }

    /// Begins a transaction whose statements and commit observe the task's
    /// cancellation, deadline and admission wait.
    ///
    /// A task already cancelled or past its deadline fails with
    /// `RuntimeTaskStopped` before anything is taken. The task also bounds
    /// the begin-time wait at the automatic checkpoint's publication barrier
    /// exactly like the commit-time wait (#2177): cancellation or the task
    /// deadline stops it with `RuntimeTaskStopped`, and the task's wait
    /// deadline ([`hawdb_core::RuntimeTaskContext::wait_deadline`], e.g. from
    /// [`hawdb_core::RuntimeTaskContext::with_admission_wait`]) ends a
    /// checkpoint-capacity wait with the retryable `BranchBusy { resource:
    /// "automatic checkpoint capacity", .. }` once it passes, instead of only
    /// at the 30 s total bound. Either way no transaction is open and nothing
    /// is held: the handle can begin again once the checkpoint has drained.
    pub fn begin_transaction_with_context(
        &mut self,
        task_context: &hawdb_core::RuntimeTaskContext,
    ) -> Result<DatabaseTransaction<'_>> {
        self.begin_transaction_inner(Some(task_context.clone()))
    }

    pub(super) fn begin_transaction_inner(
        &mut self,
        task_context: Option<hawdb_core::RuntimeTaskContext>,
    ) -> Result<DatabaseTransaction<'_>> {
        self.begin_transaction_inner_with_options(&TransactionOptions::default(), task_context)
    }

    pub(super) fn begin_transaction_inner_with_options(
        &mut self,
        options: &TransactionOptions,
        task_context: Option<hawdb_core::RuntimeTaskContext>,
    ) -> Result<DatabaseTransaction<'_>> {
        query_runtime::query_runtime_checkpoint(task_context.as_ref())?;
        let (runtime, state) =
            self.transaction_parts_with_options(options, task_context.as_ref())?;
        Ok(DatabaseTransaction {
            db: self,
            runtime,
            state,
            task_context,
        })
    }

    #[cfg(test)]
    pub(crate) fn transaction_parts(
        &mut self,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<(DatabaseTransactionRuntime, DatabaseTransactionState)> {
        self.transaction_parts_with_options(&TransactionOptions::default(), task)
    }

    /// Builds the owned runtime and statement state for one transaction with
    /// explicit [`TransactionOptions`]. Embedded hosts that must own the
    /// transaction object (rather than borrow `Database`) assemble the same
    /// parts and commit through [`commit_database_transaction_state`]. `task`
    /// bounds the wait at the publication barrier (see
    /// [`Self::begin_transaction_with_context`]).
    pub(crate) fn transaction_parts_with_options(
        &mut self,
        options: &TransactionOptions,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<(DatabaseTransactionRuntime, DatabaseTransactionState)> {
        self.runtime.get_mut_for_begin_transaction(task)?;
        Ok((
            DatabaseTransactionRuntime::from_database(self)?,
            DatabaseTransactionState::from_database_with_options(self, options)?,
        ))
    }

    pub fn session(&mut self) -> DatabaseSession<'_> {
        let system_variables = self.system_variables.clone();
        DatabaseSession {
            config: SessionConfig::default(),
            db: self,
            graph_transaction: None,
            transaction_runtime: None,
            system_variables,
        }
    }

    #[cfg(test)]
    pub(crate) fn read_snapshot(&self) -> Result<DatabaseReadSnapshot> {
        Ok(DatabaseReadSnapshot(self.begin_read_transaction()?))
    }

    pub(super) fn read_snapshot_without_observations(&self) -> Result<DatabaseReadSnapshot> {
        Ok(DatabaseReadSnapshot(
            self.read_transaction_state(None, None, None)?,
        ))
    }

    /// Pins the selected branch's schema and data after successful admission.
    pub fn begin_read_transaction(&self) -> Result<DatabaseReadTransaction> {
        self.begin_read_transaction_inner(None, None, None)
    }

    pub(crate) fn begin_read_transaction_with_shared_plan_cache(
        &self,
    ) -> Result<DatabaseReadTransaction> {
        self.begin_read_transaction_inner(
            None,
            None,
            Some(Arc::clone(&self.runtime.get()?.plan_cache)),
        )
    }

    pub fn begin_read_transaction_with_context(
        &self,
        task_context: &hawdb_core::RuntimeTaskContext,
    ) -> Result<DatabaseReadTransaction> {
        self.begin_read_transaction_inner(None, Some(task_context.clone()), None)
    }

    /// Pins both the database read view and one active projection generation.
    /// PostgreSQL SQL issued through the returned transaction reads the bound
    /// tables from that generation and all other tables from the same database
    /// snapshot.
    pub fn begin_projection_read_transaction(
        &self,
        binding: ProjectionRelationalReadBinding,
    ) -> Result<DatabaseReadTransaction> {
        let reader = self
            .projection_generation_store()?
            .open_active(binding.projection(), binding.owner_key())
            .map_err(|error| HawDBError::Storage(error.to_string()))?;
        if reader.manifest().begin.projection_version != binding.projection_version() {
            return Err(HawDBError::StorageIntegrity(format!(
                "projection {} version {} does not match required version {}",
                binding.projection(),
                reader.manifest().begin.projection_version,
                binding.projection_version()
            )));
        }
        for table in binding.tables() {
            if self
                .runtime
                .get()?
                .store
                .relational_state()
                .table_schema(table)
                .is_none()
            {
                return Err(HawDBError::Semantic(format!(
                    "projection relational table {table} has no durable PostgreSQL schema"
                )));
            }
            let canonical_rows = self
                .runtime
                .get()?
                .store
                .relational_state()
                .row_count(table);
            if canonical_rows != 0 {
                return Err(HawDBError::StorageIntegrity(format!(
                    "projection relational table {table} contains {canonical_rows} canonical rows"
                )));
            }
        }
        self.begin_read_transaction_inner(
            Some(ProjectionRelationalReadSnapshot { binding, reader }),
            None,
            None,
        )
    }

    pub(super) fn begin_read_transaction_inner(
        &self,
        projection_relational: Option<ProjectionRelationalReadSnapshot>,
        task_context: Option<hawdb_core::RuntimeTaskContext>,
        plan_cache: Option<Arc<SharedState<PlanCache>>>,
    ) -> Result<DatabaseReadTransaction> {
        let mut snapshot =
            self.read_transaction_state(projection_relational, task_context, plan_cache)?;
        snapshot.slow_query_snapshot = self.slow_query_log.borrow().shared_snapshot();
        snapshot.statement_summary_snapshot = self.statement_summary.borrow().shared_snapshot();
        Ok(snapshot)
    }

    pub(super) fn read_transaction_state(
        &self,
        projection_relational: Option<ProjectionRelationalReadSnapshot>,
        task_context: Option<hawdb_core::RuntimeTaskContext>,
        plan_cache: Option<Arc<SharedState<PlanCache>>>,
    ) -> Result<DatabaseReadTransaction> {
        let runtime = self.runtime.get()?;
        Ok({
            let (published_read_view, pin) = Self::pin_runtime_read_view(&runtime);
            DatabaseReadTransaction {
                session_config: SessionConfig::default(),
                system_variables: self.system_variables.clone(),
                catalog: Arc::new(runtime.catalog.clone()),
                store: Arc::new(runtime.store.snapshot_for_read()),
                snapshot_store: crate::store::GraphStore::snapshot_for_read,
                published_read_view,
                optimizer: runtime.optimizer.clone(),
                plan_cache: plan_cache.map_or_else(
                    || {
                        ReadPlanCache::Private(SharedState::new(PlanCache::with_byte_limits(
                            self.config.max_plan_cache_entries,
                            Some(self.config.max_physical_plan_cache_bytes),
                            Some(self.config.max_physical_plan_cache_entry_bytes),
                        )))
                    },
                    ReadPlanCache::Shared,
                ),
                relational_plan_template_cache: Arc::clone(&runtime.relational_plan_template_cache),
                optimizer_planning_cache: Arc::clone(&runtime.optimizer_planning_cache),
                slow_query_snapshot: Arc::default(),
                statement_summary_snapshot: Arc::default(),
                config: {
                    let mut config = self.config.clone();
                    config.relational_index_mode = runtime.store.relational_index_mode();
                    config
                },
                branch_catalog_path: self.branch_catalog_path_from_runtime(&runtime).ok(),
                current_branch: self.current_branch_from_runtime(&runtime),
                projection_relational,
                task_context,
                _pin: Arc::new(pin),
                retained_runtime: Arc::clone(&self.retained_runtime),
                sql_clock: hawdb_core::temporal::statement_now(),
            }
        })
    }

    pub(super) fn pin_runtime_read_view(
        runtime: &runtime_cell::AdmittedBranchRuntime,
    ) -> (PublishedReadView, ReaderPin) {
        let published_read_view = runtime.store.published_read_view();
        let mut pins = runtime
            .reader_pins
            .lock()
            .expect("database reader pins lock should not be poisoned");
        let id = pins.next_reader_id;
        pins.next_reader_id += 1;
        pins.active_views.insert(id, published_read_view);
        (
            published_read_view,
            ReaderPin::new(id, Arc::clone(&runtime.reader_pins)),
        )
    }
}
