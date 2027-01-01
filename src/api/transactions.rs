// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Transaction execution, commit and SQL session control.

use super::*;
use hawdb_executor::runtime_admission::RuntimeAdmissionPlan;

impl DatabaseTransactionRuntime {
    pub(super) fn from_database(db: &Database) -> Result<Self> {
        Self::from_database_with_system_variables(
            db,
            db.system_variables.clone(),
            SessionConfig::default(),
        )
    }

    pub(super) fn from_database_with_system_variables(
        db: &Database,
        system_variables: QuerySystemVariables,
        session_config: SessionConfig,
    ) -> Result<Self> {
        let runtime = db.runtime.get()?;
        Ok(Self {
            instance_identity: db.instance_identity()?,
            session_config,
            optimizer: runtime.optimizer.clone(),
            plan_cache: std::sync::OnceLock::new(),
            relational_plan_template_cache: Arc::clone(&runtime.relational_plan_template_cache),
            source_optimizer_planning_cache: Arc::clone(&runtime.optimizer_planning_cache),
            optimizer_planning_cache: std::sync::OnceLock::new(),
            config: {
                let mut config = db.config.clone();
                config.relational_index_mode = runtime.store.relational_index_mode();
                config
            },
            system_variables,
            branch_catalog_path: db.branch_catalog_path_from_runtime(&runtime).ok(),
            current_branch: db.current_branch_from_runtime(&runtime),
        })
    }

    pub(super) fn read_result_row_limit(&self) -> Option<usize> {
        restrictive_query_limit(
            self.config.read_result_row_limit(),
            self.session_config.row_limit(),
        )
    }

    pub(super) fn validate_result_rows(&self, rows: usize) -> Result<()> {
        if let Some(limit) = self.read_result_row_limit()
            && rows > limit
        {
            return Err(HawDBError::read_budget_exceeded(
                crate::ReadBudgetResource::Rows,
                limit,
                "session result exceeds the effective host/session row ceiling",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_result_payload(
        &self,
        bytes: usize,
        ceiling: Option<usize>,
    ) -> Result<()> {
        if let Some(limit) = ceiling
            && bytes > limit
        {
            return Err(HawDBError::read_budget_exceeded(
                crate::ReadBudgetResource::PayloadBytes,
                limit,
                "SQL mutation result exceeds the effective host/admitted payload ceiling",
            ));
        }
        Ok(())
    }

    pub(super) fn plan_cache(&self) -> &SharedState<PlanCache> {
        self.plan_cache.get_or_init(|| {
            SharedState::new(PlanCache::with_byte_limits(
                self.config.max_plan_cache_entries,
                Some(self.config.max_physical_plan_cache_bytes),
                Some(self.config.max_physical_plan_cache_entry_bytes),
            ))
        })
    }

    pub(super) fn optimizer_planning_cache(&self) -> &SharedState<OptimizerPlanningCache> {
        self.optimizer_planning_cache
            .get_or_init(|| SharedState::new(self.source_optimizer_planning_cache.borrow().clone()))
    }

    pub(super) fn ensure_writable(&self, store: &GraphStore) -> Result<()> {
        store.ensure_usable()?;
        store.ensure_writes_allowed()?;
        self.config.ensure_write_mode()
    }
}

impl DatabaseTransactionState {
    pub(super) fn from_database(db: &Database) -> Result<Self> {
        Self::from_database_with_options(db, &TransactionOptions::default())
    }

    pub(super) fn from_database_with_options(
        db: &Database,
        options: &TransactionOptions,
    ) -> Result<Self> {
        let runtime = db.runtime.get()?;
        let (_, pin) = Database::pin_runtime_read_view(&runtime);
        let transaction_index_read_limits =
            options.relational_index_read_limits.unwrap_or_else(|| {
                transaction_relational_index_read_limits_from_database_config(&db.config)
            });
        let relational_index = runtime
            .store
            .begin_authoritative_relational_transaction_index_with_limits(
                transaction_index_read_limits,
            )
            .map_err(|error| error.to_string());
        let relational_rows = runtime
            .store
            .begin_authoritative_relational_transaction_rows()
            .map_err(|error| error.to_string());
        let pre_staged_eligible = relational_index.as_ref().is_ok_and(Option::is_none)
            && relational_rows.as_ref().is_ok_and(Option::is_none)
            && runtime.store.supports_pre_staged_relational_commit();
        Ok(Self {
            snapshot_pin: Some(pin),
            read_dependencies: None,
            graph_transaction: Some(Box::new(
                runtime.store.begin_mutation_transaction(&runtime.catalog),
            )),
            relational_transaction: hawdb_storage::relational::RelationalTransaction::default(),
            pending_relational: Vec::new(),
            relational_state: runtime.store.relational_state().clone(),
            pre_staged_eligible,
            pre_staged_changed_keys: Vec::new(),
            pre_staged_outcomes: Vec::new(),
            append_transaction: hawdb_storage::append_table::AppendTransaction::default(),
            append_state: runtime.store.append_state().clone(),
            pending_generated_append_tables: BTreeSet::new(),
            relational_returning: Vec::new(),
            relational_index,
            relational_rows,
            sql_clock: hawdb_core::temporal::statement_now(),
            base_graph_change_commit_epoch: runtime.store.graph_change_commit_epoch_unchecked(),
            graph_change_guard: None,
        })
    }

    /// Returns the base snapshot's graph change epoch and makes commit
    /// conditional on it: a graph-changing commit published after this
    /// transaction's base refuses the commit with `TransactionConflict`.
    pub(super) fn guard_graph_change_commit_epoch(&mut self) -> u64 {
        self.graph_change_guard = Some(self.base_graph_change_commit_epoch);
        self.base_graph_change_commit_epoch
    }

    /// Carries an armed graph change guard into a refreshed state. The
    /// refreshed state reports the guarded value, never a newer one.
    pub(super) fn keep_graph_change_guard(&mut self, previous: &Self) {
        if let Some(expected) = previous.graph_change_guard {
            self.base_graph_change_commit_epoch = expected;
            self.graph_change_guard = Some(expected);
        }
    }

    pub(crate) fn rollback(&mut self) {
        self.read_dependencies.take();
        self.graph_transaction.take();
        self.relational_transaction.writes.clear();
        self.pending_relational.clear();
        self.pre_staged_eligible = false;
        self.pre_staged_changed_keys.clear();
        self.pre_staged_outcomes.clear();
        self.append_transaction.writes.clear();
        self.pending_generated_append_tables.clear();
        self.relational_returning.clear();
        self.relational_index = Ok(None);
        self.relational_rows = Ok(None);
        self.snapshot_pin.take();
    }

    pub(crate) fn restore_graph_statement(&mut self, savepoint: GraphMutationSavepoint) {
        self.graph_transaction
            .as_mut()
            .expect("database transaction must own a graph workspace")
            .restore(savepoint);
    }

    pub(super) fn take_for_commit_boxed(&mut self) -> Box<Self> {
        Box::new(self.take_for_commit())
    }

    pub(super) fn take_for_commit(&mut self) -> Self {
        Self {
            read_dependencies: self.read_dependencies.take(),
            snapshot_pin: self.snapshot_pin.take(),
            graph_transaction: self.graph_transaction.take(),
            relational_transaction: std::mem::take(&mut self.relational_transaction),
            pending_relational: std::mem::take(&mut self.pending_relational),
            relational_state: std::mem::take(&mut self.relational_state),
            pre_staged_eligible: std::mem::replace(&mut self.pre_staged_eligible, false),
            pre_staged_changed_keys: std::mem::take(&mut self.pre_staged_changed_keys),
            pre_staged_outcomes: std::mem::take(&mut self.pre_staged_outcomes),
            append_transaction: std::mem::take(&mut self.append_transaction),
            append_state: std::mem::take(&mut self.append_state),
            pending_generated_append_tables: std::mem::take(
                &mut self.pending_generated_append_tables,
            ),
            relational_returning: std::mem::take(&mut self.relational_returning),
            relational_index: std::mem::replace(&mut self.relational_index, Ok(None)),
            relational_rows: std::mem::replace(&mut self.relational_rows, Ok(None)),
            sql_clock: self.sql_clock,
            base_graph_change_commit_epoch: self.base_graph_change_commit_epoch,
            graph_change_guard: self.graph_change_guard.take(),
        }
    }

    pub(super) fn authoritative_relational_index(
        &self,
    ) -> Result<&crate::store::RelationalTransactionIndexView> {
        match &self.relational_index {
            Ok(Some(index)) => Ok(index),
            Ok(None) => Err(HawDBError::StorageIntegrity(
                "authoritative transaction index view is unavailable".to_string(),
            )),
            Err(error) => Err(HawDBError::StorageIntegrity(format!(
                "authoritative transaction index view could not be pinned: {error}"
            ))),
        }
    }

    pub(super) fn stage_sparse_authoritative_relational_statement(
        &self,
        transaction: &hawdb_storage::relational::RelationalTransaction,
        statement_index_context: &hawdb_storage::relational_index_view::RelationalIndexReadContext,
        shared_statement_context: Option<
            &hawdb_storage::relational_index_view::RelationalIndexReadContext,
        >,
        capture_mutation_rows: bool,
    ) -> Result<Option<SparseRelationalStatementStage>> {
        let rows = match &self.relational_rows {
            Ok(Some(rows)) => rows,
            Ok(None) => return Ok(None),
            Err(error) => {
                return Err(HawDBError::StorageIntegrity(format!(
                    "authoritative transaction row view could not be pinned: {error}"
                )));
            }
        };
        let index = self.authoritative_relational_index()?;
        let constraint_index = match shared_statement_context {
            Some(outer) => statement_index_context.paired_constraint_index(index, outer),
            None => statement_index_context.constraint_index(index),
        };
        let store = self
            .graph_transaction
            .as_ref()
            .expect("database transaction must own a graph workspace")
            .store();
        let (next, index_capture, row_capture, mutation_outcomes) = store
            .stage_sparse_relational_transaction_statement_ref(
                &self.relational_state,
                rows,
                transaction,
                &constraint_index,
                capture_mutation_rows,
            )
            .map_err(map_transaction_relational_error)?;
        Ok(Some(SparseRelationalStatementStage {
            state: next,
            mutation_outcomes,
            index_capture,
            row_capture,
        }))
    }
}

pub(super) struct GraphTransactionStatementOptions<'a> {
    pub(super) execution: query_runtime::QueryExecutionOptions<'a>,
    pub(super) read_dependencies:
        Option<&'a mut transaction_read_dependencies::TransactionReadDependencies>,
}

pub(super) fn prepare_graph_transaction_plan(
    runtime: &DatabaseTransactionRuntime,
    transaction: &GraphMutationTransaction,
    system_variables: &QuerySystemVariables,
    cypher_text: &str,
    statement: &cypher::Statement,
    parameters: &BTreeMap<String, Value>,
    execution: query_runtime::QueryExecutionOptions<'_>,
) -> Result<OptimizedQueryPlan> {
    let task_context = execution.task_context;
    query_runtime::query_runtime_checkpoint(task_context)?;
    query_work_request_for_statement(system_variables, statement)?;
    let optimizer_search =
        query_statement_variables_for_statement(system_variables, statement)?.optimizer_search;
    optimized_query_plan_for(
        cypher_text,
        statement,
        parameters,
        PlanCacheMode::Bypass(PlanCacheBypassReason::MutationPlanning),
        PlanTraceMode::Template,
        PlanCacheContext {
            catalog: transaction.catalog(),
            store: transaction.store(),
            optimizer: &runtime.optimizer,
            config: &runtime.config,
            cache: runtime.plan_cache(),
            planning_cache: runtime.optimizer_planning_cache(),
            access_control: execution.access_control,
            optimizer_search,
            scoring: execution.scoring,
        },
    )
}

pub(super) fn execute_graph_transaction_statement(
    runtime: &DatabaseTransactionRuntime,
    transaction: &mut GraphMutationTransaction,
    system_variables: &QuerySystemVariables,
    cypher_text: &str,
    statement: &cypher::Statement,
    parameters: &BTreeMap<String, Value>,
    options: GraphTransactionStatementOptions<'_>,
) -> Result<GraphTransactionStatementOutcome> {
    let optimized = prepare_graph_transaction_plan(
        runtime,
        transaction,
        system_variables,
        cypher_text,
        statement,
        parameters,
        options.execution,
    )?;
    execute_graph_transaction_plan(
        runtime,
        transaction,
        statement,
        &optimized,
        parameters,
        options,
    )
}

pub(super) fn execute_graph_transaction_plan(
    runtime: &DatabaseTransactionRuntime,
    transaction: &mut GraphMutationTransaction,
    statement: &cypher::Statement,
    optimized: &OptimizedQueryPlan,
    parameters: &BTreeMap<String, Value>,
    options: GraphTransactionStatementOptions<'_>,
) -> Result<GraphTransactionStatementOutcome> {
    let GraphTransactionStatementOptions {
        execution,
        read_dependencies,
    } = options;
    let task_context = execution.task_context;
    query_runtime::query_runtime_checkpoint(task_context)?;

    if let Some(dependencies) = read_dependencies {
        dependencies.collect_cypher(
            statement,
            &optimized.physical_plan,
            transaction.catalog(),
            transaction.store(),
        )?;
    }
    if executor::is_mutation_plan(&optimized.physical_plan)? {
        runtime.ensure_writable(transaction.store())?;
        let is_mutation_return =
            hawdb_executor::mutation::mutation_returns_rows(&optimized.physical_plan);
        let mut mutation_limits = match &*optimized.physical_plan {
            PhysicalPlan::SetNodePropertiesReturn {
                returns: crate::planner::SetNodePropertiesReturnMode::Count { .. },
                ..
            } => hawdb_storage::mutation::MutationLimits {
                max_result_rows: runtime.config.mutation_limits.max_affected_rows,
                max_result_payload_bytes: std::num::NonZeroUsize::new(usize::MAX)
                    .expect("usize::MAX is non-zero"),
                ..runtime.config.mutation_limits
            },
            // The returned rows, not the internal summary, carry the result
            // limits; they are projected and checked as typed refusals.
            PhysicalPlan::MutationReturn { .. } => {
                hawdb_executor::mutation::mutation_return_staging_limits(
                    runtime.config.mutation_limits,
                )
            }
            PhysicalPlan::UnwindMutation {
                operation: hawdb_plan_cypher::BatchMutationOperation::MergeRelationship(merge),
                ..
            } if merge.returns.is_some() => {
                hawdb_executor::mutation::mutation_return_staging_limits(
                    runtime.config.mutation_limits,
                )
            }
            _ => runtime.config.mutation_limits,
        };
        if !is_mutation_return
            && let Some(limit) = execution.output_limits.max_rows.and_then(NonZeroUsize::new)
        {
            mutation_limits.max_result_rows = mutation_limits.max_result_rows.min(limit);
        }
        let statement_savepoint = transaction.savepoint();
        // Each statement reports only the writes it staged itself.
        let finish = |transaction: &mut GraphMutationTransaction,
                      rows: Vec<executor::Row>,
                      counters: executor::QueryCounters| {
            let output = QueryOutput::from_query_rows(optimized.collect_named_rows(rows)?)
                .with_counters(counters);
            hawdb_executor::result_delivery::OutputLimits {
                max_rows: restrictive_query_limit(
                    runtime.read_result_row_limit(),
                    execution.output_limits.max_rows,
                ),
                max_payload_bytes: restrictive_query_limit(
                    runtime.config.max_read_result_payload_bytes,
                    execution.output_limits.max_payload_bytes,
                ),
            }
            .validate(
                output.rows.len(),
                if output.rows.is_empty() {
                    0
                } else {
                    output.rows.payload_bytes()
                },
            )?;
            Ok((
                output,
                transaction.lock_footprint_since(&statement_savepoint)?,
            ))
        };
        let execute = || {
            if let PhysicalPlan::MatchSetExec(set) = &*optimized.physical_plan {
                let mut outcome = executor::resolve_match_set(
                    set,
                    parameters,
                    transaction.catalog(),
                    transaction.store(),
                    Some(transaction.creation_clock()),
                    mutation_limits,
                    hawdb_executor::result_delivery::OutputLimits::default(),
                    &runtime.config.execution_memory,
                    task_context,
                )?;
                let mut committed = executor::QueryCounters::default();
                let mut returned_rows = std::mem::take(&mut outcome.rows);
                let mutations = std::mem::take(&mut outcome.mutations);
                if !mutations.is_empty() {
                    let summary = if is_mutation_return {
                        let staging_limits =
                            hawdb_executor::mutation::mutation_return_staging_limits(
                                mutation_limits,
                            );
                        transaction
                            .stage_mutations_without_commit_rows(mutations, staging_limits)?
                    } else {
                        let summary =
                            transaction.stage_mutations_with_limits(mutations, mutation_limits)?;
                        returned_rows = summary.rows.clone();
                        summary
                    };
                    committed = summary.counters;
                }
                let counters = outcome.counters(committed);
                return finish(transaction, returned_rows, counters);
            }
            // Match autocommit: row-evaluated temporal values staged before
            // commit observe the planning instant.
            let staged =
                hawdb_core::temporal::with_statement_clock(optimized.statement_clock, || {
                    executor::stage_row_mutations(
                        &optimized.physical_plan,
                        parameters,
                        runtime.config.csv_import_policy().as_ref(),
                        mutation_limits,
                        &runtime.config.execution_memory,
                        task_context,
                    )
                })?;
            let summary = match staged {
                Some(mut staged) => {
                    // Endpoints resolve against this transaction's working
                    // store, which already holds its earlier statements.
                    // Relationship CREATE and MERGE endpoints both resolve
                    // here.
                    let read_store = crate::executor::store_adapter::GraphStoreExecutionAdapter(
                        transaction.store(),
                    );
                    staged.resolve_endpoints(
                        transaction.catalog(),
                        &read_store,
                        mutation_limits,
                        task_context,
                    )?;
                    let (mutations, _charge) = staged.into_parts();
                    if matches!(
                        &*optimized.physical_plan,
                        PhysicalPlan::MutationReturn { .. }
                    ) {
                        transaction.stage_mutations_without_commit_rows(
                            mutations,
                            hawdb_executor::mutation::mutation_return_staging_limits(
                                mutation_limits,
                            ),
                        )?
                    } else {
                        transaction.stage_mutations_with_limits(mutations, mutation_limits)?
                    }
                }
                None => {
                    let command = if let PhysicalPlan::MutationReturn { mutation, .. } =
                        &*optimized.physical_plan
                    {
                        let read_store = crate::executor::store_adapter::GraphStoreExecutionAdapter(
                            transaction.store(),
                        );
                        Some(hawdb_executor::mutation::mutation_return_command(
                            mutation,
                            transaction.catalog(),
                            &read_store,
                            mutation_limits,
                            &runtime.config.execution_memory,
                            task_context,
                        )?)
                    } else if is_mutation_return {
                        let read_store = crate::executor::store_adapter::GraphStoreExecutionAdapter(
                            transaction.store(),
                        );
                        hawdb_executor::mutation::materialize_node_mutation(
                            &optimized.physical_plan,
                            transaction.catalog(),
                            &read_store,
                            mutation_limits,
                            &runtime.config.execution_memory,
                            task_context,
                        )?
                    } else {
                        match executor::mutation_command(&optimized.physical_plan) {
                            Ok(command) => command,
                            Err(error) => {
                                let read_store =
                                    crate::executor::store_adapter::GraphStoreExecutionAdapter(
                                        transaction.store(),
                                    );
                                match hawdb_executor::mutation::materialize_node_mutation(
                                    &optimized.physical_plan,
                                    transaction.catalog(),
                                    &read_store,
                                    mutation_limits,
                                    &runtime.config.execution_memory,
                                    task_context,
                                )? {
                                    Some(command) => Some(command),
                                    None => return Err(error),
                                }
                            }
                        }
                    };
                    let mutation = command.ok_or_else(|| {
                        HawDBError::Execution(
                            "transaction mutation plan cannot be represented as a staged mutation"
                                .to_string(),
                        )
                    })?;
                    if is_mutation_return {
                        transaction.stage_mutation_without_commit_rows(mutation, mutation_limits)?
                    } else {
                        transaction.stage_mutation_with_limits(mutation, mutation_limits)?
                    }
                }
            };
            let returned_rows = match &*optimized.physical_plan {
                PhysicalPlan::CreateNodes { .. } => Some(summary.rows.clone()),
                PhysicalPlan::MutationReturn { .. } => {
                    let before_store = crate::executor::store_adapter::GraphStoreExecutionAdapter(
                        statement_savepoint.store(),
                    );
                    let after_store = crate::executor::store_adapter::GraphStoreExecutionAdapter(
                        transaction.store(),
                    );
                    Some(hawdb_executor::mutation::project_mutation_plan_return_rows(
                        &optimized.physical_plan,
                        transaction.catalog(),
                        hawdb_executor::store::MutationReturnStores {
                            before: &before_store,
                            after: &after_store,
                        },
                        &summary.rows,
                        runtime.config.mutation_limits,
                        hawdb_executor::result_delivery::OutputLimits::default(),
                        task_context,
                    )?)
                }
                _ => {
                    let read_store = crate::executor::store_adapter::GraphStoreExecutionAdapter(
                        transaction.store(),
                    );
                    executor::project_staged_mutation_return_rows(
                        &optimized.physical_plan,
                        transaction.catalog(),
                        &read_store,
                        &summary.rows,
                        runtime.config.mutation_limits,
                    )?
                }
            };
            finish(
                transaction,
                returned_rows.unwrap_or_default(),
                summary.counters,
            )
        };
        // Row-evaluated clock reads observe the instant planning observed.
        let execution =
            hawdb_core::temporal::with_statement_clock(optimized.statement_clock, execute);
        return match execution {
            Ok((output, lock_footprint)) => Ok(GraphTransactionStatementOutcome {
                output,
                lock_footprint,
                savepoint: Some(statement_savepoint),
            }),
            Err(error) => {
                transaction.restore(statement_savepoint);
                Err(error)
            }
        };
    }

    let query_result = {
        let (catalog, store) = transaction.catalog_and_store_mut();
        let mut external = executor::NoExternalReadOperator;
        let profiled = executor::execute_with_request(
            executor::ExecutionRequest::new(
                &optimized.physical_plan,
                parameters,
                &runtime.config.execution_memory,
            )
            .with_statement_clock(optimized.statement_clock)
            .with_csv_import(runtime.config.csv_import_policy().as_ref())
            .with_output_columns(optimized.output_columns.as_deref())
            .with_output_limits(
                restrictive_query_limit(
                    runtime.read_result_row_limit(),
                    execution.output_limits.max_rows,
                ),
                restrictive_query_limit(
                    runtime.config.max_read_result_payload_bytes,
                    execution.output_limits.max_payload_bytes,
                ),
            )
            .with_optional_task_context(task_context)
            .with_optional_host_scorer(
                execution
                    .scoring
                    .and_then(query_request::BoundScoringRequest::host_scorer),
            )
            .with_process_memory_sampling(false),
            executor::ExecutionResources::new(catalog, store, &mut external),
        );
        profiled.map(|profiled| QueryOutput::from_query_rows(profiled.rows))
    };
    transaction.store().poison_on_storage_error(&query_result);
    query_result.map(|output| GraphTransactionStatementOutcome {
        output,
        savepoint: None,
        lock_footprint: GraphMutationLockFootprint::default(),
    })
}

/// One statement-local preparation. Its borrowed request keeps parameters,
/// authorization, scoring and the combined task context identical during replay.
/// The transaction's admission remains held while locks are acquired.
pub(crate) struct PreparedGraphTransactionRequest<'a> {
    pub(super) request: QueryRequest<'a>,
    pub(super) statement: cypher::Statement,
    pub(super) optimized: OptimizedQueryPlan,
    // Outlives the AST/plan, including autocommit lock waiting and staging.
    pub(super) _planning_memory: Option<hawdb_qos::RuntimeRetainedMemory>,
}

impl<'a> PreparedGraphTransactionRequest<'a> {
    pub(super) fn prepare(
        runtime: &DatabaseTransactionRuntime,
        state: &mut DatabaseTransactionState,
        request: QueryRequest<'a>,
    ) -> Result<Self> {
        query_runtime::query_runtime_checkpoint(request.task_context)?;
        let empty = BTreeMap::new();
        let parameters = request.parameters.unwrap_or(&empty);
        if let Some(dependencies) = &mut state.read_dependencies {
            dependencies.admit_cypher(request.cypher, parameters)?;
        }
        let statement = cypher::parse(request.cypher)?;
        let body = statement_body(&statement);
        if matches!(body, cypher::Statement::SetSystemVariable(_)) {
            reject_system_variable_parameters(parameters)?;
            return Err(HawDBError::Execution(
                "SET system variable is not allowed inside a transaction".to_string(),
            ));
        }
        if matches!(body, cypher::Statement::Explain(_)) {
            return Err(HawDBError::Execution(
                "EXPLAIN is not allowed inside a transaction".to_string(),
            ));
        }
        let transaction = state
            .graph_transaction
            .as_ref()
            .expect("database transaction must own a graph workspace");
        let optimized = prepare_graph_transaction_plan(
            runtime,
            transaction,
            &runtime.system_variables,
            request.cypher,
            &statement,
            parameters,
            query_runtime::QueryExecutionOptions::for_request(request, None),
        )?;
        Ok(Self {
            request,
            statement,
            optimized,
            _planning_memory: None,
        })
    }

    pub(super) fn from_admission(
        runtime: &DatabaseTransactionRuntime,
        state: &DatabaseTransactionState,
        prepared: PreparedRuntimeQuery,
        request: QueryRequest<'a>,
    ) -> Result<Self> {
        let transaction = state.graph_transaction.as_ref().expect("graph workspace");
        if !prepared.matches_request(request)
            || !prepared.is_compatible(
                runtime.current_branch.as_ref().map(|branch| branch.info.id),
                &runtime.config,
                &runtime.system_variables,
                transaction.catalog(),
                transaction.store(),
            )
        {
            return Err(HawDBError::Execution(
                "prepared mutation changed before execution; prepare and admit again".into(),
            ));
        }
        let (_, mut prepared) = prepared.into_execution(transaction.catalog(), transaction.store());
        let optimized = prepared
            .take_optimized(
                request.access_control,
                request.scoring.map(query_request::ScoringAttachment::bind),
            )?
            .ok_or_else(|| {
                HawDBError::Execution("admitted mutation has no compatible plan".into())
            })?;
        Ok(Self {
            request,
            statement: prepared.statement,
            optimized,
            _planning_memory: prepared.planning_memory,
        })
    }

    pub(super) fn runtime_admission_plan(
        &self,
        runtime: &DatabaseTransactionRuntime,
        state: &DatabaseTransactionState,
    ) -> Result<RuntimeAdmissionPlan> {
        let transaction = state
            .graph_transaction
            .as_ref()
            .expect("database transaction must own a graph workspace");
        let work_request =
            query_work_request_for_statement(&runtime.system_variables, &self.statement)?;
        let is_mutation = executor::is_mutation_plan(&self.optimized.physical_plan)?;
        let streaming_eligible = !executor::requires_write_access(&self.optimized.physical_plan);
        let estimated_memory_bytes = if is_mutation {
            executor::estimated_mutation_memory_bytes(
                runtime.config.mutation_limits,
                runtime.config.max_wal_record_bytes,
            )
        } else {
            executor::estimated_execution_memory(
                &self.optimized.physical_plan,
                &runtime.config.execution_memory,
            )
            .total_bytes
        };
        let mut required_io_slots = 0;
        hawdb_plan_cypher::visit_plan(self.optimized.physical_plan.as_ref(), &mut |node| {
            if node.kind() == hawdb_plan_cypher::PhysicalPlanKind::SourceSegmentScan {
                required_io_slots =
                    required_io_slots.max(crate::executor::SOURCE_SEGMENT_SCAN_IO_DEPTH);
            }
        });
        let parallel_morsel_eligible = !is_mutation
            && executor::supports_default_morsel_parallelism(
                &self.optimized.physical_plan,
                transaction.catalog(),
            );
        let morsel_parallelism = if parallel_morsel_eligible {
            let read_store =
                crate::executor::store_adapter::GraphStoreExecutionAdapter(transaction.store());
            executor::default_morsel_parallelism(
                &self.optimized.physical_plan,
                transaction.catalog(),
                &read_store,
                &runtime.config.execution_memory,
            )
        } else {
            1
        };
        let external_read_parallelism = if is_mutation {
            1
        } else {
            executor::max_external_read_parallelism(&self.optimized.physical_plan)
        };
        Ok(RuntimeAdmissionPlan {
            work_request,
            is_mutation,
            reserves_result_memory: true,
            estimated_memory_bytes,
            streaming_eligible,
            required_io_slots,
            parallel_execution_eligible: parallel_morsel_eligible || external_read_parallelism > 1,
            max_parallelism: morsel_parallelism.max(external_read_parallelism),
        })
    }

    pub(super) fn returns_statement_rows(&self) -> bool {
        hawdb_executor::mutation::mutation_returns_rows(&self.optimized.physical_plan)
    }

    pub(super) fn into_trace(mut self, capture_trace: bool) -> QueryExecutionTrace {
        QueryExecutionTrace {
            statement: self.statement,
            optimizer_cardinality_estimate_scope: capture_trace
                .then_some(self.optimized.cardinality_estimate_scope),
            optimizer_trace: capture_trace.then(|| self.optimized.take_trace()),
            plan_cache_lookup: Some(self.optimized.plan_cache_lookup),
            execution_profile: None,
        }
    }

    pub(super) fn execute(
        &self,
        runtime: &DatabaseTransactionRuntime,
        state: &mut DatabaseTransactionState,
    ) -> Result<GraphTransactionStatementOutcome> {
        let transaction = state
            .graph_transaction
            .as_mut()
            .expect("database transaction must own a graph workspace");
        execute_graph_transaction_plan(
            runtime,
            transaction,
            &self.statement,
            &self.optimized,
            self.request.parameters.unwrap_or(&BTreeMap::new()),
            GraphTransactionStatementOptions {
                execution: query_runtime::QueryExecutionOptions::for_request(self.request, None),
                read_dependencies: state.read_dependencies.as_mut(),
            },
        )
    }
}

pub(crate) fn prepare_graph_transaction_request_for_admission<'a>(
    runtime: &DatabaseTransactionRuntime,
    state: &mut DatabaseTransactionState,
    request: QueryRequest<'a>,
) -> Result<(PreparedGraphTransactionRequest<'a>, RuntimeAdmissionPlan)> {
    let prepared = PreparedGraphTransactionRequest::prepare(runtime, state, request)?;
    let admission = prepared.runtime_admission_plan(runtime, state)?;
    Ok((prepared, admission))
}

impl<'a> PreparedGraphTransactionRequest<'a> {
    pub(crate) fn execute_with_limits(
        &self,
        runtime: &DatabaseTransactionRuntime,
        state: &mut DatabaseTransactionState,
        task_context: &hawdb_core::RuntimeTaskContext,
        output_limits: QueryStreamOptions,
    ) -> Result<GraphTransactionStatementOutcome> {
        let transaction = state
            .graph_transaction
            .as_mut()
            .expect("database transaction must own a graph workspace");
        let request = self
            .request
            .with_task_context(task_context)
            .with_restrictive_output_limits(output_limits);
        execute_graph_transaction_plan(
            runtime,
            transaction,
            &self.statement,
            &self.optimized,
            request.parameters.unwrap_or(&BTreeMap::new()),
            GraphTransactionStatementOptions {
                execution: query_runtime::QueryExecutionOptions::for_request(request, None),
                read_dependencies: state.read_dependencies.as_mut(),
            },
        )
    }
}

pub(crate) fn execute_concurrent_graph_transaction_request(
    runtime: &DatabaseTransactionRuntime,
    state: &mut DatabaseTransactionState,
    request: QueryRequest<'_>,
    parent_context: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<GraphTransactionStatementOutcome> {
    let task = query_request::bind_request_context(parent_context, request.task_context)?;
    let request = QueryRequest {
        task_context: task.as_ref(),
        ..request
    };
    PreparedGraphTransactionRequest::prepare(runtime, state, request)?.execute(runtime, state)
}

/// Runs one SQL statement of an explicit transaction that `db` owns, with
/// the fail-closed checks and statement recording of an autocommit statement.
///
/// Before the statement runs, `db`'s storage handle must be usable, so a
/// handle poisoned by an earlier integrity failure refuses transaction
/// statements as it refuses autocommit ones. A storage integrity failure of
/// a `SELECT` or `EXPLAIN` poisons the handle, as the autocommit read path
/// does. Every prepared statement is recorded in `db`'s statement summary
/// and, when it succeeds over the threshold, in its slow-query log, under
/// its own text and statement kind. The elapsed time and row count are the
/// statement's own; its effects are staged and become visible only if the
/// transaction commits. As in autocommit, a statement that fails to parse or
/// meets an unusable handle is not recorded.
///
/// `prepared` is the already parsed `request.sql`, or `None` to parse it here.
pub(crate) fn execute_recorded_database_transaction_sql_request(
    db: &Database,
    runtime: &DatabaseTransactionRuntime,
    state: &mut DatabaseTransactionState,
    request: SqlQueryRequest<'_>,
    prepared: Option<crate::relational_sql::PreparedRelationalSql>,
) -> Result<SqlStatementResult> {
    let started = hawdb_core::time::Instant::now();
    let result = (|| {
        let task = query_request::bind_request_context(None, request.task_context)?;
        query_runtime::query_runtime_checkpoint(task.as_ref())?;
        db.runtime.get()?.store.ensure_usable()?;
        if let Some(dependencies) = &mut state.read_dependencies {
            dependencies.admit_sql(request.sql, request.parameters)?;
        }
        let prepared = match prepared {
            Some(prepared) => prepared,
            None => runtime
                .relational_plan_template_cache
                .prepare(request.sql)?,
        };
        let statement_kind = observability::sql_statement_kind(prepared.statement());
        let reads = matches!(
            prepared.statement(),
            crate::sql::SqlStatement::Select(_)
                | crate::sql::SqlStatement::Query(_)
                | crate::sql::SqlStatement::Explain(_)
        );
        let bound_plan = prepared.bound_plan.clone();
        let result = execute_database_transaction_prepared_sql(
            runtime,
            state,
            request.sql,
            prepared,
            request.parameters,
            DatabaseTransactionSqlOptions {
                allow_system_schema_registry_write: false,
                allow_locking_select: false,
                task_context: task.as_ref(),
                output_limits: request.output_limits,
                join_planning: request.join_planning,
            },
        );
        if reads && let Ok(branch_runtime) = db.runtime.get() {
            branch_runtime.store.poison_on_storage_error(&result);
        }
        let query_identity = observability::resolve_cached_sql_query_identity(
            bound_plan.as_deref(),
            Some(&runtime.relational_plan_template_cache),
            request.sql,
        );
        db.record_statement_execution(
            "sql",
            request.sql,
            statement_kind,
            started,
            result.as_ref().map(|result| &result.output),
            StatementExecutionContext {
                query_identity: query_identity
                    .as_ref()
                    .and_then(|cached| cached.as_ref(request.sql)),
                ..StatementExecutionContext::default()
            },
        );
        result
    })();
    if result.is_err() {
        state.fail_read_dependencies();
    }
    result
}

pub(super) fn transaction_relational_read_modes<'a>(
    runtime: &DatabaseTransactionRuntime,
    state: &'a DatabaseTransactionState,
) -> Result<crate::relational_sql::RelationalQueryReadModes<'a>> {
    let index_read_mode = if runtime
        .config
        .relational_index_mode
        .requires_authoritative_indexes()
    {
        crate::relational_sql::RelationalIndexReadMode::AuthoritativeTransaction(
            state.authoritative_relational_index()?,
        )
    } else if runtime
        .config
        .relational_index_mode
        .serves_demand_paged_reads()
    {
        crate::relational_sql::RelationalIndexReadMode::TransactionWorkspace
    } else {
        crate::relational_sql::RelationalIndexReadMode::Materialized
    };
    let row_read_mode = match &state.relational_rows {
        Ok(Some(rows)) => crate::relational_sql::RelationalRowReadMode::Transaction {
            store: state
                .graph_transaction
                .as_ref()
                .expect("database transaction must own a graph workspace")
                .store(),
            rows,
        },
        Ok(None) => crate::relational_sql::RelationalRowReadMode::CanonicalMemory,
        Err(error) => {
            return Err(HawDBError::StorageIntegrity(format!(
                "authoritative transaction row view could not be pinned: {error}"
            )));
        }
    };
    Ok(crate::relational_sql::RelationalQueryReadModes::new(
        index_read_mode,
        row_read_mode,
    ))
}

pub(super) struct DatabaseTransactionSqlOptions<'a> {
    pub(super) allow_system_schema_registry_write: bool,
    pub(super) allow_locking_select: bool,
    pub(super) task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
    pub(super) output_limits: QueryStreamOptions,
    pub(super) join_planning: RelationalJoinPlanningDirective,
}

struct StagedRelationalSqlTransaction {
    state: hawdb_storage::relational::RelationalState,
    mutation_outcomes: Vec<hawdb_storage::relational::RelationalMutationOutcome>,
    index_capture: Option<hawdb_storage::relational::RelationalIndexChangeCapture>,
    row_capture: Option<hawdb_storage::relational::RelationalRowChangeCapture>,
}

fn stage_relational_sql_transaction(
    runtime: &DatabaseTransactionRuntime,
    state: &mut DatabaseTransactionState,
    transaction: &hawdb_storage::relational::RelationalTransaction,
    capture_mutation_rows: bool,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    shared_statement_context: Option<
        &hawdb_storage::relational_index_view::RelationalIndexReadContext,
    >,
) -> Result<StagedRelationalSqlTransaction> {
    let mut index_capture = None;
    let mut row_capture = None;
    let (next, mutation_outcomes) = if runtime
        .config
        .relational_index_mode
        .requires_authoritative_indexes()
    {
        let statement_index_limits =
            dml_constraint_index_read_limits_from_database_config(&runtime.config);
        let statement_index_context =
            hawdb_storage::relational_index_view::RelationalIndexReadContext::with_task(
                statement_index_limits,
                task_context.cloned().unwrap_or_default(),
            );
        if matches!(&state.relational_rows, Ok(Some(_))) {
            let staged = state
                .stage_sparse_authoritative_relational_statement(
                    transaction,
                    &statement_index_context,
                    shared_statement_context,
                    capture_mutation_rows,
                )?
                .expect("sparse authoritative rows view was checked above");
            index_capture = Some(staged.index_capture);
            row_capture = Some(staged.row_capture);
            (staged.state, staged.mutation_outcomes)
        } else if let Err(error) = &state.relational_rows {
            return Err(HawDBError::StorageIntegrity(format!(
                "authoritative transaction row view could not be pinned: {error}"
            )));
        } else {
            let index = state.authoritative_relational_index()?;
            let constraint_index = match shared_statement_context {
                Some(outer) => statement_index_context.paired_constraint_index(index, outer),
                None => statement_index_context.constraint_index(index),
            };
            let (next, capture, outcomes) = state
                .relational_state
                .stage_transaction_with_authoritative_index_outcomes_and_row_capture_ref(
                    transaction,
                    runtime.config.relational_work_policy.mutation_limits(),
                    hawdb_storage::relational::RelationalOverflowConfig::default(),
                    index.capture_limits(),
                    &constraint_index,
                    capture_mutation_rows,
                )
                .map_err(map_transaction_relational_error)?;
            index_capture = Some(capture);
            (next, outcomes)
        }
    } else {
        state
            .relational_state
            .stage_transaction_with_outcomes_row_capture_and_context_ref(
                transaction,
                runtime.config.relational_work_policy.mutation_limits(),
                hawdb_storage::relational::RelationalOverflowConfig::default(),
                capture_mutation_rows,
                task_context,
            )
            .map_err(map_transaction_relational_error)?
    };
    Ok(StagedRelationalSqlTransaction {
        state: next,
        mutation_outcomes,
        index_capture,
        row_capture,
    })
}

fn publish_staged_relational_sql_transaction(
    state: &mut DatabaseTransactionState,
    staged: StagedRelationalSqlTransaction,
    transaction: hawdb_storage::relational::RelationalTransaction,
    returning: impl IntoIterator<Item = Option<crate::relational_sql::RelationalReturningProjection>>,
) -> Result<()> {
    let next_relational_rows = if let Some(row_capture) = staged.row_capture {
        let rows = match &state.relational_rows {
            Ok(Some(rows)) => rows,
            Ok(None) => {
                return Err(HawDBError::StorageIntegrity(
                    "relational row transaction view is unavailable".to_string(),
                ));
            }
            Err(error) => {
                return Err(HawDBError::StorageIntegrity(format!(
                    "relational transaction row view could not be pinned: {error}"
                )));
            }
        };
        Some(
            rows.stage_advance(row_capture)
                .map_err(map_transaction_relational_error)?,
        )
    } else {
        None
    };
    if let Some(index_capture) = staged.index_capture {
        state
            .relational_index
            .as_mut()
            .map_err(|error| {
                HawDBError::StorageIntegrity(format!(
                    "authoritative transaction index view could not be pinned: {error}"
                ))
            })?
            .as_mut()
            .ok_or_else(|| {
                HawDBError::StorageIntegrity(
                    "authoritative transaction index view is unavailable".to_string(),
                )
            })?
            .append(index_capture)
            .map_err(map_transaction_relational_error)?;
    }
    if let Some(next_relational_rows) = next_relational_rows {
        state.relational_rows = Ok(Some(next_relational_rows));
    }
    state.relational_state = staged.state;
    state.pre_staged_eligible = false;
    state.pre_staged_changed_keys.clear();
    state.pre_staged_outcomes.clear();
    if !state.pending_relational.is_empty() {
        state.pending_relational.extend(
            transaction
                .writes
                .into_iter()
                .map(hawdb_storage::relational::PendingRelationalWrite::Write),
        );
    } else {
        state
            .relational_transaction
            .writes
            .extend(transaction.writes);
    }
    state.relational_returning.extend(returning);
    Ok(())
}

fn publish_staged_bound_relational_write(
    state: &mut DatabaseTransactionState,
    next_state: Option<hawdb_storage::relational::RelationalState>,
    write: hawdb_storage::relational::BoundRelationalWrite,
    returning: Option<crate::relational_sql::RelationalReturningProjection>,
) -> Result<()> {
    if let Some(next_state) = next_state {
        state.relational_state = next_state;
        state.pre_staged_eligible = false;
        state.pre_staged_changed_keys.clear();
        state.pre_staged_outcomes.clear();
    }
    if !state.relational_transaction.writes.is_empty() {
        state.pre_staged_eligible = false;
        state.pre_staged_changed_keys.clear();
        state.pre_staged_outcomes.clear();
        state
            .pending_relational
            .reserve(state.relational_transaction.writes.len().saturating_add(1));
        state.pending_relational.extend(
            state
                .relational_transaction
                .writes
                .drain(..)
                .map(hawdb_storage::relational::PendingRelationalWrite::Write),
        );
    }
    state
        .pending_relational
        .push(hawdb_storage::relational::PendingRelationalWrite::Bound(
            write,
        ));
    state.relational_returning.push(returning);
    Ok(())
}

/// Executes one SQL statement of a transaction with the statement clock
/// pinned to the transaction start (PostgreSQL `transaction_timestamp()`).
pub(super) fn execute_database_transaction_prepared_sql(
    runtime: &DatabaseTransactionRuntime,
    state: &mut DatabaseTransactionState,
    sql_text: &str,
    prepared: crate::relational_sql::PreparedRelationalSql,
    parameters: &[Value],
    options: DatabaseTransactionSqlOptions<'_>,
) -> Result<SqlStatementResult> {
    hawdb_core::temporal::with_statement_clock(state.sql_clock, || {
        execute_database_transaction_prepared_sql_at_clock(
            runtime, state, sql_text, prepared, parameters, options,
        )
    })
}

fn execute_database_transaction_prepared_sql_at_clock(
    runtime: &DatabaseTransactionRuntime,
    state: &mut DatabaseTransactionState,
    sql_text: &str,
    prepared: crate::relational_sql::PreparedRelationalSql,
    parameters: &[Value],
    options: DatabaseTransactionSqlOptions<'_>,
) -> Result<SqlStatementResult> {
    query_runtime::query_runtime_checkpoint(options.task_context)?;
    let max_rows = restrictive_query_limit(
        runtime.read_result_row_limit(),
        options.output_limits.max_rows,
    );
    let admitted_result_bytes = options
        .task_context
        .and_then(hawdb_core::RuntimeTaskContext::memory_reservation)
        .map(|reservation| usize::try_from(reservation.result_bytes()).unwrap_or(usize::MAX));
    let max_read_result_payload_bytes = match (
        restrictive_query_limit(
            runtime.config.max_read_result_payload_bytes,
            options.output_limits.max_payload_bytes,
        ),
        admitted_result_bytes,
    ) {
        (Some(configured), Some(admitted)) => Some(configured.min(admitted)),
        (configured, admitted) => configured.or(admitted),
    };
    if let Some(dependencies) = &mut state.read_dependencies {
        query_runtime::query_runtime_checkpoint(options.task_context)?;
        dependencies.collect_sql(
            sql_text,
            prepared.statement(),
            parameters,
            &state.relational_state,
        )?;
    }
    reject_locking_select_without_manager(prepared.statement(), options.allow_locking_select)?;
    if let crate::sql::SqlStatement::Branch(statement) = prepared.statement() {
        return observability::execute_branch_sql_at_path(
            runtime.branch_catalog_path.as_deref(),
            runtime.current_branch.as_ref(),
            "explicit transaction",
            statement,
            parameters,
            max_rows,
            max_read_result_payload_bytes,
        )
        .map(sql_query_result);
    }
    if !options.allow_system_schema_registry_write
        && hawdb_relational::system_schema::statement_writes_system_schema_registry(
            prepared.statement(),
        )
    {
        return Err(HawDBError::Semantic(
            "hawdb_schema_migrations is read-only outside system schema upgrade".to_string(),
        ));
    }
    if matches!(
        prepared.statement(),
        crate::sql::SqlStatement::Select(select)
            if system_sql::is_virtual_catalog_select(select)
    ) {
        if let crate::sql::SqlStatement::Select(select) = prepared.statement()
            && select.from_table().schema.as_deref() == Some("system")
            && select.from_table().name == "branch_changes"
        {
            return Err(HawDBError::Semantic(
                "system.branch_changes cannot be queried inside an uncommitted write transaction; commit or use a read snapshot"
                    .to_string(),
            ));
        }
        let graph_transaction = state
            .graph_transaction
            .as_ref()
            .expect("database transaction must own a graph workspace");
        let plan_cache_stats = runtime.plan_cache().borrow().stats();
        return system_sql::query_sql_with_params_context(
            sql_text,
            parameters,
            max_rows,
            max_read_result_payload_bytes,
            &system_sql::SystemSqlContext {
                catalog: graph_transaction.catalog(),
                store: graph_transaction.store(),
                relational_state: &state.relational_state,
                append_state: &state.append_state,
                runtime: system_runtime_snapshot(
                    &runtime.config,
                    runtime.config.relational_index_mode,
                ),
                plan_cache_stats: &plan_cache_stats,
                slow_queries: &[],
                statement_summaries: &[],
            },
            options.task_context,
        )
        .map(sql_query_result);
    }
    if let crate::sql::SqlStatement::CreateMaterializedView(create) = prepared.statement()
        && state.append_state.schema(&create.name.name).is_some()
    {
        return Err(HawDBError::Semantic(format!(
            "relation {} already exists as a strict append table",
            create.name.name
        )));
    }
    let pending_generated_read_table = match prepared.statement() {
        crate::sql::SqlStatement::Select(select) => {
            select.from.as_ref().map(|from| from.name.clone())
        }
        crate::sql::SqlStatement::Query(query) => {
            let mut pending = None;
            query.visit_selects(&mut |select| {
                if pending.is_none()
                    && let Some(table) = select.from.as_ref()
                    && state.pending_generated_append_tables.contains(&table.name)
                {
                    pending = Some(table.name.clone());
                }
            });
            pending
        }
        crate::sql::SqlStatement::Explain(explain) => match explain.statement.as_ref() {
            crate::sql::SqlStatement::Select(select) => {
                select.from.as_ref().map(|from| from.name.clone())
            }
            crate::sql::SqlStatement::Query(query) => {
                let mut pending = None;
                query.visit_selects(&mut |select| {
                    if pending.is_none()
                        && let Some(table) = select.from.as_ref()
                        && state.pending_generated_append_tables.contains(&table.name)
                    {
                        pending = Some(table.name.clone());
                    }
                });
                pending
            }
            _ => None,
        },
        _ => None,
    };
    if pending_generated_read_table
        .as_deref()
        .is_some_and(|table| state.pending_generated_append_tables.contains(table))
    {
        return Err(HawDBError::Execution(format!(
            "strict append table {} has uncommitted generated-order rows; reads are unavailable until commit",
            pending_generated_read_table
                .as_deref()
                .expect("pending generated table was checked")
        )));
    }
    if let Some(plan) = crate::relational_sql::compile_prepared_append_select_sql(
        &prepared.template,
        parameters,
        &state.append_state,
        max_rows.unwrap_or(usize::MAX),
    )? {
        let store = state
            .graph_transaction
            .as_ref()
            .expect("database transaction must own a graph workspace")
            .store();
        let output = store.read_append_partition_from_state_bounded(
            &state.append_state,
            &plan.table,
            &plan.partition,
            plan.after.as_ref(),
            plan.max_rows,
            max_read_result_payload_bytes.unwrap_or(usize::MAX),
        )?;
        return Ok(sql_query_result(QueryOutput::from_query_rows(
            crate::relational_sql::project_append_rows(&plan, &output.rows)?,
        )));
    }
    if let Some(plan) = crate::relational_sql::compile_prepared_append_explain_sql(
        &prepared.template,
        parameters,
        &state.append_state,
        max_rows.unwrap_or(usize::MAX),
    )? {
        let report = if plan.analyze {
            let store = state
                .graph_transaction
                .as_ref()
                .expect("database transaction must own a graph workspace")
                .store();
            Some(
                store
                    .read_append_partition_from_state_bounded(
                        &state.append_state,
                        &plan.select.table,
                        &plan.select.partition,
                        plan.select.after.as_ref(),
                        plan.select.max_rows,
                        max_read_result_payload_bytes.unwrap_or(usize::MAX),
                    )?
                    .report,
            )
        } else {
            None
        };
        return observability::admit_append_explain(
            crate::relational_sql::format_append_explain(&plan, report.as_ref()),
            plan.analyze,
            &runtime.config,
            QueryStreamOptions {
                max_rows,
                max_payload_bytes: max_read_result_payload_bytes,
            },
            options.task_context,
        )
        .map(sql_query_result);
    }
    if let Some(plan) = crate::relational_sql::compile_prepared_data_modifying_cte_query(
        &prepared.template,
        parameters,
        &state.relational_state,
    )? {
        runtime.ensure_writable(
            state
                .graph_transaction
                .as_ref()
                .expect("database transaction must own a graph workspace")
                .store(),
        )?;
        let transaction = plan.transaction;
        let outer_resources = relational_query_resource_context(
            &runtime.config,
            max_rows,
            max_read_result_payload_bytes,
            options.task_context,
        )
        .with_join_planning(options.join_planning);
        let shared_statement_context = runtime
            .config
            .relational_index_mode
            .requires_authoritative_indexes()
            .then(|| {
                hawdb_storage::relational_index_view::RelationalIndexReadContext::with_task(
                    outer_resources.limits().index_read,
                    options.task_context.cloned().unwrap_or_default(),
                )
            });
        let staged = stage_relational_sql_transaction(
            runtime,
            state,
            &transaction,
            true,
            options.task_context,
            shared_statement_context.as_ref(),
        )?;
        if staged.mutation_outcomes.len() != plan.ctes.len() {
            return Err(HawDBError::StorageIntegrity(format!(
                "data-modifying CTE statement planned {} mutations but staging produced {} outcomes",
                plan.ctes.len(),
                staged.mutation_outcomes.len()
            )));
        }
        for (outcome, cte) in staged.mutation_outcomes.iter().zip(&plan.ctes) {
            project_relational_mutation_outcome(
                outcome,
                Some(&cte.returning),
                &staged.state,
                runtime.config.mutation_limits,
                true,
            )?;
        }
        let tables = crate::relational_sql::materialize_data_modifying_ctes(
            &plan.ctes,
            &staged.mutation_outcomes,
            &staged.state,
        )?;
        let query = crate::relational_sql::PreparedRelationalSql {
            template: Arc::new(hawdb_sql::PreparedPostgresStatement {
                statement: crate::sql::SqlStatement::Query(plan.query),
                parameters: prepared.template.parameters.clone(),
            }),
            parse_nanos: prepared.parse_nanos,
            bound_plan: None,
            bound_mutation: None,
        };
        let read_modes = transaction_relational_read_modes(runtime, state)?;
        let outer_resources = match shared_statement_context.as_ref() {
            Some(shared) => outer_resources.with_index_read_context(shared),
            None => outer_resources,
        };
        let output =
            crate::relational_sql::execute_prepared_relational_query_with_ephemeral_tables(
                query,
                parameters,
                &state.relational_state,
                read_modes,
                outer_resources,
                tables,
            )?;
        let returning = plan
            .ctes
            .into_iter()
            .map(|cte| Some(cte.returning))
            .collect::<Vec<_>>();
        publish_staged_relational_sql_transaction(state, staged, transaction, returning)?;
        return Ok(sql_query_result(QueryOutput::from_query_rows(output.rows)));
    }
    if matches!(
        prepared.statement(),
        crate::sql::SqlStatement::Select(_)
            | crate::sql::SqlStatement::Query(_)
            | crate::sql::SqlStatement::Explain(_)
    ) {
        let read_modes = transaction_relational_read_modes(runtime, state)?;
        let output = crate::relational_sql::execute_prepared_relational_query_with_resources(
            prepared,
            parameters,
            &state.relational_state,
            read_modes,
            relational_query_resource_context(
                &runtime.config,
                max_rows,
                max_read_result_payload_bytes,
                options.task_context,
            )
            .with_join_planning(options.join_planning),
        )?;
        return Ok(sql_query_result(QueryOutput::from_query_rows(output.rows)));
    }

    runtime.ensure_writable(
        state
            .graph_transaction
            .as_ref()
            .expect("database transaction must own a graph workspace")
            .store(),
    )?;
    if let Some(transaction) = crate::relational_sql::compile_prepared_append_statement_sql(
        &prepared.template,
        parameters,
        &state.append_state,
    )? {
        if let crate::sql::SqlStatement::CreateTable(create) = prepared.statement()
            && state
                .relational_state
                .table_schema(&create.table.name)
                .is_some()
        {
            return Err(HawDBError::Semantic(format!(
                "table {} already exists as a RowPage table",
                create.table.name
            )));
        }
        state.append_state = state
            .append_state
            .stage_provisional_transaction(
                &transaction,
                hawdb_storage::append_table::AppendMutationLimits::default(),
            )
            .map_err(map_transaction_append_error)?;
        state
            .pending_generated_append_tables
            .extend(transaction.writes.iter().filter_map(|write| match write {
                hawdb_storage::append_table::AppendWrite::AppendGenerated { table, rows }
                    if !rows.is_empty() =>
                {
                    Some(table.clone())
                }
                _ => None,
            }));
        state.append_transaction.writes.extend(transaction.writes);
        return Ok(sql_query_result(QueryOutput::from_query_rows(
            Vec::new().into(),
        )));
    }
    if let crate::sql::SqlStatement::CreateTable(create) = prepared.statement()
        && state.append_state.schema(&create.table.name).is_some()
    {
        return Err(HawDBError::Semantic(format!(
            "table {} already exists as a strict append table",
            create.table.name
        )));
    }
    if !runtime
        .config
        .relational_index_mode
        .requires_authoritative_indexes()
        && let Some(bound) = crate::relational_sql::compile_prepared_relational_statement_bound(
            &prepared,
            parameters,
            &state.relational_state,
        )?
    {
        let pending = hawdb_storage::relational::PendingRelationalWrite::Bound(bound.write);
        let mutation_limits = runtime.config.relational_work_policy.mutation_limits();
        let overflow_config = hawdb_storage::relational::RelationalOverflowConfig::default();
        if bound.returning.is_none()
            && let Some((mutation_outcomes, changed_key)) = state
                .relational_state
                .try_stage_pending_write_in_place_with_changed_key(
                    &pending,
                    mutation_limits,
                    overflow_config,
                    Some(runtime.config.mutation_limits.max_affected_rows),
                    options.task_context,
                    state.pre_staged_eligible,
                )
                .map_err(map_transaction_relational_error)?
        {
            if mutation_outcomes.len() > 1 {
                return Err(HawDBError::StorageIntegrity(
                    "one SQL statement produced multiple relational mutation outcomes".to_string(),
                ));
            }
            let mutation = mutation_outcomes
                .first()
                .map(|outcome| {
                    project_relational_mutation_outcome(
                        outcome,
                        None,
                        &state.relational_state,
                        runtime.config.mutation_limits,
                        true,
                    )
                })
                .transpose()?;
            let hawdb_storage::relational::PendingRelationalWrite::Bound(write) = pending else {
                unreachable!()
            };
            let table_arc = state
                .pre_staged_eligible
                .then(|| Arc::clone(write.table_arc()));
            publish_staged_bound_relational_write(state, None, write, None)?;
            if state.pre_staged_eligible {
                match changed_key {
                    hawdb_storage::relational::InPlaceChangedKey::None => {}
                    hawdb_storage::relational::InPlaceChangedKey::One(pk) => {
                        if let Some(table_arc) = table_arc {
                            state.pre_staged_changed_keys.push((table_arc, pk));
                        }
                    }
                    hawdb_storage::relational::InPlaceChangedKey::Multiple => {
                        state.pre_staged_eligible = false;
                        state.pre_staged_changed_keys.clear();
                        state.pre_staged_outcomes.clear();
                    }
                }
                if state.pre_staged_eligible {
                    if let Some(outcome) = mutation_outcomes.into_iter().next() {
                        state.pre_staged_outcomes.push(outcome);
                    } else {
                        state.pre_staged_eligible = false;
                        state.pre_staged_changed_keys.clear();
                        state.pre_staged_outcomes.clear();
                    }
                }
            }
            return Ok(SqlStatementResult {
                output: QueryOutput::from_query_rows(Default::default()),
                mutation,
            });
        }
        state.pre_staged_eligible = false;
        state.pre_staged_changed_keys.clear();
        state.pre_staged_outcomes.clear();
        let (next, mutation_outcomes) = state
            .relational_state
            .stage_pending_write_with_outcomes_row_capture_and_context(
                &pending,
                mutation_limits,
                overflow_config,
                bound.returning.is_some(),
                options.task_context,
            )
            .map_err(map_transaction_relational_error)?;
        if mutation_outcomes.len() > 1 {
            return Err(HawDBError::StorageIntegrity(
                "one SQL statement produced multiple relational mutation outcomes".to_string(),
            ));
        }
        let mutation = mutation_outcomes
            .first()
            .map(|outcome| {
                project_relational_mutation_outcome(
                    outcome,
                    bound.returning.as_ref(),
                    &next,
                    runtime.config.mutation_limits,
                    true,
                )
            })
            .transpose()?;
        if let Some(mutation) = &mutation {
            runtime.validate_result_rows(mutation.rows.len())?;
            if let Some(limit) = max_rows
                && mutation.rows.len() > limit
            {
                return Err(HawDBError::read_budget_exceeded(
                    crate::ReadBudgetResource::Rows,
                    limit,
                    "SQL mutation result exceeds the request row ceiling",
                ));
            }
            runtime.validate_result_payload(
                mutation.rows.payload_bytes(),
                max_read_result_payload_bytes,
            )?;
        }
        let hawdb_storage::relational::PendingRelationalWrite::Bound(write) = pending else {
            unreachable!()
        };
        publish_staged_bound_relational_write(state, Some(next), write, bound.returning)?;
        let rows = mutation
            .as_ref()
            .map(|mutation| mutation.rows.clone())
            .unwrap_or_default();
        return Ok(SqlStatementResult {
            output: QueryOutput::from_query_rows(rows),
            mutation,
        });
    }
    let compiled = crate::relational_sql::compile_prepared_relational_statement_cached(
        &prepared,
        parameters,
        &state.relational_state,
    )?;
    let transaction = compiled.transaction;
    let staged = stage_relational_sql_transaction(
        runtime,
        state,
        &transaction,
        compiled.returning.is_some(),
        options.task_context,
        None,
    )?;
    if staged.mutation_outcomes.len() > 1 {
        return Err(HawDBError::StorageIntegrity(
            "one SQL statement produced multiple relational mutation outcomes".to_string(),
        ));
    }
    let mutation = staged
        .mutation_outcomes
        .first()
        .map(|outcome| {
            project_relational_mutation_outcome(
                outcome,
                compiled.returning.as_ref(),
                &staged.state,
                runtime.config.mutation_limits,
                true,
            )
        })
        .transpose()?;
    if let Some(mutation) = &mutation {
        runtime.validate_result_rows(mutation.rows.len())?;
        if let Some(limit) = max_rows
            && mutation.rows.len() > limit
        {
            return Err(HawDBError::read_budget_exceeded(
                crate::ReadBudgetResource::Rows,
                limit,
                "SQL mutation result exceeds the request row ceiling",
            ));
        }
        runtime.validate_result_payload(
            mutation.rows.payload_bytes(),
            max_read_result_payload_bytes,
        )?;
    }
    let returning = std::iter::repeat_n(compiled.returning, staged.mutation_outcomes.len());
    publish_staged_relational_sql_transaction(state, staged, transaction, returning)?;
    let rows = mutation
        .as_ref()
        .map(|mutation| mutation.rows.clone())
        .unwrap_or_default();
    Ok(SqlStatementResult {
        output: QueryOutput::from_query_rows(rows),
        mutation,
    })
}

pub(super) fn sql_query_result(output: QueryOutput) -> SqlStatementResult {
    SqlStatementResult {
        output,
        mutation: None,
    }
}

pub(super) fn project_relational_mutation_outcome(
    outcome: &hawdb_storage::relational::RelationalMutationOutcome,
    returning: Option<&crate::relational_sql::RelationalReturningProjection>,
    state: &hawdb_storage::relational::RelationalState,
    limits: hawdb_storage::mutation::MutationLimits,
    provisional: bool,
) -> Result<RelationalMutationResult> {
    if outcome.affected_rows > limits.max_affected_rows.get() {
        return Err(HawDBError::Execution(format!(
            "relational mutation affects {} rows, exceeding max_affected_rows {}",
            outcome.affected_rows, limits.max_affected_rows
        )));
    }
    let rows = if let Some(returning) = returning {
        if returning.table != outcome.table {
            return Err(HawDBError::StorageIntegrity(format!(
                "relational mutation outcome for table {} was paired with RETURNING for table {}",
                outcome.table, returning.table
            )));
        }
        if outcome.rows.len() > limits.max_result_rows.get() {
            return Err(HawDBError::Execution(format!(
                "relational mutation returns {} rows, exceeding max_result_rows {}",
                outcome.rows.len(),
                limits.max_result_rows
            )));
        }
        let schema = state.table_schema(&outcome.table).ok_or_else(|| {
            HawDBError::StorageIntegrity(format!(
                "relational mutation outcome references unknown table {}",
                outcome.table
            ))
        })?;
        let positions = returning
            .columns
            .iter()
            .map(|column| {
                schema.column_position(column).ok_or_else(|| {
                    HawDBError::StorageIntegrity(format!(
                        "relational mutation outcome references unknown column {column}"
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let query_schema = executor::QuerySchema::try_new(returning.columns.clone())?;
        let mut builder = executor::QueryRowsBuilder::with_schema(query_schema, outcome.rows.len());
        for row in &outcome.rows {
            builder.push_values(
                positions
                    .iter()
                    .map(|position| relational_value_to_query_value(&row.values()[*position]))
                    .collect::<Result<Vec<_>>>()?,
            )?;
        }
        let rows = builder.finish();
        if rows.payload_bytes() > limits.max_result_payload_bytes.get() {
            return Err(HawDBError::Execution(format!(
                "relational mutation result contains {} payload bytes, exceeding max_result_payload_bytes {}",
                rows.payload_bytes(), limits.max_result_payload_bytes
            )));
        }
        rows
    } else {
        executor::QueryRows::empty()
    };
    Ok(RelationalMutationResult {
        affected_rows: outcome.affected_rows,
        conflict_rows: outcome.conflict_rows,
        rows,
        provisional,
    })
}

pub(super) fn relational_value_to_query_value(
    value: &hawdb_storage::relational::RelationalValue,
) -> Result<Value> {
    match value {
        hawdb_storage::relational::RelationalValue::Null => Ok(Value::Null),
        hawdb_storage::relational::RelationalValue::Boolean(value) => Ok(Value::Bool(*value)),
        hawdb_storage::relational::RelationalValue::BigInt(value) => Ok(Value::Int(*value)),
        hawdb_storage::relational::RelationalValue::Decimal(value) => Ok(Value::Decimal(*value)),
        hawdb_storage::relational::RelationalValue::DoublePrecision(value) => {
            Ok(Value::Float(*value))
        }
        hawdb_storage::relational::RelationalValue::Text(value) => Ok(Value::String(value.clone())),
        hawdb_storage::relational::RelationalValue::Bytea(value) => {
            Ok(Value::Binary(value.clone()))
        }
        hawdb_storage::relational::RelationalValue::Uuid(value) => Ok(Value::Uuid(*value)),
        hawdb_storage::relational::RelationalValue::Vector(value) => {
            Ok(Value::Vector(value.clone()))
        }
        hawdb_storage::relational::RelationalValue::Timestamp(value) => {
            hawdb_core::sql_timestamp::local_value(value.get())
        }
        hawdb_storage::relational::RelationalValue::TimestampTz(value) => {
            hawdb_core::sql_timestamp::zoned_value(value.get())
        }
        hawdb_storage::relational::RelationalValue::Overflow(_) => {
            Err(HawDBError::StorageIntegrity(
                "logical relational mutation outcome contains an overflow reference".to_string(),
            ))
        }
    }
}

pub(super) fn map_transaction_append_error(
    error: hawdb_storage::append_table::AppendTableError,
) -> HawDBError {
    match error {
        hawdb_storage::append_table::AppendTableError::Stopped(reason) => {
            HawDBError::RuntimeTaskStopped(reason)
        }
        hawdb_storage::append_table::AppendTableError::PublishOutcomeUnknown(error) => *error,
        hawdb_storage::append_table::AppendTableError::UnsupportedFormat(error) => {
            HawDBError::UnsupportedStorageFormat(error)
        }
        hawdb_storage::append_table::AppendTableError::FileDescriptors(error) => {
            HawDBError::FileDescriptors(error)
        }
        hawdb_storage::append_table::AppendTableError::SequenceExhausted {
            table,
            watermark,
            requested,
        } => HawDBError::AppendSequenceExhausted {
            table,
            watermark,
            requested,
        },
        hawdb_storage::append_table::AppendTableError::Corruption(message)
        | hawdb_storage::append_table::AppendTableError::Durability(message) => {
            HawDBError::StorageIntegrity(message)
        }
        error @ (hawdb_storage::append_table::AppendTableError::Schema(_)
        | hawdb_storage::append_table::AppendTableError::Constraint(_)) => match error.kind() {
            // A statement in an explicit transaction keeps the execution surface.
            Some(kind) => HawDBError::relational(
                kind,
                hawdb_core::RelationalErrorSurface::Execution,
                error.to_string(),
            ),
            None => HawDBError::Execution(error.to_string()),
        },
        error @ hawdb_storage::append_table::AppendTableError::Admission(_) => {
            HawDBError::ResourceBudgetExceeded(Box::new(
                error
                    .admission_budget_error()
                    .expect("admission variant produces budget error"),
            ))
        }
    }
}

pub(super) fn map_transaction_relational_error(
    error: hawdb_storage::relational::RelationalError,
) -> HawDBError {
    match error {
        hawdb_storage::relational::RelationalError::UnsupportedFormat(error) => {
            HawDBError::UnsupportedStorageFormat(error)
        }
        hawdb_storage::relational::RelationalError::FileDescriptors(error) => {
            HawDBError::FileDescriptors(error)
        }
        hawdb_storage::relational::RelationalError::Corruption(message)
        | hawdb_storage::relational::RelationalError::Durability(message) => {
            HawDBError::StorageIntegrity(message)
        }
        error @ (hawdb_storage::relational::RelationalError::Schema(_)
        | hawdb_storage::relational::RelationalError::Constraint(_)) => match error.kind() {
            // A statement in an explicit transaction keeps the execution surface.
            Some(kind) => HawDBError::relational(
                kind,
                hawdb_core::RelationalErrorSurface::Execution,
                error.to_string(),
            ),
            None => HawDBError::Execution(error.to_string()),
        },
        hawdb_storage::relational::RelationalError::Stopped(reason) => {
            HawDBError::RuntimeTaskStopped(reason)
        }
        // A live-overlay limit inside an explicit transaction statement keeps
        // the execution surface it has always had.
        error @ (hawdb_storage::relational::RelationalError::Admission(_)
        | hawdb_storage::relational::RelationalError::LiveOverlayLimit { .. }) => {
            HawDBError::Execution(error.to_string())
        }
    }
}

pub(super) fn reject_locking_select_without_manager(
    statement: &crate::sql::SqlStatement,
    allow_locking_select: bool,
) -> Result<()> {
    let locking_select = match statement {
        crate::sql::SqlStatement::Select(select) => select.lock_strength.is_some(),
        crate::sql::SqlStatement::Query(query) => query.contains_locking_clause(),
        crate::sql::SqlStatement::Explain(explain) => match explain.statement.as_ref() {
            crate::sql::SqlStatement::Select(select) => select.lock_strength.is_some(),
            crate::sql::SqlStatement::Query(query) => query.contains_locking_clause(),
            _ => false,
        },
        _ => false,
    };
    if locking_select && !allow_locking_select {
        return Err(HawDBError::Semantic(
            "FOR UPDATE/SHARE requires a pessimistic concurrent transaction".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn commit_database_transaction_state(
    db: &mut Database,
    state: &mut DatabaseTransactionState,
    allow_stale_rebase: bool,
) -> Result<TransactionCommitResult> {
    commit_database_transaction_state_with_context(db, state, allow_stale_rebase, None)
}

/// Commits with `task_context` checked before a commit that must wait for a
/// live-overlay drain is attempted again.
pub(crate) fn commit_database_transaction_state_with_context(
    db: &mut Database,
    state: &mut DatabaseTransactionState,
    allow_stale_rebase: bool,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<TransactionCommitResult> {
    let result = (|| {
        let mut prepared = state
            .graph_transaction
            .take()
            .expect("database transaction must own a graph workspace")
            .compact_boxed_for_commit(db.config.mutation_limits)?;
        prepared.encode_graph_wal(
            state.relational_transaction.writes.is_empty()
                && state.pending_relational.is_empty()
                && state.append_transaction.writes.is_empty(),
        )?;
        commit_database_transaction_state_inner(
            db,
            state,
            prepared,
            allow_stale_rebase,
            task_context,
            false,
            None,
        )?
        .committed()
    })();
    db.poison_on_storage_error(&result);
    result
}

/// Outcome of a transaction commit attempted under a commit sequencer.
pub(super) enum TransactionCommitAttempt {
    Committed(TransactionCommitResult),
    /// The commit needs a live-overlay drain first (#1479). Nothing was
    /// applied: the transaction state holds its writes again and `prepared`
    /// is its graph transaction. Release the sequencer, wait in
    /// `Control::wait_for_headroom`, and commit again (#1933).
    NeedsDrain {
        prepared: Box<crate::store::PreparedGraphMutationTransaction>,
        shortfall: hawdb_storage::relational::RelationalLiveOverlayShortfall,
    },
}

impl TransactionCommitAttempt {
    fn committed(self) -> Result<TransactionCommitResult> {
        match self {
            Self::Committed(result) => Ok(result),
            Self::NeedsDrain { .. } => Err(HawDBError::StorageIntegrity(
                "a transaction commit that waits in place yielded for a drain".into(),
            )),
        }
    }
}

/// Commits `prepared` for a caller that holds a commit sequencer: a commit
/// that needs a live-overlay drain first returns
/// [`TransactionCommitAttempt::NeedsDrain`] instead of waiting while other
/// writers queue behind the sequencer.
pub(super) fn commit_prepared_database_transaction_state_with_boundary(
    db: &mut Database,
    state: &mut DatabaseTransactionState,
    prepared: crate::store::PreparedGraphMutationTransaction,
    allow_stale_rebase: bool,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    durable_committed: Option<&std::sync::atomic::AtomicBool>,
) -> Result<TransactionCommitAttempt> {
    let result = commit_database_transaction_state_inner(
        db,
        state,
        prepared,
        allow_stale_rebase,
        task_context,
        true,
        durable_committed,
    );
    db.poison_on_storage_error(&result);
    result
}

pub(super) fn commit_database_transaction_state_inner(
    db: &mut Database,
    state: &mut DatabaseTransactionState,
    graph_transaction: crate::store::PreparedGraphMutationTransaction,
    allow_stale_rebase: bool,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    yield_for_drain: bool,
    durable_committed: Option<&std::sync::atomic::AtomicBool>,
) -> Result<TransactionCommitAttempt> {
    db.ensure_writable()?;
    if let Some(dependencies) = &state.read_dependencies {
        dependencies.validate(db)?;
    }
    if let Some(expected) = state.graph_change_guard {
        // Checked under the commit's exclusive database access, so no graph
        // commit can slip in between this check and publication.
        let current = db.graph_change_commit_epoch()?;
        if current != expected {
            return Err(HawDBError::TransactionConflict {
                read_epoch: expected,
                committed_epoch: current,
                key: crate::GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY.to_string(),
            });
        }
    }
    let returning = std::mem::take(&mut state.relational_returning);
    let capture_relational_mutation_rows = returning.iter().any(Option::is_some);
    let relational_transaction = std::mem::take(&mut state.relational_transaction);
    let pending_relational = std::mem::take(&mut state.pending_relational);
    let append_transaction = std::mem::take(&mut state.append_transaction);
    let pre_staged_relational = (state.pre_staged_eligible
        && !capture_relational_mutation_rows
        && relational_transaction.writes.is_empty()
        && append_transaction.writes.is_empty()
        && !pending_relational.is_empty()
        && state.pre_staged_outcomes.len() == pending_relational.len())
    .then(|| crate::store::PreStagedRelationalCommit {
        state: std::mem::take(&mut state.relational_state),
        changed_keys: std::mem::take(&mut state.pre_staged_changed_keys),
        mutation_outcomes: std::mem::take(&mut state.pre_staged_outcomes),
    });
    let mutation_limits = db.config.mutation_limits;
    // A commit that fits an empty live overlay but not its remaining headroom
    // waits for a drain and is committed again, unchanged (#1479).
    let summary = match db.runtime.commit_with_live_headroom(
        crate::store::PreparedTransactionCommit {
            transaction: graph_transaction,
            relational: relational_transaction,
            pending_relational,
            pre_staged_relational,
            append: append_transaction,
            capture_relational_mutation_rows,
        },
        task_context,
        yield_for_drain,
        |branch_runtime, inputs| {
            branch_runtime
                .store
                .commit_prepared_graph_transaction_with_live_headroom(
                    &mut branch_runtime.catalog,
                    inputs,
                    mutation_limits,
                    allow_stale_rebase,
                )
        },
    )? {
        super::runtime_cell::HeadroomCommit::Committed(summary) => {
            if let Some(flag) = durable_committed {
                flag.store(true, std::sync::atomic::Ordering::Release);
            }
            summary
        }
        super::runtime_cell::HeadroomCommit::Yielded { shortfall, inputs } => {
            // Nothing was applied: hand the writes back for the next attempt.
            state.relational_transaction = inputs.relational;
            state.pending_relational = inputs.pending_relational;
            if let Some(pre) = inputs.pre_staged_relational {
                state.relational_state = pre.state;
                state.pre_staged_changed_keys = pre.changed_keys;
                state.pre_staged_outcomes = pre.mutation_outcomes;
            } else {
                state.pre_staged_eligible = false;
                state.pre_staged_changed_keys.clear();
                state.pre_staged_outcomes.clear();
            }
            state.append_transaction = inputs.append;
            state.relational_returning = returning;
            return Ok(TransactionCommitAttempt::NeedsDrain {
                prepared: Box::new(inputs.transaction),
                shortfall,
            });
        }
    };
    db.complete_required_relational_row_checkpoint("transaction commit")?;
    if returning.len() != summary.relational_mutation_outcomes.len() {
        return Err(HawDBError::StorageIntegrity(format!(
            "transaction recorded {} relational result projections but committed {} outcomes",
            returning.len(),
            summary.relational_mutation_outcomes.len()
        )));
    }
    let branch_runtime = db.runtime.get()?;
    let mutations = summary
        .relational_mutation_outcomes
        .iter()
        .zip(&returning)
        .map(|(outcome, returning)| {
            project_relational_mutation_outcome(
                outcome,
                returning.as_ref(),
                branch_runtime.store.relational_state(),
                db.config.mutation_limits,
                false,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let mut rows: executor::QueryRows = summary.rows.into();
    if rows.is_empty() && mutations.len() == 1 {
        rows = mutations[0].rows.clone();
    }
    Ok(TransactionCommitAttempt::Committed(
        TransactionCommitResult {
            output: QueryOutput::from_query_rows(rows),
            mutations,
            append_mutations: summary.append_mutation_outcomes,
        },
    ))
}

impl DatabaseTransaction<'_> {
    pub fn read_dependency_usage(&self) -> Option<TransactionReadDependencyUsage> {
        self.state.read_dependency_usage()
    }

    /// Returns the graph change commit epoch of this transaction's base
    /// snapshot (see [`Database::graph_change_commit_epoch`]) and makes the
    /// commit conditional on it. If a commit that changed graph data or schema
    /// is published after the base snapshot, this transaction's commit fails
    /// with `HawDBError::TransactionConflict` whose key is
    /// [`crate::GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY`] (matched by
    /// `HawDBError::is_graph_change_conflict`) and writes nothing. The
    /// transaction's own graph writes do not count.
    /// Refused with the storage error if the database is poisoned.
    pub fn graph_change_commit_epoch(&mut self) -> Result<u64> {
        self.db.graph_change_commit_epoch()?;
        Ok(self.state.guard_graph_change_commit_epoch())
    }

    pub(crate) fn apply_session_config(&mut self, config: SessionConfig) {
        self.runtime.session_config = config;
    }

    pub fn query(&mut self, cypher_text: &str) -> Result<QueryOutput> {
        self.query_with_params(cypher_text, &BTreeMap::new())
    }

    pub fn query_with_params(
        &mut self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<QueryOutput> {
        self.query_request(QueryRequest::new(cypher_text).with_params(parameters))
    }

    pub fn query_request(&mut self, request: QueryRequest<'_>) -> Result<QueryOutput> {
        let result = execute_concurrent_graph_transaction_request(
            &self.runtime,
            &mut self.state,
            request,
            self.task_context.as_ref(),
        )
        .map(|outcome| outcome.output);
        if result.is_err() {
            self.state.fail_read_dependencies();
        }
        result
    }

    pub fn query_sql(&mut self, sql_text: &str) -> Result<QueryOutput> {
        self.query_sql_with_params(sql_text, &[])
    }

    pub fn query_sql_with_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<QueryOutput> {
        self.query_sql_with_result_and_params(sql_text, parameters)
            .map(|result| result.output)
    }

    /// Executes SQL and returns both PostgreSQL rows and a provisional mutation outcome.
    pub fn query_sql_with_result(&mut self, sql_text: &str) -> Result<SqlStatementResult> {
        self.query_sql_with_result_and_params(sql_text, &[])
    }

    /// Parameterized form of [`Self::query_sql_with_result`].
    pub fn query_sql_with_result_and_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<SqlStatementResult> {
        self.query_sql_request_with_result(SqlQueryRequest::new(sql_text).with_params(parameters))
    }

    pub fn query_sql_request(&mut self, request: SqlQueryRequest<'_>) -> Result<QueryOutput> {
        self.query_sql_request_with_result(request)
            .map(|result| result.output)
    }

    pub fn query_sql_request_with_result(
        &mut self,
        request: SqlQueryRequest<'_>,
    ) -> Result<SqlStatementResult> {
        let task =
            query_request::bind_request_context(self.task_context.as_ref(), request.task_context)?;
        let request = SqlQueryRequest {
            task_context: task.as_ref(),
            ..request
        };
        execute_recorded_database_transaction_sql_request(
            self.db,
            &self.runtime,
            &mut self.state,
            request,
            None,
        )
    }

    /// Executes an internal SQL statement (for example an application-owner
    /// schema migration) without recording it in user-facing statement summary
    /// or slow-query observability. Fail-closed usability and read integrity
    /// poisoning still apply.
    pub(super) fn query_internal_sql(&mut self, sql_text: &str) -> Result<QueryOutput> {
        self.query_unrecorded_sql_with_params(sql_text, &[], false)
    }

    pub(super) fn query_system_schema_sql(&mut self, sql_text: &str) -> Result<QueryOutput> {
        self.query_system_schema_sql_with_params(sql_text, &[])
    }

    pub(super) fn query_system_schema_sql_with_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<QueryOutput> {
        self.query_unrecorded_sql_with_params(sql_text, parameters, true)
    }

    fn query_unrecorded_sql_with_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
        allow_system_schema_registry_write: bool,
    ) -> Result<QueryOutput> {
        query_runtime::query_runtime_checkpoint(self.task_context.as_ref())?;
        self.db.runtime.get()?.store.ensure_usable()?;
        if let Some(dependencies) = &mut self.state.read_dependencies {
            query_runtime::query_runtime_checkpoint(self.task_context.as_ref())?;
            dependencies.admit_sql(sql_text, parameters)?;
        }
        let prepared = self
            .runtime
            .relational_plan_template_cache
            .prepare(sql_text)?;
        let reads = matches!(
            prepared.statement(),
            crate::sql::SqlStatement::Select(_)
                | crate::sql::SqlStatement::Query(_)
                | crate::sql::SqlStatement::Explain(_)
        );
        let result = execute_database_transaction_prepared_sql(
            &self.runtime,
            &mut self.state,
            sql_text,
            prepared,
            parameters,
            DatabaseTransactionSqlOptions {
                allow_system_schema_registry_write,
                allow_locking_select: false,
                task_context: self.task_context.as_ref(),
                output_limits: QueryStreamOptions::default(),
                join_planning: RelationalJoinPlanningDirective::Auto,
            },
        );
        if reads && let Ok(branch_runtime) = self.db.runtime.get() {
            branch_runtime.store.poison_on_storage_error(&result);
        }
        if result.is_err() {
            self.state.fail_read_dependencies();
        }
        result.map(|result| result.output)
    }

    /// Commits the transaction.
    ///
    /// A commit that fits the relational live overlay when empty but not
    /// beside what it retains is rejected before WAL append, waits for the
    /// automatic checkpoint owner to drain the overlay, and is committed again
    /// unchanged (#1479). While it waits it holds no runtime, publication
    /// barrier. A drain attempt that completes no
    /// checkpoint does not fail it: it asks again once the owner's backoff
    /// has passed. The wait is bounded by the task's wait deadline
    /// (`RuntimeTaskContext::wait_deadline`: its deadline, or an explicit
    /// admission-wait instant) or, when the task sets neither, by **5 s**; it
    /// then returns the retryable `HawDBError::BranchBusy { resource:
    /// "automatic checkpoint capacity", waited }` with nothing applied. An
    /// explicit `RuntimeAdmissionWait::Refuse` requests one drain and returns
    /// that `BranchBusy` as soon as it completes no checkpoint. An explicit
    /// `RuntimeAdmissionWait::Unbounded` without a task deadline waits with
    /// no cap until the commit fits; if the owner reports a memory stall
    /// (`automatic_checkpoint_stall().stalled`) it returns the owner's last
    /// admission denial as the retryable `RuntimeAdmissionRefused` (or
    /// `BranchBusy`) with `waited`. For the whole of that wait the commit
    /// keeps its transaction locks and its host admission permit, so an
    /// unbounded wait occupies one share of admission capacity indefinitely:
    /// use `Unbounded` only when the caller really needs to wait. A task
    /// cancelled or past its deadline gets
    /// `RuntimeTaskStopped` instead, at once. A commit larger than the whole envelope fails at once with the
    /// non-retryable `LiveOverlayLimitExceeded` (#1933).
    pub fn commit(self) -> Result<QueryOutput> {
        self.commit_with_result().map(|result| result.output)
    }

    /// Commits and returns outcomes recomputed against the durable commit state.
    pub fn commit_with_result(mut self) -> Result<TransactionCommitResult> {
        if let Some(dependencies) = &self.state.read_dependencies {
            dependencies.ensure_complete()?;
            query_runtime::query_runtime_checkpoint(self.task_context.as_ref())?;
        }
        commit_database_transaction_state_with_context(
            self.db,
            &mut self.state,
            false,
            self.task_context.as_ref(),
        )
    }

    pub fn rollback(mut self) {
        self.state.rollback();
    }
}

impl DatabaseSession<'_> {
    pub fn config(&self) -> &SessionConfig {
        &self.config
    }

    /// Changes this session only. Active transactions retain the settings
    /// captured at BEGIN; the next transaction inherits the new settings.
    pub fn set_max_result_rows(&mut self, max_result_rows: u64) {
        self.config.max_result_rows = max_result_rows;
    }

    pub(super) fn row_limit(&self) -> Option<usize> {
        restrictive_query_limit(
            self.db.config.read_result_row_limit(),
            self.config.row_limit(),
        )
    }

    pub fn query_sql(&mut self, sql_text: &str) -> Result<QueryOutput> {
        self.query_sql_with_params(sql_text, &[])
    }

    pub fn query_sql_with_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<QueryOutput> {
        if self.graph_transaction.is_none() {
            let row_limit = self.row_limit();
            return self.db.query_sql_with_params_options_and_system_variables(
                sql_text,
                parameters,
                QueryStreamOptions {
                    max_rows: row_limit,
                    max_payload_bytes: self.db.config.max_read_result_payload_bytes,
                },
                self.system_variables.clone(),
            );
        }
        let prepared = self
            .db
            .runtime
            .get()?
            .relational_plan_template_cache
            .prepare(sql_text)?;
        if let crate::sql::SqlStatement::Branch(statement) = prepared.statement() {
            let runtime = self
                .transaction_runtime
                .as_ref()
                .expect("active session transaction runtime");
            return observability::execute_branch_sql_at_path(
                runtime.branch_catalog_path.as_deref(),
                runtime.current_branch.as_ref(),
                "explicit transaction",
                statement,
                parameters,
                runtime.read_result_row_limit(),
                runtime.config.max_read_result_payload_bytes,
            );
        }
        Err(HawDBError::Execution(
            "SQL data statements are unavailable in an explicit Cypher session transaction".into(),
        ))
    }

    /// Opens a retained numeric cursor using this session's row ceiling.
    /// Arrow streams derived from it inherit the same terminal-error contract.
    pub fn query_with_params_retained(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        mut options: RetainedQueryOptions,
    ) -> std::result::Result<RetainedQueryCursor, RetainedQueryError> {
        if self.graph_transaction.is_some() {
            return Err(RetainedQueryError::UnsupportedPlan);
        }
        options.max_result_rows =
            restrictive_query_limit(self.row_limit(), options.max_result_rows);
        self.db
            .query_with_params_retained(cypher, parameters, options)
    }

    pub fn system_variables(&self) -> &QuerySystemVariables {
        &self.system_variables
    }

    pub fn query_work_request(&self) -> WorkRequest {
        self.system_variables.query_work_request()
    }

    pub fn query_work_request_for(&self, cypher_text: &str) -> Result<WorkRequest> {
        let statement = cypher::parse(cypher_text)?;
        query_work_request_for_statement(&self.system_variables, &statement)
    }

    pub fn explain_query(&self, cypher_text: &str) -> Result<ExplainOutput> {
        self.explain_query_with_params(cypher_text, &BTreeMap::new())
    }

    pub fn explain_query_with_params(
        &self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<ExplainOutput> {
        if self.graph_transaction.is_some() {
            return Err(HawDBError::Execution(
                "EXPLAIN is not allowed inside an active transaction".to_string(),
            ));
        }
        let statement = cypher::parse(cypher_text)?;
        let work_request = query_work_request_for_statement(&self.system_variables, &statement)?;
        let mut optimized =
            self.db
                .optimized_explain_query_plan(cypher_text, &statement, parameters)?;
        let trace = optimized.take_trace();
        Ok(ExplainOutput {
            physical_plan: Arc::unwrap_or_clone(optimized.physical_plan),
            trace,
            work_request,
            plan_cache_lookup: optimized.plan_cache_lookup,
            statement_kind: statement_kind(statement_body(&statement)),
        })
    }

    pub fn query(&mut self, cypher_text: &str) -> Result<QueryOutput> {
        self.query_with_params(cypher_text, &BTreeMap::new())
    }

    pub fn query_with_params(
        &mut self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<QueryOutput> {
        let statement = cypher::parse(cypher_text)?;
        let body = statement_body(&statement);
        match body {
            cypher::Statement::BeginTransaction => {
                reject_transaction_control_parameters("BEGIN TRANSACTION", parameters)?;
                if self.graph_transaction.is_some() {
                    return Err(HawDBError::Execution(
                        "transaction is already active".to_string(),
                    ));
                }
                self.db.ensure_writable()?;
                self.transaction_runtime = Some(
                    DatabaseTransactionRuntime::from_database_with_system_variables(
                        self.db,
                        self.system_variables.clone(),
                        self.config,
                    )?,
                );
                let branch_runtime = self.db.runtime.get()?;
                self.graph_transaction = Some(
                    branch_runtime
                        .store
                        .begin_mutation_transaction(&branch_runtime.catalog),
                );
                Ok(QueryOutput::from_query_rows(Vec::new().into()))
            }
            cypher::Statement::Commit => {
                reject_transaction_control_parameters("COMMIT", parameters)?;
                let Some(transaction) = self.graph_transaction.take() else {
                    return Err(HawDBError::Execution(
                        "COMMIT requires an active transaction".to_string(),
                    ));
                };
                let runtime = self.transaction_runtime.take().ok_or_else(|| {
                    HawDBError::StorageIntegrity("active session transaction has no runtime".into())
                })?;
                let mut mutation_limits = self.db.config.mutation_limits;
                // Graph summaries keep the MutationLimits payload contract;
                // storage's MutationCommitLimitTracker checks it before WAL publication.
                if let Some(limit) = runtime.read_result_row_limit().and_then(NonZeroUsize::new) {
                    mutation_limits.max_result_rows = mutation_limits.max_result_rows.min(limit);
                }
                self.db.ensure_writable()?;
                let mut branch_runtime_access = self.db.runtime.get_mut()?;
                let branch_runtime = &mut *branch_runtime_access;
                let summary = branch_runtime
                    .store
                    .commit_mutation_transaction_and_relational(
                        &mut branch_runtime.catalog,
                        transaction,
                        hawdb_storage::relational::RelationalTransaction::default(),
                        mutation_limits,
                    )?;
                Ok(QueryOutput::from_query_rows(summary.rows.into()))
            }
            cypher::Statement::Rollback => {
                reject_transaction_control_parameters("ROLLBACK", parameters)?;
                if self.graph_transaction.take().is_none() {
                    return Err(HawDBError::Execution(
                        "ROLLBACK requires an active transaction".to_string(),
                    ));
                }
                self.transaction_runtime.take();
                Ok(QueryOutput::from_query_rows(Vec::new().into()))
            }
            cypher::Statement::Checkpoint if self.graph_transaction.is_some() => {
                Err(HawDBError::Execution(
                    "CHECKPOINT is not allowed inside an active transaction".to_string(),
                ))
            }
            cypher::Statement::SetSystemVariable(_) if self.graph_transaction.is_some() => {
                Err(HawDBError::Execution(
                    "SET system variable is not allowed inside an active transaction".to_string(),
                ))
            }
            cypher::Statement::SetSystemVariable(set) => {
                reject_system_variable_parameters(parameters)?;
                apply_set_system_variable(&mut self.system_variables, set)
            }
            cypher::Statement::Explain(_) if self.graph_transaction.is_some() => {
                Err(HawDBError::Execution(
                    "EXPLAIN is not allowed inside an active transaction".to_string(),
                ))
            }
            cypher::Statement::Explain(explain) => {
                self.execute_explain_statement(cypher_text, explain, parameters)
            }
            statement if self.graph_transaction.is_some() => {
                let transaction = self
                    .graph_transaction
                    .as_mut()
                    .expect("checked active transaction");
                let runtime = self
                    .transaction_runtime
                    .as_ref()
                    .expect("active session transaction must own a query runtime");
                execute_graph_transaction_statement(
                    runtime,
                    transaction,
                    &self.system_variables,
                    cypher_text,
                    statement,
                    parameters,
                    GraphTransactionStatementOptions {
                        execution: query_runtime::QueryExecutionOptions::for_request(
                            QueryRequest::new(cypher_text).with_params(parameters),
                            None,
                        ),
                        read_dependencies: None,
                    },
                )
                .map(|outcome| outcome.output)
            }
            _ => {
                query_work_request_for_statement(&self.system_variables, &statement)?;
                self.db.query_request(
                    QueryRequest::new(cypher_text)
                        .with_params(parameters)
                        .with_output_limits(QueryStreamOptions {
                            max_rows: self.row_limit(),
                            max_payload_bytes: None,
                        }),
                )
            }
        }
    }

    pub(super) fn execute_explain_statement(
        &mut self,
        cypher_text: &str,
        explain: &cypher::Explain,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<QueryOutput> {
        let work_request =
            query_work_request_for_statement(&self.system_variables, &explain.statement)?;
        let optimized =
            self.db
                .optimized_explain_query_plan(cypher_text, &explain.statement, parameters)?;
        let options =
            query_runtime::QueryExecutionOptions::for_bounded_read(self.row_limit(), None, None);
        let inner_statement_kind = statement_kind(statement_body(&explain.statement));
        if explain.analyze {
            if executor::requires_write_access(&optimized.physical_plan) {
                return Err(HawDBError::Execution(
                    "EXPLAIN ANALYZE only supports read queries".to_string(),
                ));
            }
            let row_limit = self.row_limit();
            let mut external = executor::NoExternalReadOperator;
            let mut branch_runtime_access = self.db.runtime.get_mut()?;
            let branch_runtime = &mut *branch_runtime_access;
            let profiled = executor::execute_with_request(
                executor::ExecutionRequest::new(
                    &optimized.physical_plan,
                    parameters,
                    &self.db.config.execution_memory,
                )
                .with_statement_clock(optimized.statement_clock)
                .with_csv_import(self.db.config.csv_import_policy().as_ref())
                .with_output_columns(optimized.output_columns.as_deref())
                .with_output_limits(row_limit, self.db.config.max_read_result_payload_bytes),
                executor::ExecutionResources::new(
                    &mut branch_runtime.catalog,
                    &mut branch_runtime.store,
                    &mut external,
                ),
            );
            drop(branch_runtime_access);
            self.db.poison_on_storage_error(&profiled);
            let profiled = profiled?;
            let row = explain_analyze_output_row(
                &optimized,
                work_request,
                inner_statement_kind,
                profiled.rows.len(),
                &profiled.profile,
            );
            drop(profiled.rows);
            return explain::admit_explain_output(row, true, &self.db.config, options);
        }
        explain::admit_explain_output(
            explain_output_row(&optimized, work_request, inner_statement_kind),
            false,
            &self.db.config,
            options,
        )
    }
}

pub(super) fn reject_transaction_control_parameters(
    statement: &str,
    parameters: &BTreeMap<String, Value>,
) -> Result<()> {
    if parameters.is_empty() {
        Ok(())
    } else {
        Err(HawDBError::Semantic(format!(
            "{statement} does not accept parameters"
        )))
    }
}

#[cfg(test)]
mod append_error_tests {
    use super::map_transaction_append_error;
    use crate::{Database, HawDBError, Value};
    use hawdb_core::{RelationalErrorSurface, ResourceBudgetKind};
    use hawdb_storage::append_table::AppendTableError;

    #[test]
    fn transaction_append_errors_map_to_typed_variants() {
        let constraint =
            map_transaction_append_error(AppendTableError::Constraint("duplicate key".into()));
        assert!(matches!(
            constraint,
            HawDBError::Constraint {
                surface: RelationalErrorSurface::Execution,
                ref message,
            } if message == "append constraint violation: duplicate key"
        ));
        assert!(!constraint.is_retryable());

        let schema = map_transaction_append_error(AppendTableError::Schema("wrong type".into()));
        assert!(matches!(
            schema,
            HawDBError::Schema {
                surface: RelationalErrorSurface::Execution,
                ref message,
            } if message == "append schema error: wrong type"
        ));
        assert!(!schema.is_retryable());

        let admission = map_transaction_append_error(AppendTableError::Admission(
            "transaction contains 5 payload bytes, exceeding max_payload_bytes 4".into(),
        ));
        assert!(matches!(
            admission,
            HawDBError::ResourceBudgetExceeded(ref budget)
                if !budget.retryable
                    && budget.resource == ResourceBudgetKind::MemoryBytes
                    && budget.message == "append admission failed: transaction contains 5 payload bytes, exceeding max_payload_bytes 4"
        ));
    }

    #[test]
    fn strict_append_sql_refusals_preserve_typed_errors_across_autocommit_and_tx() {
        const CREATE: &str =
            "CREATE TABLE obs_events (stream_id TEXT NOT NULL, sequence BIGINT NOT NULL, payload TEXT NOT NULL) \
             WITH (storage_mode = 'strict_append', partition_key = 'stream_id', order_key = 'sequence')";
        const INSERT: &str =
            "INSERT INTO obs_events (stream_id, sequence, payload) VALUES ($1, $2, $3)";

        for autocommit in [true, false] {
            let mut db = Database::new();
            db.query_sql(CREATE).unwrap();
            db.query_sql_with_params(
                INSERT,
                &[
                    Value::String("s1".into()),
                    Value::Int(1),
                    Value::String("first".into()),
                ],
            )
            .unwrap();

            // Strict append SQL routes result-bearing INSERT through the
            // transaction staging path even in autocommit mode (see
            // `src/api/observability.rs`), so both surfaces report Execution.
            let expected_surface = RelationalErrorSurface::Execution;
            let run = |db: &mut Database, params: &[Value]| {
                if autocommit {
                    db.query_sql_with_params(INSERT, params).unwrap_err()
                } else {
                    let mut tx = db.begin_transaction().unwrap();
                    let err = tx.query_sql_with_params(INSERT, params).unwrap_err();
                    tx.rollback();
                    err
                }
            };

            let dup = run(
                &mut db,
                &[
                    Value::String("s1".into()),
                    Value::Int(1),
                    Value::String("dup".into()),
                ],
            );
            assert!(
                matches!(dup, HawDBError::Constraint { surface, .. } if surface == expected_surface),
                "autocommit={autocommit} dup={dup:?}"
            );

            let not_null = run(
                &mut db,
                &[Value::String("s1".into()), Value::Int(2), Value::Null],
            );
            assert!(
                matches!(not_null, HawDBError::Constraint { surface, .. } if surface == expected_surface),
                "autocommit={autocommit} not_null={not_null:?}"
            );

            let wrong_type = run(
                &mut db,
                &[Value::String("s1".into()), Value::Int(3), Value::Int(99)],
            );
            assert!(
                matches!(wrong_type, HawDBError::Schema { surface, .. } if surface == expected_surface),
                "autocommit={autocommit} wrong_type={wrong_type:?}"
            );
        }
    }
}
