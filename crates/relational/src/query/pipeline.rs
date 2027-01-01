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
    account_intermediate, bound_row_resident_bytes, null_extended_tree_row, predicate_truth,
    project_bound_row, visit_base_entries, visit_batched_index_nested_loop, visit_hash_join,
    visit_index_merge_join, visit_join_entries, visit_tree_relation_entries, Arc, BatchControl,
    Binding, BindingId, BindingMeta, BindingSchema, BoundRow, ColumnVector, ColumnarBatch,
    HawDBError, NonZeroUsize, OperatorMemoryTracker, QueryMemoryClass, QueryMemoryLease,
    QueryMemoryLedger, RefCell, RelationalBaseAccess, RelationalIndexRuntime, RelationalJoinAccess,
    RelationalLocatorLayout, RelationalOperatorCardinalityProfile, RelationalOperatorId,
    RelationalPhysicalAccess, RelationalPhysicalJoinAlgorithm, RelationalPhysicalJoinExecution,
    RelationalPhysicalJoinNode, RelationalPhysicalJoinPlan, RelationalQueryLimits,
    RelationalRowLocator, RelationalRowRuntime, RelationalRowSetLocator, RelationalRowSource,
    RelationalState, RelationalTableSchema, Result, Row, SelectStatement, SlotDescriptor, SlotId,
    SlotType, SqlJoinKind, Value,
};

pub(super) struct PlannedJoin<'a> {
    pub(super) binding: BindingId,
    pub(super) join: &'a hawdb_sql::SqlJoin,
    pub(super) schema: &'a RelationalTableSchema,
    pub(super) qualifier: String,
    pub(super) access: RelationalJoinAccess,
}

pub(super) fn relational_locator_layout<'a>(
    base_table: &'a str,
    base_qualifier: &'a str,
    base_schema: &'a RelationalTableSchema,
    joins: &'a [PlannedJoin<'a>],
) -> Result<RelationalLocatorLayout<'a>> {
    RelationalLocatorLayout::from_bindings(
        std::iter::once((BindingId::new(0), base_table, base_qualifier, base_schema)).chain(
            joins.iter().map(|join| {
                (
                    join.binding,
                    join.join.table.name.as_str(),
                    join.qualifier.as_str(),
                    join.schema,
                )
            }),
        ),
    )
}

pub(super) fn relational_physical_join_plan_locator_layout<'a>(
    state: &'a RelationalState,
    tree: &'a RelationalPhysicalJoinPlan,
) -> Result<RelationalLocatorLayout<'a>> {
    let mut bindings = Vec::with_capacity(tree.root.relation_count());
    let mut error = None;
    tree.root.visit_relations(&mut |relation| {
        if error.is_some() {
            return;
        }
        match state.table_schema(&relation.table) {
            Some(schema) => bindings.push((
                relation.binding,
                relation.table.as_str(),
                relation.qualifier.as_str(),
                schema,
            )),
            None => {
                error = Some(HawDBError::Semantic(format!(
                    "unknown relational table {}",
                    relation.table
                )));
            }
        }
    });
    if let Some(error) = error {
        return Err(error);
    }
    RelationalLocatorLayout::from_bindings(bindings)
}

#[derive(Clone)]
pub(super) struct RelationalPipelineState<'a> {
    pub(super) task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
    pub(super) batch_rows: usize,
    pub(super) rows_until_checkpoint: usize,
    pub(super) intermediate_rows: usize,
    pub(super) max_intermediate_rows: usize,
    pub(super) candidate_work: usize,
    pub(super) max_candidate_work: usize,
    pub(super) operator_cardinality_profiles: Vec<RelationalOperatorCardinalityProfile>,
    pub(super) operator_pipeline_started: bool,
}

pub(super) const RELATIONAL_ROW_LOCATOR_SLOT: SlotId = SlotId(0);

pub(super) struct AccountedRelationalLocatorBatch {
    pub(super) schema: Arc<BindingSchema>,
    pub(super) locators: Vec<RelationalRowLocator>,
    pub(super) row_limit: usize,
    pub(super) byte_limit: usize,
    pub(super) locator_bytes: usize,
    pub(super) lease: QueryMemoryLease,
}

impl AccountedRelationalLocatorBatch {
    pub(super) fn new(
        row_limit: usize,
        byte_limit: NonZeroUsize,
        memory_ledger: &QueryMemoryLedger,
    ) -> Result<Self> {
        let schema = Arc::new(BindingSchema::try_new(vec![SlotDescriptor {
            id: RELATIONAL_ROW_LOCATOR_SLOT,
            name: "row_locator".to_string(),
            slot_type: SlotType::RelationalRowLocator,
        }])?);
        let schema_bytes = std::mem::size_of::<BindingSchema>()
            .saturating_add(std::mem::size_of::<SlotDescriptor>())
            .saturating_add("row_locator".len());
        let account = memory_ledger.account_static(
            QueryMemoryClass::PipelineBatch,
            "RelationalOrderedIndexScan locator batch",
            byte_limit,
        );
        let lease = account.reserve(schema_bytes)?;
        Ok(Self {
            schema,
            locators: Vec::new(),
            row_limit: row_limit.max(1),
            byte_limit: byte_limit.get(),
            locator_bytes: 0,
            lease,
        })
    }

    pub(super) fn push(
        &mut self,
        locator: RelationalRowLocator,
        emit: &mut dyn FnMut(ColumnarBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let bytes =
            std::mem::size_of::<RelationalRowLocator>().saturating_add(locator.allocated_bytes());
        if self
            .lease
            .bytes()
            .saturating_sub(self.locator_bytes)
            .saturating_add(bytes)
            > self.byte_limit
        {
            return Err(HawDBError::Execution(format!(
                "relational ordered locator uses {bytes} bytes, exceeding batch_payload_bytes {}",
                self.byte_limit
            )));
        }
        if !self.locators.is_empty()
            && (self.locators.len() == self.row_limit
                || self.lease.bytes().saturating_add(bytes) > self.byte_limit)
            && self.emit(emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
        self.lease.grow(bytes)?;
        self.locator_bytes = self.locator_bytes.saturating_add(bytes);
        self.locators.push(locator);
        if self.locators.len() == self.row_limit {
            return self.emit(emit);
        }
        Ok(BatchControl::Continue)
    }

    pub(super) fn emit(
        &mut self,
        emit: &mut dyn FnMut(ColumnarBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if self.locators.is_empty() {
            return Ok(BatchControl::Continue);
        }
        let locators = std::mem::take(&mut self.locators);
        let batch = ColumnarBatch::try_new(
            Arc::clone(&self.schema),
            vec![Arc::new(ColumnVector::relational_row_locators(locators))],
        )?;
        let control = emit(batch);
        self.lease.shrink(self.locator_bytes);
        self.locator_bytes = 0;
        control
    }
}

impl<'a> RelationalPipelineState<'a> {
    pub(super) fn new(
        task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
        limits: RelationalQueryLimits,
        batch_rows: NonZeroUsize,
        operator_cardinality_profiles: Vec<RelationalOperatorCardinalityProfile>,
    ) -> Self {
        let batch_rows = batch_rows.get();
        Self {
            task_context,
            batch_rows,
            rows_until_checkpoint: batch_rows,
            intermediate_rows: 0,
            max_intermediate_rows: limits.max_intermediate_rows,
            candidate_work: 0,
            max_candidate_work: limits.max_candidate_work,
            operator_cardinality_profiles,
            operator_pipeline_started: false,
        }
    }

    pub(super) fn begin_operator_pipeline(&mut self) {
        let first_invocation = !self.operator_pipeline_started;
        self.operator_pipeline_started = true;
        for profile in &mut self.operator_cardinality_profiles {
            profile.actual_rows.get_or_insert(0);
            if first_invocation {
                profile.fully_consumed = true;
            }
        }
    }

    pub(super) fn account_operator_row(&mut self, operator_id: RelationalOperatorId) -> Result<()> {
        account_intermediate(&mut self.intermediate_rows, 1, self.max_intermediate_rows)?;
        let profile = self
            .operator_cardinality_profiles
            .get_mut(operator_id.get().saturating_sub(1))
            .ok_or_else(|| {
                HawDBError::Execution(format!(
                    "relational operator {} has no cardinality profile",
                    operator_id.get()
                ))
            })?;
        profile.actual_rows = Some(profile.actual_rows.unwrap_or(0).saturating_add(1));
        self.checkpoint_after_work()
    }

    pub(super) fn account_unprofiled_row(&mut self) -> Result<()> {
        self.account_unprofiled_work()
    }

    pub(super) fn account_candidate_work(&mut self) -> Result<()> {
        self.candidate_work = self.candidate_work.checked_add(1).ok_or_else(|| {
            HawDBError::Execution("relational candidate work count overflow".to_string())
        })?;
        if self.candidate_work > self.max_candidate_work {
            return Err(super::expression::work_budget_exceeded(
                hawdb_core::ResourceBudgetOption::MaxCandidateWork,
                self.candidate_work - 1,
                1,
                self.max_candidate_work,
            ));
        }
        self.checkpoint_after_work()
    }

    pub(super) fn account_unprofiled_work(&mut self) -> Result<()> {
        account_intermediate(&mut self.intermediate_rows, 1, self.max_intermediate_rows)?;
        self.checkpoint_after_work()
    }

    pub(super) fn checkpoint_after_work(&mut self) -> Result<()> {
        self.rows_until_checkpoint = self.rows_until_checkpoint.saturating_sub(1);
        if self.rows_until_checkpoint == 0 {
            hawdb_executor::pipeline::runtime_checkpoint(self.task_context)?;
            self.rows_until_checkpoint = self.batch_rows;
        }
        Ok(())
    }

    pub(super) fn finish_operator_pipeline(&mut self, fully_consumed: bool) {
        if self.operator_pipeline_started {
            for profile in &mut self.operator_cardinality_profiles {
                profile.fully_consumed &= fully_consumed;
            }
        }
    }

    pub(super) fn take_operator_cardinality_profiles(
        &mut self,
    ) -> Vec<RelationalOperatorCardinalityProfile> {
        std::mem::take(&mut self.operator_cardinality_profiles)
    }

    pub(super) fn finish(&self) -> Result<()> {
        hawdb_executor::pipeline::runtime_checkpoint(self.task_context)
    }
}

const INLINE_BINDING_METAS: usize = 4;

/// Query-scoped binding metadata storage keeping up to
/// [`INLINE_BINDING_METAS`] entries inline on the stack (zero heap allocations
/// for 1–4 table queries) so [`Binding`] can carry a shared
/// `&'a BindingMeta<'a>` reference (#2163).
pub(super) struct BindingMetaTable<'a> {
    inline: [Option<BindingMeta<'a>>; INLINE_BINDING_METAS],
    extra: Vec<BindingMeta<'a>>,
}

impl<'a> BindingMetaTable<'a> {
    pub(super) fn new() -> Self {
        Self {
            inline: [None; INLINE_BINDING_METAS],
            extra: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, meta: BindingMeta<'a>) {
        for slot in &mut self.inline {
            if slot.is_none() {
                *slot = Some(meta);
                return;
            }
        }
        self.extra.push(meta);
    }

    #[inline]
    pub(super) fn get(&self, binding: BindingId) -> Option<&BindingMeta<'a>> {
        self.inline
            .iter()
            .flatten()
            .chain(self.extra.iter())
            .find(|meta| meta.binding == binding)
    }

    #[inline]
    fn get_at(&self, index: usize) -> Option<&BindingMeta<'a>> {
        if index < INLINE_BINDING_METAS {
            self.inline[index].as_ref()
        } else {
            self.extra.get(index - INLINE_BINDING_METAS)
        }
    }
}

pub(super) fn build_binding_metas<'a>(
    state: &'a RelationalState,
    base_schema: &'a RelationalTableSchema,
    base_qualifier: &'a str,
    joins: &'a [PlannedJoin<'a>],
    tree_execution: Option<&RelationalPhysicalJoinExecution<'a>>,
) -> Result<BindingMetaTable<'a>> {
    let mut table = BindingMetaTable::new();
    if let Some(execution) = tree_execution {
        let mut error = None;
        execution.tree.root.visit_relations(&mut |relation| {
            if error.is_some() {
                return;
            }
            match state.table_schema(&relation.table) {
                Some(schema) => table.push(BindingMeta {
                    binding: relation.binding,
                    qualifier: relation.qualifier.as_str(),
                    schema,
                }),
                None => {
                    error = Some(HawDBError::Semantic(format!(
                        "unknown relational table {}",
                        relation.table
                    )));
                }
            }
        });
        if let Some(error) = error {
            return Err(error);
        }
        return Ok(table);
    }
    table.push(BindingMeta {
        binding: BindingId::new(0),
        qualifier: base_qualifier,
        schema: base_schema,
    });
    for planned in joins {
        table.push(BindingMeta {
            binding: planned.binding,
            qualifier: planned.qualifier.as_str(),
            schema: planned.schema,
        });
    }
    Ok(table)
}

pub(super) struct RelationalQueryScanContext<'a, 'b, 'c, R> {
    pub(super) select: &'a SelectStatement,
    pub(super) parameters: &'a [Value],
    pub(super) state: &'a RelationalState,
    pub(super) base_schema: &'a RelationalTableSchema,
    pub(super) base_qualifier: &'a str,
    pub(super) base_access: &'a RelationalBaseAccess,
    pub(super) joins: &'a [PlannedJoin<'a>],
    pub(super) tree_execution: Option<&'b RelationalPhysicalJoinExecution<'a>>,
    pub(super) binding_metas: &'a BindingMetaTable<'a>,
    pub(super) index_runtime: &'b RelationalIndexRuntime<'a, R>,
    pub(super) row_runtime: &'b RelationalRowRuntime<'a>,
    pub(super) subquery_filter: Option<&'b super::RelationalSubqueryFilter<'c>>,
}

impl<R> Copy for RelationalQueryScanContext<'_, '_, '_, R> {}

impl<R> Clone for RelationalQueryScanContext<'_, '_, '_, R> {
    fn clone(&self) -> Self {
        *self
    }
}

pub(super) struct PhysicalJoinTreeContext<'a, 'b, 'p, R> {
    pub(super) parameters: &'b [Value],
    pub(super) state: &'a RelationalState,
    pub(super) profiled_base_binding: BindingId,
    pub(super) execution: &'b RelationalPhysicalJoinExecution<'a>,
    pub(super) binding_metas: &'a BindingMetaTable<'a>,
    pub(super) pipeline: &'b RefCell<&'b mut RelationalPipelineState<'p>>,
    pub(super) index_runtime: &'b RelationalIndexRuntime<'a, R>,
    pub(super) row_runtime: &'b RelationalRowRuntime<'a>,
}

impl<R> Copy for PhysicalJoinTreeContext<'_, '_, '_, R> {}

impl<R> Clone for PhysicalJoinTreeContext<'_, '_, '_, R> {
    fn clone(&self) -> Self {
        *self
    }
}

#[derive(Clone, Copy)]
pub(super) struct RelationalExecutionEnv<'a> {
    pub(super) limits: super::RelationalQueryLimits,
    pub(super) execution_memory: &'a hawdb_executor::ExecutionMemoryConfig,
    pub(super) memory_ledger: &'a QueryMemoryLedger,
}

pub(super) fn visit_prepared_physical_join_plan_node<'a>(
    node: &'a RelationalPhysicalJoinNode,
    outer: Option<&BoundRow<'a>>,
    context: PhysicalJoinTreeContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
    let PhysicalJoinTreeContext {
        parameters,
        state,
        profiled_base_binding,
        execution,
        binding_metas,
        pipeline,
        index_runtime,
        row_runtime,
    } = context;
    match node {
        RelationalPhysicalJoinNode::Relation(relation) => {
            let schema = state.table_schema(&relation.table).ok_or_else(|| {
                HawDBError::Semantic(format!("unknown relational table {}", relation.table))
            })?;
            relation.output_schema.ensure_matches(std::iter::once(
                crate::physical_plan::RelationalPhysicalOutputBindingRef {
                    binding: relation.binding,
                    table: relation.table.as_str(),
                    qualifier: relation.qualifier.as_str(),
                },
            ))?;
            let predicate_account = execution.memory_ledger.account_static(
                QueryMemoryClass::BlockingState,
                "StreamingPredicate IN set",
                execution.memory_ledger.query_budget_bytes(),
            );
            let bound_pushed = if relation.pushed_predicates.is_empty() {
                Some(Vec::new())
            } else {
                relation
                    .pushed_predicates
                    .iter()
                    .map(|predicate| {
                        crate::predicate::BoundStreamingPredicate::bind_with_memory_account(
                            predicate,
                            parameters,
                            schema,
                            &relation.table,
                            &relation.qualifier,
                            Some(&predicate_account),
                        )
                    })
                    .collect::<Result<Vec<_>>>()
                    .ok()
            };
            let meta = binding_metas.get(relation.binding).ok_or_else(|| {
                HawDBError::Execution(format!(
                    "binding metadata missing for relation {}",
                    relation.qualifier
                ))
            })?;
            visit_tree_relation_entries(
                state,
                index_runtime,
                row_runtime,
                relation,
                outer,
                &mut |row| {
                    if relation.binding == profiled_base_binding {
                        pipeline
                            .borrow_mut()
                            .account_operator_row(RelationalOperatorId::from_plan_index(0))?;
                    } else if matches!(relation.access, RelationalPhysicalAccess::Base(_)) {
                        pipeline.borrow_mut().account_unprofiled_row()?;
                    }
                    if let Some(pushed) = bound_pushed.as_deref()
                        && !pushed.is_empty()
                    {
                        let row_ref = row.as_ref();
                        for predicate in pushed {
                            if predicate.truth_with(&|ordinal| row_ref.value(ordinal))?
                                != Some(true)
                            {
                                return Ok(true);
                            }
                        }
                    }
                    let bound = BoundRow::single(Binding::new(meta, Some(row)));
                    if bound_pushed.is_none() {
                        for predicate in &relation.pushed_predicates {
                            if predicate_truth(predicate, &bound, parameters)? != Some(true) {
                                return Ok(true);
                            }
                        }
                    }
                    visit(bound)
                },
            )
        }
        RelationalPhysicalJoinNode::Join {
            operator_id,
            kind,
            algorithm,
            equi_join_keys,
            predicates,
            left,
            right,
            output_schema,
            ..
        } => {
            if *algorithm == RelationalPhysicalJoinAlgorithm::Merge {
                let equi_join_keys = equi_join_keys.as_ref().ok_or_else(|| {
                    HawDBError::Execution("merge join has no key contract".to_string())
                })?;
                return visit_index_merge_join(
                    super::join_merge::IndexMergeJoinSpec {
                        operator_id: *operator_id,
                        predicates,
                        equi_join_keys,
                        left,
                        right,
                        output_schema,
                    },
                    outer,
                    context,
                    visit,
                );
            }
            if *algorithm == RelationalPhysicalJoinAlgorithm::Hash {
                let equi_join_keys = equi_join_keys.as_ref().ok_or_else(|| {
                    HawDBError::Execution("hash join has no key contract".to_string())
                })?;
                return visit_hash_join(
                    super::join_hash::HashJoinSpec {
                        operator_id: *operator_id,
                        kind: *kind,
                        predicates,
                        equi_join_keys,
                        left,
                        right,
                        output_schema,
                    },
                    outer,
                    context,
                    visit,
                );
            }
            if *algorithm == RelationalPhysicalJoinAlgorithm::BatchedIndex {
                return visit_batched_index_nested_loop(
                    super::join_index::BatchedIndexJoinSpec {
                        operator_id: *operator_id,
                        kind: *kind,
                        predicates,
                        left,
                        right,
                        output_schema,
                    },
                    outer,
                    context,
                    visit,
                );
            }
            let materialized_right = *algorithm == RelationalPhysicalJoinAlgorithm::Materialized;
            let mut right_rows = Vec::new();
            let mut right_tracker = materialized_right.then(|| {
                OperatorMemoryTracker::with_account(
                    execution.memory.blocking_operator_bytes,
                    execution.memory_ledger.account_static(
                        QueryMemoryClass::BlockingState,
                        "RelationalBushyJoinMaterialize",
                        execution.memory.blocking_operator_bytes,
                    ),
                )
            });
            if let Some(tracker) = right_tracker.as_mut() {
                visit_prepared_physical_join_plan_node(right, None, context, &mut |row| {
                    let bytes = bound_row_resident_bytes(&row);
                    if tracker.would_exceed(bytes) {
                        return Err(HawDBError::Execution(format!(
                                "RelationalBushyJoinMaterialize state exceeds blocking_operator_bytes {}",
                                execution.memory.blocking_operator_bytes
                            )));
                    }
                    tracker.try_charge(bytes)?;
                    right_rows.push(row);
                    Ok(true)
                })?;
                execution
                    .reports
                    .borrow_mut()
                    .push(hawdb_executor::blocking::in_memory_report(
                        "RelationalBushyJoinMaterialize",
                        tracker,
                        tracker.peak_bytes,
                        right_rows.len(),
                        execution.memory,
                    ));
            }

            output_schema.ensure_matches(
                left.output_schema()
                    .bindings
                    .iter()
                    .chain(right.output_schema().bindings.iter())
                    .map(
                        |binding| crate::physical_plan::RelationalPhysicalOutputBindingRef {
                            binding: binding.binding,
                            table: binding.table.as_str(),
                            qualifier: binding.qualifier.as_str(),
                        },
                    ),
            )?;
            let predicate_account = execution.memory_ledger.account_static(
                QueryMemoryClass::BlockingState,
                "StreamingPredicate IN set",
                execution.memory_ledger.query_budget_bytes(),
            );
            let bound_join_predicates = bind_multi_predicates_for_output_schema(
                predicates,
                parameters,
                output_schema,
                state,
                Some(&predicate_account),
            );
            let null_right = (*kind == SqlJoinKind::Left)
                .then(|| null_extended_tree_row(right, state, binding_metas))
                .transpose()?;
            visit_prepared_physical_join_plan_node(left, outer, context, &mut |left_row| {
                let mut matched = false;
                let mut visit_right = |right_row: BoundRow<'a>| -> Result<bool> {
                    pipeline.borrow_mut().account_candidate_work()?;
                    let mut combined = left_row.clone();
                    combined.bindings.extend(right_row.bindings);
                    if let Some(bound_predicates) = bound_join_predicates.as_deref() {
                        for predicate in bound_predicates {
                            if predicate.truth_multi(&|binding_idx, ordinal| {
                                combined.bindings[binding_idx]
                                    .value(ordinal)
                                    .map(hawdb_storage::relational::RelationalValue::as_ref)
                            })? != Some(true)
                            {
                                return Ok(true);
                            }
                        }
                    } else {
                        for predicate in predicates {
                            if predicate_truth(predicate, &combined, parameters)? != Some(true) {
                                return Ok(true);
                            }
                        }
                    }
                    matched = true;
                    pipeline.borrow_mut().account_operator_row(*operator_id)?;
                    visit(combined)
                };
                let completed = if materialized_right {
                    let mut completed = true;
                    for right_row in &right_rows {
                        if !visit_right(right_row.clone())? {
                            completed = false;
                            break;
                        }
                    }
                    completed
                } else {
                    pipeline.borrow_mut().account_candidate_work()?;
                    visit_prepared_physical_join_plan_node(
                        right,
                        Some(&left_row),
                        context,
                        &mut visit_right,
                    )?
                };
                if !completed {
                    return Ok(false);
                }
                if !matched && let Some(null_right) = &null_right {
                    let mut combined = left_row;
                    combined.bindings.extend(null_right.bindings.clone());
                    pipeline.borrow_mut().account_operator_row(*operator_id)?;
                    return visit(combined);
                }
                Ok(true)
            })
        }
    }
}

pub(super) fn visit_relational_rows<'a>(
    scan: RelationalQueryScanContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    pipeline: &mut RelationalPipelineState<'_>,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
    let RelationalQueryScanContext {
        select,
        parameters,
        state,
        base_access,
        tree_execution,
        binding_metas,
        index_runtime,
        row_runtime,
        subquery_filter,
        ..
    } = scan;
    pipeline.begin_operator_pipeline();
    if let Some(execution) = tree_execution {
        let profiled_base_binding = execution.tree.root.first_relation().binding;
        let selection_covered = scan.joins.is_empty()
            && execution.tree.root.relation_count() == 1
            && selection_strictly_covered_by_base_access(
                select.selection.as_ref(),
                scan.base_schema,
                &select.from_table().name,
                scan.base_qualifier,
                base_access,
                execution.tree.root.first_relation().access.descriptor(),
            );
        let predicate_account = (!selection_covered && select.selection.is_some()).then(|| {
            execution.memory_ledger.account_static(
                QueryMemoryClass::BlockingState,
                "StreamingPredicate IN set",
                execution.memory_ledger.query_budget_bytes(),
            )
        });
        let bound_selection = (!selection_covered)
            .then_some(select.selection.as_ref())
            .flatten()
            .and_then(|selection| {
                bind_multi_predicate_for_output_schema(
                    selection,
                    parameters,
                    execution.tree.root.output_schema(),
                    state,
                    predicate_account.as_ref(),
                )
            });
        let fully_consumed = {
            let tree_pipeline = RefCell::new(&mut *pipeline);
            visit_prepared_physical_join_plan_node(
                &execution.tree.root,
                None,
                PhysicalJoinTreeContext {
                    parameters,
                    state,
                    profiled_base_binding,
                    execution,
                    binding_metas,
                    pipeline: &tree_pipeline,
                    index_runtime,
                    row_runtime,
                },
                &mut |row| {
                    if !selection_covered {
                        if let Some(bound_selection) = bound_selection.as_ref() {
                            if bound_selection.truth_multi(&|binding_idx, ordinal| {
                                row.bindings[binding_idx]
                                    .value(ordinal)
                                    .map(hawdb_storage::relational::RelationalValue::as_ref)
                            })? != Some(true)
                            {
                                return Ok(true);
                            }
                        } else if select
                            .selection
                            .as_ref()
                            .map(|selection| predicate_truth(selection, &row, parameters))
                            .transpose()?
                            .is_some_and(|truth| truth != Some(true))
                        {
                            return Ok(true);
                        }
                    }
                    if let Some(filter) = subquery_filter
                        && !filter.matches(&row)?
                    {
                        return Ok(true);
                    }
                    visit(row)
                },
            )?
        };
        pipeline.finish_operator_pipeline(fully_consumed);
        return Ok(fully_consumed);
    }
    let base_meta = binding_metas.get(BindingId::new(0)).ok_or_else(|| {
        HawDBError::Execution("binding metadata missing for base relation".to_string())
    })?;
    let fully_consumed = visit_base_entries(
        state,
        index_runtime,
        row_runtime,
        &select.from_table().name,
        base_access,
        None,
        &mut |row| {
            pipeline.account_operator_row(RelationalOperatorId::from_plan_index(0))?;
            visit_joined_row(
                scan,
                0,
                BoundRow::single(Binding::new(base_meta, Some(row))),
                pipeline,
                visit,
            )
        },
    )?;
    pipeline.finish_operator_pipeline(fully_consumed);
    Ok(fully_consumed)
}

pub(super) fn visit_joined_row<'a>(
    scan: RelationalQueryScanContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    join_index: usize,
    row: BoundRow<'a>,
    pipeline: &mut RelationalPipelineState<'_>,
    visit: &mut dyn FnMut(BoundRow<'a>) -> Result<bool>,
) -> Result<bool> {
    let RelationalQueryScanContext {
        select,
        parameters,
        state,
        joins,
        binding_metas,
        index_runtime,
        row_runtime,
        subquery_filter,
        ..
    } = scan;
    let Some(planned) = joins.get(join_index) else {
        if select
            .selection
            .as_ref()
            .map(|selection| predicate_truth(selection, &row, parameters))
            .transpose()?
            .is_some_and(|truth| truth != Some(true))
        {
            return Ok(true);
        }
        if let Some(filter) = subquery_filter
            && !filter.matches(&row)?
        {
            return Ok(true);
        }
        return visit(row);
    };

    let meta = binding_metas.get(planned.binding).ok_or_else(|| {
        HawDBError::Execution(format!(
            "binding metadata missing for join relation {}",
            planned.qualifier
        ))
    })?;
    let mut matched = false;
    pipeline.account_candidate_work()?;
    let completed = visit_join_entries(
        state,
        index_runtime,
        row_runtime,
        planned,
        &row,
        &mut |candidate| {
            pipeline.account_candidate_work()?;
            let mut combined = row.clone();
            combined.bindings.push(Binding::new(
                meta,
                Some(RelationalRowSource::Owned(candidate)),
            ));
            if predicate_truth(&planned.join.on, &combined, parameters)? != Some(true) {
                return Ok(true);
            }
            matched = true;
            pipeline.account_operator_row(RelationalOperatorId::from_plan_index(
                join_index.saturating_add(1),
            ))?;
            visit_joined_row(scan, join_index + 1, combined, pipeline, visit)
        },
    )?;
    if !completed {
        return Ok(false);
    }
    if !matched && planned.join.kind == SqlJoinKind::Left {
        let mut combined = row;
        combined.bindings.push(Binding::new(meta, None));
        pipeline.account_operator_row(RelationalOperatorId::from_plan_index(
            join_index.saturating_add(1),
        ))?;
        return visit_joined_row(scan, join_index + 1, combined, pipeline, visit);
    }
    Ok(true)
}

/// Returns `true` only when `selection` is a pure conjunction of distinct
/// `col = val` equalities whose columns are all bound by an exact-equality
/// `PrimaryKey` or non-range `Index` access path on exact scalar types.
/// Duplicate column equalities (e.g. `id = 1 AND id = 2`) and floating/decimal
/// columns keep residual predicate evaluation.
fn selection_strictly_covered_by_base_access(
    selection: Option<&hawdb_sql::SqlPredicate>,
    schema: &hawdb_storage::relational::RelationalTableSchema,
    table: &str,
    qualifier: &str,
    base_access: &RelationalBaseAccess,
    descriptor: &hawdb_optimizer::RelationalAccessPathDescriptor,
) -> bool {
    let Some(selection) = selection else {
        return true;
    };
    let access_exact = match base_access {
        RelationalBaseAccess::PrimaryKey(_) => true,
        RelationalBaseAccess::Index { scan, .. } => {
            scan.bounds.is_none() && scan.exclusive_bound.is_none()
        }
        _ => false,
    };
    if !access_exact || descriptor.access_columns.is_empty() {
        return false;
    }
    let mut seen = Vec::with_capacity(descriptor.access_columns.len());
    fn collect_conjuncts<'a>(
        predicate: &'a hawdb_sql::SqlPredicate,
        schema: &hawdb_storage::relational::RelationalTableSchema,
        table: &str,
        qualifier: &str,
        descriptor: &hawdb_optimizer::RelationalAccessPathDescriptor,
        seen: &mut Vec<&'a str>,
    ) -> bool {
        match &predicate.kind {
            hawdb_sql::ExprKind::And(left, right) => {
                collect_conjuncts(left, schema, table, qualifier, descriptor, seen)
                    && collect_conjuncts(right, schema, table, qualifier, descriptor, seen)
            }
            hawdb_sql::ExprKind::Compare {
                left,
                op: hawdb_sql::SqlComparisonOp::Eq,
                right,
            } => {
                let Some((column, value)) = left
                    .as_column()
                    .zip(right.as_value())
                    .or_else(|| right.as_column().zip(left.as_value()))
                else {
                    return false;
                };
                if matches!(value, hawdb_sql::SqlValue::Expression(_)) {
                    return false;
                }
                if column
                    .qualifier
                    .as_deref()
                    .is_some_and(|candidate| candidate != table && candidate != qualifier)
                {
                    return false;
                }
                if !descriptor.access_columns.contains(column.name.as_str()) {
                    return false;
                }
                if seen.contains(&column.name.as_str()) {
                    return false;
                }
                let Some(position) = schema.column_position(&column.name) else {
                    return false;
                };
                if !matches!(
                    schema.columns[position].scalar_type,
                    hawdb_storage::relational::RelationalScalarType::BigInt
                        | hawdb_storage::relational::RelationalScalarType::Text
                        | hawdb_storage::relational::RelationalScalarType::Boolean
                        | hawdb_storage::relational::RelationalScalarType::Uuid
                ) {
                    return false;
                }
                seen.push(column.name.as_str());
                true
            }
            _ => false,
        }
    }
    collect_conjuncts(selection, schema, table, qualifier, descriptor, &mut seen)
        && !seen.is_empty()
}

fn bind_multi_predicate_for_output_schema(
    predicate: &hawdb_sql::SqlPredicate,
    parameters: &[Value],
    output_schema: &crate::physical_plan::RelationalPhysicalOutputSchema,
    state: &RelationalState,
    memory_account: Option<&hawdb_executor::QueryMemoryAccount>,
) -> Option<crate::predicate::BoundStreamingPredicate> {
    let mut relations = Vec::with_capacity(output_schema.bindings.len());
    for binding in output_schema.bindings.iter() {
        let schema = state.table_schema(&binding.table)?;
        relations.push((schema, binding.table.as_str(), binding.qualifier.as_str()));
    }
    crate::predicate::BoundStreamingPredicate::bind_multi_with_memory_account(
        predicate,
        parameters,
        &relations,
        memory_account,
    )
    .ok()
}

fn bind_multi_predicates_for_output_schema(
    predicates: &[hawdb_sql::SqlPredicate],
    parameters: &[Value],
    output_schema: &crate::physical_plan::RelationalPhysicalOutputSchema,
    state: &RelationalState,
    memory_account: Option<&hawdb_executor::QueryMemoryAccount>,
) -> Option<Vec<crate::predicate::BoundStreamingPredicate>> {
    if predicates.is_empty() {
        return Some(Vec::new());
    }
    let mut relations = Vec::with_capacity(output_schema.bindings.len());
    for binding in output_schema.bindings.iter() {
        let schema = state.table_schema(&binding.table)?;
        relations.push((schema, binding.table.as_str(), binding.qualifier.as_str()));
    }
    predicates
        .iter()
        .map(|predicate| {
            crate::predicate::BoundStreamingPredicate::bind_multi_with_memory_account(
                predicate,
                parameters,
                &relations,
                memory_account,
            )
        })
        .collect::<Result<Vec<_>>>()
        .ok()
}

pub(super) fn typed_row_set_locator(row: &BoundRow<'_>) -> Result<RelationalRowSetLocator> {
    let mut locators = Vec::with_capacity(row.bindings.len());
    for (table_id, binding) in row.bindings.iter().enumerate() {
        let locator = match binding.primary_key() {
            Some(primary_key) => {
                let table_id = u32::try_from(table_id).map_err(|_| {
                    HawDBError::Execution(
                        "typed relational locator table count exceeds u32".to_string(),
                    )
                })?;
                Some(RelationalRowLocator::new(table_id, primary_key.clone()))
            }
            None => None,
        };
        locators.push(locator);
    }
    Ok(RelationalRowSetLocator::new(locators))
}

pub(super) fn project_typed_locator(
    locator: &RelationalRowSetLocator,
    locator_layout: &RelationalLocatorLayout<'_>,
    select: &SelectStatement,
    parameters: &[Value],
    row_runtime: &RelationalRowRuntime<'_>,
    account: &hawdb_executor::QueryMemoryAccount,
    row_limit: usize,
) -> Result<Row> {
    with_typed_locator_bound_row(locator, locator_layout, row_runtime, |bound| {
        let _copies = super::projection_memory::admit_ordinary(
            select, bound, parameters, account, row_limit, false,
        )?;
        project_bound_row(bound, &select.projection, parameters)
    })
}

pub(super) fn with_typed_locator_bound_row<'a, T>(
    locator: &RelationalRowSetLocator,
    locator_layout: &RelationalLocatorLayout<'a>,
    row_runtime: &RelationalRowRuntime<'a>,
    visit: impl FnOnce(&BoundRow<'_>) -> Result<T>,
) -> Result<T> {
    with_typed_locator_bound_row_mode(locator, locator_layout, row_runtime, true, visit)
}

pub(super) fn with_typed_locator_bound_row_for_scan<'a, T>(
    locator: &RelationalRowSetLocator,
    locator_layout: &RelationalLocatorLayout<'a>,
    row_runtime: &RelationalRowRuntime<'a>,
    visit: impl FnOnce(&BoundRow<'_>) -> Result<T>,
) -> Result<T> {
    with_typed_locator_bound_row_mode(locator, locator_layout, row_runtime, false, visit)
}

pub(super) fn with_typed_locator_bound_row_mode<'a, T>(
    locator: &RelationalRowSetLocator,
    locator_layout: &RelationalLocatorLayout<'a>,
    row_runtime: &RelationalRowRuntime<'a>,
    output_fields: bool,
    visit: impl FnOnce(&BoundRow<'_>) -> Result<T>,
) -> Result<T> {
    locator_layout.validate(locator)?;
    let mut metas = BindingMetaTable::new();
    for binding in &locator_layout.bindings {
        metas.push(BindingMeta {
            binding: binding.binding,
            qualifier: binding.qualifier,
            schema: binding.schema,
        });
    }
    let mut bound = BoundRow {
        bindings: super::BoundRowBindings::with_capacity(locator.rows().len()),
    };
    for (index, (binding, locator)) in locator_layout
        .bindings
        .iter()
        .zip(locator.rows())
        .enumerate()
    {
        let row = match locator {
            Some(locator) => (if output_fields {
                row_runtime
                    .read_output_point_for_projection(binding.table, locator.primary_key())?
            } else {
                row_runtime.read_point(binding.table, locator.primary_key())?
            })
            .map(Some)
            .ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "typed relational locator references a missing row in table {}",
                    binding.table
                ))
            })?,
            None => None,
        };
        let meta = metas
            .get_at(index)
            .expect("locator layout binding metadata present");
        bound
            .bindings
            .push(Binding::new(meta, row.map(RelationalRowSource::Owned)));
    }
    visit(&bound)
}

pub(super) fn with_typed_locator_bound_row_for_scan_with_metas<'a, T>(
    locator: &RelationalRowSetLocator,
    locator_layout: &RelationalLocatorLayout<'a>,
    row_runtime: &RelationalRowRuntime<'a>,
    binding_metas: &'a BindingMetaTable<'a>,
    visit: impl FnOnce(&BoundRow<'a>) -> Result<T>,
) -> Result<T> {
    locator_layout.validate(locator)?;
    let mut bound = BoundRow {
        bindings: super::BoundRowBindings::with_capacity(locator.rows().len()),
    };
    for (binding, locator) in locator_layout.bindings.iter().zip(locator.rows()) {
        let row = match locator {
            Some(locator) => row_runtime
                .read_point(binding.table, locator.primary_key())?
                .map(Some)
                .ok_or_else(|| {
                    HawDBError::StorageIntegrity(format!(
                        "typed relational locator references a missing row in table {}",
                        binding.table
                    ))
                })?,
            None => None,
        };
        let meta = binding_metas.get(binding.binding).ok_or_else(|| {
            HawDBError::Execution(format!(
                "binding metadata missing for locator binding {}",
                binding.qualifier
            ))
        })?;
        bound
            .bindings
            .push(Binding::new(meta, row.map(RelationalRowSource::Owned)));
    }
    visit(&bound)
}
