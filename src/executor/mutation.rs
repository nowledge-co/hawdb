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

//! Concrete-store entrypoint for storage-neutral mutation execution.

use super::*;

use hawdb_executor::mutation::execute_mutation_with_store;
pub use hawdb_executor::mutation::project_staged_mutation_return_rows;
pub use hawdb_executor::mutation::{
    is_mutation_plan, materialize_unwind_mutations, mutation_command,
};

pub fn execute_mutation_with_limits(
    plan: &PhysicalPlan,
    catalog: &mut Catalog,
    store: &mut dyn hawdb_executor::store::GraphExecutionWrite,
    limits: MutationLimits,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<Vec<Row>> {
    execute_mutation_with_store(plan, catalog, store, limits, task_context)
}

/// Runs the read input of a row-evaluated SET against `store` and evaluates
/// its SET items and RETURN. The caller commits or stages the mutation, so
/// the input, the evaluation and the write observe one snapshot.
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_match_set<S: ExecutionStore>(
    set: &hawdb_plan_cypher::MatchSet<PhysicalPlan>,
    parameters: &BTreeMap<String, Value>,
    catalog: &Catalog,
    store: &S,
    creation_clock: Option<hawdb_core::temporal::PlainDateTime>,
    limits: MutationLimits,
    output_limits: hawdb_executor::result_delivery::OutputLimits,
    memory: &ExecutionMemoryConfig,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<hawdb_executor::mutation::MatchSetOutcome> {
    use hawdb_executor::mutation::{
        affected_rows_exceeded, match_set_account, match_set_row_bytes, MatchSetRecord,
    };
    use hawdb_storage::mutation::MutationEntity;

    // Every input row may write, so the row budget is the affected-row limit.
    // The rows, entity copies and computed values are charged to one account
    // of the statement's query memory.
    let max_rows = limits.max_affected_rows.get();
    let ledger = QueryMemoryLedger::for_query(memory, task_context)?;
    let account = match_set_account(&ledger);
    let mut charge = account.reserve(0)?;
    let mut rows = Vec::new();
    let mut external = NoExternalReadOperator;
    execute_with_request_consumer(
        ExecutionRequest::new(&set.input, parameters, memory)
            .with_optional_task_context(task_context)
            .with_process_memory_sampling(false),
        ExecutionResources::read_only(catalog, store, &mut external),
        &mut |row| {
            if rows.len() == max_rows {
                return Err(affected_rows_exceeded(limits));
            }
            charge.grow(match_set_row_bytes(&row))?;
            rows.push(row);
            Ok(())
        },
    )?;
    let read_store = store.as_execution_read();
    let mut find_outgoing =
        |source: hawdb_storage::NodeId, target: hawdb_storage::NodeId, rel_type: &str| {
            let Some(rel_type_id) = catalog.rel_type_id(rel_type) else {
                return Ok(Vec::new());
            };
            let mut found = Vec::new();
            crate::store::InternalGraphEngine::visit_adjacent_relationships_owned(
                store,
                source,
                Some(rel_type_id),
                hawdb_storage::adjacency::AdjacencyDirection::Outgoing,
                |relationship| {
                    if relationship.target == target {
                        found.push(relationship);
                    }
                    hawdb_storage::store::GraphScanControl::Continue
                },
            )?;
            Ok(found)
        };
    let relationship_merge = Some(hawdb_executor::mutation::RelationshipMergeReturnContext {
        next_rel_id: crate::store::InternalGraphEngine::next_rel_id(store),
        creation_clock,
        find_outgoing: &mut find_outgoing,
    });
    hawdb_executor::mutation::resolve_match_set_with_relationship_merge(
        set,
        rows,
        catalog,
        &mut |entity| match entity {
            MutationEntity::Node(id) => {
                hawdb_executor::store::GraphExecutionRead::node_owned(&read_store, id)
                    .map(|node| node.map(MatchSetRecord::Node))
            }
            MutationEntity::Relationship(id) => {
                crate::store::InternalGraphEngine::relationship_owned(store, id)
                    .map(|relationship| relationship.map(MatchSetRecord::Relationship))
            }
        },
        relationship_merge,
        &mut charge,
        limits,
        output_limits,
        task_context,
    )
}

/// Executes a row-evaluated SET and commits it atomically. Returns its
/// RETURN rows, or the committed entity ids without RETURN, and the counters
/// of the writes it executed.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_match_set<S: ExecutionStore>(
    set: &hawdb_plan_cypher::MatchSet<PhysicalPlan>,
    parameters: &BTreeMap<String, Value>,
    catalog: &mut Catalog,
    store: &mut S,
    limits: MutationLimits,
    output_limits: hawdb_executor::result_delivery::OutputLimits,
    memory: &ExecutionMemoryConfig,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<hawdb_executor::mutation::MutationExecution> {
    let creation_clock = hawdb_core::PropertyDefault::creation_clock();
    let mut outcome = resolve_match_set(
        set,
        parameters,
        catalog,
        store,
        Some(creation_clock),
        limits,
        output_limits,
        memory,
        task_context,
    )?;
    runtime_checkpoint(task_context)?;
    let mutations = std::mem::take(&mut outcome.mutations);
    let committed = if mutations.is_empty() {
        hawdb_executor::store::GraphMutationOutcome::default()
    } else {
        let staging_limits = if set.returns.is_some() {
            hawdb_executor::mutation::mutation_return_staging_limits(limits)
        } else {
            limits
        };
        let mut write_store = store.as_execution_write();
        hawdb_executor::store::GraphExecutionWrite::commit_mutations_with_limits(
            &mut write_store,
            catalog,
            mutations,
            staging_limits,
        )?
    };
    let counters = outcome.counters(committed.counters);
    Ok(hawdb_executor::mutation::MutationExecution {
        rows: if set.returns.is_some() {
            outcome.rows
        } else {
            committed.rows
        },
        counters,
    })
}
