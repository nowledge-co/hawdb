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

//! Physical read-plan dispatch and materialized fallback execution.

use super::*;

pub(super) fn execute_bindings_with_limit(
    plan: &PhysicalPlan,
    catalog: &mut Catalog,
    store: &mut impl ExecutionStore,
    context: &mut ExecutionContext<'_>,
    execution_limit: ExecutionLimit,
) -> Result<Vec<Binding>> {
    runtime_checkpoint(context.task_context)?;
    let read_store = store.as_execution_read();
    if let Some(plan) = PreparedPhysicalPlan::prepare(plan, &read_store, context.memory).batch() {
        return collect_batch_pipeline(plan, catalog, &read_store, context, execution_limit);
    }
    drop(read_store);
    let mut contains_scoring = false;
    hawdb_plan_cypher::visit_plan(plan, &mut |node| {
        contains_scoring |= matches!(
            node,
            PhysicalPlan::ScoringRerankExec { .. }
                | PhysicalPlan::ScoringProgramExec { .. }
                | PhysicalPlan::HostScoringExec { .. }
        );
    });
    if contains_scoring {
        return Err(unsupported_scoring_input_error());
    }
    match plan {
        PhysicalPlan::ProjectGraph {
            name,
            node_labels,
            rel_types,
            relationship_predicates,
        } => {
            let relationship_predicates =
                hawdb_executor::analytics::bind_projected_relationship_predicates(
                    relationship_predicates,
                )?;
            let read_store = store.as_execution_read();
            let graph = hawdb_executor::analytics::try_projected_graph_with_filters(
                catalog,
                &read_store,
                hawdb_executor::analytics::ProjectedGraphFilters {
                    node_labels,
                    rel_types,
                    relationship_predicates: &relationship_predicates,
                },
                |_| true,
                ProjectionLayout::Outgoing,
                ProjectionMemoryBudget::new(context.memory.blocking_operator_bytes),
            )?;
            drop(read_store);
            store.register_projected_graph(
                name,
                ProjectedGraphDefinition {
                    node_labels: node_labels.clone(),
                    rel_types: rel_types.clone(),
                    relationship_predicates,
                },
            )?;
            Ok(vec![Binding::values(BTreeMap::from([
                ("graph_name".to_string(), Value::String(name.clone())),
                (
                    "node_count".to_string(),
                    Value::Int(graph.node_count() as i64),
                ),
                (
                    "edge_count".to_string(),
                    Value::Int(graph.edge_count() as i64),
                ),
            ]))])
        }
        PhysicalPlan::UnwindExec { .. }
        | PhysicalPlan::PositionedUnwindExec { .. }
        | PhysicalPlan::UnwindRowsExec { .. }
        | PhysicalPlan::EmptyExec
        | PhysicalPlan::NodeCountExec { .. }
        | PhysicalPlan::RelationshipCountExec { .. }
        | PhysicalPlan::SeqNodeScan { .. }
        | PhysicalPlan::RelationshipSeededNodeScan { .. }
        | PhysicalPlan::NodeProjectionScanExec { .. }
        | PhysicalPlan::SourceSegmentScan { .. }
        | PhysicalPlan::GraphMatchExec { .. }
        | PhysicalPlan::NodeColumnLookupExec { .. }
        | PhysicalPlan::IndexNodeSeek { .. }
        | PhysicalPlan::IndexNodeMultiSeek { .. }
        | PhysicalPlan::IndexNodeUnionSeek { .. }
        | PhysicalPlan::IndexNodeCompositeSeek { .. }
        | PhysicalPlan::IndexNodeCompositeRangeSeek { .. }
        | PhysicalPlan::IndexNodeRangeSeek { .. }
        | PhysicalPlan::IndexNodeTextSeek { .. }
        | PhysicalPlan::AdjacencyExpandExec { .. }
        | PhysicalPlan::AdjacencyExistsExec { .. }
        | PhysicalPlan::OptionalDegreeExec { .. }
        | PhysicalPlan::OptionalRelationshipCountSumExec { .. }
        | PhysicalPlan::ShortestPathExec { .. }
        | PhysicalPlan::UnionAllExec { .. }
        | PhysicalPlan::NodeCartesianProductExec { .. }
        | PhysicalPlan::HashJoinExec { .. }
        | PhysicalPlan::FilterExec { .. }
        | PhysicalPlan::ProjectExec { .. }
        | PhysicalPlan::AggregateExec { .. }
        | PhysicalPlan::DistinctExec { .. }
        | PhysicalPlan::SortExec { .. }
        | PhysicalPlan::TopNExec { .. }
        | PhysicalPlan::LimitExec { .. }
        | PhysicalPlan::ScoringRerankExec { .. }
        | PhysicalPlan::ScoringProgramExec { .. }
        | PhysicalPlan::HostScoringExec { .. }
        | PhysicalPlan::GraphAlgorithm { .. }
        | PhysicalPlan::GraphAlgorithmOutput(_)
        | PhysicalPlan::VectorIndexScan(_)
        | PhysicalPlan::VectorSeedScan { .. }
        | PhysicalPlan::GraphSeedScan { .. }
        | PhysicalPlan::TextSeedScan { .. }
        | PhysicalPlan::LoadCsvExec { .. }
        | PhysicalPlan::ThreadRepairStatsExec { .. } => {
            unreachable!("batch-capable plan bypassed pipeline dispatch")
        }
        PhysicalPlan::CreateNodeLabel { .. }
        | PhysicalPlan::CreateRelationshipType { .. }
        | PhysicalPlan::CreateNodeTable { .. }
        | PhysicalPlan::CreateNodeTableWithSchema { .. }
        | PhysicalPlan::CreateRelationshipTable { .. }
        | PhysicalPlan::CreateProperty { .. }
        | PhysicalPlan::AlterTableState { .. }
        | PhysicalPlan::AlterPropertyState { .. }
        | PhysicalPlan::AlterPropertyDefault { .. }
        | PhysicalPlan::CreateIndex { .. }
        | PhysicalPlan::CreateCompositeIndex { .. }
        | PhysicalPlan::CreateRangeIndex { .. }
        | PhysicalPlan::CreateFullTextIndex { .. }
        | PhysicalPlan::CreateUniqueConstraint { .. }
        | PhysicalPlan::CreateNodePropertyExistsConstraint { .. }
        | PhysicalPlan::CreateRelationshipUniqueConstraint { .. }
        | PhysicalPlan::CreateRelationshipPropertyExistsConstraint { .. }
        | PhysicalPlan::CreateNode { .. }
        | PhysicalPlan::CreateNodes { .. }
        | PhysicalPlan::UnwindMutation { .. }
        | PhysicalPlan::LoadCsvMutation { .. }
        | PhysicalPlan::MergeNode { .. }
        | PhysicalPlan::MergeRelationship { .. }
        | PhysicalPlan::MergeMatchedRelationship { .. }
        | PhysicalPlan::MergeRelationshipFromMatchedRelationship { .. }
        | PhysicalPlan::MergeRelationshipToMatchedTarget { .. }
        | PhysicalPlan::MergeRelationshipFromMatchedTarget { .. }
        | PhysicalPlan::CreateMatchedRelationship { .. }
        | PhysicalPlan::SetNodeProperty { .. }
        | PhysicalPlan::SetNodeProperties { .. }
        | PhysicalPlan::SetNodePropertiesReturn { .. }
        | PhysicalPlan::MutationReturn { .. }
        | PhysicalPlan::SetRelationshipProperty { .. }
        | PhysicalPlan::SetRelationshipProperties { .. }
        | PhysicalPlan::DeleteNode { .. }
        | PhysicalPlan::DeleteRelationship { .. }
        | PhysicalPlan::DeleteRelationshipTargetNodes { .. }
        | PhysicalPlan::CreateRelationship { .. } => {
            let mut write_store = store.as_execution_write();
            let rows = execute_mutation_with_store_output_limits(
                plan,
                catalog,
                &mut write_store,
                MutationLimits::default(),
                hawdb_executor::result_delivery::OutputLimits::default(),
                context.memory,
                context.task_context,
            )?;
            Ok(rows.into_iter().map(Binding::values).collect())
        }
        PhysicalPlan::MatchSetExec(set) => {
            let rows = execute_match_set(
                set,
                context.parameters,
                catalog,
                store,
                MutationLimits::default(),
                hawdb_executor::result_delivery::OutputLimits::default(),
                context.memory,
                context.task_context,
            )?
            .rows;
            Ok(rows.into_iter().map(Binding::values).collect())
        }
    }
}
