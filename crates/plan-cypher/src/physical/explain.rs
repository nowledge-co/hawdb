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

use super::{PhysicalPlan, PlanChildren};
use crate::{SetAssignment, SetNodePropertiesReturnMode, SetValue};
use hawdb_cypher::RelationshipDirection;

#[cfg(test)]
mod allocation_tests;

#[cfg(test)]
mod tests;

impl PhysicalPlan {
    pub fn explain(&self, indent: usize) -> String {
        let mut output = String::new();
        let mut pending = vec![(self, indent)];
        // Render each header once: copying complete child strings at every
        // ancestor multiplies the already depth-sensitive indentation cost.
        while let Some((plan, indent)) = pending.pop() {
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&plan.explain_operator(indent));
            match plan.children() {
                PlanChildren::None => {}
                PlanChildren::Unary(input) => pending.push((input, indent + 2)),
                PlanChildren::Binary(left, right) => {
                    pending.push((right, indent + 2));
                    pending.push((left, indent + 2));
                }
            }
        }
        output
    }

    fn explain_operator(&self, indent: usize) -> String {
        let pad = " ".repeat(indent);
        match self {
            PhysicalPlan::CreateNodeLabel { label } => {
                format!("{pad}CreateNodeLabel label={label}")
            }
            PhysicalPlan::CreateRelationshipType { rel_type } => {
                format!("{pad}CreateRelationshipType rel_type={rel_type}")
            }
            PhysicalPlan::CreateNodeTable { name } => {
                format!("{pad}CreateNodeTable name={name}")
            }
            PhysicalPlan::CreateNodeTableWithSchema {
                name,
                if_not_exists,
                columns,
                primary_key,
            } => {
                let pk = primary_key
                    .as_deref()
                    .map(|pk| format!(" primary_key={pk}"))
                    .unwrap_or_default();
                format!(
                    "{pad}CreateNodeTable name={name} if_not_exists={if_not_exists} columns={}{pk}",
                    columns.len()
                )
            }
            PhysicalPlan::CreateRelationshipTable { name } => {
                format!("{pad}CreateRelationshipTable name={name}")
            }
            PhysicalPlan::CreateProperty {
                table_kind,
                table,
                property,
                value_type,
                nullable,
                default,
            } => {
                let default = default
                    .as_ref()
                    .map(|default| format!(" default={default}"))
                    .unwrap_or_default();
                format!(
                    "{pad}CreateProperty table_kind={table_kind:?} table={table} property={property} value_type={value_type:?} nullable={nullable}{default}"
                )
            }
            PhysicalPlan::AlterTableState {
                table_kind,
                table,
                state,
            } => {
                format!(
                    "{pad}AlterTableState table_kind={table_kind:?} table={table} state={state:?}"
                )
            }
            PhysicalPlan::AlterPropertyState {
                table_kind,
                table,
                property,
                state,
            } => {
                format!(
                    "{pad}AlterPropertyState table_kind={table_kind:?} table={table} property={property} state={state:?}"
                )
            }
            PhysicalPlan::AlterPropertyDefault {
                table_kind,
                table,
                property,
                default,
            } => {
                format!(
                    "{pad}AlterPropertyDefault table_kind={table_kind:?} table={table} property={property} default={default}"
                )
            }
            PhysicalPlan::CreateIndex { label, property } => {
                format!("{pad}CreateIndex label={label} property={property}")
            }
            PhysicalPlan::CreateCompositeIndex { label, properties } => {
                format!("{pad}CreateCompositeIndex label={label} properties={properties:?}")
            }
            PhysicalPlan::CreateRangeIndex { label, property } => {
                format!("{pad}CreateRangeIndex label={label} property={property}")
            }
            PhysicalPlan::CreateFullTextIndex { label, property } => {
                format!("{pad}CreateFullTextIndex label={label} property={property}")
            }
            PhysicalPlan::CreateUniqueConstraint { label, property } => {
                format!("{pad}CreateUniqueConstraint label={label} property={property}")
            }
            PhysicalPlan::CreateNodePropertyExistsConstraint { label, property } => {
                format!("{pad}CreateNodePropertyExistsConstraint label={label} property={property}")
            }
            PhysicalPlan::CreateRelationshipUniqueConstraint { rel_type, property } => {
                format!(
                    "{pad}CreateRelationshipUniqueConstraint rel_type={rel_type} property={property}"
                )
            }
            PhysicalPlan::CreateRelationshipPropertyExistsConstraint { rel_type, property } => {
                format!(
                    "{pad}CreateRelationshipPropertyExistsConstraint rel_type={rel_type} property={property}"
                )
            }
            PhysicalPlan::ProjectGraph {
                name,
                node_labels,
                rel_types,
                relationship_predicates,
            } => {
                format!(
                    "{pad}ProjectGraph name={name} node_labels={node_labels:?} rel_types={rel_types:?} relationship_predicates={relationship_predicates:?}"
                )
            }
            PhysicalPlan::GraphAlgorithmOutput(output) => format!(
                "{pad}GraphAlgorithm algorithm={:?} graph={} options={:?} score_column={} identity={:?}",
                output.algorithm, output.graph_name, output.options, output.score_column, output.identity
            ),
            PhysicalPlan::GraphAlgorithm {
                algorithm,
                graph_name,
                options,
                score_column,
                return_node_identity,
                ..
            } => {
                format!(
                    "{pad}GraphAlgorithm algorithm={algorithm:?} graph={graph_name} options={options:?} score_column={score_column} return_node_identity={return_node_identity}"
                )
            }
            PhysicalPlan::GraphSeedScan { query_parameter, label, variable, score_column, top_k, node_visibility_predicate } => format!(
                "{pad}GraphSeedScan query=${query_parameter} label={label:?} node={variable} score={score_column} candidate_top_k={top_k} canonical_visibility={node_visibility_predicate:?}"
            ),
            PhysicalPlan::VectorIndexScan(scan) => format!(
                "{pad}VectorIndexScan index={:?} embedding=${} candidates={} top_k={} metric={} mode={} candidate_policy={} rerank=exact filter_position={} node={} distance={} canonical_visibility={:?} eligible={:?} max_work={}",
                scan.index, scan.embedding_parameter, scan.candidate_limit, scan.top_k,
                match scan.metric {
                    Some(hawdb_core::VectorDistance::Cosine) => "cosine",
                    Some(hawdb_core::VectorDistance::Euclidean) => "euclidean",
                    None => "unbound",
                },
                scan.mode.as_str(),
                if scan.mode == hawdb_core::VectorIndexQueryMode::Exact { "exact" } else { "approximate" },
                scan.mode.filter_position(),
                scan.variable, scan.distance_column, scan.node_visibility_predicate, scan.eligible_variable, scan.max_work,
            ),
            PhysicalPlan::TextSeedScan { query_parameter, top_k, complete, output_external_id, metadata_filters, resource_profile } => format!(
                "{pad}TextSeedScan query=${query_parameter} {} output_external_id={output_external_id} metadata_filter_fields={:?} priority={} max_parallelism={} max_working_memory_bytes={:?}",
                if *complete { format!("max_candidates={top_k} complete=true") } else { format!("top_k={top_k}") },
                metadata_filters.keys().collect::<Vec<_>>(), resource_profile.priority,
                resource_profile.max_parallelism, resource_profile.max_working_memory_bytes),
            PhysicalPlan::VectorSeedScan {
                embedding_parameter,
                output_external_id,
                metadata_filters,
                vector_plan,
                resource_profile,
            } => format!(
                "{pad}VectorSeedScan embedding=${embedding_parameter} output_external_id={output_external_id} metadata_filter_fields={:?} priority={} max_parallelism={} max_working_memory_bytes={:?} {}",
                metadata_filters.keys().collect::<Vec<_>>(),
                resource_profile.priority,
                resource_profile.max_parallelism,
                resource_profile.max_working_memory_bytes,
                vector_plan.explain_summary()
            ),
            PhysicalPlan::CreateNodes { nodes } => format!("{pad}CreateNodes nodes={}", nodes.len()),
            PhysicalPlan::CreateNode { label, .. } => {
                format!("{pad}CreateNode label={label}")
            }
            PhysicalPlan::UnwindExec { rows, variable } => {
                format!("{pad}UnwindExec rows={} variable={variable}", rows.len())
            }
            PhysicalPlan::PositionedUnwindExec { rows, variable, position } => {
                let mode = if position.one_based { "ordinality" } else { "offset" };
                format!("{pad}UnwindExec rows={} variable={variable} {mode}={}", rows.len(), position.variable)
            }
            PhysicalPlan::UnwindRowsExec {
                expression,
                variable,
                consumes_source,
                ..
            } => {
                let consumes = if *consumes_source {
                    " consumes_source=true"
                } else {
                    ""
                };
                format!("{pad}UnwindRowsExec expression={expression:?} variable={variable}{consumes}")
            }
            PhysicalPlan::UnwindMutation {
                rows,
                variable,
                operation,
            } => {
                format!("{pad}UnwindMutationExec rows={} variable={variable} operation={operation:?}", rows.len())
            }
            PhysicalPlan::LoadCsvMutation { source, operation } => {
                format!(
                    "{pad}LoadCsvMutationExec {} operation={operation:?}",
                    load_csv_description(source)
                )
            }
            PhysicalPlan::MergeNode { label, .. } => {
                format!("{pad}MergeNode label={label}")
            }
            PhysicalPlan::MergeRelationship {
                source_label,
                rel_type,
                target_label,
                ..
            } => {
                format!(
                    "{pad}MergeRelationship source_label={source_label} rel_type={rel_type} target_label={target_label}"
                )
            }
            PhysicalPlan::MergeMatchedRelationship {
                source_label,
                rel_type,
                target_label,
                ..
            } => {
                format!(
                    "{pad}MergeMatchedRelationship source_label={source_label} rel_type={rel_type} target_label={target_label}"
                )
            }
            PhysicalPlan::MergeRelationshipFromMatchedRelationship {
                source_label,
                old_rel_type,
                new_rel_type,
                target_label,
                ..
            } => {
                format!(
                    "{pad}MergeRelationshipFromMatchedRelationship source_label={source_label} old_rel_type={old_rel_type} new_rel_type={new_rel_type} target_label={target_label}"
                )
            }
            PhysicalPlan::MergeRelationshipToMatchedTarget {
                source_label,
                old_rel_type,
                old_target_label,
                new_rel_type,
                new_target_label,
                ..
            } => {
                format!(
                    "{pad}MergeRelationshipToMatchedTarget source_label={source_label} old_rel_type={old_rel_type} old_target={old_target_label} new_rel_type={new_rel_type} new_target={new_target_label}"
                )
            }
            PhysicalPlan::MergeRelationshipFromMatchedTarget {
                old_source_label,
                old_rel_type,
                old_target_label,
                new_source_label,
                new_rel_type,
                ..
            } => {
                format!(
                    "{pad}MergeRelationshipFromMatchedTarget old_source={old_source_label} old_rel_type={old_rel_type} old_target={old_target_label} new_rel_type={new_rel_type} new_source={new_source_label}"
                )
            }
            PhysicalPlan::CreateMatchedRelationship {
                source_label,
                rel_type,
                target_label,
                ..
            } => {
                format!(
                    "{pad}CreateMatchedRelationship source_label={source_label} rel_type={rel_type} target_label={target_label}"
                )
            }
            PhysicalPlan::SetNodeProperty {
                variable,
                label,
                property,
                value,
                ..
            } => {
                format!(
                    "{pad}SetNodeProperty variable={variable} label={label} property={property} value={}",
                    set_value_summary(value)
                )
            }
            PhysicalPlan::SetNodeProperties {
                variable,
                label,
                assignments,
                ..
            } => {
                format!(
                    "{pad}SetNodeProperties variable={variable} label={label} assignments={}",
                    set_assignments_summary(assignments)
                )
            }
            PhysicalPlan::SetNodePropertiesReturn {
                variable,
                label,
                assignments,
                returns,
                ..
            } => {
                format!(
                    "{pad}SetNodePropertiesReturn variable={variable} label={label} assignments={} returns={}",
                    set_assignments_summary(assignments),
                    set_return_mode_summary(returns)
                )
            }
            PhysicalPlan::MatchSetExec(set) => {
                let assignments = set
                    .assignments
                    .iter()
                    .map(|assignment| {
                        let value = match &assignment.value {
                            crate::MatchSetValue::Expression(_) => "expression",
                            crate::MatchSetValue::Local(_) => "local",
                        };
                        format!("{}.{}={value}", assignment.variable, assignment.property)
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let bindings = set
                    .bindings
                    .iter()
                    .map(|binding| binding.variable.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                let returns = set.returns.as_ref().map_or_else(
                    || "none".to_string(),
                    |returns| {
                        let columns = returns
                            .items
                            .iter()
                            .map(|item| item.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ");
                        format!(
                            "[{columns}] distinct={} order_keys={} offset={} limit={:?}",
                            returns.distinct,
                            returns.order_by.len(),
                            returns.offset,
                            returns.limit
                        )
                    },
                );
                let relationship = set.relationship.as_ref().map_or_else(String::new, |write| {
                    let on_match = if write.on_match.is_empty() {
                        String::new()
                    } else {
                        format!(" on_match={}", write.on_match.len())
                    };
                    format!(
                        " {}=({})-[:{}]->({}) properties={} on_create={}{on_match}",
                        if write.merge { "merge" } else { "create" },
                        write.source,
                        write.rel_type,
                        write.target,
                        write.properties.len(),
                        write.on_create.len()
                    )
                });
                format!(
                    "{pad}MatchSetExec bindings=[{bindings}] assignments=[{assignments}]{relationship} returns={returns}"
                )
            }
            PhysicalPlan::MutationReturn { returns, .. } => {
                let bindings = returns
                    .bindings
                    .iter()
                    .map(|binding| format!("{}<-{}", binding.variable, binding.column))
                    .collect::<Vec<_>>()
                    .join(",");
                let limit = returns
                    .limit
                    .map(|limit| format!(" limit={limit}"))
                    .unwrap_or_default();
                let offset = if returns.offset > 0 {
                    format!(" offset={}", returns.offset)
                } else {
                    String::new()
                };
                format!(
                    "{pad}MutationReturn state={:?} bindings=[{bindings}] returns={}{offset}{limit}",
                    returns.state,
                    set_return_mode_summary(&returns.mode)
                )
            }
            PhysicalPlan::SetRelationshipProperty {
                source_variable,
                source_label,
                rel_variable,
                rel_type,
                rel_properties,
                rel_predicate,
                target_variable,
                target_label,
                property,
                value,
                ..
            } => {
                format!(
                    "{pad}SetRelationshipProperty source={source_variable}:{source_label} rel={rel_variable}:{rel_type} properties={rel_properties:?} rel_predicate={rel_predicate:?} target={target_variable}:{target_label} property={property} value={value:?}"
                )
            }
            PhysicalPlan::SetRelationshipProperties {
                source_variable,
                source_label,
                rel_variable,
                rel_type,
                rel_properties,
                rel_predicate,
                target_variable,
                target_label,
                assignments,
                ..
            } => {
                format!(
                    "{pad}SetRelationshipProperties source={source_variable}:{source_label} rel={rel_variable}:{rel_type} properties={rel_properties:?} rel_predicate={rel_predicate:?} target={target_variable}:{target_label} assignments={}",
                    assignments.len()
                )
            }
            PhysicalPlan::DeleteNode {
                variable,
                label,
                detach,
                ..
            } => {
                format!("{pad}DeleteNode variable={variable} label={label} detach={detach}")
            }
            PhysicalPlan::DeleteRelationship {
                source_variable,
                source_label,
                rel_variable,
                rel_type,
                rel_properties,
                rel_predicate,
                target_variable,
                target_label,
                target_properties,
                ..
            } => {
                format!(
                    "{pad}DeleteRelationship source={source_variable}:{source_label} rel={rel_variable}:{rel_type} properties={rel_properties:?} rel_predicate={rel_predicate:?} target={target_variable}:{target_label} target_properties={target_properties:?}"
                )
            }
            PhysicalPlan::DeleteRelationshipTargetNodes {
                source_variable,
                source_label,
                source_predicate,
                rel_type,
                rel_properties,
                target_variable,
                target_label,
                target_properties,
                detach,
            } => {
                format!(
                    "{pad}DeleteRelationshipTargetNodes source={source_variable}:{source_label} source_predicate={source_predicate:?} rel_type={rel_type} properties={rel_properties:?} target={target_variable}:{target_label} target_properties={target_properties:?} detach={detach}"
                )
            }
            PhysicalPlan::CreateRelationship {
                source_label,
                rel_type,
                target_label,
                ..
            } => {
                format!(
                    "{pad}CreateRelationship source_label={source_label} rel_type={rel_type} target_label={target_label}"
                )
            }
            PhysicalPlan::EmptyExec => format!("{pad}EmptyExec"),
            PhysicalPlan::LoadCsvExec { source } => {
                format!("{pad}LoadCsvExec {}", load_csv_description(source))
            }
            PhysicalPlan::SeqNodeScan { variable, label } => {
                format!("{pad}SeqNodeScan variable={variable} label={label}")
            }
            PhysicalPlan::RelationshipSeededNodeScan {
                variable,
                label,
                rel_type,
                rel_properties,
                rel_property_in,
                direction,
            } => {
                let property_in = rel_property_in
                    .as_ref()
                    .map(|(property, values)| format!(" in={property}:{values:?}"))
                    .unwrap_or_default();
                format!(
                    "{pad}RelationshipSeededNodeScan variable={variable} label={label} rel={rel_type} direction={direction:?} properties={rel_properties:?}{property_in}"
                )
            }
            PhysicalPlan::NodeProjectionScanExec {
                variable,
                label,
                access,
                required_properties,
                predicate,
                items,
            } => {
                let columns = items
                    .iter()
                    .map(|item| item.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                let output = if items.is_empty() {
                    "node_binding"
                } else {
                    "projected_values"
                };
                format!(
                    "{pad}NodeProjectionScanExec variable={variable} label={label} access={} access_detail={access:?} properties={required_properties:?} predicate={predicate:?} output={output} columns=[{columns}]",
                    access.physical_operator_name()
                )
            }
            PhysicalPlan::SourceSegmentScan { variable, predicate } => {
                format!("{pad}SourceSegmentScan variable={variable} predicate={predicate:?}")
            }
            PhysicalPlan::HashJoinExec { left_key, right_key, .. } => {
                format!("{pad}HashJoinExec left={}.{} right={}.{}", left_key.variable,
                    left_key.property, right_key.variable, right_key.property)
            }
            PhysicalPlan::UnionAllExec { .. } => {
                format!("{pad}UnionAllExec")
            }
            PhysicalPlan::NodeCartesianProductExec { .. } => {
                format!("{pad}NodeCartesianProductExec")
            }
            PhysicalPlan::GraphMatchExec { program, .. } => {
                let placement = if program.predicate_steps.is_empty() {
                    String::new()
                } else {
                    format!(" predicate_after_steps={:?}", program.predicate_steps)
                };
                let edge = if program.edge_predicates.is_empty() {
                    String::new()
                } else {
                    format!(" edge_predicates={:?}", program.edge_predicates)
                };
                let projected = if program.projected_nodes.is_empty() {
                    String::new()
                } else {
                    format!(" projected_nodes={:?}", program.projected_nodes)
                };
                let projected_relationships = if program.projected_relationships.is_empty() {
                    String::new()
                } else {
                    format!(
                        " projected_relationships={:?}",
                        program.projected_relationships
                    )
                };
                let mut hash_join = program.hash_join.as_ref().map_or(String::new(), |join| {
                    format!(
                        " hash_join=key:{} build_conjuncts={:?} residual_order={:?} residual_placed={} probe_conjuncts={}",
                        join.key,
                        join.build_conjuncts,
                        join.residual_order,
                        join.residual_placed,
                        join.probe_conjuncts
                    )
                });
                if !program.id_set_conjuncts.is_empty() {
                    hash_join.push_str(&format!(" id_set_conjuncts={:?}", program.id_set_conjuncts));
                }
                if !program.seeded_union.is_empty() {
                    let branches = program
                        .seeded_union
                        .iter()
                        .enumerate()
                        .map(|(index, branch)| {
                            format!(
                                "branch {index}: steps={:?} predicate={:?} predicate_after_steps={:?}",
                                branch.steps, branch.predicate, branch.predicate_steps
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("; ");
                    hash_join.push_str(&format!(" seeded_union=[{branches}]"));
                }
                format!("{pad}GraphMatchExec optional={} steps={:?} imports={:?} introduced={:?}{projected}{projected_relationships} predicate={:?}{placement}{edge}{hash_join}", program.optional, program.steps, program.imports, program.introduced, program.predicate)
            }
            PhysicalPlan::NodeColumnLookupExec {
                variable,
                label,
                property,
                column,
                optional,
                node_visibility_predicate,
                ..
            } => {
                format!(
                    "{pad}NodeColumnLookupExec variable={variable} label={label} property={property} column={column} optional={optional} visibility={node_visibility_predicate:?}"
                )
            }
            PhysicalPlan::IndexNodeSeek {
                variable,
                label,
                property,
                value,
            } => {
                format!(
                    "{pad}IndexNodeSeek variable={variable} label={label} property={property} value={value:?}"
                )
            }
            PhysicalPlan::IndexNodeMultiSeek {
                variable,
                label,
                property,
                values,
            } => {
                format!(
                    "{pad}IndexNodeMultiSeek variable={variable} label={label} property={property} values={values:?}"
                )
            }
            PhysicalPlan::IndexNodeUnionSeek {
                variable,
                label,
                branches,
            } => {
                format!(
                    "{pad}IndexNodeUnionSeek variable={variable} label={label} branches={branches:?}"
                )
            }
            PhysicalPlan::IndexNodeCompositeSeek {
                variable,
                label,
                predicates,
            } => {
                format!(
                    "{pad}IndexNodeCompositeSeek variable={variable} label={label} predicates={predicates:?}"
                )
            }
            PhysicalPlan::IndexNodeCompositeRangeSeek {
                variable,
                label,
                seek,
            } => {
                format!(
                    "{pad}IndexNodeCompositeRangeSeek variable={variable} label={label} seek={seek:?}"
                )
            }
            PhysicalPlan::IndexNodeRangeSeek {
                variable,
                label,
                property,
                lower,
                upper,
            } => {
                format!(
                    "{pad}IndexNodeRangeSeek variable={variable} label={label} property={property} lower={lower:?} upper={upper:?}"
                )
            }
            PhysicalPlan::IndexNodeTextSeek {
                variable,
                label,
                property,
                query,
            } => {
                format!(
                    "{pad}IndexNodeTextSeek variable={variable} label={label} property={property} query={query:?}"
                )
            }
            PhysicalPlan::AdjacencyExpandExec {
                source_variable,
                source_label,
                rel_variable,
                rel_type,
                direction,
                target_variable,
                target_label,
                min_hops,
                max_hops,
                rel_properties,
                optional,
                graph_budget,
                ..
            } => {
                let arrow = match direction {
                    RelationshipDirection::Outgoing => "->",
                    RelationshipDirection::Incoming => "<-",
                    RelationshipDirection::Undirected => "-",
                };
                let rel = rel_variable
                    .as_ref()
                    .map(|variable| format!(" rel={variable}:{rel_type}"))
                    .unwrap_or_else(|| format!(" rel_type={rel_type}"));
                let budget = graph_budget
                    .map(|budget| {
                        if budget.candidate_limit == usize::MAX
                            && budget.payload_byte_limit == usize::MAX
                        {
                            " graph_budget=execution_memory".to_string()
                        } else {
                            format!(
                                " graph_candidate_limit={} graph_payload_byte_limit={}",
                                budget.candidate_limit, budget.payload_byte_limit
                            )
                        }
                    })
                    .unwrap_or_default();
                // An unbounded pattern prints as `n..`.
                let max_hops = if *max_hops == usize::MAX {
                    String::new()
                } else {
                    max_hops.to_string()
                };
                format!(
                    "{pad}AdjacencyExpandExec source={source_variable}:{source_label}{rel} direction={arrow} properties={rel_properties:?} hops={min_hops}..{max_hops} optional={optional}{budget} target={target_variable}:{target_label}"
                )
            }
            PhysicalPlan::AdjacencyExistsExec {
                source_variable,
                rel_type,
                direction,
                target_variable,
                ..
            } => {
                let arrow = match direction {
                    RelationshipDirection::Outgoing => "->",
                    RelationshipDirection::Incoming => "<-",
                    RelationshipDirection::Undirected => "-",
                };
                format!(
                    "{pad}AdjacencyExistsExec source={source_variable} direction={arrow} rel_type={rel_type} target={target_variable}"
                )
            }
            PhysicalPlan::OptionalDegreeExec {
                source_variable,
                rel_type,
                direction,
                target_label,
                alias,
                ..
            } => {
                let arrow = match direction {
                    RelationshipDirection::Outgoing => "->",
                    RelationshipDirection::Incoming => "<-",
                    RelationshipDirection::Undirected => "-",
                };
                format!(
                    "{pad}OptionalDegreeExec source={source_variable} rel_type={rel_type} direction={arrow} target={target_label} alias={alias}"
                )
            }
            PhysicalPlan::OptionalRelationshipCountSumExec {
                variable,
                label,
                legs,
                output,
                ..
            } => {
                format!(
                    "{pad}OptionalRelationshipCountSumExec source={variable}:{label} legs={} output={output}",
                    legs.len()
                )
            }
            PhysicalPlan::NodeCountExec { label, output } => {
                format!("{pad}NodeCountExec label={label} output={output}")
            }
            PhysicalPlan::RelationshipCountExec { rel_type, output } => {
                format!("{pad}RelationshipCountExec rel_type={rel_type} output={output}")
            }
            PhysicalPlan::ThreadRepairStatsExec { label, .. } => {
                format!("{pad}ThreadRepairStatsExec label={label}")
            }
            PhysicalPlan::ShortestPathExec {
                source_variable,
                source_label,
                rel_type,
                direction,
                target_variable,
                target_label,
                min_hops,
                max_hops,
                returns,
                ..
            } => {
                let arrow = match direction {
                    RelationshipDirection::Outgoing => "->",
                    RelationshipDirection::Incoming => "<-",
                    RelationshipDirection::Undirected => "-",
                };
                let columns = returns
                    .iter()
                    .map(|item| item.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "{pad}ShortestPathExec source={source_variable}:{source_label} rel_type={rel_type} direction={arrow} hops={min_hops}..{max_hops} target={target_variable}:{target_label} columns=[{columns}]"
                )
            }
            PhysicalPlan::FilterExec { predicate, .. } => {
                format!("{pad}FilterExec predicate={predicate:?}")
            }
            PhysicalPlan::ProjectExec { items, .. } => {
                let columns = items
                    .iter()
                    .map(|item| item.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("{pad}ProjectExec columns=[{columns}]")
            }
            PhysicalPlan::AggregateExec {
                group_keys,
                items,
                graph_keys,
                ..
            } => {
                let mut columns = group_keys
                    .iter()
                    .map(|item| item.name.as_str())
                    .collect::<Vec<_>>();
                columns.extend(items.iter().map(|item| item.name.as_str()));
                let columns = columns.join(", ");
                // Grouped graph variables leave as graph slots (#1615).
                let graph_keys = match graph_keys {
                    crate::GraphGroupKeys::Values => "",
                    crate::GraphGroupKeys::Slots => " graph_keys=slots",
                    crate::GraphGroupKeys::DistinctSlots => " graph_keys=distinct_slots",
                };
                format!("{pad}AggregateExec columns=[{columns}]{graph_keys}")
            }
            PhysicalPlan::DistinctExec { .. } => {
                format!("{pad}DistinctExec")
            }
            PhysicalPlan::SortExec { items, .. } => {
                format!("{pad}SortExec keys={items:?}")
            }
            PhysicalPlan::TopNExec {
                items,
                offset,
                limit,
                ..
            } => {
                format!("{pad}TopNExec keys={items:?} offset={offset} limit={limit}")
            }
            PhysicalPlan::LimitExec {
                offset,
                limit,
                ..
            } => {
                format!("{pad}LimitExec offset={offset} limit={limit:?}")
            }
            PhysicalPlan::ScoringProgramExec {
                score_column, seed_graph_input, program, reference_time_millis, limit, ..
            } => format!(
                "{pad}ScoringProgramExec score_column={score_column} limit={limit} seed_graph_input={seed_graph_input:?} reference_time_millis={reference_time_millis} program={program:?}"
            ),
            PhysicalPlan::HostScoringExec { scoring, reference_time_millis, .. } => format!(
                "{pad}HostScoringExec scoring={scoring:?} reference_time_millis={reference_time_millis}"
            ),
            PhysicalPlan::ScoringRerankExec {
                score_column,
                spec,
                limit,
                ..
            } => {
                format!(
                    "{pad}ScoringRerankExec score_column={score_column} limit={limit} spec={}",
                    spec.shape_fingerprint()
                )
            }
        }
    }
}

fn set_value_summary(value: &SetValue) -> String {
    match value {
        SetValue::Value(value) => format!("{value:?}"),
        SetValue::Coalesce { property, default } => format!("coalesce({property},{default:?})"),
        SetValue::AddInt { property, amount } => format!("{property}+{amount}"),
        SetValue::DecrementFloorZero { property } => format!("max({property}-1,0)"),
        SetValue::PreserveNewerExisting {
            property,
            incoming,
            preserve,
        } => format!("preserve_newer({property},{incoming:?},{preserve})"),
        SetValue::PreserveOlderExisting {
            property,
            incoming,
            preserve,
        } => format!("preserve_older({property},{incoming:?},{preserve})"),
    }
}

fn set_assignments_summary(assignments: &[SetAssignment]) -> String {
    assignments
        .iter()
        .map(|assignment| {
            format!(
                "{}={}",
                assignment.property,
                set_value_summary(&assignment.value)
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn set_return_mode_summary(returns: &SetNodePropertiesReturnMode) -> String {
    match returns {
        SetNodePropertiesReturnMode::Project(items) => items.len().to_string(),
        SetNodePropertiesReturnMode::Count { name } => format!("count:{name}"),
    }
}

fn load_csv_description(source: &crate::LoadCsvSource) -> String {
    let location = match &source.location {
        crate::CsvLocation::Literal(location) => format!("{location:?}"),
        crate::CsvLocation::Parameter(name) => format!("${name}"),
    };
    format!(
        "source={location} headers={} field_terminator={:?} variable={}",
        source.with_headers,
        char::from(source.field_terminator),
        source.variable
    )
}
