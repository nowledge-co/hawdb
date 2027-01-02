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

use hawdb_core::{RelationshipDirection, Value};
use hawdb_plan_cypher::*;
use std::collections::BTreeMap;

// FOR shares the UNWIND profile kind but has a separate dispatch arm.
pub(super) fn positioned_unwind() -> PhysicalPlan {
    PhysicalPlan::PositionedUnwindExec {
        rows: vec![Value::Null, Value::Int(1)],
        variable: "value".into(),
        position: ListPosition {
            variable: "pos".into(),
            one_based: false,
        },
    }
}

// Explicit expected capability values are independent of the production classifier.
pub(super) fn operators() -> Vec<(PhysicalPlan, bool)> {
    vec![
        (
            PhysicalPlan::UnwindRowsExec {
                expression: ProjectionExpression::Literal(Value::List(vec![Value::Int(1)])),
                variable: "item".into(),
                consumes_source: false,
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::UnwindExec {
                rows: vec![Value::Int(1)],
                variable: "value".into(),
            },
            true,
        ),
        (
            PhysicalPlan::GraphMatchExec {
                program: GraphMatchProgram {
                    imports: Vec::new(),
                    introduced: Vec::new(),
                    projected_nodes: BTreeMap::new(),
                    projected_relationships: BTreeMap::new(),
                    steps: Vec::new(),
                    predicate: None,
                    predicate_steps: Vec::new(),
                    edge_predicates: Vec::new(),
                    optional: false,
                    hash_join: None,
                    id_set_conjuncts: Vec::new(),
                    seeded_union: Vec::new(),
                },
                input: None,
            },
            true,
        ),
        (
            PhysicalPlan::CreateNodeLabel {
                label: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateRelationshipType {
                rel_type: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateNodeTable {
                name: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateRelationshipTable {
                name: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateProperty {
                table_kind: hawdb_plan_cypher::SchemaTableKind::Node,
                table: String::new(),
                property: String::new(),
                value_type: hawdb_plan_cypher::SchemaPropertyType::Any,
                nullable: false,
                default: None,
            },
            false,
        ),
        (
            PhysicalPlan::AlterTableState {
                table_kind: hawdb_plan_cypher::SchemaTableKind::Node,
                table: String::new(),
                state: hawdb_plan_cypher::SchemaObjectState::Public,
            },
            false,
        ),
        (
            PhysicalPlan::AlterPropertyState {
                table_kind: hawdb_plan_cypher::SchemaTableKind::Node,
                table: String::new(),
                property: String::new(),
                state: hawdb_plan_cypher::SchemaObjectState::Public,
            },
            false,
        ),
        (
            PhysicalPlan::AlterPropertyDefault {
                table_kind: hawdb_plan_cypher::SchemaTableKind::Node,
                table: String::new(),
                property: String::new(),
                default: hawdb_core::PropertyDefault::Value(Value::Null),
            },
            false,
        ),
        (
            PhysicalPlan::CreateIndex {
                label: String::new(),
                property: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateCompositeIndex {
                label: String::new(),
                properties: Vec::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateRangeIndex {
                label: String::new(),
                property: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateFullTextIndex {
                label: String::new(),
                property: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateUniqueConstraint {
                label: String::new(),
                property: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateNodePropertyExistsConstraint {
                label: String::new(),
                property: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateRelationshipUniqueConstraint {
                rel_type: String::new(),
                property: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateRelationshipPropertyExistsConstraint {
                rel_type: String::new(),
                property: String::new(),
            },
            false,
        ),
        (
            PhysicalPlan::ProjectGraph {
                name: String::new(),
                node_labels: Vec::new(),
                rel_types: Vec::new(),
                relationship_predicates: BTreeMap::new(),
            },
            false,
        ),
        (
            PhysicalPlan::GraphAlgorithm {
                algorithm: GraphAlgorithmKind::PageRank,
                graph_name: String::new(),
                options: hawdb_plan_cypher::GraphAlgorithmOptions {
                    damping: None,
                    max_iterations: Some(1),
                    max_levels: Some(1),
                    ..Default::default()
                },
                score_column: String::new(),
                return_node_identity: false,
                node_visibility_predicate: None,
            },
            true,
        ),
        (
            PhysicalPlan::VectorSeedScan {
                embedding_parameter: String::new(),
                output_external_id: false,
                metadata_filters: BTreeMap::new(),
                vector_plan: hawdb_plan_cypher::VectorPhysicalPlan::Filter { fields: Vec::new() },
                resource_profile: hawdb_plan_cypher::VectorExecutionResourceProfile {
                    priority: 0,
                    max_parallelism: 1,
                    max_working_memory_bytes: None,
                },
            },
            true,
        ),
        (
            PhysicalPlan::VectorIndexScan(Box::new(hawdb_plan_cypher::VectorIndexScan {
                metric: None,
                index: "docs".into(),
                mode: hawdb_core::VectorIndexQueryMode::AnnWindow,
                eligible_variable: None,
                max_work: 0,
                input: None,
                embedding_parameter: "q".into(),
                candidate_limit: 2,
                top_k: 1,
                variable: "n".into(),
                distance_column: "distance".into(),
                node_visibility_predicate: None,
            })),
            true,
        ),
        (
            PhysicalPlan::GraphSeedScan {
                query_parameter: "text".into(),
                label: "Memory".into(),
                variable: "seed".into(),
                score_column: "score".into(),
                top_k: 0,
                node_visibility_predicate: None,
            },
            true,
        ),
        (
            PhysicalPlan::TextSeedScan {
                complete: false,
                query_parameter: String::new(),
                top_k: 0,
                output_external_id: false,
                metadata_filters: BTreeMap::new(),
                resource_profile: VectorExecutionResourceProfile {
                    priority: 0,
                    max_parallelism: 1,
                    max_working_memory_bytes: None,
                },
            },
            true,
        ),
        (PhysicalPlan::CreateNodes { nodes: Vec::new() }, false),
        (
            PhysicalPlan::CreateNode {
                label: String::new(),
                properties: BTreeMap::new(),
            },
            false,
        ),
        (
            PhysicalPlan::UnwindMutation {
                rows: Vec::new(),
                variable: String::new(),
                operation: BatchMutationOperation::CreateNode {
                    label: String::new(),
                    properties: BTreeMap::new(),
                },
            },
            false,
        ),
        (
            PhysicalPlan::LoadCsvMutation {
                source: hawdb_plan_cypher::LoadCsvSource {
                    location: hawdb_plan_cypher::CsvLocation::Parameter("f".to_string()),
                    with_headers: false,
                    field_terminator: b',',
                    variable: "row".to_string(),
                },
                operation: BatchMutationOperation::CreateNode {
                    label: String::new(),
                    properties: BTreeMap::new(),
                },
            },
            false,
        ),
        (
            PhysicalPlan::MergeNode {
                label: String::new(),
                match_properties: BTreeMap::new(),
                on_create_properties: BTreeMap::new(),
                on_match_assignments: Vec::new(),
                post_merge_assignments: Vec::new(),
            },
            false,
        ),
        (
            PhysicalPlan::MergeRelationship {
                source_label: String::new(),
                source_properties: BTreeMap::new(),
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
                target_label: String::new(),
                target_properties: BTreeMap::new(),
            },
            false,
        ),
        (
            PhysicalPlan::MergeMatchedRelationship {
                source_label: String::new(),
                source_properties: BTreeMap::new(),
                target_label: String::new(),
                target_properties: BTreeMap::new(),
                rel_type: String::new(),
                rel_match_properties: BTreeMap::new(),
                on_create_properties: BTreeMap::new(),
                on_match_assignments: Vec::new(),
            },
            false,
        ),
        (
            PhysicalPlan::MergeRelationshipFromMatchedRelationship {
                source_label: String::new(),
                source_properties: BTreeMap::new(),
                old_rel_type: String::new(),
                old_rel_properties: BTreeMap::new(),
                target_label: String::new(),
                target_properties: BTreeMap::new(),
                new_rel_type: String::new(),
                new_rel_match_properties: BTreeMap::new(),
                on_create_properties: BTreeMap::new(),
            },
            false,
        ),
        (
            PhysicalPlan::MergeRelationshipToMatchedTarget {
                source_label: String::new(),
                source_properties: BTreeMap::new(),
                old_rel_type: String::new(),
                old_rel_properties: BTreeMap::new(),
                old_target_label: String::new(),
                old_target_properties: BTreeMap::new(),
                new_target_label: String::new(),
                new_target_properties: BTreeMap::new(),
                new_rel_type: String::new(),
                new_rel_match_properties: BTreeMap::new(),
                on_create_properties: BTreeMap::new(),
            },
            false,
        ),
        (
            PhysicalPlan::MergeRelationshipFromMatchedTarget {
                old_source_label: String::new(),
                old_source_properties: BTreeMap::new(),
                old_rel_type: String::new(),
                old_rel_properties: BTreeMap::new(),
                old_target_label: String::new(),
                old_target_properties: BTreeMap::new(),
                new_source_label: String::new(),
                new_source_properties: BTreeMap::new(),
                new_rel_type: String::new(),
                new_rel_match_properties: BTreeMap::new(),
                on_create_properties: BTreeMap::new(),
            },
            false,
        ),
        (
            PhysicalPlan::CreateMatchedRelationship {
                source_label: String::new(),
                source_properties: BTreeMap::new(),
                target_label: String::new(),
                target_properties: BTreeMap::new(),
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
            },
            false,
        ),
        (
            PhysicalPlan::SetNodeProperty {
                variable: String::new(),
                label: String::new(),
                predicate: None,
                property: String::new(),
                value: SetValue::Value(Value::Null),
            },
            false,
        ),
        (
            PhysicalPlan::SetNodeProperties {
                variable: String::new(),
                label: String::new(),
                predicate: None,
                assignments: Vec::new(),
            },
            false,
        ),
        (
            PhysicalPlan::SetNodePropertiesReturn {
                variable: String::new(),
                label: String::new(),
                predicate: None,
                assignments: Vec::new(),
                returns: SetNodePropertiesReturnMode::Project(Vec::new()),
            },
            false,
        ),
        (
            PhysicalPlan::MatchSetExec(Box::new(MatchSet {
                input: PhysicalPlan::EmptyExec,
                bindings: Vec::new(),
                assignments: Vec::new(),
                relationship: None,
                returns: None,
            })),
            false,
        ),
        (
            PhysicalPlan::MutationReturn {
                mutation: Box::new(PhysicalPlan::CreateNode {
                    label: String::new(),
                    properties: BTreeMap::new(),
                }),
                returns: hawdb_plan_cypher::MutationReturn {
                    bindings: Vec::new(),
                    mode: SetNodePropertiesReturnMode::Project(Vec::new()),
                    state: hawdb_plan_cypher::MutationReturnState::Written,
                    offset: 0,
                    limit: None,
                },
            },
            false,
        ),
        (
            PhysicalPlan::SetRelationshipProperty {
                source_variable: String::new(),
                source_label: String::new(),
                predicate: None,
                rel_variable: String::new(),
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
                rel_predicate: None,
                target_variable: String::new(),
                target_label: String::new(),
                target_properties: BTreeMap::new(),
                property: String::new(),
                value: Value::Null,
            },
            false,
        ),
        (
            PhysicalPlan::SetRelationshipProperties {
                source_variable: String::new(),
                source_label: String::new(),
                predicate: None,
                rel_variable: String::new(),
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
                rel_predicate: None,
                target_variable: String::new(),
                target_label: String::new(),
                target_properties: BTreeMap::new(),
                assignments: Vec::new(),
            },
            false,
        ),
        (
            PhysicalPlan::DeleteNode {
                variable: String::new(),
                label: String::new(),
                predicate: None,
                detach: false,
            },
            false,
        ),
        (
            PhysicalPlan::DeleteRelationship {
                source_variable: String::new(),
                source_label: String::new(),
                predicate: None,
                rel_variable: String::new(),
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
                rel_predicate: None,
                target_variable: String::new(),
                target_label: String::new(),
                target_properties: BTreeMap::new(),
            },
            false,
        ),
        (
            PhysicalPlan::DeleteRelationshipTargetNodes {
                source_variable: String::new(),
                source_label: String::new(),
                source_predicate: None,
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
                target_variable: String::new(),
                target_label: String::new(),
                target_properties: BTreeMap::new(),
                detach: false,
            },
            false,
        ),
        (
            PhysicalPlan::CreateRelationship {
                source_label: String::new(),
                source_properties: BTreeMap::new(),
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
                target_label: String::new(),
                target_properties: BTreeMap::new(),
            },
            false,
        ),
        (PhysicalPlan::EmptyExec, true),
        (
            PhysicalPlan::LoadCsvExec {
                source: hawdb_plan_cypher::LoadCsvSource {
                    location: hawdb_plan_cypher::CsvLocation::Parameter("f".to_string()),
                    with_headers: false,
                    field_terminator: b',',
                    variable: "row".to_string(),
                },
            },
            true,
        ),
        (
            PhysicalPlan::SeqNodeScan {
                variable: String::new(),
                label: String::new(),
            },
            true,
        ),
        (
            PhysicalPlan::RelationshipSeededNodeScan {
                variable: String::new(),
                label: String::new(),
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
                rel_property_in: None,
                direction: RelationshipDirection::Outgoing,
            },
            true,
        ),
        (
            PhysicalPlan::NodeProjectionScanExec {
                variable: String::new(),
                label: String::new(),
                access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
                required_properties: Vec::new(),
                predicate: None,
                items: Vec::new(),
            },
            true,
        ),
        (
            PhysicalPlan::SourceSegmentScan {
                variable: String::new(),
                predicate: Predicate::ConstantBool(true),
            },
            true,
        ),
        (
            PhysicalPlan::HashJoinExec {
                left_key: HashJoinKey {
                    variable: "a".into(),
                    property: "key".into(),
                },
                right_key: HashJoinKey {
                    variable: "b".into(),
                    property: "key".into(),
                },
                left: Box::new(PhysicalPlan::EmptyExec),
                right: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::UnionAllExec {
                left: Box::new(PhysicalPlan::EmptyExec),
                right: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::NodeCartesianProductExec {
                left: Box::new(PhysicalPlan::EmptyExec),
                right: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::NodeColumnLookupExec {
                variable: String::new(),
                label: String::new(),
                property: String::new(),
                column: String::new(),
                optional: false,
                node_visibility_predicate: None,
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::IndexNodeSeek {
                variable: String::new(),
                label: String::new(),
                property: String::new(),
                value: Value::Null,
            },
            true,
        ),
        (
            PhysicalPlan::IndexNodeMultiSeek {
                variable: String::new(),
                label: String::new(),
                property: String::new(),
                values: Vec::new(),
            },
            true,
        ),
        (
            PhysicalPlan::IndexNodeUnionSeek {
                variable: String::new(),
                label: String::new(),
                branches: Vec::new(),
            },
            true,
        ),
        (
            PhysicalPlan::IndexNodeCompositeSeek {
                variable: String::new(),
                label: String::new(),
                predicates: Vec::new(),
            },
            true,
        ),
        (
            PhysicalPlan::IndexNodeCompositeRangeSeek {
                variable: String::new(),
                label: String::new(),
                seek: hawdb_plan_cypher::CompositeRangeSeek {
                    index_properties: vec!["id".to_string()],
                    equality_prefix: Vec::new(),
                    range_property: "id".to_string(),
                    lower: None,
                    upper: None,
                },
            },
            true,
        ),
        (
            PhysicalPlan::IndexNodeRangeSeek {
                variable: String::new(),
                label: String::new(),
                property: String::new(),
                lower: None,
                upper: None,
            },
            true,
        ),
        (
            PhysicalPlan::IndexNodeTextSeek {
                variable: String::new(),
                label: String::new(),
                property: String::new(),
                query: String::new(),
            },
            true,
        ),
        (
            PhysicalPlan::AdjacencyExpandExec {
                source_variable: String::new(),
                source_label: String::new(),
                rel_variable: None,
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
                direction: RelationshipDirection::Outgoing,
                target_variable: String::new(),
                target_label: String::new(),
                min_hops: 1,
                max_hops: 1,
                optional: false,
                graph_budget: None,
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::AdjacencyExistsExec {
                source_variable: String::new(),
                rel_type: String::new(),
                direction: RelationshipDirection::Outgoing,
                target_variable: String::new(),
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::OptionalDegreeExec {
                source_variable: String::new(),
                rel_type: String::new(),
                rel_properties: BTreeMap::new(),
                direction: RelationshipDirection::Outgoing,
                target_label: String::new(),
                target_properties: BTreeMap::new(),
                alias: String::new(),
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::OptionalRelationshipCountSumExec {
                variable: String::new(),
                label: String::new(),
                properties: BTreeMap::new(),
                legs: Vec::new(),
                output: String::new(),
            },
            true,
        ),
        (
            PhysicalPlan::NodeCountExec {
                label: String::new(),
                output: String::new(),
            },
            true,
        ),
        (
            PhysicalPlan::RelationshipCountExec {
                rel_type: String::new(),
                output: String::new(),
            },
            true,
        ),
        (
            PhysicalPlan::ThreadRepairStatsExec {
                label: String::new(),
                identity_label: String::new(),
                identity_ref_property: String::new(),
                thread_id_property: String::new(),
                message_rel_type: String::new(),
                message_label: String::new(),
                memory_rel_type: String::new(),
                memory_label: String::new(),
            },
            true,
        ),
        (
            PhysicalPlan::ShortestPathExec {
                source_variable: String::new(),
                source_label: String::new(),
                source_id: Value::Null,
                source_visibility_predicate: None,
                rel_type: String::new(),
                direction: RelationshipDirection::Outgoing,
                target_variable: String::new(),
                target_label: String::new(),
                target_id: Value::Null,
                target_visibility_predicate: None,
                min_hops: 1,
                max_hops: 1,
                returns: Vec::new(),
            },
            true,
        ),
        (
            PhysicalPlan::FilterExec {
                predicate: Predicate::ConstantBool(true),
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::ProjectExec {
                items: Vec::new(),
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::AggregateExec {
                graph_keys: Default::default(),
                group_keys: Vec::new(),
                items: Vec::new(),
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::DistinctExec {
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::SortExec {
                items: Vec::new(),
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::TopNExec {
                items: Vec::new(),
                offset: 1,
                limit: 1,
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::LimitExec {
                offset: 1,
                limit: None,
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::ScoringProgramExec {
                seed_graph_input: None,
                score_column: "score".into(),
                program: hawdb_core::graph_rag::ScoringProgram::new(
                    hawdb_core::graph_rag::ScoringCombination::WeightedProduct,
                    hawdb_core::graph_rag::MissingScoringFeature::Reject,
                    hawdb_core::graph_rag::ScoringSpec::weighted_scores(1.0, 1.0),
                )
                .unwrap(),
                reference_time_millis: 1_000,
                limit: 1,
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::HostScoringExec {
                scoring: HostScoringPlan::new(
                    "fixture",
                    "v1",
                    std::num::NonZeroU64::MIN,
                    "score",
                    std::num::NonZeroUsize::MIN,
                    1,
                )
                .unwrap(),
                reference_time_millis: 1_000,
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
        (
            PhysicalPlan::ScoringRerankExec {
                score_column: hawdb_plan_cypher::VECTOR_SEED_SCORE_COLUMN.to_string(),
                spec: hawdb_core::graph_rag::ScoringSpec {
                    terms: vec![hawdb_core::graph_rag::ScoringTerm {
                        weight: 1.0,
                        feature: hawdb_core::graph_rag::ScoreFeature::SearchScore,
                    }],
                    decay: Vec::new(),
                },
                limit: 1,
                input: Box::new(PhysicalPlan::EmptyExec),
            },
            true,
        ),
    ]
}
