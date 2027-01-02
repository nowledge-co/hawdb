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

use crate::{
    Aggregation, BatchMutationOperation, GraphAlgorithmKind, GraphAlgorithmOptions, GraphGroupKeys,
    MutationReturn, Predicate, Projection, RelationshipCountLeg, RelationshipOnCreateValue,
    RelationshipSetAssignment, SchemaObjectState, SchemaPropertyType, SchemaTableKind,
    SetAssignment, SetNodePropertiesReturnMode, SetValue, ShortestPathProjection, SortItem,
};

mod scoring_input;
pub use scoring_input::{
    ScoringSeedGraphInput, ScoringSeedKind, ScoringVectorGraphInput, SCORING_PROVENANCE_PREFIX,
};

/// Score column every `VectorSeedScan` row carries: the similarity the vector
/// projection returned for that row, as a `Value::Float`.
///
/// The seed stage produces it once and downstream stages read it by name, which
/// makes the seed score a declared pipeline value instead of an incidental
/// binding entry. Scoring specifications take it as their `SearchScore`
/// feature, and Cypher ranking that follows graph expansion reads this name.
pub const VECTOR_SEED_SCORE_COLUMN: &str = "score";

/// Column `ScoringRerankExec` writes the combined score into, so downstream
/// stages and EXPLAIN can read the value the rerank decided on.
pub const SCORING_RERANK_SCORE_COLUMN: &str = "scoring_rerank_score";
use hawdb_core::Value;
use hawdb_cypher::RelationshipDirection;
use std::collections::BTreeMap;

mod domain;
mod explain;
mod fingerprint;
mod metadata;
mod plan_node;

pub use fingerprint::write_projection_expression;
pub use metadata::{
    plan_class_counts, plan_operator_counts, visit_plan, visit_plan_with_ids, PhysicalOperatorId,
    PhysicalPlanClass, PhysicalPlanKind, PhysicalPlanNode, PlanChildren,
};
pub use plan_node::PhysicalPlanChildren;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphExpansionBudget {
    /// Maximum output rows visited by one seeded adjacency expansion.
    /// `usize::MAX` adds no limit below the address-space counter ceiling.
    pub candidate_limit: usize,
    /// Maximum cumulative logical payload bytes of those rows, distinct from
    /// the live resident-memory limits in ExecutionMemoryConfig.
    /// `usize::MAX` adds no limit below the address-space counter ceiling.
    pub payload_byte_limit: usize,
}

/// A property of an independently bound graph variable used as an equi-join key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashJoinKey {
    pub variable: String,
    pub property: String,
}

pub use hawdb_core::access::{
    CompositeOrderedSeek, CompositeRangeSeek, ExactPropertySeekBranch, NodeProjectionAccess,
};

/// Storage side effects are separate from execution/report classification.
/// `ProjectGraph` is a procedure, but registering its definition appends WAL.
pub fn requires_write_access(plan: &PhysicalPlan) -> bool {
    let mut writes = false;
    visit_plan(plan, &mut |node| {
        writes |= matches!(node, PhysicalPlan::ProjectGraph { .. })
            || matches!(
                node.class(),
                PhysicalPlanClass::Schema | PhysicalPlanClass::Mutation
            );
    });
    writes
}

/// Compatibility plan exchanged by the public planner and executor facades.
///
/// New storage-independent analysis should target the decomposed internal plan
/// representation instead of adding more cross-domain behavior to this enum.
#[derive(Debug, Clone, PartialEq)]
pub enum PhysicalPlan {
    CreateNodeLabel {
        label: String,
    },
    CreateRelationshipType {
        rel_type: String,
    },
    CreateNodeTable {
        name: String,
    },
    CreateNodeTableWithSchema {
        name: String,
        if_not_exists: bool,
        columns: Vec<hawdb_cypher::NodeTableColumn>,
        primary_key: Option<String>,
    },
    CreateRelationshipTable {
        name: String,
    },
    CreateProperty {
        table_kind: SchemaTableKind,
        table: String,
        property: String,
        value_type: SchemaPropertyType,
        nullable: bool,
        default: Option<hawdb_core::PropertyDefault>,
    },
    AlterTableState {
        table_kind: SchemaTableKind,
        table: String,
        state: SchemaObjectState,
    },
    AlterPropertyState {
        table_kind: SchemaTableKind,
        table: String,
        property: String,
        state: SchemaObjectState,
    },
    AlterPropertyDefault {
        table_kind: SchemaTableKind,
        table: String,
        property: String,
        default: hawdb_core::PropertyDefault,
    },
    CreateIndex {
        label: String,
        property: String,
    },
    CreateCompositeIndex {
        label: String,
        properties: Vec<String>,
    },
    CreateRangeIndex {
        label: String,
        property: String,
    },
    CreateFullTextIndex {
        label: String,
        property: String,
    },
    CreateUniqueConstraint {
        label: String,
        property: String,
    },
    CreateNodePropertyExistsConstraint {
        label: String,
        property: String,
    },
    CreateRelationshipUniqueConstraint {
        rel_type: String,
        property: String,
    },
    CreateRelationshipPropertyExistsConstraint {
        rel_type: String,
        property: String,
    },
    ProjectGraph {
        name: String,
        node_labels: Vec<String>,
        rel_types: Vec<String>,
        relationship_predicates: BTreeMap<String, Predicate>,
    },
    GraphAlgorithm {
        algorithm: GraphAlgorithmKind,
        graph_name: String,
        options: GraphAlgorithmOptions,
        score_column: String,
        return_node_identity: bool,
        node_visibility_predicate: Option<Predicate>,
    },
    GraphAlgorithmOutput(Box<crate::GraphAlgorithmOutput>),
    GraphSeedScan {
        query_parameter: String,
        label: String,
        variable: String,
        score_column: String,
        top_k: usize,
        node_visibility_predicate: Option<Predicate>,
    },
    TextSeedScan {
        query_parameter: String,
        top_k: usize,
        complete: bool,
        output_external_id: bool,
        metadata_filters: BTreeMap<String, String>,
        resource_profile: crate::VectorExecutionResourceProfile,
    },
    VectorSeedScan {
        embedding_parameter: String,
        output_external_id: bool,
        metadata_filters: BTreeMap<String, String>,
        vector_plan: crate::VectorPhysicalPlan,
        resource_profile: crate::VectorExecutionResourceProfile,
    },
    VectorIndexScan(Box<crate::VectorIndexScan<PhysicalPlan>>),
    CreateNodes {
        nodes: Vec<crate::NodeCreate>,
    },
    CreateNode {
        label: String,
        properties: BTreeMap<String, Value>,
    },
    UnwindExec {
        rows: Vec<Value>,
        variable: String,
    },
    /// The same list source and admission rules with a second output binding.
    PositionedUnwindExec {
        position: crate::ListPosition,
        rows: Vec<Value>,
        variable: String,
    },
    UnwindRowsExec {
        expression: crate::ProjectionExpression,
        variable: String,
        /// The expression is a column that no operator above reads. Each
        /// input row gives up that column to the unwind instead of copying
        /// the whole list into every output row (#1606).
        consumes_source: bool,
        input: Box<PhysicalPlan>,
    },
    UnwindMutation {
        rows: Vec<Value>,
        variable: String,
        operation: BatchMutationOperation,
    },
    /// One mutation per CSV record, staged as one atomic batch. The file is
    /// opened only by a runtime that supplies a CSV import policy.
    LoadCsvMutation {
        source: crate::LoadCsvSource,
        operation: BatchMutationOperation,
    },
    MergeNode {
        label: String,
        match_properties: BTreeMap<String, Value>,
        on_create_properties: BTreeMap<String, Value>,
        on_match_assignments: Vec<SetAssignment>,
        post_merge_assignments: Vec<SetAssignment>,
    },
    MergeRelationship {
        source_label: String,
        source_properties: BTreeMap<String, Value>,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
    },
    MergeMatchedRelationship {
        source_label: String,
        source_properties: BTreeMap<String, Value>,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
        rel_type: String,
        rel_match_properties: BTreeMap<String, Value>,
        on_create_properties: BTreeMap<String, Value>,
        /// `ON MATCH SET` items for a relationship the MERGE finds.
        on_match_assignments: Vec<SetAssignment>,
    },
    MergeRelationshipFromMatchedRelationship {
        source_label: String,
        source_properties: BTreeMap<String, Value>,
        old_rel_type: String,
        old_rel_properties: BTreeMap<String, Value>,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
        new_rel_type: String,
        new_rel_match_properties: BTreeMap<String, Value>,
        on_create_properties: BTreeMap<String, RelationshipOnCreateValue>,
    },
    MergeRelationshipToMatchedTarget {
        source_label: String,
        source_properties: BTreeMap<String, Value>,
        old_rel_type: String,
        old_rel_properties: BTreeMap<String, Value>,
        old_target_label: String,
        old_target_properties: BTreeMap<String, Value>,
        new_target_label: String,
        new_target_properties: BTreeMap<String, Value>,
        new_rel_type: String,
        new_rel_match_properties: BTreeMap<String, Value>,
        on_create_properties: BTreeMap<String, Value>,
    },
    MergeRelationshipFromMatchedTarget {
        old_source_label: String,
        old_source_properties: BTreeMap<String, Value>,
        old_rel_type: String,
        old_rel_properties: BTreeMap<String, Value>,
        old_target_label: String,
        old_target_properties: BTreeMap<String, Value>,
        new_source_label: String,
        new_source_properties: BTreeMap<String, Value>,
        new_rel_type: String,
        new_rel_match_properties: BTreeMap<String, Value>,
        on_create_properties: BTreeMap<String, Value>,
    },
    CreateMatchedRelationship {
        source_label: String,
        source_properties: BTreeMap<String, Value>,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
    },
    SetNodeProperty {
        variable: String,
        label: String,
        predicate: Option<Predicate>,
        property: String,
        value: SetValue,
    },
    SetNodeProperties {
        variable: String,
        label: String,
        predicate: Option<Predicate>,
        assignments: Vec<SetAssignment>,
    },
    SetNodePropertiesReturn {
        variable: String,
        label: String,
        predicate: Option<Predicate>,
        assignments: Vec<SetAssignment>,
        returns: SetNodePropertiesReturnMode,
    },
    /// SET over the rows of an optimized read plan; see [`crate::MatchSet`].
    MatchSetExec(Box<crate::MatchSet<PhysicalPlan>>),
    /// A mutation followed by `RETURN`, projected from the summary rows of
    /// the same atomic statement.
    MutationReturn {
        mutation: Box<PhysicalPlan>,
        returns: MutationReturn,
    },
    SetRelationshipProperty {
        source_variable: String,
        source_label: String,
        predicate: Option<Predicate>,
        rel_variable: String,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
        rel_predicate: Option<Predicate>,
        target_variable: String,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
        property: String,
        value: Value,
    },
    SetRelationshipProperties {
        source_variable: String,
        source_label: String,
        predicate: Option<Predicate>,
        rel_variable: String,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
        rel_predicate: Option<Predicate>,
        target_variable: String,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
        assignments: Vec<RelationshipSetAssignment>,
    },
    DeleteNode {
        variable: String,
        label: String,
        predicate: Option<Predicate>,
        detach: bool,
    },
    DeleteRelationship {
        source_variable: String,
        source_label: String,
        predicate: Option<Predicate>,
        rel_variable: String,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
        rel_predicate: Option<Predicate>,
        target_variable: String,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
    },
    DeleteRelationshipTargetNodes {
        source_variable: String,
        source_label: String,
        source_predicate: Option<Predicate>,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
        target_variable: String,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
        detach: bool,
    },
    CreateRelationship {
        source_label: String,
        source_properties: BTreeMap<String, Value>,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
    },
    GraphMatchExec {
        program: crate::GraphMatchProgram,
        input: Option<Box<PhysicalPlan>>,
    },
    EmptyExec,
    /// Streams CSV records as rows binding `source.variable`.
    LoadCsvExec {
        source: crate::LoadCsvSource,
    },
    SeqNodeScan {
        variable: String,
        label: String,
    },
    /// The `label` nodes (every node when `label` is empty) that are endpoints
    /// of `rel_type` relationships whose properties equal `rel_properties`
    /// and, with `rel_property_in`, whose property is one of the listed
    /// values, on the side `direction` expands from, read from the relationship
    /// property index in node-id order (#1548). Without that index it is a
    /// full label scan. Only a mandatory single-hop expand of `variable` over
    /// the same relationship constraints uses it, since the expand (and, for
    /// `rel_property_in`, the filter it came from, which stays above the
    /// expand) drops every other node.
    RelationshipSeededNodeScan {
        variable: String,
        label: String,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
        rel_property_in: Option<(String, Vec<Value>)>,
        direction: RelationshipDirection,
    },
    /// Fused required-property node scan, local predicate, and optional scalar projection.
    ///
    /// Storage decodes only `required_properties`. A non-empty `items` list
    /// emits scalar values directly; an empty list preserves the projected
    /// node binding for a downstream aggregate that was proven to require no
    /// other properties.
    NodeProjectionScanExec {
        variable: String,
        label: String,
        access: NodeProjectionAccess,
        required_properties: Vec<String>,
        predicate: Option<Predicate>,
        items: Vec<Projection>,
    },
    /// A checkpoint-published Source sidecar candidate scan. The enclosing
    /// FilterExec retains the original predicate as the semantic authority.
    SourceSegmentScan {
        variable: String,
        predicate: Predicate,
    },
    UnionAllExec {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
    },
    NodeCartesianProductExec {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
    },
    /// Inner property equi-join using graph Value equality. Null and missing
    /// properties do not match. Input ordering is not preserved.
    HashJoinExec {
        left_key: HashJoinKey,
        right_key: HashJoinKey,
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
    },
    NodeColumnLookupExec {
        variable: String,
        label: String,
        property: String,
        column: String,
        optional: bool,
        node_visibility_predicate: Option<Predicate>,
        input: Box<PhysicalPlan>,
    },
    IndexNodeSeek {
        variable: String,
        label: String,
        property: String,
        value: Value,
    },
    IndexNodeMultiSeek {
        variable: String,
        label: String,
        property: String,
        values: Vec<Value>,
    },
    IndexNodeUnionSeek {
        variable: String,
        label: String,
        branches: Vec<ExactPropertySeekBranch>,
    },
    IndexNodeCompositeSeek {
        variable: String,
        label: String,
        predicates: Vec<(String, Value)>,
    },
    IndexNodeCompositeRangeSeek {
        variable: String,
        label: String,
        seek: CompositeRangeSeek,
    },
    IndexNodeRangeSeek {
        variable: String,
        label: String,
        property: String,
        lower: Option<(Value, bool)>,
        upper: Option<(Value, bool)>,
    },
    IndexNodeTextSeek {
        variable: String,
        label: String,
        property: String,
        query: String,
    },
    AdjacencyExpandExec {
        source_variable: String,
        source_label: String,
        rel_variable: Option<String>,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
        direction: RelationshipDirection,
        target_variable: String,
        target_label: String,
        min_hops: usize,
        max_hops: usize,
        optional: bool,
        graph_budget: Option<GraphExpansionBudget>,
        input: Box<PhysicalPlan>,
    },
    AdjacencyExistsExec {
        source_variable: String,
        rel_type: String,
        direction: RelationshipDirection,
        target_variable: String,
        input: Box<PhysicalPlan>,
    },
    OptionalDegreeExec {
        source_variable: String,
        rel_type: String,
        rel_properties: BTreeMap<String, Value>,
        direction: RelationshipDirection,
        target_label: String,
        target_properties: BTreeMap<String, Value>,
        alias: String,
        input: Box<PhysicalPlan>,
    },
    OptionalRelationshipCountSumExec {
        variable: String,
        label: String,
        properties: BTreeMap<String, Value>,
        legs: Vec<RelationshipCountLeg>,
        output: String,
    },
    NodeCountExec {
        label: String,
        output: String,
    },
    RelationshipCountExec {
        rel_type: String,
        output: String,
    },
    ThreadRepairStatsExec {
        label: String,
        identity_label: String,
        identity_ref_property: String,
        thread_id_property: String,
        message_rel_type: String,
        message_label: String,
        memory_rel_type: String,
        memory_label: String,
    },
    ShortestPathExec {
        source_variable: String,
        source_label: String,
        source_id: Value,
        source_visibility_predicate: Option<Predicate>,
        rel_type: String,
        direction: RelationshipDirection,
        target_variable: String,
        target_label: String,
        target_id: Value,
        target_visibility_predicate: Option<Predicate>,
        min_hops: usize,
        max_hops: usize,
        returns: Vec<ShortestPathProjection>,
    },
    FilterExec {
        predicate: Predicate,
        input: Box<PhysicalPlan>,
    },
    ProjectExec {
        items: Vec<Projection>,
        input: Box<PhysicalPlan>,
    },
    AggregateExec {
        group_keys: Vec<Projection>,
        items: Vec<Aggregation>,
        graph_keys: GraphGroupKeys,
        input: Box<PhysicalPlan>,
    },
    DistinctExec {
        input: Box<PhysicalPlan>,
    },
    SortExec {
        items: Vec<SortItem>,
        input: Box<PhysicalPlan>,
    },
    TopNExec {
        items: Vec<SortItem>,
        offset: usize,
        limit: usize,
        input: Box<PhysicalPlan>,
    },
    LimitExec {
        offset: usize,
        limit: Option<usize>,
        input: Box<PhysicalPlan>,
    },
    /// Ranks input rows with a typed scoring specification and keeps the best
    /// `limit` of them, so the full candidate set is never materialized.
    ScoringRerankExec {
        /// Row column that carries the search score.
        score_column: String,
        spec: hawdb_core::graph_rag::ScoringSpec,
        limit: usize,
        input: Box<PhysicalPlan>,
    },
    /// Host-selected sum/product program with one fixed execution clock.
    ScoringProgramExec {
        score_column: String,
        seed_graph_input: Option<ScoringSeedGraphInput>,
        program: hawdb_core::graph_rag::ScoringProgram,
        reference_time_millis: u64,
        limit: usize,
        input: Box<PhysicalPlan>,
    },
    /// A request-owned callback over one complete finite candidate cohort.
    HostScoringExec {
        scoring: HostScoringPlan,
        reference_time_millis: u64,
        input: Box<PhysicalPlan>,
    },
}

mod host_scoring;
mod retained;
pub use host_scoring::{HostScoringPlan, HostScoringRankPolicy};

pub use domain::{
    AccessPhysicalPlanRef, MutationPhysicalPlanRef, PhysicalOperatorDomain, PhysicalPlanDomainRef,
    ProcedurePhysicalPlanRef, RelationalPhysicalPlanRef, SchemaPhysicalPlanRef,
    TraversalPhysicalPlanRef,
};

// Retained query ownership: HashJoinKey.
hawdb_core::impl_retained_heap_for_struct!(HashJoinKey { variable, property });

// Retained query ownership: GraphExpansionBudget.
hawdb_core::impl_retained_heap_for_copy!(GraphExpansionBudget);
