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

use super::{PhysicalPlan, PhysicalPlanClass, PhysicalPlanKind, PhysicalPlanNode, PlanChildren};

pub type PhysicalPlanChildren<'a> = PlanChildren<'a, PhysicalPlan>;

impl PhysicalPlan {
    pub fn kind(&self) -> PhysicalPlanKind {
        match self {
            PhysicalPlan::CreateNodeLabel { .. } => PhysicalPlanKind::CreateNodeLabel,
            PhysicalPlan::CreateRelationshipType { .. } => PhysicalPlanKind::CreateRelationshipType,
            PhysicalPlan::CreateNodeTable { .. }
            | PhysicalPlan::CreateNodeTableWithSchema { .. } => PhysicalPlanKind::CreateNodeTable,
            PhysicalPlan::CreateRelationshipTable { .. } => {
                PhysicalPlanKind::CreateRelationshipTable
            }
            PhysicalPlan::CreateProperty { .. } => PhysicalPlanKind::CreateProperty,
            PhysicalPlan::AlterTableState { .. } => PhysicalPlanKind::AlterTableState,
            PhysicalPlan::AlterPropertyState { .. } => PhysicalPlanKind::AlterPropertyState,
            PhysicalPlan::AlterPropertyDefault { .. } => PhysicalPlanKind::AlterPropertyDefault,
            PhysicalPlan::CreateIndex { .. } => PhysicalPlanKind::CreateIndex,
            PhysicalPlan::CreateCompositeIndex { .. } => PhysicalPlanKind::CreateCompositeIndex,
            PhysicalPlan::CreateRangeIndex { .. } => PhysicalPlanKind::CreateRangeIndex,
            PhysicalPlan::CreateFullTextIndex { .. } => PhysicalPlanKind::CreateFullTextIndex,
            PhysicalPlan::CreateUniqueConstraint { .. } => PhysicalPlanKind::CreateUniqueConstraint,
            PhysicalPlan::CreateNodePropertyExistsConstraint { .. } => {
                PhysicalPlanKind::CreateNodePropertyExistsConstraint
            }
            PhysicalPlan::CreateRelationshipUniqueConstraint { .. } => {
                PhysicalPlanKind::CreateRelationshipUniqueConstraint
            }
            PhysicalPlan::CreateRelationshipPropertyExistsConstraint { .. } => {
                PhysicalPlanKind::CreateRelationshipPropertyExistsConstraint
            }
            PhysicalPlan::ProjectGraph { .. } => PhysicalPlanKind::ProjectGraph,
            PhysicalPlan::GraphAlgorithm { .. } | PhysicalPlan::GraphAlgorithmOutput(_) => {
                PhysicalPlanKind::GraphAlgorithm
            }
            PhysicalPlan::VectorSeedScan { .. } => PhysicalPlanKind::VectorSeedScan,
            PhysicalPlan::GraphSeedScan { .. } => PhysicalPlanKind::GraphSeedScan,
            PhysicalPlan::VectorIndexScan(_) => PhysicalPlanKind::VectorIndexScan,
            PhysicalPlan::TextSeedScan { .. } => PhysicalPlanKind::TextSeedScan,
            PhysicalPlan::CreateNodes { .. } => PhysicalPlanKind::CreateNodes,
            PhysicalPlan::CreateNode { .. } => PhysicalPlanKind::CreateNode,
            PhysicalPlan::UnwindExec { .. } | PhysicalPlan::PositionedUnwindExec { .. } => {
                PhysicalPlanKind::UnwindExec
            }
            PhysicalPlan::UnwindRowsExec { .. } => PhysicalPlanKind::UnwindRowsExec,
            PhysicalPlan::UnwindMutation { .. } => PhysicalPlanKind::UnwindMutationExec,
            PhysicalPlan::LoadCsvMutation { .. } => PhysicalPlanKind::LoadCsvMutationExec,
            PhysicalPlan::MergeNode { .. } => PhysicalPlanKind::MergeNode,
            PhysicalPlan::MergeRelationship { .. } => PhysicalPlanKind::MergeRelationship,
            PhysicalPlan::MergeMatchedRelationship { .. } => {
                PhysicalPlanKind::MergeMatchedRelationship
            }
            PhysicalPlan::MergeRelationshipFromMatchedRelationship { .. } => {
                PhysicalPlanKind::MergeRelationshipFromMatchedRelationship
            }
            PhysicalPlan::MergeRelationshipToMatchedTarget { .. } => {
                PhysicalPlanKind::MergeRelationshipToMatchedTarget
            }
            PhysicalPlan::MergeRelationshipFromMatchedTarget { .. } => {
                PhysicalPlanKind::MergeRelationshipFromMatchedTarget
            }
            PhysicalPlan::CreateMatchedRelationship { .. } => {
                PhysicalPlanKind::CreateMatchedRelationship
            }
            PhysicalPlan::SetNodeProperty { .. } => PhysicalPlanKind::SetNodeProperty,
            PhysicalPlan::SetNodeProperties { .. } => PhysicalPlanKind::SetNodeProperties,
            PhysicalPlan::SetNodePropertiesReturn { .. } => {
                PhysicalPlanKind::SetNodePropertiesReturn
            }
            PhysicalPlan::MatchSetExec(_) => PhysicalPlanKind::MatchSetExec,
            PhysicalPlan::MutationReturn { .. } => PhysicalPlanKind::MutationReturn,
            PhysicalPlan::SetRelationshipProperty { .. } => {
                PhysicalPlanKind::SetRelationshipProperty
            }
            PhysicalPlan::SetRelationshipProperties { .. } => {
                PhysicalPlanKind::SetRelationshipProperties
            }
            PhysicalPlan::DeleteNode { .. } => PhysicalPlanKind::DeleteNode,
            PhysicalPlan::DeleteRelationship { .. } => PhysicalPlanKind::DeleteRelationship,
            PhysicalPlan::DeleteRelationshipTargetNodes { .. } => {
                PhysicalPlanKind::DeleteRelationshipTargetNodes
            }
            PhysicalPlan::CreateRelationship { .. } => PhysicalPlanKind::CreateRelationship,
            PhysicalPlan::GraphMatchExec { .. } => PhysicalPlanKind::GraphMatchExec,
            PhysicalPlan::EmptyExec => PhysicalPlanKind::EmptyExec,
            PhysicalPlan::LoadCsvExec { .. } => PhysicalPlanKind::LoadCsvExec,
            PhysicalPlan::SeqNodeScan { .. } => PhysicalPlanKind::SeqNodeScan,
            PhysicalPlan::RelationshipSeededNodeScan { .. } => {
                PhysicalPlanKind::RelationshipSeededNodeScan
            }
            PhysicalPlan::NodeProjectionScanExec { .. } => PhysicalPlanKind::NodeProjectionScanExec,
            PhysicalPlan::SourceSegmentScan { .. } => PhysicalPlanKind::SourceSegmentScan,
            PhysicalPlan::HashJoinExec { .. } => PhysicalPlanKind::HashJoinExec,
            PhysicalPlan::UnionAllExec { .. } => PhysicalPlanKind::UnionAllExec,
            PhysicalPlan::NodeCartesianProductExec { .. } => {
                PhysicalPlanKind::NodeCartesianProductExec
            }
            PhysicalPlan::NodeColumnLookupExec { .. } => PhysicalPlanKind::NodeColumnLookupExec,
            PhysicalPlan::IndexNodeSeek { .. } => PhysicalPlanKind::IndexNodeSeek,
            PhysicalPlan::IndexNodeMultiSeek { .. } => PhysicalPlanKind::IndexNodeMultiSeek,
            PhysicalPlan::IndexNodeUnionSeek { .. } => PhysicalPlanKind::IndexNodeUnionSeek,
            PhysicalPlan::IndexNodeCompositeSeek { .. } => PhysicalPlanKind::IndexNodeCompositeSeek,
            PhysicalPlan::IndexNodeCompositeRangeSeek { .. } => {
                PhysicalPlanKind::IndexNodeCompositeRangeSeek
            }
            PhysicalPlan::IndexNodeRangeSeek { .. } => PhysicalPlanKind::IndexNodeRangeSeek,
            PhysicalPlan::IndexNodeTextSeek { .. } => PhysicalPlanKind::IndexNodeTextSeek,
            PhysicalPlan::AdjacencyExpandExec { .. } => PhysicalPlanKind::AdjacencyExpandExec,
            PhysicalPlan::AdjacencyExistsExec { .. } => PhysicalPlanKind::AdjacencyExistsExec,
            PhysicalPlan::OptionalDegreeExec { .. } => PhysicalPlanKind::OptionalDegreeExec,
            PhysicalPlan::OptionalRelationshipCountSumExec { .. } => {
                PhysicalPlanKind::OptionalRelationshipCountSumExec
            }
            PhysicalPlan::NodeCountExec { .. } => PhysicalPlanKind::NodeCountExec,
            PhysicalPlan::RelationshipCountExec { .. } => PhysicalPlanKind::RelationshipCountExec,
            PhysicalPlan::ThreadRepairStatsExec { .. } => PhysicalPlanKind::ThreadRepairStatsExec,
            PhysicalPlan::ShortestPathExec { .. } => PhysicalPlanKind::ShortestPathExec,
            PhysicalPlan::FilterExec { .. } => PhysicalPlanKind::FilterExec,
            PhysicalPlan::ProjectExec { .. } => PhysicalPlanKind::ProjectExec,
            PhysicalPlan::AggregateExec { .. } => PhysicalPlanKind::AggregateExec,
            PhysicalPlan::DistinctExec { .. } => PhysicalPlanKind::DistinctExec,
            PhysicalPlan::SortExec { .. } => PhysicalPlanKind::SortExec,
            PhysicalPlan::TopNExec { .. } => PhysicalPlanKind::TopNExec,
            PhysicalPlan::LimitExec { .. } => PhysicalPlanKind::LimitExec,
            PhysicalPlan::ScoringRerankExec { .. } => PhysicalPlanKind::ScoringRerankExec,
            PhysicalPlan::ScoringProgramExec { .. } => PhysicalPlanKind::ScoringProgramExec,
            PhysicalPlan::HostScoringExec { .. } => PhysicalPlanKind::HostScoringExec,
        }
    }

    pub fn class(&self) -> PhysicalPlanClass {
        self.kind().class()
    }

    pub fn children(&self) -> PhysicalPlanChildren<'_> {
        match self {
            PhysicalPlan::VectorIndexScan(scan) => scan
                .input
                .as_deref()
                .map_or(PlanChildren::None, PlanChildren::Unary),
            PhysicalPlan::GraphMatchExec { input, .. } => input
                .as_deref()
                .map_or(PlanChildren::None, PlanChildren::Unary),
            PhysicalPlan::MatchSetExec(set) => PlanChildren::Unary(&set.input),
            PhysicalPlan::UnionAllExec { left, right }
            | PhysicalPlan::NodeCartesianProductExec { left, right }
            | PhysicalPlan::HashJoinExec { left, right, .. } => PlanChildren::Binary(left, right),
            PhysicalPlan::NodeColumnLookupExec { input, .. }
            | PhysicalPlan::UnwindRowsExec { input, .. }
            | PhysicalPlan::AdjacencyExpandExec { input, .. }
            | PhysicalPlan::AdjacencyExistsExec { input, .. }
            | PhysicalPlan::OptionalDegreeExec { input, .. }
            | PhysicalPlan::FilterExec { input, .. }
            | PhysicalPlan::ProjectExec { input, .. }
            | PhysicalPlan::AggregateExec { input, .. }
            | PhysicalPlan::DistinctExec { input }
            | PhysicalPlan::SortExec { input, .. }
            | PhysicalPlan::TopNExec { input, .. }
            | PhysicalPlan::LimitExec { input, .. }
            | PhysicalPlan::ScoringRerankExec { input, .. }
            | PhysicalPlan::ScoringProgramExec { input, .. }
            | PhysicalPlan::HostScoringExec { input, .. } => PlanChildren::Unary(input),
            PhysicalPlan::MutationReturn { mutation, .. } => PlanChildren::Unary(mutation),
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
            | PhysicalPlan::ProjectGraph { .. }
            | PhysicalPlan::GraphAlgorithm { .. }
            | PhysicalPlan::GraphAlgorithmOutput(_)
            | PhysicalPlan::VectorSeedScan { .. }
            | PhysicalPlan::GraphSeedScan { .. }
            | PhysicalPlan::TextSeedScan { .. }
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
            | PhysicalPlan::SetRelationshipProperty { .. }
            | PhysicalPlan::SetRelationshipProperties { .. }
            | PhysicalPlan::DeleteNode { .. }
            | PhysicalPlan::DeleteRelationship { .. }
            | PhysicalPlan::DeleteRelationshipTargetNodes { .. }
            | PhysicalPlan::CreateRelationship { .. }
            | PhysicalPlan::UnwindExec { .. }
            | PhysicalPlan::PositionedUnwindExec { .. }
            | PhysicalPlan::EmptyExec
            | PhysicalPlan::LoadCsvExec { .. }
            | PhysicalPlan::SeqNodeScan { .. }
            | PhysicalPlan::RelationshipSeededNodeScan { .. }
            | PhysicalPlan::NodeProjectionScanExec { .. }
            | PhysicalPlan::SourceSegmentScan { .. }
            | PhysicalPlan::IndexNodeSeek { .. }
            | PhysicalPlan::IndexNodeMultiSeek { .. }
            | PhysicalPlan::IndexNodeUnionSeek { .. }
            | PhysicalPlan::IndexNodeCompositeSeek { .. }
            | PhysicalPlan::IndexNodeCompositeRangeSeek { .. }
            | PhysicalPlan::IndexNodeRangeSeek { .. }
            | PhysicalPlan::IndexNodeTextSeek { .. }
            | PhysicalPlan::OptionalRelationshipCountSumExec { .. }
            | PhysicalPlan::NodeCountExec { .. }
            | PhysicalPlan::RelationshipCountExec { .. }
            | PhysicalPlan::ThreadRepairStatsExec { .. }
            | PhysicalPlan::ShortestPathExec { .. } => PlanChildren::None,
        }
    }

    /// Annotate `VectorIndexScan` nodes on an owned EXPLAIN copy with the pinned
    /// descriptor's distance, never mutating cached plan templates.
    #[doc(hidden)]
    pub fn bind_vector_explain_metric(
        &mut self,
        definition: &hawdb_core::VectorIndexDescriptor,
    ) -> hawdb_core::Result<()> {
        let mut stack = vec![self];
        while let Some(node) = stack.pop() {
            match node {
                PhysicalPlan::VectorIndexScan(scan) => {
                    if !matches!(
                        definition.target(),
                        hawdb_core::VectorIndexTarget::NodeProperty { .. }
                    ) {
                        return Err(hawdb_core::HawDBError::Semantic(
                            "Cypher vector index search requires a node property index".into(),
                        ));
                    }
                    if scan.index != definition.name() {
                        return Err(hawdb_core::HawDBError::Semantic(
                            "query index differs from the bound index definition".into(),
                        ));
                    }
                    scan.metric = Some(definition.distance());
                    if let Some(input) = &mut scan.input {
                        stack.push(input);
                    }
                }
                PhysicalPlan::GraphMatchExec { input, .. } => {
                    if let Some(input) = input {
                        stack.push(input);
                    }
                }
                PhysicalPlan::MatchSetExec(set) => stack.push(&mut set.input),
                PhysicalPlan::UnionAllExec { left, right }
                | PhysicalPlan::NodeCartesianProductExec { left, right }
                | PhysicalPlan::HashJoinExec { left, right, .. } => {
                    stack.push(right);
                    stack.push(left);
                }
                PhysicalPlan::NodeColumnLookupExec { input, .. }
                | PhysicalPlan::UnwindRowsExec { input, .. }
                | PhysicalPlan::AdjacencyExpandExec { input, .. }
                | PhysicalPlan::AdjacencyExistsExec { input, .. }
                | PhysicalPlan::OptionalDegreeExec { input, .. }
                | PhysicalPlan::FilterExec { input, .. }
                | PhysicalPlan::ProjectExec { input, .. }
                | PhysicalPlan::AggregateExec { input, .. }
                | PhysicalPlan::DistinctExec { input }
                | PhysicalPlan::SortExec { input, .. }
                | PhysicalPlan::TopNExec { input, .. }
                | PhysicalPlan::LimitExec { input, .. }
                | PhysicalPlan::ScoringRerankExec { input, .. }
                | PhysicalPlan::ScoringProgramExec { input, .. }
                | PhysicalPlan::HostScoringExec { input, .. } => stack.push(input),
                PhysicalPlan::MutationReturn { mutation, .. } => stack.push(mutation),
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
                | PhysicalPlan::ProjectGraph { .. }
                | PhysicalPlan::GraphAlgorithm { .. }
                | PhysicalPlan::GraphAlgorithmOutput(_)
                | PhysicalPlan::VectorSeedScan { .. }
                | PhysicalPlan::GraphSeedScan { .. }
                | PhysicalPlan::TextSeedScan { .. }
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
                | PhysicalPlan::SetRelationshipProperty { .. }
                | PhysicalPlan::SetRelationshipProperties { .. }
                | PhysicalPlan::DeleteNode { .. }
                | PhysicalPlan::DeleteRelationship { .. }
                | PhysicalPlan::DeleteRelationshipTargetNodes { .. }
                | PhysicalPlan::CreateRelationship { .. }
                | PhysicalPlan::UnwindExec { .. }
                | PhysicalPlan::PositionedUnwindExec { .. }
                | PhysicalPlan::EmptyExec
                | PhysicalPlan::LoadCsvExec { .. }
                | PhysicalPlan::SeqNodeScan { .. }
                | PhysicalPlan::RelationshipSeededNodeScan { .. }
                | PhysicalPlan::NodeProjectionScanExec { .. }
                | PhysicalPlan::SourceSegmentScan { .. }
                | PhysicalPlan::IndexNodeSeek { .. }
                | PhysicalPlan::IndexNodeMultiSeek { .. }
                | PhysicalPlan::IndexNodeUnionSeek { .. }
                | PhysicalPlan::IndexNodeCompositeSeek { .. }
                | PhysicalPlan::IndexNodeCompositeRangeSeek { .. }
                | PhysicalPlan::IndexNodeRangeSeek { .. }
                | PhysicalPlan::IndexNodeTextSeek { .. }
                | PhysicalPlan::OptionalRelationshipCountSumExec { .. }
                | PhysicalPlan::NodeCountExec { .. }
                | PhysicalPlan::RelationshipCountExec { .. }
                | PhysicalPlan::ThreadRepairStatsExec { .. }
                | PhysicalPlan::ShortestPathExec { .. } => {}
            }
        }
        Ok(())
    }
}

impl PhysicalPlanNode for PhysicalPlan {
    fn kind(&self) -> PhysicalPlanKind {
        PhysicalPlan::kind(self)
    }

    fn children(&self) -> PhysicalPlanChildren<'_> {
        PhysicalPlan::children(self)
    }
}
