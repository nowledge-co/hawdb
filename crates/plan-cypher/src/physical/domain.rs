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

use super::PhysicalPlan;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalOperatorDomain {
    Schema,
    Mutation,
    Access,
    Traversal,
    Relational,
    Procedure,
}

macro_rules! define_domain_plan_ref {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy)]
        pub struct $name<'a>(&'a PhysicalPlan);

        impl<'a> $name<'a> {
            fn new(plan: &'a PhysicalPlan) -> Self {
                Self(plan)
            }

            pub fn plan(self) -> &'a PhysicalPlan {
                self.0
            }
        }
    };
}

define_domain_plan_ref!(SchemaPhysicalPlanRef);
define_domain_plan_ref!(MutationPhysicalPlanRef);
define_domain_plan_ref!(AccessPhysicalPlanRef);
define_domain_plan_ref!(TraversalPhysicalPlanRef);
define_domain_plan_ref!(RelationalPhysicalPlanRef);
define_domain_plan_ref!(ProcedurePhysicalPlanRef);

/// Zero-copy diagnostic classification of the compatibility plan facade.
///
/// These references do not provide a decomposed, type-isolated plan model.
#[derive(Debug, Clone, Copy)]
pub enum PhysicalPlanDomainRef<'a> {
    Schema(SchemaPhysicalPlanRef<'a>),
    Mutation(MutationPhysicalPlanRef<'a>),
    Access(AccessPhysicalPlanRef<'a>),
    Traversal(TraversalPhysicalPlanRef<'a>),
    Relational(RelationalPhysicalPlanRef<'a>),
    Procedure(ProcedurePhysicalPlanRef<'a>),
}

impl<'a> PhysicalPlanDomainRef<'a> {
    pub fn domain(self) -> PhysicalOperatorDomain {
        match self {
            Self::Schema(_) => PhysicalOperatorDomain::Schema,
            Self::Mutation(_) => PhysicalOperatorDomain::Mutation,
            Self::Access(_) => PhysicalOperatorDomain::Access,
            Self::Traversal(_) => PhysicalOperatorDomain::Traversal,
            Self::Relational(_) => PhysicalOperatorDomain::Relational,
            Self::Procedure(_) => PhysicalOperatorDomain::Procedure,
        }
    }

    pub fn plan(self) -> &'a PhysicalPlan {
        match self {
            Self::Schema(plan) => plan.plan(),
            Self::Mutation(plan) => plan.plan(),
            Self::Access(plan) => plan.plan(),
            Self::Traversal(plan) => plan.plan(),
            Self::Relational(plan) => plan.plan(),
            Self::Procedure(plan) => plan.plan(),
        }
    }
}

impl PhysicalPlan {
    pub fn as_domain(&self) -> PhysicalPlanDomainRef<'_> {
        match self {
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
            | PhysicalPlan::CreateRelationshipPropertyExistsConstraint { .. } => {
                PhysicalPlanDomainRef::Schema(SchemaPhysicalPlanRef::new(self))
            }
            PhysicalPlan::CreateNodes { .. }
            | PhysicalPlan::CreateNode { .. }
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
            | PhysicalPlan::MatchSetExec(_)
            | PhysicalPlan::MutationReturn { .. }
            | PhysicalPlan::SetRelationshipProperty { .. }
            | PhysicalPlan::SetRelationshipProperties { .. }
            | PhysicalPlan::DeleteNode { .. }
            | PhysicalPlan::DeleteRelationship { .. }
            | PhysicalPlan::DeleteRelationshipTargetNodes { .. }
            | PhysicalPlan::CreateRelationship { .. } => {
                PhysicalPlanDomainRef::Mutation(MutationPhysicalPlanRef::new(self))
            }
            PhysicalPlan::SeqNodeScan { .. }
            | PhysicalPlan::RelationshipSeededNodeScan { .. }
            | PhysicalPlan::NodeProjectionScanExec { .. }
            | PhysicalPlan::SourceSegmentScan { .. }
            | PhysicalPlan::NodeColumnLookupExec { .. }
            | PhysicalPlan::IndexNodeSeek { .. }
            | PhysicalPlan::IndexNodeMultiSeek { .. }
            | PhysicalPlan::IndexNodeUnionSeek { .. }
            | PhysicalPlan::IndexNodeCompositeSeek { .. }
            | PhysicalPlan::IndexNodeCompositeRangeSeek { .. }
            | PhysicalPlan::IndexNodeRangeSeek { .. }
            | PhysicalPlan::IndexNodeTextSeek { .. } => {
                PhysicalPlanDomainRef::Access(AccessPhysicalPlanRef::new(self))
            }
            PhysicalPlan::GraphMatchExec { .. }
            | PhysicalPlan::AdjacencyExpandExec { .. }
            | PhysicalPlan::AdjacencyExistsExec { .. }
            | PhysicalPlan::OptionalDegreeExec { .. }
            | PhysicalPlan::OptionalRelationshipCountSumExec { .. }
            | PhysicalPlan::ShortestPathExec { .. } => {
                PhysicalPlanDomainRef::Traversal(TraversalPhysicalPlanRef::new(self))
            }
            PhysicalPlan::NodeCountExec { .. }
            | PhysicalPlan::RelationshipCountExec { .. }
            | PhysicalPlan::UnwindExec { .. }
            | PhysicalPlan::PositionedUnwindExec { .. }
            | PhysicalPlan::UnwindRowsExec { .. }
            | PhysicalPlan::EmptyExec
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
            | PhysicalPlan::HostScoringExec { .. } => {
                PhysicalPlanDomainRef::Relational(RelationalPhysicalPlanRef::new(self))
            }
            PhysicalPlan::ProjectGraph { .. }
            | PhysicalPlan::GraphAlgorithm { .. }
            | PhysicalPlan::GraphAlgorithmOutput(_)
            | PhysicalPlan::VectorSeedScan { .. }
            | PhysicalPlan::GraphSeedScan { .. }
            | PhysicalPlan::VectorIndexScan(_)
            | PhysicalPlan::TextSeedScan { .. }
            | PhysicalPlan::LoadCsvExec { .. }
            | PhysicalPlan::ThreadRepairStatsExec { .. } => {
                PhysicalPlanDomainRef::Procedure(ProcedurePhysicalPlanRef::new(self))
            }
        }
    }

    pub fn domain(&self) -> PhysicalOperatorDomain {
        self.as_domain().domain()
    }
}
