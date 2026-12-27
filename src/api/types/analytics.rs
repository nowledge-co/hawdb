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

use super::super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PlanCardinalityEstimateScope {
    TemplatePlan,
    BoundPlan,
}

#[cfg_attr(not(feature = "nowledge-integration"), allow(dead_code))]
pub(crate) struct QueryExecutionTrace {
    pub(crate) statement: cypher::Statement,
    pub(crate) optimizer_cardinality_estimate_scope: Option<PlanCardinalityEstimateScope>,
    pub(crate) optimizer_trace: Option<OptimizerTrace>,
    pub(crate) plan_cache_lookup: Option<PlanCacheLookup>,
    pub(crate) execution_profile: Option<executor::ReadExecutionProfile>,
}

impl QueryExecutionTrace {
    pub(in crate::api) fn uncached(statement: cypher::Statement) -> Self {
        Self {
            statement,
            optimizer_cardinality_estimate_scope: None,
            optimizer_trace: None,
            plan_cache_lookup: None,
            execution_profile: None,
        }
    }
}
