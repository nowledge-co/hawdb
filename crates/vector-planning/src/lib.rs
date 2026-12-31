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

//! Shared vector plan IR and bounded vector planning.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

pub mod hybrid_cost;
pub mod local_pass_rate;
pub mod optimizer;
pub mod vector;
pub use hawdb_cascades::{OptimizerContext, QueryFamily, ResourceHints, VectorPrecision};
pub use hybrid_cost::{
    plan_hybrid_vector_search, ExcludedHybridVectorPlan, HybridVectorCostInput,
    HybridVectorCostModel, HybridVectorPlanCostBreakdown, HybridVectorPlanDecision,
    HybridVectorPlanError, HybridVectorPlanExclusionReason, HybridVectorPlanKind,
    HybridVectorPlanOverride,
};
pub use local_pass_rate::{
    LiveBatchObservation, LocalPassRateConfig, LocalPassRateEstimate, LocalPassRateEstimator,
    LocalPassRateFallbackReason, LocalPassRateQuery,
};
pub use optimizer::{
    plan_vector_search, select_adaptive_vector_backend, validate_vector_pipeline,
    AdaptiveVectorBackend, AdaptiveVectorBackendDecision, AdaptiveVectorBackendInput,
    AdaptiveVectorBackendPolicy, PlannedVectorSearch, VectorCompressionPreference, VectorPlanError,
    VectorPlanProperties,
};
pub use vector::*;
