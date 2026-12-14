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

//! Domain-neutral Cascades memo, rule, stage, cost, and diagnostics contracts.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

pub mod context;
pub mod cost;
pub mod memo;
pub mod properties;
pub mod qualification;
pub mod rule;
pub mod search;
pub mod stage;

pub use context::{
    ExplainMode, OptimizerConfig, OptimizerContext, QueryFamily, ResourceHints, StatementClass,
    TraceSink,
};
pub use cost::{
    PlanCost, PlanCostBreakdown, PlanCostWeights, DEFAULT_PLAN_COST_POLICY_ID,
    DEFAULT_PLAN_COST_WEIGHTS,
};
pub use memo::{GroupId, Memo, MemoGroup};
pub use properties::{
    Distribution, MemoryBudgetClass, PhysicalProperties, RequiredProperties, ScanPruningSupport,
    VectorPrecision,
};
pub use rule::{
    apply_rule_batch, AppliedRule, OptimizerRule, RuleApplication, RuleBatch, RuleId, RuleKind,
    RulePromise,
};
pub use search::{
    OptimizerSearchDirective, OptimizerSearchDirectiveError, RuleEvent, RuleOutcome, SearchMode,
};
pub use stage::{
    ApplyOrder, OptimizationPipeline, OptimizationStage, PipelineExecution, RuleStage,
    StageRuleBatch, StageStats, StageTrace,
};

pub use qualification::{
    InvalidOptimizerCostPerturbation, OptimizerBoundedOrderAlternative, OptimizerCostPerturbation,
    OptimizerQualificationOptions, OptionalOptimizerRule, BOUNDED_ORDER_QUALIFICATION_RULE,
};

pub use qualification::{
    verify_optimizer_rule_assertions, OptimizerRuleAssertion, OptimizerRuleAssertionError,
};
