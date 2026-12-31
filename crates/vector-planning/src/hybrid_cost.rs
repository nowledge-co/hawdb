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

//! Analytical cost model comparing eligible-ID exact prefilter scans, filtered
//! DiskANN graph traversal, and vector-first batched membership probes (#2963).

use std::fmt::{Display, Formatter};
use std::time::Instant;

/// Physical vector search plan strategies evaluated by the hybrid cost model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum HybridVectorPlanKind {
    /// Directly scan raw vectors for the eligible candidate set without
    /// starting an approximate graph traversal.
    ExactPrefilter,
    /// Filtered DiskANN graph traversal using an ordinal allowlist (including
    /// DiskANN's adaptive exact completion on small graphs).
    FilteredDiskAnn,
    /// Unfiltered DiskANN candidate generation followed by batched membership
    /// probes against the eligible domain with refill rounds up to budget.
    VectorFirstBatchedMembership,
}

impl HybridVectorPlanKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExactPrefilter => "exact_prefilter",
            Self::FilteredDiskAnn => "filtered_diskann",
            Self::VectorFirstBatchedMembership => "vector_first_batched_membership",
        }
    }
}

impl Display for HybridVectorPlanKind {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Caller plan-selection policy for hybrid vector retrieval (#2963).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum HybridVectorPlanOverride {
    /// Preserve HawDB's default serving path while still recording the cost
    /// model's recommendation and excluded plans.
    #[default]
    Default,
    /// Automatically execute the lowest-cost legal plan chosen by the
    /// analytical cost model.
    CostBasedAuto,
    /// Force a specific physical plan; fails closed if the requested plan is
    /// illegal under the current query contract or index capabilities.
    Force(HybridVectorPlanKind),
}

/// Reason a candidate vector execution plan was excluded from admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HybridVectorPlanExclusionReason {
    /// Explicit exact nearest-neighbor search cannot degrade to approximate ANN.
    ExplicitExactRequested,
    /// Raw vectors are absent (for example `rabitq_4bit_only`), making exact
    /// scalar scans impossible.
    RawVectorsUnavailable,
    /// No DiskANN approximate graph index is attached to all vector layers.
    AnnIndexUnavailable,
    /// Zero cosine query vector has undefined approximate graph distance.
    ZeroQueryVector,
    /// Query is unfiltered; vector-first membership probing adds no value over
    /// direct unfiltered graph search.
    UnfilteredQuery,
    /// Eligible domain is empty; exact prefilter finishes immediately with zero
    /// vector work.
    EmptyEligibleDomain,
    /// Vector-first probing requires a resumable or otherwise sufficient
    /// candidate window relative to the expected pass rate and page depth.
    NoResumableOrSufficientCandidateSource,
    /// Estimated plan working memory exceeds the caller's admitted memory cap.
    WorkingBudgetExceeded,
}

impl HybridVectorPlanExclusionReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExplicitExactRequested => "explicit_exact_requested",
            Self::RawVectorsUnavailable => "raw_vectors_unavailable",
            Self::AnnIndexUnavailable => "ann_index_unavailable",
            Self::ZeroQueryVector => "zero_query_vector",
            Self::UnfilteredQuery => "unfiltered_query",
            Self::EmptyEligibleDomain => "empty_eligible_domain",
            Self::NoResumableOrSufficientCandidateSource => {
                "no_resumable_or_sufficient_candidate_source"
            }
            Self::WorkingBudgetExceeded => "working_budget_exceeded",
        }
    }
}

impl Display for HybridVectorPlanExclusionReason {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Diagnostic entry explaining why an illegal or infeasible plan was excluded.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ExcludedHybridVectorPlan {
    pub plan: HybridVectorPlanKind,
    pub reason: HybridVectorPlanExclusionReason,
    pub detail: String,
}

/// Transparent analytical cost breakdown (estimated microseconds) for one
/// feasible vector execution plan.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HybridVectorPlanCostBreakdown {
    pub plan: HybridVectorPlanKind,
    pub id_conversion_cost: f64,
    pub graph_startup_cost: f64,
    pub distance_eval_cost: f64,
    pub random_io_cost: f64,
    pub membership_probe_cost: f64,
    pub refill_cost: f64,
    pub rerank_cost: f64,
    pub total_cost: f64,
    pub estimated_working_bytes: u64,
}

/// Inputs to the analytical hybrid vector cost model.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HybridVectorCostInput {
    pub total_vector_docs: usize,
    /// `None` for unfiltered queries; `Some(n)` for filtered eligible domains.
    pub eligible_docs: Option<usize>,
    pub dimension: usize,
    pub top_k: usize,
    pub offset: usize,
    pub navigation_beam: usize,
    pub max_vector_candidates: usize,
    pub max_working_bytes: usize,
    pub exact_requested: bool,
    pub raw_vectors_available: bool,
    pub diskann_available: bool,
    /// Whether the execution path provides a resumable or otherwise sufficient
    /// candidate source for vector-first membership probing.
    pub has_resumable_or_sufficient_source: bool,
    /// True when exact prefilter can read raw embeddings directly by vector
    /// ordinal (`HDVSEG03`/`HDANN002`) instead of scanning a full segment head.
    pub uses_external_direct_ordinals: bool,
    pub zero_query_vector: bool,
    /// Optional local pass-rate estimate in `[0.0, 1.0]`; falls back to global
    /// `eligible_docs / total_vector_docs`.
    pub local_pass_rate_override: Option<f64>,
    pub plan_override: HybridVectorPlanOverride,
}

impl HybridVectorCostInput {
    pub fn new(total_vector_docs: usize, dimension: usize, top_k: usize) -> Self {
        Self {
            total_vector_docs,
            eligible_docs: None,
            dimension,
            top_k,
            offset: 0,
            navigation_beam: top_k.max(1),
            max_vector_candidates: 2_048,
            max_working_bytes: 64 * 1024 * 1024,
            exact_requested: false,
            raw_vectors_available: true,
            diskann_available: false,
            has_resumable_or_sufficient_source: false,
            uses_external_direct_ordinals: false,
            zero_query_vector: false,
            local_pass_rate_override: None,
            plan_override: HybridVectorPlanOverride::Default,
        }
    }
}

/// Calibrated analytical cost coefficients (in estimated microseconds).
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct HybridVectorCostModel {
    pub exact_id_conversion_per_doc_us: f64,
    pub exact_distance_per_dim_us: f64,
    pub direct_ordinal_random_io_us: f64,
    pub segment_head_scan_per_doc_us: f64,
    pub allowlist_conversion_per_doc_us: f64,
    pub diskann_graph_startup_us: f64,
    pub diskann_distance_per_dim_us: f64,
    pub diskann_node_io_us: f64,
    pub membership_probe_us: f64,
    pub refill_round_overhead_us: f64,
    pub rerank_io_per_doc_us: f64,
    /// Minimum estimated pass rate below which vector-first probing risks
    /// excessive refill rounds and should prefer filtered graph or exact scan.
    pub vector_first_min_pass_rate: f64,
    /// Safety multiplier when checking whether `max_vector_candidates` can
    /// cover `(offset + top_k) / pass_rate` probes for vector-first plans.
    pub vector_first_probe_safety_factor: f64,
}

impl Default for HybridVectorCostModel {
    fn default() -> Self {
        Self {
            exact_id_conversion_per_doc_us: 0.02,
            exact_distance_per_dim_us: 0.0008,
            direct_ordinal_random_io_us: 0.45,
            segment_head_scan_per_doc_us: 0.25,
            allowlist_conversion_per_doc_us: 0.04,
            diskann_graph_startup_us: 220.0,
            diskann_distance_per_dim_us: 0.0005,
            diskann_node_io_us: 0.65,
            membership_probe_us: 0.45,
            refill_round_overhead_us: 180.0,
            rerank_io_per_doc_us: 0.45,
            vector_first_min_pass_rate: 0.25,
            vector_first_probe_safety_factor: 2.0,
        }
    }
}

/// Complete planning decision and audit trail for a hybrid vector query.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HybridVectorPlanDecision {
    /// Lowest-cost legal plan recommended by the analytical cost model.
    pub recommended_plan: HybridVectorPlanKind,
    /// Physical plan actually selected for execution after applying
    /// [`HybridVectorPlanOverride`].
    pub selected_plan: HybridVectorPlanKind,
    pub override_mode: HybridVectorPlanOverride,
    pub candidate_costs: Vec<HybridVectorPlanCostBreakdown>,
    pub excluded_plans: Vec<ExcludedHybridVectorPlan>,
    pub planning_micros: u64,
    pub estimated_pass_rate: f64,
    /// Approximate eligible document cardinality at which `ExactPrefilter`
    /// cost crosses `FilteredDiskAnn` cost for this query shape.
    pub exact_crossover_eligible_docs: usize,
}

/// Planning failure returned when no legal plan exists or a forced plan is
/// excluded by the query contract.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HybridVectorPlanError {
    IllegalForcedPlan {
        plan: HybridVectorPlanKind,
        reason: HybridVectorPlanExclusionReason,
        detail: String,
    },
    NoFeasiblePlan {
        excluded_plans: Vec<ExcludedHybridVectorPlan>,
    },
}

impl Display for HybridVectorPlanError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IllegalForcedPlan {
                plan,
                reason,
                detail,
            } => write!(
                formatter,
                "forced hybrid vector plan '{plan}' is illegal ({reason}): {detail}"
            ),
            Self::NoFeasiblePlan { excluded_plans } => {
                let reasons: Vec<String> = excluded_plans
                    .iter()
                    .map(|e| format!("{}={}", e.plan, e.reason))
                    .collect();
                write!(
                    formatter,
                    "no feasible hybrid vector plan available ({})",
                    reasons.join(", ")
                )
            }
        }
    }
}

impl std::error::Error for HybridVectorPlanError {}

/// Evaluates all three physical vector retrieval plans, excludes illegal or
/// infeasible plans with explicit reasons, and selects the final plan.
pub fn plan_hybrid_vector_search(
    input: &HybridVectorCostInput,
    model: &HybridVectorCostModel,
) -> Result<HybridVectorPlanDecision, HybridVectorPlanError> {
    let t0 = Instant::now();
    let total = input.total_vector_docs;
    let eligible = input.eligible_docs.unwrap_or(total);
    let global_pass_rate = if total == 0 {
        0.0
    } else {
        (eligible as f64 / total as f64).clamp(0.0, 1.0)
    };
    let estimated_pass_rate = input
        .local_pass_rate_override
        .map_or(global_pass_rate, |rate| rate.clamp(0.0, 1.0));
    let required_hits = input.offset.saturating_add(input.top_k).max(1);
    let dim = input.dimension.max(1) as f64;
    let beam = input.navigation_beam.max(required_hits);

    let mut candidate_costs = Vec::with_capacity(3);
    let mut excluded_plans = Vec::new();

    // 1. ExactPrefilter
    if !input.raw_vectors_available {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::ExactPrefilter,
            reason: HybridVectorPlanExclusionReason::RawVectorsUnavailable,
            detail: "raw vector payloads are unavailable for exact scoring".to_string(),
        });
    } else {
        let est_exact_working = estimate_exact_working_bytes(eligible, input.dimension);
        let id_conversion_cost = eligible as f64 * model.exact_id_conversion_per_doc_us;
        let distance_eval_cost = eligible as f64 * dim * model.exact_distance_per_dim_us;
        let random_io_cost = if eligible == 0 {
            0.0
        } else if input.uses_external_direct_ordinals && input.eligible_docs.is_some() {
            eligible as f64 * model.direct_ordinal_random_io_us
        } else {
            total as f64 * model.segment_head_scan_per_doc_us
                + eligible as f64 * model.direct_ordinal_random_io_us * 0.5
        };
        let total_cost = id_conversion_cost + distance_eval_cost + random_io_cost;
        candidate_costs.push(HybridVectorPlanCostBreakdown {
            plan: HybridVectorPlanKind::ExactPrefilter,
            id_conversion_cost,
            graph_startup_cost: 0.0,
            distance_eval_cost,
            random_io_cost,
            membership_probe_cost: 0.0,
            refill_cost: 0.0,
            rerank_cost: 0.0,
            total_cost,
            estimated_working_bytes: est_exact_working,
        });
    }

    // 2. FilteredDiskAnn
    if input.exact_requested {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::FilteredDiskAnn,
            reason: HybridVectorPlanExclusionReason::ExplicitExactRequested,
            detail: "explicit exact vector search cannot degrade to approximate DiskANN"
                .to_string(),
        });
    } else if input.zero_query_vector {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::FilteredDiskAnn,
            reason: HybridVectorPlanExclusionReason::ZeroQueryVector,
            detail: "zero cosine query vector cannot use DiskANN graph traversal".to_string(),
        });
    } else if !input.diskann_available {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::FilteredDiskAnn,
            reason: HybridVectorPlanExclusionReason::AnnIndexUnavailable,
            detail: "one or more vector layers do not have an attached DiskANN graph".to_string(),
        });
    } else if input.eligible_docs == Some(0) {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::FilteredDiskAnn,
            reason: HybridVectorPlanExclusionReason::EmptyEligibleDomain,
            detail: "eligible domain is empty; exact prefilter completes with zero vector work"
                .to_string(),
        });
    } else {
        let allowlist_bytes = if input.eligible_docs.is_some() {
            (eligible as u64).saturating_mul(std::mem::size_of::<u64>() as u64)
        } else {
            0
        };
        let est_working = estimate_diskann_working_bytes(beam, allowlist_bytes);
        if input.max_working_bytes > 0 && allowlist_bytes > input.max_working_bytes as u64 {
            excluded_plans.push(ExcludedHybridVectorPlan {
                plan: HybridVectorPlanKind::FilteredDiskAnn,
                reason: HybridVectorPlanExclusionReason::WorkingBudgetExceeded,
                detail: format!(
                    "filtered allowlist requires {allowlist_bytes} bytes, exceeding max_working_bytes {}",
                    input.max_working_bytes
                ),
            });
        } else {
            let cost = cost_filtered_diskann(
                input,
                model,
                DiskAnnCostArgs {
                    total,
                    eligible,
                    pass_rate: estimated_pass_rate,
                    required_hits,
                    beam,
                    dim,
                    estimated_working_bytes: est_working,
                },
            );
            candidate_costs.push(cost);
        }
    }

    // 3. VectorFirstBatchedMembership
    if input.exact_requested {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::VectorFirstBatchedMembership,
            reason: HybridVectorPlanExclusionReason::ExplicitExactRequested,
            detail: "explicit exact vector search cannot use approximate vector-first probing"
                .to_string(),
        });
    } else if input.zero_query_vector {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::VectorFirstBatchedMembership,
            reason: HybridVectorPlanExclusionReason::ZeroQueryVector,
            detail: "zero cosine query vector cannot use vector-first graph probing".to_string(),
        });
    } else if !input.diskann_available {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::VectorFirstBatchedMembership,
            reason: HybridVectorPlanExclusionReason::AnnIndexUnavailable,
            detail: "vector-first probing requires a DiskANN graph on all vector layers"
                .to_string(),
        });
    } else if input.eligible_docs.is_none() {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::VectorFirstBatchedMembership,
            reason: HybridVectorPlanExclusionReason::UnfilteredQuery,
            detail: "query has no filter predicates; membership probing is unnecessary".to_string(),
        });
    } else if input.eligible_docs == Some(0) {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::VectorFirstBatchedMembership,
            reason: HybridVectorPlanExclusionReason::EmptyEligibleDomain,
            detail: "eligible domain is empty; exact prefilter completes with zero work"
                .to_string(),
        });
    } else if !input.has_resumable_or_sufficient_source {
        excluded_plans.push(ExcludedHybridVectorPlan {
            plan: HybridVectorPlanKind::VectorFirstBatchedMembership,
            reason: HybridVectorPlanExclusionReason::NoResumableOrSufficientCandidateSource,
            detail: "candidate source is neither resumable nor boundedly sufficient for vector-first refill"
                .to_string(),
        });
    } else {
        let effective_pass = estimated_pass_rate.max(1e-6);
        let expected_probes = ((required_hits as f64 / effective_pass)
            * model.vector_first_probe_safety_factor)
            .ceil() as usize;
        let sufficient = estimated_pass_rate >= model.vector_first_min_pass_rate
            && expected_probes <= input.max_vector_candidates
            && required_hits <= input.max_vector_candidates;
        if !sufficient {
            excluded_plans.push(ExcludedHybridVectorPlan {
                plan: HybridVectorPlanKind::VectorFirstBatchedMembership,
                reason: HybridVectorPlanExclusionReason::NoResumableOrSufficientCandidateSource,
                detail: format!(
                    "expected probes ({expected_probes}) or pass rate ({estimated_pass_rate:.4}) cannot be safely satisfied within max_vector_candidates {}",
                    input.max_vector_candidates
                ),
            });
        } else {
            let initial_batch = ((required_hits as f64 / effective_pass).ceil() as usize)
                .max(required_hits.saturating_mul(2))
                .max(64)
                .min(input.max_vector_candidates)
                .min(total.max(1));
            let refill_rounds = if estimated_pass_rate >= 0.70 {
                0.0
            } else if estimated_pass_rate >= 0.45 {
                1.0
            } else {
                2.5
            };
            let graph_expansions = (beam.min(total.max(1)) as f64) * (1.0 + 0.50 * refill_rounds);
            let distance_eval_cost = graph_expansions * dim * model.diskann_distance_per_dim_us;
            let random_io_cost = graph_expansions * model.diskann_node_io_us * 0.70;
            let membership_probe_cost = initial_batch as f64 * model.membership_probe_us;
            let refill_cost = refill_rounds * model.refill_round_overhead_us;
            let rerank_docs = required_hits
                .saturating_mul(2)
                .min(eligible)
                .min(initial_batch);
            let rerank_cost = rerank_docs as f64
                * (model.rerank_io_per_doc_us + dim * model.exact_distance_per_dim_us);
            let graph_startup_cost = model.diskann_graph_startup_us;
            let total_cost = graph_startup_cost
                + distance_eval_cost
                + random_io_cost
                + membership_probe_cost
                + refill_cost
                + rerank_cost;
            let est_working = estimate_diskann_working_bytes(beam, 0);
            candidate_costs.push(HybridVectorPlanCostBreakdown {
                plan: HybridVectorPlanKind::VectorFirstBatchedMembership,
                id_conversion_cost: 0.0,
                graph_startup_cost,
                distance_eval_cost,
                random_io_cost,
                membership_probe_cost,
                refill_cost,
                rerank_cost,
                total_cost,
                estimated_working_bytes: est_working,
            });
        }
    }

    if candidate_costs.is_empty() {
        return Err(HybridVectorPlanError::NoFeasiblePlan { excluded_plans });
    }

    candidate_costs.sort_by(|a, b| {
        a.total_cost
            .total_cmp(&b.total_cost)
            .then_with(|| a.plan.as_str().cmp(b.plan.as_str()))
    });

    let recommended_plan = if input.eligible_docs.is_none()
        && !input.exact_requested
        && candidate_costs
            .iter()
            .any(|c| c.plan == HybridVectorPlanKind::FilteredDiskAnn)
    {
        // Unfiltered non-exact queries with DiskANN keep graph search unless
        // exact is explicitly cheaper or forced.
        if candidate_costs[0].plan == HybridVectorPlanKind::ExactPrefilter
            && total <= 256
            && input.plan_override == HybridVectorPlanOverride::CostBasedAuto
        {
            HybridVectorPlanKind::ExactPrefilter
        } else if input.plan_override == HybridVectorPlanOverride::CostBasedAuto {
            candidate_costs[0].plan
        } else {
            HybridVectorPlanKind::FilteredDiskAnn
        }
    } else {
        candidate_costs[0].plan
    };

    let selected_plan = match input.plan_override {
        HybridVectorPlanOverride::Force(forced) => {
            if candidate_costs.iter().any(|c| c.plan == forced) {
                forced
            } else {
                let excluded = excluded_plans
                    .iter()
                    .find(|e| e.plan == forced)
                    .cloned()
                    .unwrap_or_else(|| ExcludedHybridVectorPlan {
                        plan: forced,
                        reason: HybridVectorPlanExclusionReason::AnnIndexUnavailable,
                        detail: "requested plan is unavailable".to_string(),
                    });
                return Err(HybridVectorPlanError::IllegalForcedPlan {
                    plan: forced,
                    reason: excluded.reason,
                    detail: excluded.detail,
                });
            }
        }
        HybridVectorPlanOverride::CostBasedAuto => recommended_plan,
        HybridVectorPlanOverride::Default => {
            if input.exact_requested {
                HybridVectorPlanKind::ExactPrefilter
            } else if candidate_costs
                .iter()
                .any(|c| c.plan == HybridVectorPlanKind::FilteredDiskAnn)
            {
                HybridVectorPlanKind::FilteredDiskAnn
            } else {
                recommended_plan
            }
        }
    };

    let exact_crossover_eligible_docs =
        compute_exact_crossover(input, model, total, required_hits, beam, dim);
    let planning_micros = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);

    Ok(HybridVectorPlanDecision {
        recommended_plan,
        selected_plan,
        override_mode: input.plan_override,
        candidate_costs,
        excluded_plans,
        planning_micros,
        estimated_pass_rate,
        exact_crossover_eligible_docs,
    })
}

struct DiskAnnCostArgs {
    total: usize,
    eligible: usize,
    pass_rate: f64,
    required_hits: usize,
    beam: usize,
    dim: f64,
    estimated_working_bytes: u64,
}

fn cost_filtered_diskann(
    input: &HybridVectorCostInput,
    model: &HybridVectorCostModel,
    args: DiskAnnCostArgs,
) -> HybridVectorPlanCostBreakdown {
    let DiskAnnCostArgs {
        total,
        eligible,
        pass_rate,
        required_hits,
        beam,
        dim,
        estimated_working_bytes,
    } = args;
    let id_conversion_cost = if input.eligible_docs.is_some() {
        eligible as f64 * model.allowlist_conversion_per_doc_us
    } else {
        0.0
    };
    let selectivity_penalty = if input.eligible_docs.is_some() {
        (1.0 / pass_rate.clamp(0.02, 1.0)).powf(0.35)
    } else {
        1.0
    };
    let expansions = ((beam as f64) * selectivity_penalty).min(total.max(1) as f64);
    let distance_eval_cost = expansions * dim * model.diskann_distance_per_dim_us;
    let random_io_cost = expansions * model.diskann_node_io_us;
    let rerank_docs = required_hits
        .max(64)
        .min(eligible)
        .min(input.max_vector_candidates);
    let rerank_cost =
        rerank_docs as f64 * (model.rerank_io_per_doc_us + dim * model.exact_distance_per_dim_us);
    let total_cost = model.diskann_graph_startup_us
        + id_conversion_cost
        + distance_eval_cost
        + random_io_cost
        + rerank_cost;
    HybridVectorPlanCostBreakdown {
        plan: HybridVectorPlanKind::FilteredDiskAnn,
        id_conversion_cost,
        graph_startup_cost: model.diskann_graph_startup_us,
        distance_eval_cost,
        random_io_cost,
        membership_probe_cost: 0.0,
        refill_cost: 0.0,
        rerank_cost,
        total_cost,
        estimated_working_bytes,
    }
}

fn compute_exact_crossover(
    input: &HybridVectorCostInput,
    model: &HybridVectorCostModel,
    total: usize,
    required_hits: usize,
    beam: usize,
    dim: f64,
) -> usize {
    if total == 0 || !input.raw_vectors_available || !input.diskann_available {
        return total;
    }
    let exact_per_doc = model.exact_id_conversion_per_doc_us
        + dim * model.exact_distance_per_dim_us
        + model.direct_ordinal_random_io_us;
    if exact_per_doc <= 0.0 {
        return total;
    }
    let mut lo = 1usize;
    let mut hi = total;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let pass = (mid as f64 / total as f64).clamp(0.0, 1.0);
        let exact_cost = if input.uses_external_direct_ordinals {
            mid as f64 * exact_per_doc
        } else {
            total as f64 * model.segment_head_scan_per_doc_us
                + mid as f64
                    * (model.exact_id_conversion_per_doc_us
                        + dim * model.exact_distance_per_dim_us
                        + model.direct_ordinal_random_io_us * 0.5)
        };
        let diskann = cost_filtered_diskann(
            input,
            model,
            DiskAnnCostArgs {
                total,
                eligible: mid,
                pass_rate: pass,
                required_hits,
                beam,
                dim,
                estimated_working_bytes: 0,
            },
        );
        if exact_cost <= diskann.total_cost {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

fn estimate_exact_working_bytes(eligible: usize, dimension: usize) -> u64 {
    let vec_buf = (dimension as u64).saturating_mul(std::mem::size_of::<f32>() as u64);
    let id_set = (eligible as u64).saturating_mul(64);
    vec_buf.saturating_add(id_set)
}

fn estimate_diskann_working_bytes(beam: usize, allowlist_bytes: u64) -> u64 {
    let graph_scratch = (beam as u64).saturating_mul(256).max(64 * 1024);
    graph_scratch.saturating_add(allowlist_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_input() -> HybridVectorCostInput {
        HybridVectorCostInput {
            total_vector_docs: 4_000,
            eligible_docs: Some(40),
            dimension: 256,
            top_k: 10,
            offset: 0,
            navigation_beam: 256,
            max_vector_candidates: 2_048,
            max_working_bytes: 64 * 1024 * 1024,
            exact_requested: false,
            raw_vectors_available: true,
            diskann_available: true,
            has_resumable_or_sufficient_source: true,
            uses_external_direct_ordinals: true,
            zero_query_vector: false,
            local_pass_rate_override: None,
            plan_override: HybridVectorPlanOverride::CostBasedAuto,
        }
    }

    #[test]
    fn empty_and_selective_domains_choose_exact_prefilter() {
        let model = HybridVectorCostModel::default();
        let mut empty = base_input();
        empty.eligible_docs = Some(0);
        let d_empty = plan_hybrid_vector_search(&empty, &model).unwrap();
        assert_eq!(d_empty.selected_plan, HybridVectorPlanKind::ExactPrefilter);
        assert!(d_empty.excluded_plans.iter().any(|e| {
            e.plan == HybridVectorPlanKind::FilteredDiskAnn
                && e.reason == HybridVectorPlanExclusionReason::EmptyEligibleDomain
        }));

        let tiny = base_input();
        let d_tiny = plan_hybrid_vector_search(&tiny, &model).unwrap();
        assert_eq!(d_tiny.selected_plan, HybridVectorPlanKind::ExactPrefilter);
        assert!(d_tiny.exact_crossover_eligible_docs > 40);
        assert!(d_tiny.exact_crossover_eligible_docs < 4_000);
    }

    #[test]
    fn medium_domain_chooses_filtered_diskann_and_broad_chooses_vector_first() {
        let model = HybridVectorCostModel::default();
        let mut medium = base_input();
        medium.eligible_docs = Some(1_000); // 25%
        let d_med = plan_hybrid_vector_search(&medium, &model).unwrap();
        assert_eq!(d_med.selected_plan, HybridVectorPlanKind::FilteredDiskAnn);

        let mut broad = base_input();
        broad.eligible_docs = Some(3_400); // 85%
        let d_broad = plan_hybrid_vector_search(&broad, &model).unwrap();
        assert_eq!(
            d_broad.selected_plan,
            HybridVectorPlanKind::VectorFirstBatchedMembership
        );
    }

    #[test]
    fn explicit_exact_never_degrades_to_ann_and_rejects_forced_ann() {
        let model = HybridVectorCostModel::default();
        let mut exact = base_input();
        exact.eligible_docs = Some(3_500);
        exact.exact_requested = true;
        let decision = plan_hybrid_vector_search(&exact, &model).unwrap();
        assert_eq!(decision.selected_plan, HybridVectorPlanKind::ExactPrefilter);
        assert_eq!(decision.excluded_plans.len(), 2);
        assert!(decision
            .excluded_plans
            .iter()
            .all(|e| e.reason == HybridVectorPlanExclusionReason::ExplicitExactRequested));

        exact.plan_override =
            HybridVectorPlanOverride::Force(HybridVectorPlanKind::FilteredDiskAnn);
        let err = plan_hybrid_vector_search(&exact, &model).unwrap_err();
        assert!(matches!(
            err,
            HybridVectorPlanError::IllegalForcedPlan {
                plan: HybridVectorPlanKind::FilteredDiskAnn,
                reason: HybridVectorPlanExclusionReason::ExplicitExactRequested,
                ..
            }
        ));
    }

    #[test]
    fn vector_first_is_gated_on_resumable_or_sufficient_source() {
        let model = HybridVectorCostModel::default();
        let mut gated = base_input();
        gated.eligible_docs = Some(3_400);
        gated.has_resumable_or_sufficient_source = false;
        let decision = plan_hybrid_vector_search(&gated, &model).unwrap();
        assert_eq!(
            decision.selected_plan,
            HybridVectorPlanKind::FilteredDiskAnn
        );
        assert!(decision.excluded_plans.iter().any(|e| {
            e.plan == HybridVectorPlanKind::VectorFirstBatchedMembership
                && e.reason
                    == HybridVectorPlanExclusionReason::NoResumableOrSufficientCandidateSource
        }));
    }
}
