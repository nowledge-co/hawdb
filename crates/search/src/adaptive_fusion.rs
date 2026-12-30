// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Adaptive vector and BM25 depth control under explicit fusion semantics (#2966).
//!
//! Keeps complete weighted RRF, truncated RRF, hard lexical matching, vector
//! text-reranking, and host-specific scoring explicitly distinct. Certified
//! early termination for complete weighted RRF is permitted only when both
//! weighted sources provide exact rank-ordered bounds; an ordinary approximate
//! ANN frontier is never treated as an exact bound.

use crate::{HawDBError, Result, RuntimeTaskContext, SearchFusionWeights, SearchScoredCandidate};
use std::collections::{BTreeMap, BTreeSet};

/// Standard RRF constant matching HawDB's `RRF_K`.
pub const DEFAULT_ADAPTIVE_RRF_K: f64 = 60.0;

/// Explicit hybrid fusion contract defining the target ranking semantics (#2966).
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum HybridFusionSemantics {
    /// Complete weighted RRF over both full ranked lists. Certified early
    /// termination requires exact rank-ordered bounds from every positive-weight
    /// source and proves membership, stable tie-break order, and exposed scores.
    CompleteWeightedRrf {
        weights: SearchFusionWeights,
        rrf_k: f64,
        /// When `true` (default), every returned top-k document must also have
        /// its exact final exposed RRF score certified (no unresolved missing
        /// contribution from an unexhausted positive-weight source).
        require_exact_exposed_scores: bool,
    },
    /// Intentionally truncated weighted RRF matching fixed per-leg rank windows.
    /// Does not silently expand past the declared windows.
    TruncatedWeightedRrf {
        weights: SearchFusionWeights,
        rrf_k: f64,
        vector_rank_window: usize,
        text_rank_window: usize,
    },
    /// Hard lexical match: only documents present in the lexical stream are
    /// eligible; ranked by weighted RRF across both streams.
    HardLexicalMatch {
        weights: SearchFusionWeights,
        rrf_k: f64,
    },
    /// Text reranking of a declared vector prefix cutoff.
    VectorRerankByText {
        vector_cutoff: usize,
        weights: SearchFusionWeights,
        rrf_k: f64,
    },
}

impl HybridFusionSemantics {
    pub fn complete_rrf(weights: SearchFusionWeights) -> Self {
        Self::CompleteWeightedRrf {
            weights,
            rrf_k: DEFAULT_ADAPTIVE_RRF_K,
            require_exact_exposed_scores: true,
        }
    }

    pub fn truncated_rrf(
        weights: SearchFusionWeights,
        vector_rank_window: usize,
        text_rank_window: usize,
    ) -> Self {
        Self::TruncatedWeightedRrf {
            weights,
            rrf_k: DEFAULT_ADAPTIVE_RRF_K,
            vector_rank_window,
            text_rank_window,
        }
    }
}

/// Status of one pull from a [`RankedFusionSource`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RankedSourceStatus {
    MoreAvailable,
    Exhausted,
    BudgetStopped,
}

/// One scored document emitted in ranked order by a fusion source.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RankedFusionItem {
    pub id: String,
    pub raw_score: f64,
}

impl RankedFusionItem {
    pub fn new(id: impl Into<String>, raw_score: f64) -> Self {
        Self {
            id: id.into(),
            raw_score,
        }
    }
}

/// Batch returned by [`RankedFusionSource::pull_batch`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RankedSourceBatch {
    pub items: Vec<RankedFusionItem>,
    pub status: RankedSourceStatus,
}

/// Pull-based ranked candidate source for adaptive hybrid fusion (#2966).
pub trait RankedFusionSource {
    /// True ONLY when emitted items form an exact globally ordered prefix so
    /// the next unseen rank provides a mathematically valid RRF upper bound.
    /// Approximate ANN frontiers MUST return `false`.
    fn is_exact_ordered(&self) -> bool;

    /// Pulls up to `max_items` next-ranked items from this source.
    fn pull_batch(
        &mut self,
        max_items: usize,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<RankedSourceBatch>;
}

/// In-memory ranked slice/vec source (exact or approximate) useful for exact
/// snapshots, oracles, and tests.
#[derive(Debug, Clone)]
pub struct VecRankedFusionSource {
    items: Vec<RankedFusionItem>,
    cursor: usize,
    exact_ordered: bool,
    budget_cap: Option<usize>,
    truncated_at_end: bool,
}

impl VecRankedFusionSource {
    pub fn exact(items: Vec<RankedFusionItem>) -> Self {
        Self {
            items,
            cursor: 0,
            exact_ordered: true,
            budget_cap: None,
            truncated_at_end: false,
        }
    }

    pub fn approximate(items: Vec<RankedFusionItem>) -> Self {
        Self {
            items,
            cursor: 0,
            exact_ordered: false,
            budget_cap: None,
            truncated_at_end: false,
        }
    }

    /// Simulates a source that hits a resource/visit budget after `max_items`.
    pub fn with_budget_cap(mut self, max_items: usize) -> Self {
        self.budget_cap = Some(max_items);
        self
    }

    /// Marks the backing prefix as externally truncated so reaching the end of
    /// `items` reports `BudgetStopped` instead of `Exhausted`.
    pub fn with_truncated_end(mut self) -> Self {
        self.truncated_at_end = true;
        self
    }
}

impl RankedFusionSource for VecRankedFusionSource {
    fn is_exact_ordered(&self) -> bool {
        self.exact_ordered
    }

    fn pull_batch(
        &mut self,
        max_items: usize,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<RankedSourceBatch> {
        if let Some(task) = task_context {
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        }
        let hard_end = self
            .budget_cap
            .map_or(self.items.len(), |cap| cap.min(self.items.len()));
        if self.cursor >= hard_end {
            let status = if self.truncated_at_end
                || self.budget_cap.is_some_and(|cap| cap < self.items.len())
            {
                RankedSourceStatus::BudgetStopped
            } else {
                RankedSourceStatus::Exhausted
            };
            return Ok(RankedSourceBatch {
                items: Vec::new(),
                status,
            });
        }
        let end = self.cursor.saturating_add(max_items.max(1)).min(hard_end);
        let items = self.items[self.cursor..end].to_vec();
        self.cursor = end;
        let status = if self.cursor >= self.items.len() {
            if self.truncated_at_end {
                RankedSourceStatus::BudgetStopped
            } else {
                RankedSourceStatus::Exhausted
            }
        } else if self.budget_cap.is_some_and(|cap| self.cursor >= cap) {
            RankedSourceStatus::BudgetStopped
        } else {
            RankedSourceStatus::MoreAvailable
        };
        Ok(RankedSourceBatch { items, status })
    }
}

/// Execution controls for [`fuse_adaptive`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct AdaptiveFusionOptions {
    pub limit: usize,
    pub offset: usize,
    pub batch_size: usize,
    pub max_vector_depth: usize,
    pub max_text_depth: usize,
}

impl AdaptiveFusionOptions {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            offset: 0,
            batch_size: 32,
            max_vector_depth: 1_024,
            max_text_depth: 1_024,
        }
    }

    pub fn with_offset(mut self, offset: usize) -> Self {
        self.offset = offset;
        self
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub fn with_max_depths(mut self, max_vector_depth: usize, max_text_depth: usize) -> Self {
        self.max_vector_depth = max_vector_depth;
        self.max_text_depth = max_text_depth;
        self
    }
}

/// Completeness and termination status of [`fuse_adaptive`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AdaptiveFusionStatus {
    /// Early termination certified by valid exact upper/lower bounds on both
    /// weighted sources.
    CertifiedEarlyStop,
    /// Both required sources were completely exhausted (or declared truncation
    /// windows completed) with exact ranking.
    ExhaustedComplete,
    /// Executed over at least one approximate source (e.g., DiskANN frontier);
    /// never claims exact completeness.
    ApproximateUnbounded,
    /// Stopped because a source or depth budget was reached before certifying
    /// completeness. Never misreported as complete.
    BudgetLimited,
}

/// Per-leg depth and bound diagnostics for [`fuse_adaptive`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AdaptiveFusionStats {
    pub vector_depth_pulled: usize,
    pub text_depth_pulled: usize,
    pub rounds: usize,
    pub early_terminated: bool,
    pub certified_complete: bool,
    pub vector_source_exact: bool,
    pub text_source_exact: bool,
    pub unseen_upper_bound: f64,
    pub kth_lower_bound: f64,
}

/// Output of adaptive hybrid fusion (#2966).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AdaptiveFusionOutput {
    pub hits: Vec<SearchScoredCandidate>,
    pub status: AdaptiveFusionStatus,
    pub semantics: HybridFusionSemantics,
    pub stats: AdaptiveFusionStats,
}

#[derive(Debug, Clone, Default)]
struct PartialCandidate {
    vector_score: f64,
    text_score: f64,
    vector_rank: Option<usize>,
    text_rank: Option<usize>,
}

fn rrf_component(rank: Option<usize>, rrf_k: f64) -> f64 {
    rank.map_or(0.0, |r| 1.0 / (rrf_k + r as f64))
}

fn candidate_bounds(
    entry: &PartialCandidate,
    weights: SearchFusionWeights,
    rrf_k: f64,
    max_next_v: f64,
    max_next_t: f64,
) -> (f64, f64) {
    let v_rrf = rrf_component(entry.vector_rank, rrf_k);
    let t_rrf = rrf_component(entry.text_rank, rrf_k);
    let v_lo = if weights.vector_weight > 0.0 {
        v_rrf * weights.vector_weight
    } else {
        0.0
    };
    let t_lo = if weights.text_weight > 0.0 {
        t_rrf * weights.text_weight
    } else {
        0.0
    };
    let v_hi = if entry.vector_rank.is_some() {
        v_lo
    } else {
        max_next_v
    };
    let t_hi = if entry.text_rank.is_some() {
        t_lo
    } else {
        max_next_t
    };
    (v_lo + t_lo, v_hi + t_hi)
}

fn materialize_scored_candidate(
    id: String,
    entry: &PartialCandidate,
    weights: SearchFusionWeights,
    rrf_k: f64,
) -> SearchScoredCandidate {
    let vector_rrf_score = rrf_component(entry.vector_rank, rrf_k);
    let text_rrf_score = rrf_component(entry.text_rank, rrf_k);
    let rrf_score = vector_rrf_score * weights.vector_weight + text_rrf_score * weights.text_weight;
    SearchScoredCandidate {
        id,
        score: rrf_score,
        vector_score: entry.vector_score,
        text_score: entry.text_score,
        rrf_score,
        vector_rrf_score,
        text_rrf_score,
        vector_rank: entry.vector_rank,
        text_rank: entry.text_rank,
    }
}

/// Executes adaptive two-list hybrid fusion under explicit [`HybridFusionSemantics`].
pub fn fuse_adaptive(
    vector_source: &mut impl RankedFusionSource,
    text_source: &mut impl RankedFusionSource,
    semantics: HybridFusionSemantics,
    options: AdaptiveFusionOptions,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<AdaptiveFusionOutput> {
    if let Some(task) = task_context {
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
    }
    let batch_size = options.batch_size.max(1);
    let target_k = options.offset.saturating_add(options.limit);
    let vector_exact = vector_source.is_exact_ordered();
    let text_exact = text_source.is_exact_ordered();

    match semantics {
        HybridFusionSemantics::TruncatedWeightedRrf {
            weights,
            rrf_k,
            vector_rank_window,
            text_rank_window,
        } => {
            validate_rrf_params(weights, rrf_k)?;
            fuse_truncated_window(
                vector_source,
                text_source,
                TruncatedFusionArgs {
                    semantics,
                    weights,
                    rrf_k,
                    v_window: vector_rank_window,
                    t_window: text_rank_window,
                    options,
                },
                task_context,
            )
        }
        HybridFusionSemantics::HardLexicalMatch { weights, rrf_k } => {
            validate_rrf_params(weights, rrf_k)?;
            fuse_hard_lexical(
                vector_source,
                text_source,
                semantics,
                weights,
                rrf_k,
                options,
                task_context,
            )
        }
        HybridFusionSemantics::VectorRerankByText {
            vector_cutoff,
            weights,
            rrf_k,
        } => {
            validate_rrf_params(weights, rrf_k)?;
            fuse_vector_rerank(
                vector_source,
                text_source,
                VectorRerankArgs {
                    semantics,
                    vector_cutoff,
                    weights,
                    rrf_k,
                    options,
                },
                task_context,
            )
        }
        HybridFusionSemantics::CompleteWeightedRrf {
            weights,
            rrf_k,
            require_exact_exposed_scores,
        } => {
            validate_rrf_params(weights, rrf_k)?;
            if target_k == 0 || (weights.vector_weight <= 0.0 && weights.text_weight <= 0.0) {
                return Ok(AdaptiveFusionOutput {
                    hits: Vec::new(),
                    status: AdaptiveFusionStatus::ExhaustedComplete,
                    semantics,
                    stats: AdaptiveFusionStats {
                        vector_depth_pulled: 0,
                        text_depth_pulled: 0,
                        rounds: 0,
                        early_terminated: true,
                        certified_complete: true,
                        vector_source_exact: vector_exact,
                        text_source_exact: text_exact,
                        unseen_upper_bound: 0.0,
                        kth_lower_bound: 0.0,
                    },
                });
            }

            let v_active = weights.vector_weight > 0.0;
            let t_active = weights.text_weight > 0.0;
            // Certified early termination requires EVERY active positive-weight
            // source to be exact-ordered. An ordinary ANN frontier NEVER certifies!
            let can_certify_bounds = (!v_active || vector_exact) && (!t_active || text_exact);

            let mut entries: BTreeMap<String, PartialCandidate> = BTreeMap::new();
            let mut v_pulled = 0usize;
            let mut t_pulled = 0usize;
            let mut v_seen = BTreeSet::new();
            let mut t_seen = BTreeSet::new();
            let mut v_status = if v_active {
                RankedSourceStatus::MoreAvailable
            } else {
                RankedSourceStatus::Exhausted
            };
            let mut t_status = if t_active {
                RankedSourceStatus::MoreAvailable
            } else {
                RankedSourceStatus::Exhausted
            };
            let mut rounds = 0usize;
            let mut early_terminated = false;
            let mut both_seen_count = 0usize;
            let mut unseen_upper_bound;
            let mut kth_lower_bound = 0.0f64;
            let eps = 4.0 * f64::EPSILON * (weights.vector_weight + weights.text_weight).max(1.0);

            loop {
                if let Some(task) = task_context {
                    task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
                }
                let v_done = v_status != RankedSourceStatus::MoreAvailable
                    || v_pulled >= options.max_vector_depth;
                let t_done = t_status != RankedSourceStatus::MoreAvailable
                    || t_pulled >= options.max_text_depth;

                let max_next_v = if !v_active || v_status == RankedSourceStatus::Exhausted {
                    0.0
                } else {
                    weights.vector_weight / (rrf_k + (v_pulled + 1) as f64)
                };
                let max_next_t = if !t_active || t_status == RankedSourceStatus::Exhausted {
                    0.0
                } else {
                    weights.text_weight / (rrf_k + (t_pulled + 1) as f64)
                };
                unseen_upper_bound = max_next_v + max_next_t;

                // Fast O(1) feasibility gate: when exact exposed scores are
                // required and both active legs still have unseen items, at
                // least `target_k` candidates must already be present in both
                // legs before certified early termination is possible.
                let both_active_open = v_active
                    && t_active
                    && v_status != RankedSourceStatus::Exhausted
                    && t_status != RankedSourceStatus::Exhausted;
                let can_possibly_stop = !require_exact_exposed_scores
                    || !both_active_open
                    || both_seen_count >= target_k;

                // Evaluate certified stopping condition when bounds are valid.
                if can_certify_bounds
                    && can_possibly_stop
                    && (!v_done || !t_done)
                    && entries.len() >= target_k
                {
                    let mut ranked: Vec<(&str, f64, f64, bool)> = entries
                        .iter()
                        .map(|(id, cand)| {
                            let (lo, hi) =
                                candidate_bounds(cand, weights, rrf_k, max_next_v, max_next_t);
                            let exact_score_known = (!v_active
                                || v_status == RankedSourceStatus::Exhausted
                                || cand.vector_rank.is_some())
                                && (!t_active
                                    || t_status == RankedSourceStatus::Exhausted
                                    || cand.text_rank.is_some());
                            (id.as_str(), lo, hi, exact_score_known)
                        })
                        .collect();
                    ranked.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(b.0)));
                    let (kth_id, kth_lo, _, _) = ranked[target_k - 1];
                    kth_lower_bound = kth_lo;

                    let unseen_cannot_enter = unseen_upper_bound + eps < kth_lo;
                    let outside_cannot_enter = ranked[target_k..].iter().all(|(id, _, hi, _)| {
                        *hi + eps < kth_lo || (*hi + eps <= kth_lo && *id > kth_id)
                    });
                    let top_k_certified = if require_exact_exposed_scores {
                        ranked[..target_k]
                            .iter()
                            .all(|(_, _, _, exact_known)| *exact_known)
                    } else {
                        // Relative order among top-k must be completely separated.
                        ranked[..target_k].windows(2).all(|pair| {
                            let (a_id, a_lo, _, _) = pair[0];
                            let (b_id, _, b_hi, _) = pair[1];
                            a_lo > b_hi + eps || (a_lo + eps >= b_hi && a_id < b_id)
                        })
                    };

                    if unseen_cannot_enter && outside_cannot_enter && top_k_certified {
                        early_terminated = true;
                        break;
                    }
                }

                if v_done && t_done {
                    break;
                }

                rounds = rounds.saturating_add(1);

                // Choose which leg(s) to advance:
                // - On the first round, seed both active legs in parallel depth.
                // - Thereafter, advance whichever non-done active leg has the
                //   higher marginal upper bound (tightening both unseen &
                //   partially-scored candidate bounds fastest).
                let pull_v = !v_done && (rounds == 1 || t_done || max_next_v >= max_next_t);
                let pull_t = !t_done && (rounds == 1 || v_done || max_next_t >= max_next_v);

                if pull_v {
                    let room = options.max_vector_depth.saturating_sub(v_pulled);
                    let batch = vector_source.pull_batch(batch_size.min(room), task_context)?;
                    v_status = batch.status;
                    for item in batch.items {
                        if v_seen.insert(item.id.clone()) {
                            v_pulled = v_pulled.saturating_add(1);
                            let entry = entries.entry(item.id).or_default();
                            let had_text = entry.text_rank.is_some();
                            entry.vector_score = item.raw_score;
                            entry.vector_rank = Some(v_pulled);
                            if had_text {
                                both_seen_count = both_seen_count.saturating_add(1);
                            }
                        }
                    }
                }
                if pull_t {
                    let room = options.max_text_depth.saturating_sub(t_pulled);
                    let batch = text_source.pull_batch(batch_size.min(room), task_context)?;
                    t_status = batch.status;
                    for item in batch.items {
                        if t_seen.insert(item.id.clone()) {
                            t_pulled = t_pulled.saturating_add(1);
                            let entry = entries.entry(item.id).or_default();
                            let had_vec = entry.vector_rank.is_some();
                            entry.text_score = item.raw_score;
                            entry.text_rank = Some(t_pulled);
                            if had_vec {
                                both_seen_count = both_seen_count.saturating_add(1);
                            }
                        }
                    }
                }
            }

            let mut hits: Vec<SearchScoredCandidate> = entries
                .into_iter()
                .map(|(id, cand)| materialize_scored_candidate(id, &cand, weights, rrf_k))
                .filter(|c| c.score > 0.0)
                .collect();
            hits.sort_unstable_by(|left, right| {
                right
                    .score
                    .total_cmp(&left.score)
                    .then_with(|| left.id.cmp(&right.id))
            });
            if hits.len() >= target_k && target_k > 0 {
                kth_lower_bound = hits[target_k - 1].score;
            }
            let page: Vec<SearchScoredCandidate> = hits
                .into_iter()
                .skip(options.offset)
                .take(options.limit)
                .collect();

            let hit_budget = (v_active
                && (v_status == RankedSourceStatus::BudgetStopped
                    || (v_status == RankedSourceStatus::MoreAvailable
                        && v_pulled >= options.max_vector_depth)))
                || (t_active
                    && (t_status == RankedSourceStatus::BudgetStopped
                        || (t_status == RankedSourceStatus::MoreAvailable
                            && t_pulled >= options.max_text_depth)));
            let both_exhausted = (!v_active || v_status == RankedSourceStatus::Exhausted)
                && (!t_active || t_status == RankedSourceStatus::Exhausted);

            let (status, certified_complete) = if early_terminated && can_certify_bounds {
                (AdaptiveFusionStatus::CertifiedEarlyStop, true)
            } else if both_exhausted && can_certify_bounds {
                (AdaptiveFusionStatus::ExhaustedComplete, true)
            } else if hit_budget {
                (AdaptiveFusionStatus::BudgetLimited, false)
            } else {
                (AdaptiveFusionStatus::ApproximateUnbounded, false)
            };

            Ok(AdaptiveFusionOutput {
                hits: page,
                status,
                semantics,
                stats: AdaptiveFusionStats {
                    vector_depth_pulled: v_pulled,
                    text_depth_pulled: t_pulled,
                    rounds,
                    early_terminated,
                    certified_complete,
                    vector_source_exact: vector_exact,
                    text_source_exact: text_exact,
                    unseen_upper_bound,
                    kth_lower_bound,
                },
            })
        }
    }
}

fn validate_rrf_params(weights: SearchFusionWeights, rrf_k: f64) -> Result<()> {
    if !rrf_k.is_finite() || rrf_k <= 0.0 {
        return Err(HawDBError::Semantic(
            "RRF constant k must be finite and positive".into(),
        ));
    }
    if !weights.vector_weight.is_finite()
        || !weights.text_weight.is_finite()
        || weights.vector_weight < 0.0
        || weights.text_weight < 0.0
    {
        return Err(HawDBError::Semantic(
            "fusion weights must be finite and non-negative".into(),
        ));
    }
    Ok(())
}

struct TruncatedFusionArgs {
    semantics: HybridFusionSemantics,
    weights: SearchFusionWeights,
    rrf_k: f64,
    v_window: usize,
    t_window: usize,
    options: AdaptiveFusionOptions,
}

fn fuse_truncated_window(
    vector_source: &mut impl RankedFusionSource,
    text_source: &mut impl RankedFusionSource,
    args: TruncatedFusionArgs,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<AdaptiveFusionOutput> {
    let TruncatedFusionArgs {
        semantics,
        weights,
        rrf_k,
        v_window,
        t_window,
        options,
    } = args;
    let mut entries: BTreeMap<String, PartialCandidate> = BTreeMap::new();
    let v_needed = weights.vector_weight > 0.0 && v_window > 0;
    let t_needed = weights.text_weight > 0.0 && t_window > 0;
    let (v_pulled, v_status) = if v_needed {
        drain_up_to(
            vector_source,
            v_window.min(options.max_vector_depth),
            options.batch_size,
            task_context,
            |rank, item| {
                let entry = entries.entry(item.id).or_default();
                entry.vector_score = item.raw_score;
                entry.vector_rank = Some(rank);
            },
        )?
    } else {
        (0, RankedSourceStatus::Exhausted)
    };
    let (t_pulled, t_status) = if t_needed {
        drain_up_to(
            text_source,
            t_window.min(options.max_text_depth),
            options.batch_size,
            task_context,
            |rank, item| {
                let entry = entries.entry(item.id).or_default();
                entry.text_score = item.raw_score;
                entry.text_rank = Some(rank);
            },
        )?
    } else {
        (0, RankedSourceStatus::Exhausted)
    };
    let mut hits: Vec<SearchScoredCandidate> = entries
        .into_iter()
        .map(|(id, cand)| materialize_scored_candidate(id, &cand, weights, rrf_k))
        .filter(|c| c.score > 0.0)
        .collect();
    hits.sort_unstable_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    let page = hits
        .into_iter()
        .skip(options.offset)
        .take(options.limit)
        .collect();
    let v_incomplete = v_needed
        && (v_status == RankedSourceStatus::BudgetStopped
            || (v_pulled < v_window && v_status == RankedSourceStatus::MoreAvailable));
    let t_incomplete = t_needed
        && (t_status == RankedSourceStatus::BudgetStopped
            || (t_pulled < t_window && t_status == RankedSourceStatus::MoreAvailable));
    let budget_limited = v_incomplete || t_incomplete;
    let exact = (!v_needed || vector_source.is_exact_ordered())
        && (!t_needed || text_source.is_exact_ordered());
    let status = if budget_limited {
        AdaptiveFusionStatus::BudgetLimited
    } else if exact {
        AdaptiveFusionStatus::ExhaustedComplete
    } else {
        AdaptiveFusionStatus::ApproximateUnbounded
    };
    Ok(AdaptiveFusionOutput {
        hits: page,
        status,
        semantics,
        stats: AdaptiveFusionStats {
            vector_depth_pulled: v_pulled,
            text_depth_pulled: t_pulled,
            rounds: 1,
            early_terminated: false,
            certified_complete: exact && !budget_limited,
            vector_source_exact: vector_source.is_exact_ordered(),
            text_source_exact: text_source.is_exact_ordered(),
            unseen_upper_bound: 0.0,
            kth_lower_bound: 0.0,
        },
    })
}

fn fuse_hard_lexical(
    vector_source: &mut impl RankedFusionSource,
    text_source: &mut impl RankedFusionSource,
    semantics: HybridFusionSemantics,
    weights: SearchFusionWeights,
    rrf_k: f64,
    options: AdaptiveFusionOptions,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<AdaptiveFusionOutput> {
    let mut entries: BTreeMap<String, PartialCandidate> = BTreeMap::new();
    let (t_pulled, t_status) = drain_up_to(
        text_source,
        options.max_text_depth,
        options.batch_size,
        task_context,
        |rank, item| {
            let entry = entries.entry(item.id).or_default();
            entry.text_score = item.raw_score;
            entry.text_rank = Some(rank);
        },
    )?;
    let (v_pulled, v_status) = if entries.is_empty() || weights.vector_weight <= 0.0 {
        (0, RankedSourceStatus::Exhausted)
    } else {
        drain_up_to(
            vector_source,
            options.max_vector_depth,
            options.batch_size,
            task_context,
            |rank, item| {
                if let Some(entry) = entries.get_mut(&item.id) {
                    entry.vector_score = item.raw_score;
                    entry.vector_rank = Some(rank);
                }
            },
        )?
    };
    let mut hits: Vec<SearchScoredCandidate> = entries
        .into_iter()
        .map(|(id, cand)| materialize_scored_candidate(id, &cand, weights, rrf_k))
        .filter(|c| c.score > 0.0)
        .collect();
    hits.sort_unstable_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    let page = hits
        .into_iter()
        .skip(options.offset)
        .take(options.limit)
        .collect();
    let budget_limited = t_status != RankedSourceStatus::Exhausted
        || (weights.vector_weight > 0.0 && v_status != RankedSourceStatus::Exhausted);
    let exact = text_source.is_exact_ordered()
        && (weights.vector_weight <= 0.0 || vector_source.is_exact_ordered());
    let status = if budget_limited {
        AdaptiveFusionStatus::BudgetLimited
    } else if exact {
        AdaptiveFusionStatus::ExhaustedComplete
    } else {
        AdaptiveFusionStatus::ApproximateUnbounded
    };
    Ok(AdaptiveFusionOutput {
        hits: page,
        status,
        semantics,
        stats: AdaptiveFusionStats {
            vector_depth_pulled: v_pulled,
            text_depth_pulled: t_pulled,
            rounds: 1,
            early_terminated: false,
            certified_complete: exact && !budget_limited,
            vector_source_exact: vector_source.is_exact_ordered(),
            text_source_exact: text_source.is_exact_ordered(),
            unseen_upper_bound: 0.0,
            kth_lower_bound: 0.0,
        },
    })
}

struct VectorRerankArgs {
    semantics: HybridFusionSemantics,
    vector_cutoff: usize,
    weights: SearchFusionWeights,
    rrf_k: f64,
    options: AdaptiveFusionOptions,
}

fn fuse_vector_rerank(
    vector_source: &mut impl RankedFusionSource,
    text_source: &mut impl RankedFusionSource,
    args: VectorRerankArgs,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<AdaptiveFusionOutput> {
    let VectorRerankArgs {
        semantics,
        vector_cutoff,
        weights,
        rrf_k,
        options,
    } = args;
    let mut entries: BTreeMap<String, PartialCandidate> = BTreeMap::new();
    let (v_pulled, v_status) = if vector_cutoff > 0 {
        drain_up_to(
            vector_source,
            vector_cutoff.min(options.max_vector_depth),
            options.batch_size,
            task_context,
            |rank, item| {
                let entry = entries.entry(item.id).or_default();
                entry.vector_score = item.raw_score;
                entry.vector_rank = Some(rank);
            },
        )?
    } else {
        (0, RankedSourceStatus::Exhausted)
    };
    let (t_pulled, t_status) = if entries.is_empty() || weights.text_weight <= 0.0 {
        (0, RankedSourceStatus::Exhausted)
    } else {
        drain_up_to(
            text_source,
            options.max_text_depth,
            options.batch_size,
            task_context,
            |rank, item| {
                if let Some(entry) = entries.get_mut(&item.id) {
                    entry.text_score = item.raw_score;
                    entry.text_rank = Some(rank);
                }
            },
        )?
    };
    let mut hits: Vec<SearchScoredCandidate> = entries
        .into_iter()
        .map(|(id, cand)| materialize_scored_candidate(id, &cand, weights, rrf_k))
        .filter(|c| c.score > 0.0)
        .collect();
    hits.sort_unstable_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    let page = hits
        .into_iter()
        .skip(options.offset)
        .take(options.limit)
        .collect();
    let v_incomplete = vector_cutoff > 0
        && (v_status == RankedSourceStatus::BudgetStopped
            || (v_pulled < vector_cutoff && v_status == RankedSourceStatus::MoreAvailable));
    let budget_limited =
        v_incomplete || (weights.text_weight > 0.0 && t_status != RankedSourceStatus::Exhausted);
    let exact = (vector_cutoff == 0 || vector_source.is_exact_ordered())
        && (weights.text_weight <= 0.0 || text_source.is_exact_ordered());
    let status = if budget_limited {
        AdaptiveFusionStatus::BudgetLimited
    } else if exact {
        AdaptiveFusionStatus::ExhaustedComplete
    } else {
        AdaptiveFusionStatus::ApproximateUnbounded
    };
    Ok(AdaptiveFusionOutput {
        hits: page,
        status,
        semantics,
        stats: AdaptiveFusionStats {
            vector_depth_pulled: v_pulled,
            text_depth_pulled: t_pulled,
            rounds: 1,
            early_terminated: false,
            certified_complete: exact && !budget_limited,
            vector_source_exact: vector_source.is_exact_ordered(),
            text_source_exact: text_source.is_exact_ordered(),
            unseen_upper_bound: 0.0,
            kth_lower_bound: 0.0,
        },
    })
}

fn drain_up_to(
    source: &mut impl RankedFusionSource,
    max_items: usize,
    batch_size: usize,
    task_context: Option<&RuntimeTaskContext>,
    mut on_item: impl FnMut(usize, RankedFusionItem),
) -> Result<(usize, RankedSourceStatus)> {
    if max_items == 0 {
        return Ok((0, RankedSourceStatus::MoreAvailable));
    }
    let mut seen = BTreeSet::new();
    let mut pulled = 0usize;
    let mut status = RankedSourceStatus::Exhausted;
    while pulled < max_items {
        let want = batch_size.max(1).min(max_items - pulled);
        let batch = source.pull_batch(want, task_context)?;
        status = batch.status;
        for item in batch.items {
            if seen.insert(item.id.clone()) {
                pulled = pulled.saturating_add(1);
                on_item(pulled, item);
            }
        }
        if status != RankedSourceStatus::MoreAvailable {
            break;
        }
    }
    Ok((pulled, status))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exhaustive_rrf_oracle(
        vec_list: &[RankedFusionItem],
        txt_list: &[RankedFusionItem],
        weights: SearchFusionWeights,
        rrf_k: f64,
        offset: usize,
        limit: usize,
    ) -> Vec<SearchScoredCandidate> {
        let mut map: BTreeMap<String, PartialCandidate> = BTreeMap::new();
        for (i, item) in vec_list.iter().enumerate() {
            let e = map.entry(item.id.clone()).or_default();
            e.vector_score = item.raw_score;
            e.vector_rank = Some(i + 1);
        }
        for (i, item) in txt_list.iter().enumerate() {
            let e = map.entry(item.id.clone()).or_default();
            e.text_score = item.raw_score;
            e.text_rank = Some(i + 1);
        }
        let mut out: Vec<SearchScoredCandidate> = map
            .into_iter()
            .map(|(id, cand)| materialize_scored_candidate(id, &cand, weights, rrf_k))
            .filter(|c| c.score > 0.0)
            .collect();
        out.sort_unstable_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
        out.into_iter().skip(offset).take(limit).collect()
    }

    #[test]
    fn complete_rrf_matches_oracle_across_overlapping_disjoint_tied_zero_weight_empty_and_deep_winners(
    ) {
        let weights = SearchFusionWeights {
            vector_weight: 0.7,
            text_weight: 0.3,
        };
        let k = 10;

        // 1. Overlapping lists (2,000 docs each) — MUST certify early stop far before draining 2,000!
        let vec_overlap: Vec<RankedFusionItem> = (0..2_000)
            .map(|i| RankedFusionItem::new(format!("doc_{i:04}"), 1.0 - (i as f64) * 1e-4))
            .collect();
        let txt_overlap: Vec<RankedFusionItem> = (0..2_000)
            .map(|i| RankedFusionItem::new(format!("doc_{i:04}"), 20.0 - (i as f64) * 1e-3))
            .collect();
        let expected = exhaustive_rrf_oracle(&vec_overlap, &txt_overlap, weights, 60.0, 0, k);
        let mut vs = VecRankedFusionSource::exact(vec_overlap);
        let mut ts = VecRankedFusionSource::exact(txt_overlap);
        let out = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::complete_rrf(weights),
            AdaptiveFusionOptions::new(k).with_batch_size(16),
            None,
        )
        .unwrap();
        assert_eq!(out.status, AdaptiveFusionStatus::CertifiedEarlyStop);
        assert!(out.stats.certified_complete);
        assert!(out.stats.early_terminated);
        assert!(
            out.stats.vector_depth_pulled < 200 && out.stats.text_depth_pulled < 200,
            "expected certified early stop well under 200 depth, got v={} t={}",
            out.stats.vector_depth_pulled,
            out.stats.text_depth_pulled
        );
        assert_eq!(out.hits, expected);

        // 2. Deep cross-list winner (ranks #45 in vector and #45 in text -> beats rank #1 single-list doc!)
        let mut vec_deep: Vec<RankedFusionItem> = (0..500)
            .map(|i| RankedFusionItem::new(format!("v_{i:04}"), 1.0 - i as f64 * 1e-4))
            .collect();
        let mut txt_deep: Vec<RankedFusionItem> = (0..500)
            .map(|i| RankedFusionItem::new(format!("t_{i:04}"), 10.0 - i as f64 * 1e-3))
            .collect();
        vec_deep[44].id = "deep_winner".to_string();
        txt_deep[44].id = "deep_winner".to_string();
        let eq_w = SearchFusionWeights {
            vector_weight: 1.0,
            text_weight: 1.0,
        };
        let expected_deep = exhaustive_rrf_oracle(&vec_deep, &txt_deep, eq_w, 60.0, 0, 5);
        assert_eq!(expected_deep[0].id, "deep_winner");
        let mut vs = VecRankedFusionSource::exact(vec_deep);
        let mut ts = VecRankedFusionSource::exact(txt_deep);
        let out_deep = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::complete_rrf(eq_w),
            AdaptiveFusionOptions::new(5).with_batch_size(16),
            None,
        )
        .unwrap();
        assert_eq!(out_deep.hits, expected_deep);
        assert_eq!(out_deep.hits[0].id, "deep_winner");

        // 3. Disjoint lists (no overlap) — must NOT prematurely stop with wrong exposed scores!
        let vec_disjoint: Vec<RankedFusionItem> = (0..60)
            .map(|i| RankedFusionItem::new(format!("only_v_{i:03}"), 1.0))
            .collect();
        let txt_disjoint: Vec<RankedFusionItem> = (0..60)
            .map(|i| RankedFusionItem::new(format!("only_t_{i:03}"), 1.0))
            .collect();
        let expected_disjoint =
            exhaustive_rrf_oracle(&vec_disjoint, &txt_disjoint, eq_w, 60.0, 0, k);
        let mut vs = VecRankedFusionSource::exact(vec_disjoint);
        let mut ts = VecRankedFusionSource::exact(txt_disjoint);
        let out_disjoint = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::complete_rrf(eq_w),
            AdaptiveFusionOptions::new(k).with_batch_size(16),
            None,
        )
        .unwrap();
        assert_eq!(out_disjoint.hits, expected_disjoint);
        assert!(out_disjoint.stats.certified_complete);

        // 4. Ties (identical RRF scores from mirrored ranks) -> deterministic ID order!
        let vec_ties = vec![
            RankedFusionItem::new("b_doc", 0.9),
            RankedFusionItem::new("a_doc", 0.8),
        ];
        let txt_ties = vec![
            RankedFusionItem::new("a_doc", 5.0),
            RankedFusionItem::new("b_doc", 4.0),
        ];
        let expected_ties = exhaustive_rrf_oracle(&vec_ties, &txt_ties, eq_w, 60.0, 0, 2);
        assert_eq!(expected_ties[0].id, "a_doc");
        let mut vs = VecRankedFusionSource::exact(vec_ties);
        let mut ts = VecRankedFusionSource::exact(txt_ties);
        let out_ties = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::complete_rrf(eq_w),
            AdaptiveFusionOptions::new(2),
            None,
        )
        .unwrap();
        assert_eq!(out_ties.hits, expected_ties);

        // 5. Zero-weight leg is never pulled and matches oracle!
        let zero_text = SearchFusionWeights {
            vector_weight: 1.0,
            text_weight: 0.0,
        };
        let vec_only: Vec<RankedFusionItem> = (0..100)
            .map(|i| RankedFusionItem::new(format!("doc_{i:03}"), 1.0 - i as f64 * 1e-3))
            .collect();
        let txt_ignored: Vec<RankedFusionItem> = (0..100)
            .map(|i| RankedFusionItem::new(format!("other_{i:03}"), 10.0))
            .collect();
        let expected_zero = exhaustive_rrf_oracle(&vec_only, &txt_ignored, zero_text, 60.0, 0, 5);
        let mut vs = VecRankedFusionSource::exact(vec_only);
        let mut ts = VecRankedFusionSource::exact(txt_ignored);
        let out_zero = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::complete_rrf(zero_text),
            AdaptiveFusionOptions::new(5).with_batch_size(8),
            None,
        )
        .unwrap();
        assert_eq!(out_zero.hits, expected_zero);
        assert_eq!(out_zero.stats.text_depth_pulled, 0);
        assert!(out_zero.stats.certified_complete);

        // 6. Empty lists
        let mut vs = VecRankedFusionSource::exact(Vec::new());
        let mut ts = VecRankedFusionSource::exact(Vec::new());
        let out_empty = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::complete_rrf(eq_w),
            AdaptiveFusionOptions::new(10),
            None,
        )
        .unwrap();
        assert!(out_empty.hits.is_empty());
        assert_eq!(out_empty.status, AdaptiveFusionStatus::ExhaustedComplete);
    }

    #[test]
    fn approximate_source_never_certifies_and_budget_limit_or_cancel_never_claims_complete() {
        let weights = SearchFusionWeights::default();
        let items: Vec<RankedFusionItem> = (0..200)
            .map(|i| RankedFusionItem::new(format!("doc_{i:04}"), 1.0 - i as f64 * 1e-3))
            .collect();

        // 1. Approximate ANN source MUST NOT trigger CertifiedEarlyStop or certified_complete!
        let mut vs = VecRankedFusionSource::approximate(items.clone());
        let mut ts = VecRankedFusionSource::exact(items.clone());
        let out_ann = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::complete_rrf(weights),
            AdaptiveFusionOptions::new(10).with_batch_size(16),
            None,
        )
        .unwrap();
        assert!(!out_ann.stats.certified_complete);
        assert!(!out_ann.stats.early_terminated);
        assert_eq!(out_ann.status, AdaptiveFusionStatus::ApproximateUnbounded);

        // 2. Budget-limited exact source MUST report BudgetLimited (never ExhaustedComplete)!
        let mut vs = VecRankedFusionSource::exact(items.clone()).with_budget_cap(20);
        let mut ts = VecRankedFusionSource::exact(
            (0..200)
                .map(|i| RankedFusionItem::new(format!("other_{i:04}"), 1.0))
                .collect(),
        );
        let out_budget = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::complete_rrf(weights),
            AdaptiveFusionOptions::new(10).with_batch_size(16),
            None,
        )
        .unwrap();
        assert_eq!(out_budget.status, AdaptiveFusionStatus::BudgetLimited);
        assert!(!out_budget.stats.certified_complete);

        // 3. Cancellation returns typed RuntimeTaskStopped!
        let task = RuntimeTaskContext::default();
        task.cancellation().cancel();
        let mut vs = VecRankedFusionSource::exact(items.clone());
        let mut ts = VecRankedFusionSource::exact(items);
        let err = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::complete_rrf(weights),
            AdaptiveFusionOptions::new(10),
            Some(&task),
        )
        .unwrap_err();
        assert!(matches!(err, HawDBError::RuntimeTaskStopped(_)));
    }

    #[test]
    fn truncated_rrf_and_rerank_report_budget_limited_when_runtime_depth_caps_declared_window_or_is_zero(
    ) {
        let eq_weights = SearchFusionWeights {
            vector_weight: 0.5,
            text_weight: 0.5,
        };
        let vec_items = vec![
            RankedFusionItem::new("a", 0.9),
            RankedFusionItem::new("b", 0.8),
        ];
        let txt_items = vec![RankedFusionItem::new("b", 5.0)];

        // 1. Declared windows (2, 1) with sufficient runtime depths (2, 1): "b" wins and certifies.
        let mut vs = VecRankedFusionSource::exact(vec_items.clone());
        let mut ts = VecRankedFusionSource::exact(txt_items.clone());
        let declared = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::truncated_rrf(eq_weights, 2, 1),
            AdaptiveFusionOptions::new(1).with_max_depths(2, 1),
            None,
        )
        .unwrap();
        assert_eq!(declared.hits[0].id, "b");
        assert_eq!(declared.status, AdaptiveFusionStatus::ExhaustedComplete);
        assert!(declared.stats.certified_complete);

        // 2. Same declared windows (2, 1), but runtime depths (1, 1) cap vector rank 2:
        //    MUST report BudgetLimited and NEVER certify completeness!
        let mut vs = VecRankedFusionSource::exact(vec_items.clone());
        let mut ts = VecRankedFusionSource::exact(txt_items.clone());
        let capped = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::truncated_rrf(eq_weights, 2, 1),
            AdaptiveFusionOptions::new(1).with_max_depths(1, 1),
            None,
        )
        .unwrap();
        assert_eq!(capped.status, AdaptiveFusionStatus::BudgetLimited);
        assert!(!capped.stats.certified_complete);
        assert_eq!(capped.stats.vector_depth_pulled, 1);

        // 3. Zero runtime depth on a non-zero declared window MUST report BudgetLimited
        //    (never ExhaustedComplete via drain_up_to default status).
        let mut vs = VecRankedFusionSource::exact(vec_items.clone());
        let mut ts = VecRankedFusionSource::exact(txt_items.clone());
        let zero_depth = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::truncated_rrf(eq_weights, 2, 1),
            AdaptiveFusionOptions::new(1).with_max_depths(0, 1),
            None,
        )
        .unwrap();
        assert_eq!(zero_depth.status, AdaptiveFusionStatus::BudgetLimited);
        assert!(!zero_depth.stats.certified_complete);
        assert_eq!(zero_depth.stats.vector_depth_pulled, 0);

        // 4. Zero runtime depth on HardLexicalMatch and VectorRerankByText also reports BudgetLimited.
        let mut vs = VecRankedFusionSource::exact(vec_items.clone());
        let mut ts = VecRankedFusionSource::exact(txt_items.clone());
        let zero_hard = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::HardLexicalMatch {
                weights: eq_weights,
                rrf_k: 60.0,
            },
            AdaptiveFusionOptions::new(1).with_max_depths(1, 0),
            None,
        )
        .unwrap();
        assert_eq!(zero_hard.status, AdaptiveFusionStatus::BudgetLimited);
        assert!(!zero_hard.stats.certified_complete);

        let mut vs = VecRankedFusionSource::exact(vec_items.clone());
        let mut ts = VecRankedFusionSource::exact(txt_items.clone());
        let capped_rerank = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::VectorRerankByText {
                vector_cutoff: 2,
                weights: eq_weights,
                rrf_k: 60.0,
            },
            AdaptiveFusionOptions::new(1).with_max_depths(1, 1),
            None,
        )
        .unwrap();
        assert_eq!(capped_rerank.status, AdaptiveFusionStatus::BudgetLimited);
        assert!(!capped_rerank.stats.certified_complete);

        // 5. Source genuinely exhausted before declared window (1 item < window 2) with
        //    runtime depth 1 IS complete because no 2nd item exists.
        let mut vs = VecRankedFusionSource::exact(vec![RankedFusionItem::new("a", 0.9)]);
        let mut ts = VecRankedFusionSource::exact(txt_items);
        let short_source = fuse_adaptive(
            &mut vs,
            &mut ts,
            HybridFusionSemantics::truncated_rrf(eq_weights, 2, 1),
            AdaptiveFusionOptions::new(1).with_max_depths(1, 1),
            None,
        )
        .unwrap();
        assert_eq!(short_source.status, AdaptiveFusionStatus::ExhaustedComplete);
        assert!(short_source.stats.certified_complete);
    }

    #[test]
    #[ignore = "manual release benchmark comparing #2966 adaptive fusion depth & quality vs fixed windows"]
    fn bench_2966_adaptive_fusion_depth_vs_fixed_window() {
        use std::time::Instant;

        let n = 4_000usize;
        let k = 10usize;
        let weights = SearchFusionWeights {
            vector_weight: 0.65,
            text_weight: 0.35,
        };

        let vec_a: Vec<RankedFusionItem> = (0..n)
            .map(|i| RankedFusionItem::new(format!("doc_{i:05}"), 1.0 - (i as f64) * 1e-4))
            .collect();
        let txt_a: Vec<RankedFusionItem> = (0..n)
            .map(|i| {
                let id_idx = if i < 30 { (i * 7) % 30 } else { i };
                RankedFusionItem::new(format!("doc_{id_idx:05}"), 20.0 - (i as f64) * 1e-3)
            })
            .collect();

        let mut vec_b: Vec<RankedFusionItem> = (0..n)
            .map(|i| RankedFusionItem::new(format!("v_only_{i:05}"), 1.0 - (i as f64) * 1e-4))
            .collect();
        let mut txt_b: Vec<RankedFusionItem> = (0..n)
            .map(|i| RankedFusionItem::new(format!("t_only_{i:05}"), 20.0 - (i as f64) * 1e-3))
            .collect();
        for w in 0..10 {
            let pos = 45 + w;
            vec_b[pos].id = format!("cross_winner_{w:02}");
            txt_b[pos].id = format!("cross_winner_{w:02}");
        }

        for (label, vlist, tlist) in [
            ("overlapping_4k", &vec_a, &txt_a),
            ("deep_cross_4k", &vec_b, &txt_b),
        ] {
            let mut vs = VecRankedFusionSource::exact(vlist.clone());
            let mut ts = VecRankedFusionSource::exact(tlist.clone());
            let oracle = fuse_adaptive(
                &mut vs,
                &mut ts,
                HybridFusionSemantics::truncated_rrf(weights, n, n),
                AdaptiveFusionOptions::new(k).with_max_depths(n, n),
                None,
            )
            .unwrap();
            let oracle_ids: BTreeSet<String> = oracle.hits.iter().map(|h| h.id.clone()).collect();

            let mut vs = VecRankedFusionSource::exact(vlist.clone());
            let mut ts = VecRankedFusionSource::exact(tlist.clone());
            let t0 = Instant::now();
            let fixed = fuse_adaptive(
                &mut vs,
                &mut ts,
                HybridFusionSemantics::truncated_rrf(weights, k * 4, k * 4),
                AdaptiveFusionOptions::new(k),
                None,
            )
            .unwrap();
            let fixed_us = t0.elapsed().as_micros();
            let fixed_rec = fixed
                .hits
                .iter()
                .filter(|h| oracle_ids.contains(&h.id))
                .count() as f64
                / k as f64;

            let mut vs = VecRankedFusionSource::exact(vlist.clone());
            let mut ts = VecRankedFusionSource::exact(tlist.clone());
            let t0 = Instant::now();
            let adaptive = fuse_adaptive(
                &mut vs,
                &mut ts,
                HybridFusionSemantics::complete_rrf(weights),
                AdaptiveFusionOptions::new(k)
                    .with_batch_size(16)
                    .with_max_depths(n, n),
                None,
            )
            .unwrap();
            let adaptive_us = t0.elapsed().as_micros();
            let adaptive_rec = adaptive
                .hits
                .iter()
                .filter(|h| oracle_ids.contains(&h.id))
                .count() as f64
                / k as f64;

            println!(
                "BENCH_2966[{label}]: fixed_4x(v={},t={},rec={fixed_rec:.3},{fixed_us}us) vs adaptive(v={},t={},rec={adaptive_rec:.3},early={},certified={},status={:?},{adaptive_us}us) vs exhaustive(v={n},t={n})",
                fixed.stats.vector_depth_pulled,
                fixed.stats.text_depth_pulled,
                adaptive.stats.vector_depth_pulled,
                adaptive.stats.text_depth_pulled,
                adaptive.stats.early_terminated,
                adaptive.stats.certified_complete,
                adaptive.status,
            );
            assert_eq!(adaptive.hits, oracle.hits);
        }
    }
}
