// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Offline evaluation of a learned hybrid vector plan selector against HawDB's
//! analytical cost baseline under time, dataset, query-family, missing-feature,
//! and out-of-distribution drift (#2968).
//!
//! No production dependency, persisted model, or runtime default change is
//! introduced by this offline experiment.

use serde::Serialize;
use std::time::Instant;

const DEFAULT_SEED: u64 = 0x2968_E7A1_0000_0001;
const NUM_FEATURES: usize = 8;
const QUALITY_RECALL_FLOOR: f64 = 0.90;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
enum PlanKind {
    ExactPrefilter,
    FilteredDiskAnn,
    VectorFirstBatchedMembership,
}

impl PlanKind {
    const ALL: [Self; 3] = [
        Self::ExactPrefilter,
        Self::FilteredDiskAnn,
        Self::VectorFirstBatchedMembership,
    ];

    fn idx(self) -> usize {
        match self {
            Self::ExactPrefilter => 0,
            Self::FilteredDiskAnn => 1,
            Self::VectorFirstBatchedMembership => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
struct PlanOutcome {
    plan: PlanKind,
    legal: bool,
    latency_ms: f64,
    recall: f64,
    underfill: bool,
}

#[derive(Debug, Clone)]
struct TraceSample {
    time_epoch: u32,
    dataset: &'static str,
    query_family: &'static str,
    total_docs: usize,
    eligible_docs: usize,
    dimension: usize,
    top_k: usize,
    offset: usize,
    exact_requested: bool,
    raw_vectors_available: bool,
    diskann_available: bool,
    cold_cache: bool,
    /// Optional local neighborhood pass-rate observation (may be missing).
    local_pass_rate: Option<f64>,
    outcomes: [PlanOutcome; 3],
}

impl TraceSample {
    fn legal_plans(&self) -> Vec<PlanKind> {
        self.outcomes
            .iter()
            .filter(|o| {
                if !o.legal {
                    return false;
                }
                match o.plan {
                    PlanKind::ExactPrefilter => self.raw_vectors_available,
                    PlanKind::FilteredDiskAnn | PlanKind::VectorFirstBatchedMembership => {
                        !self.exact_requested && self.diskann_available
                    }
                }
            })
            .map(|o| o.plan)
            .collect()
    }

    fn outcome(&self, plan: PlanKind) -> &PlanOutcome {
        &self.outcomes[plan.idx()]
    }

    /// Fastest legal plan that satisfies quality qualification (`recall >= 0.90`
    /// and no underfill; falls back to fastest legal plan if none qualify).
    fn quality_qualified_oracle(&self) -> &PlanOutcome {
        let qualified = self
            .outcomes
            .iter()
            .filter(|o| o.legal && o.recall >= QUALITY_RECALL_FLOOR && !o.underfill)
            .min_by(|a, b| a.latency_ms.total_cmp(&b.latency_ms));
        qualified.unwrap_or_else(|| {
            self.outcomes
                .iter()
                .filter(|o| o.legal)
                .min_by(|a, b| a.latency_ms.total_cmp(&b.latency_ms))
                .expect("every trace has at least one legal plan")
        })
    }
}

/// Analytical baseline matching `#2963` + `#2967` (uses local pass rate when present).
fn analytical_select(sample: &TraceSample) -> PlanKind {
    let legal = sample.legal_plans();
    if legal.len() == 1 {
        return legal[0];
    }
    let total = sample.total_docs.max(1) as f64;
    let eligible = sample.eligible_docs as f64;
    let global_pass = (eligible / total).clamp(0.0, 1.0);
    let pass_rate = sample
        .local_pass_rate
        .unwrap_or(global_pass)
        .clamp(0.0, 1.0);
    let dim = sample.dimension.max(1) as f64;
    let req_hits = (sample.top_k + sample.offset).max(1) as f64;
    let beam = 256.0f64.max(req_hits).min(total);
    let cold_mul = if sample.cold_cache { 1.6 } else { 1.0 };

    let mut best_plan = legal[0];
    let mut best_cost = f64::INFINITY;
    for plan in legal {
        let cost = match plan {
            PlanKind::ExactPrefilter => eligible * (0.02 + dim * 0.0008 + 0.45 * cold_mul),
            PlanKind::FilteredDiskAnn => {
                let sel_pen = (1.0 / pass_rate.clamp(0.02, 1.0)).powf(0.35);
                let exp = (beam * sel_pen).min(total);
                let rerank = req_hits.max(64.0).min(eligible);
                220.0 * cold_mul
                    + eligible * 0.04
                    + exp * (dim * 0.0005 + 0.65 * cold_mul)
                    + rerank * (0.45 * cold_mul + dim * 0.0008)
            }
            PlanKind::VectorFirstBatchedMembership => {
                let eff_pass = pass_rate.max(0.05);
                let batch = (req_hits / eff_pass)
                    .ceil()
                    .max(req_hits * 2.0)
                    .max(64.0)
                    .min(total);
                let refills = if pass_rate >= 0.70 {
                    0.0
                } else if pass_rate >= 0.45 {
                    1.0
                } else {
                    2.5
                };
                let exp = beam * (1.0 + 0.5 * refills);
                let rerank = (req_hits * 2.0).min(eligible).min(batch);
                220.0 * cold_mul
                    + exp * (dim * 0.0005 + 0.65 * 0.70 * cold_mul)
                    + batch * 0.45
                    + refills * 180.0 * cold_mul
                    + rerank * (0.45 * cold_mul + dim * 0.0008)
            }
        };
        if cost < best_cost {
            best_cost = cost;
            best_plan = plan;
        }
    }
    best_plan
}

fn extract_features(sample: &TraceSample) -> Option<[f64; NUM_FEATURES]> {
    let local_pass = sample.local_pass_rate?;
    if !local_pass.is_finite() || sample.total_docs == 0 || sample.dimension == 0 {
        return None;
    }
    let log_total = (sample.total_docs as f64).ln_1p();
    let log_elig = (sample.eligible_docs as f64).ln_1p();
    let global_pass = (sample.eligible_docs as f64 / sample.total_docs as f64).clamp(0.0, 1.0);
    let log_dim = (sample.dimension as f64).ln_1p();
    let log_k = ((sample.top_k + sample.offset).max(1) as f64).ln_1p();
    let cold = if sample.cold_cache { 1.0 } else { 0.0 };
    Some([
        1.0,
        log_total,
        log_elig,
        global_pass,
        local_pass.clamp(0.0, 1.0),
        log_dim,
        log_k,
        cold * log_elig,
    ])
}

/// Offline ridge-regression log-latency model with explicit OOD and missing-feature fallback.
#[derive(Debug, Clone)]
struct LearnedRidgeSelector {
    weights: [[f64; NUM_FEATURES]; 3],
    feature_means: [f64; NUM_FEATURES],
    feature_stds: [f64; NUM_FEATURES],
    ood_z_threshold: f64,
}

impl LearnedRidgeSelector {
    fn fit(train: &[TraceSample], lambda: f64, ood_z_threshold: f64) -> Self {
        let mut feats = Vec::new();
        for s in train {
            if let Some(f) = extract_features(s) {
                feats.push((f, s));
            }
        }
        let mut means = [0.0f64; NUM_FEATURES];
        let mut stds = [1.0f64; NUM_FEATURES];
        let n = feats.len().max(1) as f64;
        for (f, _) in &feats {
            for j in 0..NUM_FEATURES {
                means[j] += f[j] / n;
            }
        }
        for (f, _) in &feats {
            for j in 1..NUM_FEATURES {
                let d = f[j] - means[j];
                stds[j] += (d * d) / n;
            }
        }
        for std in stds.iter_mut().skip(1) {
            *std = std.sqrt().max(1e-4);
        }

        let mut weights = [[0.0f64; NUM_FEATURES]; 3];
        for plan in PlanKind::ALL {
            let mut xtx = [[0.0f64; NUM_FEATURES]; NUM_FEATURES];
            let mut xty = [0.0f64; NUM_FEATURES];
            for (f, s) in &feats {
                let o = s.outcome(plan);
                if !o.legal {
                    continue;
                }
                let mut z = [0.0f64; NUM_FEATURES];
                z[0] = 1.0;
                for j in 1..NUM_FEATURES {
                    z[j] = (f[j] - means[j]) / stds[j];
                }
                let y = o.latency_ms.max(1e-4).ln();
                for r in 0..NUM_FEATURES {
                    xty[r] += z[r] * y;
                    for c in 0..NUM_FEATURES {
                        xtx[r][c] += z[r] * z[c];
                    }
                }
            }
            for (d, row) in xtx.iter_mut().enumerate().skip(1) {
                row[d] += lambda;
            }
            xtx[0][0] += 1e-6;
            weights[plan.idx()] = solve_linear_system(xtx, xty);
        }

        Self {
            weights,
            feature_means: means,
            feature_stds: stds,
            ood_z_threshold,
        }
    }

    fn model_footprint_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    /// Selects a legal plan ONLY from `sample.legal_plans()`. Falls back
    /// deterministically to `analytical_select` on missing features or OOD inputs.
    fn select(&self, sample: &TraceSample) -> (PlanKind, FallbackEvent, u64, u64) {
        let legal = sample.legal_plans();
        if legal.len() == 1 {
            return (legal[0], FallbackEvent::None, 0, 0);
        }
        let t_feat = Instant::now();
        let Some(raw) = extract_features(sample) else {
            let feat_ns = u64::try_from(t_feat.elapsed().as_nanos()).unwrap_or(u64::MAX);
            return (
                analytical_select(sample),
                FallbackEvent::MissingFeatures,
                feat_ns,
                0,
            );
        };
        let mut z = [0.0f64; NUM_FEATURES];
        z[0] = 1.0;
        let mut max_z = 0.0f64;
        for j in 1..NUM_FEATURES {
            let v = (raw[j] - self.feature_means[j]) / self.feature_stds[j];
            max_z = max_z.max(v.abs());
            z[j] = v;
        }
        let feat_ns = u64::try_from(t_feat.elapsed().as_nanos()).unwrap_or(u64::MAX);
        if max_z > self.ood_z_threshold {
            return (
                analytical_select(sample),
                FallbackEvent::OutOfDistribution,
                feat_ns,
                0,
            );
        }
        let t_inf = Instant::now();
        let mut best_plan = legal[0];
        let mut best_pred = f64::INFINITY;
        for plan in legal {
            let w = &self.weights[plan.idx()];
            let pred_log: f64 = w.iter().zip(&z).map(|(a, b)| a * b).sum();
            let pred_ms = pred_log.exp();
            if pred_ms < best_pred {
                best_pred = pred_ms;
                best_plan = plan;
            }
        }
        let inf_ns = u64::try_from(t_inf.elapsed().as_nanos()).unwrap_or(u64::MAX);
        (best_plan, FallbackEvent::None, feat_ns, inf_ns)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FallbackEvent {
    None,
    MissingFeatures,
    OutOfDistribution,
}

fn solve_linear_system(
    mut a: [[f64; NUM_FEATURES]; NUM_FEATURES],
    mut b: [f64; NUM_FEATURES],
) -> [f64; NUM_FEATURES] {
    for col in 0..NUM_FEATURES {
        let mut pivot = col;
        for row in (col + 1)..NUM_FEATURES {
            if a[row][col].abs() > a[pivot][col].abs() {
                pivot = row;
            }
        }
        a.swap(col, pivot);
        b.swap(col, pivot);
        let diag = a[col][col];
        if diag.abs() < 1e-12 {
            continue;
        }
        let (head, tail) = a.split_at_mut(col + 1);
        let pivot_row = &head[col];
        for (row_offset, row_vals) in tail.iter_mut().enumerate() {
            let row = col + 1 + row_offset;
            let factor = row_vals[col] / diag;
            b[row] -= factor * b[col];
            for (dst, src) in row_vals[col..].iter_mut().zip(&pivot_row[col..]) {
                *dst -= factor * src;
            }
        }
    }
    let mut x = [0.0f64; NUM_FEATURES];
    for row in (0..NUM_FEATURES).rev() {
        let mut sum = b[row];
        for col in (row + 1)..NUM_FEATURES {
            sum -= a[row][col] * x[col];
        }
        let diag = a[row][row];
        x[row] = if diag.abs() < 1e-12 { 0.0 } else { sum / diag };
    }
    x
}

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn f64_01(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64)
    }
}

struct TraceSpec {
    time_epoch: u32,
    dataset: &'static str,
    query_family: &'static str,
    total_docs: usize,
    eligible_docs: usize,
    dimension: usize,
    top_k: usize,
    offset: usize,
    exact_requested: bool,
    cold_cache: bool,
    true_local_pass_rate: f64,
    provide_local_feature: bool,
    drift_io_multiplier: f64,
}

fn synthesize_trace(rng: &mut Rng, spec: TraceSpec) -> TraceSample {
    let TraceSpec {
        time_epoch,
        dataset,
        query_family,
        total_docs,
        eligible_docs,
        dimension,
        top_k,
        offset,
        exact_requested,
        cold_cache,
        true_local_pass_rate,
        provide_local_feature,
        drift_io_multiplier,
    } = spec;
    let raw_vectors_available = true;
    let diskann_available = true;
    let next_noise = |rng: &mut Rng| 0.92 + rng.f64_01() * 0.16;
    let dim = dimension as f64;
    let elig = eligible_docs as f64;
    let total = total_docs.max(1) as f64;
    let req_hits = (top_k + offset).max(1) as f64;
    let cold_mul = if cold_cache { 1.75 } else { 1.0 } * drift_io_multiplier;

    // Ground-truth latency calibrated to `#2963` measured release benchmarks (4k docs, dim=256).
    let exact_ms =
        (0.04 + (elig * (0.02 + dim * 0.0008 + 0.48 * cold_mul)) / 1000.0) * next_noise(rng);
    let diskann_legal = !exact_requested && eligible_docs > 0;
    let sel_pen = (1.0 / true_local_pass_rate.clamp(0.01, 1.0)).powf(0.38);
    let beam = 256.0f64.max(req_hits).min(total);
    let diskann_ms = (0.18 * cold_mul
        + (elig * 0.04 + (beam * sel_pen).min(total) * (dim * 0.00055 + 0.65 * cold_mul)) / 1000.0
        + (req_hits.max(64.0).min(elig) * (0.45 * cold_mul + dim * 0.0008)) / 1000.0)
        * next_noise(rng);

    let vfirst_legal = !exact_requested
        && eligible_docs > 0
        && true_local_pass_rate >= 0.02
        && (eligible_docs as f64 / total) >= 0.20;
    let eff_local = true_local_pass_rate.clamp(0.01, 1.0);
    let vf_probes = (req_hits / eff_local).ceil().max(64.0).min(total);
    let vf_refills = ((vf_probes / 64.0).ln().max(0.0)).ceil();
    let vfirst_ms = (0.17 * cold_mul
        + (beam * (1.0 + 0.45 * vf_refills) * (dim * 0.0005 + 0.45 * cold_mul)
            + vf_probes * 0.42
            + vf_refills * 190.0 * cold_mul
            + (req_hits * 2.0).min(elig) * (0.45 * cold_mul + dim * 0.0008))
            / 1000.0)
        * next_noise(rng);
    let vfirst_underfill = vf_probes >= total && (elig * eff_local) < req_hits;
    let vfirst_recall = if true_local_pass_rate < 0.05 {
        0.72
    } else {
        0.99
    };

    let outcomes = [
        PlanOutcome {
            plan: PlanKind::ExactPrefilter,
            legal: raw_vectors_available,
            latency_ms: exact_ms,
            recall: 1.0,
            underfill: false,
        },
        PlanOutcome {
            plan: PlanKind::FilteredDiskAnn,
            legal: diskann_legal,
            latency_ms: diskann_ms,
            recall: if true_local_pass_rate < 0.03 {
                0.94
            } else {
                0.995
            },
            underfill: false,
        },
        PlanOutcome {
            plan: PlanKind::VectorFirstBatchedMembership,
            legal: vfirst_legal,
            latency_ms: vfirst_ms,
            recall: vfirst_recall,
            underfill: vfirst_underfill,
        },
    ];

    TraceSample {
        time_epoch,
        dataset,
        query_family,
        total_docs,
        eligible_docs,
        dimension,
        top_k,
        offset,
        exact_requested,
        raw_vectors_available,
        diskann_available,
        cold_cache,
        local_pass_rate: provide_local_feature
            .then_some((true_local_pass_rate + (rng.f64_01() - 0.5) * 0.04).clamp(0.0, 1.0)),
        outcomes,
    }
}

#[derive(Debug, Clone, Serialize)]
struct SplitMetrics {
    split_name: String,
    sample_count: usize,
    oracle_p50_ms: f64,
    oracle_p95_ms: f64,
    oracle_p99_ms: f64,
    analytical_p50_ms: f64,
    analytical_p95_ms: f64,
    analytical_p99_ms: f64,
    analytical_mean_regret_ms: f64,
    analytical_mean_recall: f64,
    analytical_underfill_rate: f64,
    learned_p50_ms: f64,
    learned_p95_ms: f64,
    learned_p99_ms: f64,
    learned_mean_regret_ms: f64,
    learned_mean_recall: f64,
    learned_underfill_rate: f64,
    missing_feature_fallbacks: usize,
    ood_fallbacks: usize,
    avg_feature_ns: u64,
    avg_inference_ns: u64,
}

fn percentile(vals: &mut [f64], p: f64) -> f64 {
    vals.sort_by(|a, b| a.total_cmp(b));
    let idx = (((vals.len() - 1) as f64) * p).round() as usize;
    vals[idx.min(vals.len() - 1)]
}

fn evaluate_split(
    name: &str,
    samples: &[TraceSample],
    model: &LearnedRidgeSelector,
) -> SplitMetrics {
    let mut o_lats = Vec::with_capacity(samples.len());
    let mut a_lats = Vec::with_capacity(samples.len());
    let mut l_lats = Vec::with_capacity(samples.len());
    let mut a_regret = 0.0;
    let mut l_regret = 0.0;
    let mut a_recall = 0.0;
    let mut l_recall = 0.0;
    let mut a_underfill = 0usize;
    let mut l_underfill = 0usize;
    let mut missing_fb = 0usize;
    let mut ood_fb = 0usize;
    let mut feat_ns_sum = 0u64;
    let mut inf_ns_sum = 0u64;

    for s in samples {
        let oracle = s.quality_qualified_oracle();
        o_lats.push(oracle.latency_ms);

        let a_plan = analytical_select(s);
        let a_out = s.outcome(a_plan);
        assert!(a_out.legal, "analytical selected illegal plan");
        a_lats.push(a_out.latency_ms);
        a_regret += (a_out.latency_ms - oracle.latency_ms).max(0.0);
        a_recall += a_out.recall;
        if a_out.underfill {
            a_underfill += 1;
        }

        let (l_plan, fb, fns, ins) = model.select(s);
        let l_out = s.outcome(l_plan);
        assert!(
            l_out.legal,
            "learned selector must never choose an illegal plan"
        );
        l_lats.push(l_out.latency_ms);
        l_regret += (l_out.latency_ms - oracle.latency_ms).max(0.0);
        l_recall += l_out.recall;
        if l_out.underfill {
            l_underfill += 1;
        }
        match fb {
            FallbackEvent::MissingFeatures => missing_fb += 1,
            FallbackEvent::OutOfDistribution => ood_fb += 1,
            FallbackEvent::None => {}
        }
        feat_ns_sum = feat_ns_sum.saturating_add(fns);
        inf_ns_sum = inf_ns_sum.saturating_add(ins);
    }

    let n = samples.len().max(1) as f64;
    SplitMetrics {
        split_name: name.to_string(),
        sample_count: samples.len(),
        oracle_p50_ms: percentile(&mut o_lats, 0.50),
        oracle_p95_ms: percentile(&mut o_lats, 0.95),
        oracle_p99_ms: percentile(&mut o_lats, 0.99),
        analytical_p50_ms: percentile(&mut a_lats, 0.50),
        analytical_p95_ms: percentile(&mut a_lats, 0.95),
        analytical_p99_ms: percentile(&mut a_lats, 0.99),
        analytical_mean_regret_ms: a_regret / n,
        analytical_mean_recall: a_recall / n,
        analytical_underfill_rate: a_underfill as f64 / n,
        learned_p50_ms: percentile(&mut l_lats, 0.50),
        learned_p95_ms: percentile(&mut l_lats, 0.95),
        learned_p99_ms: percentile(&mut l_lats, 0.99),
        learned_mean_regret_ms: l_regret / n,
        learned_mean_recall: l_recall / n,
        learned_underfill_rate: l_underfill as f64 / n,
        missing_feature_fallbacks: missing_fb,
        ood_fallbacks: ood_fb,
        avg_feature_ns: feat_ns_sum / samples.len().max(1) as u64,
        avg_inference_ns: inf_ns_sum / samples.len().max(1) as u64,
    }
}

#[derive(Debug, Serialize)]
struct EvaluationReport {
    seed: u64,
    model_footprint_bytes: usize,
    decision: &'static str,
    decision_rationale: String,
    thresholds: DecisionThresholds,
    splits: Vec<SplitMetrics>,
}

#[derive(Debug, Serialize)]
struct DecisionThresholds {
    min_relative_regret_reduction: f64,
    min_absolute_regret_reduction_ms: f64,
    max_p99_regression_ratio: f64,
    max_recall_drop: f64,
    max_inference_overhead_ns: u64,
    max_model_footprint_bytes: usize,
}

fn run_offline_experiment(seed: u64) -> EvaluationReport {
    let mut rng = Rng(seed);

    // 1. Training traces: epochs 0..4, datasets mem_a/mem_b, families selective/medium/broad.
    let mut train = Vec::new();
    for epoch in 0..5u32 {
        let dataset = if epoch % 2 == 0 { "mem_a" } else { "mem_b" };
        for _ in 0..80 {
            let r = rng.f64_01();
            let (family, frac, local) = if r < 0.34 {
                (
                    "vec_selective",
                    0.01 + rng.f64_01() * 0.09,
                    0.01 + rng.f64_01() * 0.09,
                )
            } else if r < 0.67 {
                (
                    "vec_medium",
                    0.15 + rng.f64_01() * 0.30,
                    0.15 + rng.f64_01() * 0.30,
                )
            } else {
                (
                    "vec_broad",
                    0.60 + rng.f64_01() * 0.35,
                    0.60 + rng.f64_01() * 0.35,
                )
            };
            let total = 4_000;
            let elig = ((total as f64) * frac).round() as usize;
            let exact_req = rng.f64_01() < 0.10;
            let is_cold = rng.f64_01() < 0.25;
            train.push(synthesize_trace(
                &mut rng,
                TraceSpec {
                    time_epoch: epoch,
                    dataset,
                    query_family: family,
                    total_docs: total,
                    eligible_docs: elig,
                    dimension: 256,
                    top_k: 10,
                    offset: 0,
                    exact_requested: exact_req,
                    cold_cache: is_cold,
                    true_local_pass_rate: local,
                    provide_local_feature: true,
                    drift_io_multiplier: 1.0,
                },
            ));
        }
    }

    let model = LearnedRidgeSelector::fit(&train, 1.0, 3.5);

    // 2. Evaluation splits strictly disjoint by time, dataset, query family, missing features, and OOD!
    let mut time_eval = Vec::new();
    for epoch in 5..8u32 {
        for _ in 0..60 {
            let r = rng.f64_01();
            let (family, frac, local) = if r < 0.34 {
                (
                    "vec_selective",
                    0.01 + rng.f64_01() * 0.09,
                    0.01 + rng.f64_01() * 0.09,
                )
            } else if r < 0.67 {
                (
                    "vec_medium",
                    0.15 + rng.f64_01() * 0.30,
                    0.15 + rng.f64_01() * 0.30,
                )
            } else {
                (
                    "vec_broad",
                    0.60 + rng.f64_01() * 0.35,
                    0.60 + rng.f64_01() * 0.35,
                )
            };
            let total = 4_000;
            let elig = ((total as f64) * frac).round() as usize;
            let exact_req = rng.f64_01() < 0.10;
            let is_cold = rng.f64_01() < 0.30;
            time_eval.push(synthesize_trace(
                &mut rng,
                TraceSpec {
                    time_epoch: epoch,
                    dataset: "mem_a",
                    query_family: family,
                    total_docs: total,
                    eligible_docs: elig,
                    dimension: 256,
                    top_k: 10,
                    offset: 0,
                    exact_requested: exact_req,
                    cold_cache: is_cold,
                    true_local_pass_rate: local,
                    provide_local_feature: true,
                    drift_io_multiplier: 1.0,
                },
            ));
        }
    }

    let mut dataset_drift = Vec::new();
    for _ in 0..180 {
        let total = 12_000;
        let frac = 0.02 + rng.f64_01() * 0.85;
        let elig = ((total as f64) * frac).round() as usize;
        dataset_drift.push(synthesize_trace(
            &mut rng,
            TraceSpec {
                time_epoch: 6,
                dataset: "dataset_drift_cold_c",
                query_family: "vec_medium",
                total_docs: total,
                eligible_docs: elig,
                dimension: 384,
                top_k: 10,
                offset: 5,
                exact_requested: false,
                cold_cache: true,
                true_local_pass_rate: frac,
                provide_local_feature: true,
                drift_io_multiplier: 1.45,
            },
        ));
    }

    let mut family_drift = Vec::new();
    for _ in 0..180 {
        let total = 4_000;
        let global_frac = 0.35 + rng.f64_01() * 0.45;
        let elig = ((total as f64) * global_frac).round() as usize;
        // Anti-correlated skewed neighborhood: high global selectivity, very low local survival!
        let local_pass = 0.01 + rng.f64_01() * 0.04;
        family_drift.push(synthesize_trace(
            &mut rng,
            TraceSpec {
                time_epoch: 7,
                dataset: "mem_b",
                query_family: "mem_skewed_anticorr",
                total_docs: total,
                eligible_docs: elig,
                dimension: 256,
                top_k: 10,
                offset: 0,
                exact_requested: false,
                cold_cache: false,
                true_local_pass_rate: local_pass,
                provide_local_feature: true,
                drift_io_multiplier: 1.0,
            },
        ));
    }

    let mut missing_feat = Vec::new();
    for s in &time_eval {
        let mut copy = s.clone();
        if rng.f64_01() < 0.40 {
            copy.local_pass_rate = None;
        }
        missing_feat.push(copy);
    }

    let mut ood_eval = Vec::new();
    for _ in 0..100 {
        let total = 200_000;
        let frac = 0.05 + rng.f64_01() * 0.80;
        let elig = ((total as f64) * frac).round() as usize;
        ood_eval.push(synthesize_trace(
            &mut rng,
            TraceSpec {
                time_epoch: 8,
                dataset: "ood_large_1024d",
                query_family: "ood_unseen",
                total_docs: total,
                eligible_docs: elig,
                dimension: 1024,
                top_k: 25,
                offset: 10,
                exact_requested: false,
                cold_cache: true,
                true_local_pass_rate: frac,
                provide_local_feature: true,
                drift_io_multiplier: 1.3,
            },
        ));
    }

    // Verify strict train/eval disjointness by time, dataset, and query family (zero leakage).
    let max_train_epoch = train.iter().map(|s| s.time_epoch).max().unwrap_or(0);
    assert!(time_eval.iter().all(|s| s.time_epoch > max_train_epoch));
    assert!(dataset_drift
        .iter()
        .all(|s| train.iter().all(|t| t.dataset != s.dataset)));
    assert!(family_drift
        .iter()
        .all(|s| train.iter().all(|t| t.query_family != s.query_family)));

    let splits = vec![
        evaluate_split("time_split_in_dist", &time_eval, &model),
        evaluate_split("dataset_drift_cold", &dataset_drift, &model),
        evaluate_split("query_family_drift_anticorr", &family_drift, &model),
        evaluate_split("missing_features_40pct", &missing_feat, &model),
        evaluate_split("ood_scale_1024d", &ood_eval, &model),
    ];

    let thresholds = DecisionThresholds {
        min_relative_regret_reduction: 0.30,
        min_absolute_regret_reduction_ms: 0.05,
        max_p99_regression_ratio: 1.02,
        max_recall_drop: 0.005,
        max_inference_overhead_ns: 10_000,
        max_model_footprint_bytes: 16 * 1024,
    };

    let in_dist = &splits[0];
    let drift_ok = splits[1..].iter().all(|s| {
        s.learned_p99_ms <= s.analytical_p99_ms * thresholds.max_p99_regression_ratio
            && s.learned_mean_recall + thresholds.max_recall_drop >= s.analytical_mean_recall
            && s.learned_underfill_rate <= s.analytical_underfill_rate + 1e-9
    });
    let abs_gain = in_dist.analytical_mean_regret_ms - in_dist.learned_mean_regret_ms;
    let rel_gain = if in_dist.analytical_mean_regret_ms > 1e-9 {
        abs_gain / in_dist.analytical_mean_regret_ms
    } else {
        0.0
    };
    let overhead_ok = model.model_footprint_bytes() <= thresholds.max_model_footprint_bytes
        && (in_dist.avg_feature_ns + in_dist.avg_inference_ns)
            <= thresholds.max_inference_overhead_ns;

    let adopt = abs_gain >= thresholds.min_absolute_regret_reduction_ms
        && rel_gain >= thresholds.min_relative_regret_reduction
        && drift_ok
        && overhead_ok;

    let (decision, decision_rationale) = if adopt {
        (
            "ADOPT",
            format!(
                "Learned selector beat adoption thresholds (abs_gain={abs_gain:.4}ms, rel_gain={:.1}%) with zero drift regression.",
                rel_gain * 100.0
            ),
        )
    } else {
        (
            "DEFER",
            format!(
                "Keep analytical baseline (#2963 + #2967) as default: analytical mean regret is already {:.4}ms (learned abs_gain={abs_gain:.4}ms, rel_gain={:.1}%, drift_safe={drift_ok}), below adoption threshold (>= {:.2}ms and >= {:.0}% relative reduction) and not worth training/drift complexity.",
                in_dist.analytical_mean_regret_ms,
                rel_gain * 100.0,
                thresholds.min_absolute_regret_reduction_ms,
                thresholds.min_relative_regret_reduction * 100.0,
            ),
        )
    };

    EvaluationReport {
        seed,
        model_footprint_bytes: model.model_footprint_bytes(),
        decision,
        decision_rationale,
        thresholds,
        splits,
    }
}

fn main() {
    let report = run_offline_experiment(DEFAULT_SEED);
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_learned_eval_preserves_legality_fallbacks_and_deterministic_verdict() {
        let r1 = run_offline_experiment(DEFAULT_SEED);
        let r2 = run_offline_experiment(DEFAULT_SEED);
        assert_eq!(r1.decision, r2.decision);
        assert_eq!(r1.splits.len(), 5);
        assert!(r1.model_footprint_bytes <= 1024);
        // Missing-feature split triggers deterministic fallback to analytical baseline.
        let missing = r1
            .splits
            .iter()
            .find(|s| s.split_name == "missing_features_40pct")
            .unwrap();
        assert!(missing.missing_feature_fallbacks > 0);
        // OOD scale split (200k docs, 1024d) triggers OOD fallback cleanly.
        let ood = r1
            .splits
            .iter()
            .find(|s| s.split_name == "ood_scale_1024d")
            .unwrap();
        assert_eq!(ood.ood_fallbacks, ood.sample_count);
        assert!((ood.learned_p99_ms - ood.analytical_p99_ms).abs() < 1e-12);
    }
}
