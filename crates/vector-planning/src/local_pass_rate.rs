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

//! Local filter pass-rate estimation for vector neighborhoods (#2967).
//!
//! Combines global cardinality selectivity with bounded, tenant-isolated,
//! generation-invalidated query-local survival observations and Beta-Binomial
//! uncertainty. Observed local survival is recorded separately from global
//! selectivity, sparse or stale evidence falls back deterministically to the
//! global estimate, and statistics never alter eligibility or exactness.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

/// Configuration bounds and shrinkage parameters for [`LocalPassRateEstimator`].
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct LocalPassRateConfig {
    /// Number of SimHash hyperplane bits used to bucket vector neighborhoods
    /// (clamped to `1..=16`; default `8` = up to 256 buckets per predicate).
    pub hash_bits: u8,
    /// Hard cap on tracked `(tenant, predicate, bucket)` entries.
    pub max_entries: usize,
    /// Hard cap on estimated resident memory bytes across all cached entries.
    pub max_memory_bytes: usize,
    /// Beta-Binomial prior pseudo-sample weight centered on global selectivity.
    pub prior_strength: f64,
    /// Minimum effective observed sample count before blending local survival
    /// with global selectivity (below this falls back deterministically).
    pub min_effective_samples: f64,
    /// Maximum query-clock age before an entry is considered stale and falls
    /// back deterministically to global selectivity.
    pub max_age_queries: u64,
    /// Exponential decay factor applied per observation update in `(0.0, 1.0]`.
    pub ewma_decay: f64,
    /// Z-score multiplier for conservative lower-bound refill sizing.
    pub uncertainty_z: f64,
}

impl Default for LocalPassRateConfig {
    fn default() -> Self {
        Self {
            hash_bits: 8,
            max_entries: 4_096,
            max_memory_bytes: 512 * 1024,
            prior_strength: 12.0,
            min_effective_samples: 8.0,
            max_age_queries: 10_000,
            ewma_decay: 0.92,
            uncertainty_z: 1.0,
        }
    }
}

/// Deterministic fallback reason when local neighborhood evidence is not used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LocalPassRateFallbackReason {
    /// No prior observations exist for this `(tenant, predicate, neighborhood)`.
    ColdStart,
    /// Fewer than `min_effective_samples` probes were observed.
    SparseEvidence,
    /// Cached observation exceeded `max_age_queries` or snapshot generation changed.
    StaleEvidence,
    /// Query vector had zero length or zero norm so neighborhood hashing was undefined.
    ZeroVector,
}

/// Combined global + query-local pass-rate estimate with separate audit fields.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct LocalPassRateEstimate {
    /// Global cardinality estimate (`eligible / total`), recorded separately.
    pub global_pass_rate: f64,
    /// Pure observed local survival (`passed / probed`) when available, kept
    /// distinct from `global_pass_rate`.
    pub observed_local_pass_rate: Option<f64>,
    pub observed_probed: u64,
    pub observed_passed: u64,
    /// Posterior mean combining global prior and local observations (or equal
    /// to `global_pass_rate` on deterministic fallback).
    pub combined_pass_rate: f64,
    /// Posterior standard error (`sqrt(p*(1-p)/(n+m+1))`).
    pub uncertainty_std_err: f64,
    /// Conservative lower bound (`combined_pass_rate - z * uncertainty_std_err`)
    /// suitable for refill batch sizing to prevent underfill.
    pub conservative_pass_rate: f64,
    pub neighborhood_bucket: u64,
    pub fallback_reason: Option<LocalPassRateFallbackReason>,
    pub sampling_cost_nanos: u64,
}

/// Inputs describing one query's tenant, predicate, vector, and global prior.
#[derive(Debug, Clone, Copy)]
pub struct LocalPassRateQuery<'a> {
    pub tenant_id: &'a str,
    pub predicate_signature: &'a str,
    pub query_vector: &'a [f32],
    pub global_eligible_docs: usize,
    pub total_vector_docs: usize,
    pub snapshot_generation: u64,
    pub source_epoch: Option<u64>,
}

/// Optional live probe counts observed during the current query's first batch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LiveBatchObservation {
    pub probed: u64,
    pub passed: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct BucketKey {
    tenant_id: String,
    predicate_signature: String,
    neighborhood_bucket: u64,
}

impl BucketKey {
    fn estimated_bytes(&self) -> usize {
        // One shared `Arc<BucketKey>` owns the key strings, referenced by both
        // `entries` and `insertion_order`.
        self.tenant_id
            .len()
            .saturating_add(self.predicate_signature.len())
            .saturating_add(std::mem::size_of::<BucketKey>())
            .saturating_add(2 * std::mem::size_of::<usize>())
            .saturating_add(2 * std::mem::size_of::<Arc<BucketKey>>())
            .saturating_add(std::mem::size_of::<BucketStats>())
            .saturating_add(64)
    }
}

#[derive(Debug, Clone, Copy)]
struct BucketStats {
    ewma_probed: f64,
    ewma_passed: f64,
    raw_probed: u64,
    raw_passed: u64,
    last_updated_tick: u64,
}

/// Bounded, tenant-isolated, snapshot-fenced estimator for local filter pass
/// rates in vector neighborhoods (#2967).
#[derive(Debug)]
pub struct LocalPassRateEstimator {
    config: LocalPassRateConfig,
    snapshot_generation: u64,
    source_epoch: Option<u64>,
    query_tick: u64,
    entries: BTreeMap<Arc<BucketKey>, BucketStats>,
    insertion_order: VecDeque<Arc<BucketKey>>,
    current_memory_bytes: usize,
    invalidation_count: u64,
    eviction_count: u64,
}

impl LocalPassRateEstimator {
    pub fn new(
        config: LocalPassRateConfig,
        snapshot_generation: u64,
        source_epoch: Option<u64>,
    ) -> Self {
        Self {
            config,
            snapshot_generation,
            source_epoch,
            query_tick: 0,
            entries: BTreeMap::new(),
            insertion_order: VecDeque::new(),
            current_memory_bytes: 0,
            invalidation_count: 0,
            eviction_count: 0,
        }
    }

    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    pub fn current_memory_bytes(&self) -> usize {
        self.current_memory_bytes
    }

    pub fn invalidation_count(&self) -> u64 {
        self.invalidation_count
    }

    pub fn eviction_count(&self) -> u64 {
        self.eviction_count
    }

    /// Explicitly invalidates all cached neighborhood observations after a
    /// generation or source-epoch update so stale survival rates never leak.
    pub fn invalidate_for_update(&mut self, new_generation: u64, new_source_epoch: Option<u64>) {
        if self.snapshot_generation != new_generation || self.source_epoch != new_source_epoch {
            self.entries.clear();
            self.insertion_order.clear();
            self.current_memory_bytes = 0;
            self.snapshot_generation = new_generation;
            self.source_epoch = new_source_epoch;
            self.invalidation_count = self.invalidation_count.saturating_add(1);
        }
    }

    /// Deterministically maps a query vector to its cosine SimHash neighborhood
    /// bucket using seeded Rademacher hyperplanes (`O(dim * hash_bits)`).
    pub fn neighborhood_bucket(&self, query_vector: &[f32]) -> Option<u64> {
        if query_vector.is_empty() {
            return None;
        }
        let norm_sq: f64 = query_vector
            .iter()
            .map(|&v| f64::from(v) * f64::from(v))
            .sum();
        if !norm_sq.is_finite() || norm_sq <= 0.0 {
            return None;
        }
        let bits = self.config.hash_bits.clamp(1, 16);
        let mut bucket = 0u64;
        for bit in 0..bits {
            let mut dot = 0.0f64;
            let mut state =
                0x2967_51A4_0000_0001u64 ^ (u64::from(bit) + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            for &coord in query_vector {
                state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = state;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                let sign = if ((z ^ (z >> 31)) & 1) == 0 {
                    1.0
                } else {
                    -1.0
                };
                dot += f64::from(coord) * sign;
            }
            if dot >= 0.0 {
                bucket |= 1u64 << bit;
            }
        }
        Some(bucket)
    }

    /// Estimates the local pass rate for `query`, optionally incorporating a
    /// live first-batch probe observation from the current query.
    pub fn estimate(
        &mut self,
        query: LocalPassRateQuery<'_>,
        live_batch: Option<LiveBatchObservation>,
    ) -> LocalPassRateEstimate {
        let t0 = Instant::now();
        self.query_tick = self.query_tick.saturating_add(1);
        let global_pass_rate = if query.total_vector_docs == 0 {
            0.0
        } else {
            (query.global_eligible_docs as f64 / query.total_vector_docs as f64).clamp(0.0, 1.0)
        };

        let stale_generation = self.snapshot_generation != query.snapshot_generation
            || self.source_epoch != query.source_epoch;
        if stale_generation {
            self.invalidate_for_update(query.snapshot_generation, query.source_epoch);
        }

        let Some(bucket) = self.neighborhood_bucket(query.query_vector) else {
            return LocalPassRateEstimate {
                global_pass_rate,
                observed_local_pass_rate: None,
                observed_probed: 0,
                observed_passed: 0,
                combined_pass_rate: global_pass_rate,
                uncertainty_std_err: posterior_std_err(
                    global_pass_rate,
                    self.config.prior_strength,
                ),
                conservative_pass_rate: global_pass_rate,
                neighborhood_bucket: 0,
                fallback_reason: Some(LocalPassRateFallbackReason::ZeroVector),
                sampling_cost_nanos: u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
            };
        };

        let key = BucketKey {
            tenant_id: query.tenant_id.to_string(),
            predicate_signature: query.predicate_signature.to_string(),
            neighborhood_bucket: bucket,
        };

        let mut cached_eff_probed = 0.0f64;
        let mut cached_eff_passed = 0.0f64;
        let mut raw_probed = 0u64;
        let mut raw_passed = 0u64;
        let mut saw_stale = stale_generation;

        if let Some(stats) = self.entries.get(&key) {
            let age = self.query_tick.saturating_sub(stats.last_updated_tick);
            if age <= self.config.max_age_queries {
                cached_eff_probed = stats.ewma_probed;
                cached_eff_passed = stats.ewma_passed;
                raw_probed = stats.raw_probed;
                raw_passed = stats.raw_passed;
            } else {
                saw_stale = true;
            }
        }

        if let Some(live) = live_batch
            && live.probed > 0
        {
            let clamped_passed = live.passed.min(live.probed);
            cached_eff_probed += live.probed as f64;
            cached_eff_passed += clamped_passed as f64;
            raw_probed = raw_probed.saturating_add(live.probed);
            raw_passed = raw_passed.saturating_add(clamped_passed);
        }

        let observed_local_pass_rate = if cached_eff_probed > 0.0 {
            Some((cached_eff_passed / cached_eff_probed).clamp(0.0, 1.0))
        } else {
            None
        };

        let prior = self.config.prior_strength.max(1e-6);
        let (combined_pass_rate, uncertainty_std_err, fallback_reason) = if cached_eff_probed == 0.0
        {
            let reason = if saw_stale {
                LocalPassRateFallbackReason::StaleEvidence
            } else {
                LocalPassRateFallbackReason::ColdStart
            };
            (
                global_pass_rate,
                posterior_std_err(global_pass_rate, prior),
                Some(reason),
            )
        } else if cached_eff_probed < self.config.min_effective_samples {
            (
                global_pass_rate,
                posterior_std_err(global_pass_rate, prior),
                Some(LocalPassRateFallbackReason::SparseEvidence),
            )
        } else {
            let posterior_mean = ((cached_eff_passed + prior * global_pass_rate)
                / (cached_eff_probed + prior))
                .clamp(0.0, 1.0);
            let std_err = posterior_std_err(posterior_mean, cached_eff_probed + prior);
            (posterior_mean, std_err, None)
        };

        let conservative_pass_rate =
            (combined_pass_rate - self.config.uncertainty_z * uncertainty_std_err).clamp(0.0, 1.0);

        LocalPassRateEstimate {
            global_pass_rate,
            observed_local_pass_rate,
            observed_probed: raw_probed,
            observed_passed: raw_passed,
            combined_pass_rate,
            uncertainty_std_err,
            conservative_pass_rate,
            neighborhood_bucket: bucket,
            fallback_reason,
            sampling_cost_nanos: u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
        }
    }

    /// Records observed survival `(probed, passed)` for one query neighborhood
    /// while strictly enforcing memory and entry caps and generation fencing.
    pub fn observe(&mut self, query: LocalPassRateQuery<'_>, observation: LiveBatchObservation) {
        if observation.probed == 0 {
            return;
        }
        self.query_tick = self.query_tick.saturating_add(1);
        if self.snapshot_generation != query.snapshot_generation
            || self.source_epoch != query.source_epoch
        {
            self.invalidate_for_update(query.snapshot_generation, query.source_epoch);
        }
        let Some(bucket) = self.neighborhood_bucket(query.query_vector) else {
            return;
        };
        let passed = observation.passed.min(observation.probed);
        let key = Arc::new(BucketKey {
            tenant_id: query.tenant_id.to_string(),
            predicate_signature: query.predicate_signature.to_string(),
            neighborhood_bucket: bucket,
        });
        let decay = self.config.ewma_decay.clamp(0.05, 1.0);
        if let Some(existing) = self.entries.get_mut(&key) {
            let age = self.query_tick.saturating_sub(existing.last_updated_tick);
            if age > self.config.max_age_queries {
                // Expired entry: reset counts and EWMA so one fresh probe
                // never revives stale evidence.
                existing.ewma_probed = observation.probed as f64;
                existing.ewma_passed = passed as f64;
                existing.raw_probed = observation.probed;
                existing.raw_passed = passed;
            } else {
                existing.ewma_probed = existing.ewma_probed * decay + observation.probed as f64;
                existing.ewma_passed = existing.ewma_passed * decay + passed as f64;
                existing.raw_probed = existing.raw_probed.saturating_add(observation.probed);
                existing.raw_passed = existing.raw_passed.saturating_add(passed);
            }
            existing.last_updated_tick = self.query_tick;
            return;
        }

        let entry_bytes = key.estimated_bytes();
        if entry_bytes > self.config.max_memory_bytes || self.config.max_entries == 0 {
            return;
        }
        while (self.entries.len() >= self.config.max_entries
            || self.current_memory_bytes.saturating_add(entry_bytes) > self.config.max_memory_bytes)
            && let Some(oldest) = self.insertion_order.pop_front()
        {
            if self.entries.remove(&oldest).is_some() {
                self.current_memory_bytes = self
                    .current_memory_bytes
                    .saturating_sub(oldest.estimated_bytes());
                self.eviction_count = self.eviction_count.saturating_add(1);
            }
        }
        self.current_memory_bytes = self.current_memory_bytes.saturating_add(entry_bytes);
        self.insertion_order.push_back(Arc::clone(&key));
        self.entries.insert(
            key,
            BucketStats {
                ewma_probed: observation.probed as f64,
                ewma_passed: passed as f64,
                raw_probed: observation.probed,
                raw_passed: passed,
                last_updated_tick: self.query_tick,
            },
        );
    }
}

fn posterior_std_err(mean: f64, effective_n: f64) -> f64 {
    let p = mean.clamp(0.0, 1.0);
    ((p * (1.0 - p)) / (effective_n.max(1.0) + 1.0)).sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unit_vec(dim: usize, state: &mut u64) -> Vec<f32> {
        let mut next = || {
            *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = *state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (((z ^ (z >> 31)) >> 40) as f32 / 8_388_607.5_f32) - 1.0
        };
        let mut v = Vec::with_capacity(dim);
        let mut norm = 0.0f64;
        for _ in 0..dim {
            let x = next();
            norm += f64::from(x) * f64::from(x);
            v.push(x);
        }
        let inv = 1.0 / norm.sqrt().max(1e-9);
        for x in &mut v {
            *x = (f64::from(*x) * inv) as f32;
        }
        v
    }

    fn perturbed(base: &[f32], noise_scale: f32, state: &mut u64) -> Vec<f32> {
        let mut out = base.to_vec();
        let mut norm = 0.0f64;
        for x in &mut out {
            *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = *state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            let n = ((((z ^ (z >> 31)) >> 40) as f32 / 8_388_607.5_f32) - 1.0) * noise_scale;
            *x += n;
            norm += f64::from(*x) * f64::from(*x);
        }
        let inv = 1.0 / norm.sqrt().max(1e-9);
        for x in &mut out {
            *x = (f64::from(*x) * inv) as f32;
        }
        out
    }

    fn cosine(a: &[f32], b: &[f32]) -> f64 {
        a.iter()
            .zip(b)
            .map(|(&x, &y)| f64::from(x) * f64::from(y))
            .sum()
    }

    #[test]
    fn independent_correlated_and_anticorrelated_neighborhoods_beat_global_baseline_on_holdout() {
        let dim = 64usize;
        let n_docs = 2_000usize;
        let n_clusters = 10usize; // 200 docs/cluster -> EXACTLY 10.0% global selectivity!
        let mut state = 0x2967_A110_C0DE_0001u64;
        let centroids: Vec<Vec<f32>> = (0..n_clusters).map(|_| unit_vec(dim, &mut state)).collect();

        // Build 3 predicates with IDENTICAL 10.0% global selectivity (200/2000 eligible):
        //  - "indep": i % 10 == 0 (10% everywhere)
        //  - "corr":  cluster == 0 (100% near centroid[0], 0% elsewhere)
        //  - "anti":  cluster == 9 (0% near centroid[0], 100% near centroid[9])
        let mut docs: Vec<(usize, Vec<f32>, bool, bool, bool)> = Vec::with_capacity(n_docs);
        for i in 0..n_docs {
            let c = i % n_clusters;
            let emb = perturbed(&centroids[c], 0.08, &mut state);
            docs.push((
                i,
                emb,
                (i / n_clusters).is_multiple_of(n_clusters),
                c == 0,
                c == 9,
            ));
        }
        assert_eq!(docs.iter().filter(|d| d.2).count(), 200);
        assert_eq!(docs.iter().filter(|d| d.3).count(), 200);
        assert_eq!(docs.iter().filter(|d| d.4).count(), 200);

        let mut estimator = LocalPassRateEstimator::new(LocalPassRateConfig::default(), 1, Some(1));
        let query_center = &centroids[0];
        let train_queries: Vec<Vec<f32>> = (0..12)
            .map(|_| perturbed(query_center, 0.03, &mut state))
            .collect();
        let holdout_queries: Vec<Vec<f32>> = (0..20)
            .map(|_| perturbed(query_center, 0.03, &mut state))
            .collect();

        let probe_top = |q: &[f32], pred_idx: usize, top: usize| -> (u64, u64) {
            let mut scored: Vec<(f64, bool)> = docs
                .iter()
                .map(|d| {
                    let pass = match pred_idx {
                        0 => d.2,
                        1 => d.3,
                        _ => d.4,
                    };
                    (cosine(q, &d.1), pass)
                })
                .collect();
            scored.sort_by(|a, b| b.0.total_cmp(&a.0));
            let passed = scored.iter().take(top).filter(|(_, ok)| *ok).count() as u64;
            (top as u64, passed)
        };

        // Train on training split only
        for (pred_idx, pred_name) in [(0, "indep"), (1, "corr"), (2, "anti")] {
            for q in &train_queries {
                let (probed, passed) = probe_top(q, pred_idx, 40);
                estimator.observe(
                    LocalPassRateQuery {
                        tenant_id: "tenant_a",
                        predicate_signature: pred_name,
                        query_vector: q,
                        global_eligible_docs: 200,
                        total_vector_docs: n_docs,
                        snapshot_generation: 1,
                        source_epoch: Some(1),
                    },
                    LiveBatchObservation { probed, passed },
                );
            }
        }

        // Evaluate strictly on holdout queries!
        let mut global_mae_sum = 0.0f64;
        let mut local_mae_sum = 0.0f64;
        let mut global_wrong_plans = 0usize;
        let mut local_wrong_plans = 0usize;
        let mut global_refill_rounds = 0usize;
        let mut local_refill_rounds = 0usize;
        let mut total_evals = 0usize;
        let k = 10usize;

        for (pred_idx, pred_name) in [(0, "indep"), (1, "corr"), (2, "anti")] {
            for q in &holdout_queries {
                let (probed, passed) = probe_top(q, pred_idx, 64);
                let actual_rate = passed as f64 / probed as f64;
                let est = estimator.estimate(
                    LocalPassRateQuery {
                        tenant_id: "tenant_a",
                        predicate_signature: pred_name,
                        query_vector: q,
                        global_eligible_docs: 200,
                        total_vector_docs: n_docs,
                        snapshot_generation: 1,
                        source_epoch: Some(1),
                    },
                    None,
                );
                // Global estimate stays strictly separate from observed local survival.
                assert!((est.global_pass_rate - 0.10).abs() < 1e-12);
                assert!(est.observed_local_pass_rate.is_some());

                global_mae_sum += (est.global_pass_rate - actual_rate).abs();
                local_mae_sum += (est.combined_pass_rate - actual_rate).abs();

                // Simulate plan choice (vector-first acceptable iff true local rate >= 0.25)
                // and refill rounds when sizing initial window from estimated rate.
                let true_allows_vfirst = actual_rate >= 0.25;
                let global_picks_vfirst = est.global_pass_rate >= 0.25;
                let local_picks_vfirst = est.conservative_pass_rate >= 0.25;
                if global_picks_vfirst != true_allows_vfirst {
                    global_wrong_plans += 1;
                }
                if local_picks_vfirst != true_allows_vfirst {
                    local_wrong_plans += 1;
                }

                let refills_needed = |est_rate: f64| -> usize {
                    let mut w = ((k as f64 / est_rate.max(0.01)).ceil() as usize).max(k);
                    let mut rounds = 1usize;
                    while (w as f64 * actual_rate) < k as f64 && w < n_docs {
                        w = (w * 2).min(n_docs);
                        rounds += 1;
                    }
                    rounds
                };
                global_refill_rounds += refills_needed(est.global_pass_rate);
                local_refill_rounds += refills_needed(est.conservative_pass_rate);
                total_evals += 1;
            }
        }

        let global_mae = global_mae_sum / total_evals as f64;
        let local_mae = local_mae_sum / total_evals as f64;
        assert!(
            local_mae < global_mae * 0.25,
            "local estimator MAE ({local_mae:.4}) should be much lower than global baseline ({global_mae:.4})"
        );
        assert!(
            local_wrong_plans < global_wrong_plans,
            "local wrong-plan count ({local_wrong_plans}) must improve over global ({global_wrong_plans})"
        );
        assert!(
            local_refill_rounds <= global_refill_rounds,
            "local refill rounds ({local_refill_rounds}) should not exceed global ({global_refill_rounds})"
        );
    }

    #[test]
    fn cold_start_invalidation_tenant_isolation_and_bounded_memory_hold() {
        let mut state = 0x2967_5AFE_0000_0002u64;
        let q = unit_vec(32, &mut state);
        let cfg = LocalPassRateConfig {
            max_entries: 16,
            max_memory_bytes: 4_096,
            max_age_queries: 5,
            ..Default::default()
        };
        let mut est = LocalPassRateEstimator::new(cfg, 1, Some(10));

        // 1. Cold start falls back deterministically to global selectivity.
        let cold = est.estimate(
            LocalPassRateQuery {
                tenant_id: "t1",
                predicate_signature: "space=s1",
                query_vector: &q,
                global_eligible_docs: 100,
                total_vector_docs: 1_000,
                snapshot_generation: 1,
                source_epoch: Some(10),
            },
            None,
        );
        assert_eq!(
            cold.fallback_reason,
            Some(LocalPassRateFallbackReason::ColdStart)
        );
        assert!((cold.combined_pass_rate - 0.10).abs() < 1e-12);
        assert_eq!(cold.observed_local_pass_rate, None);

        // 2. Tenant isolation: correlated observations in tenant `t1` NEVER affect `t2`.
        est.observe(
            LocalPassRateQuery {
                tenant_id: "t1",
                predicate_signature: "space=s1",
                query_vector: &q,
                global_eligible_docs: 100,
                total_vector_docs: 1_000,
                snapshot_generation: 1,
                source_epoch: Some(10),
            },
            LiveBatchObservation {
                probed: 100,
                passed: 95,
            },
        );
        let t1 = est.estimate(
            LocalPassRateQuery {
                tenant_id: "t1",
                predicate_signature: "space=s1",
                query_vector: &q,
                global_eligible_docs: 100,
                total_vector_docs: 1_000,
                snapshot_generation: 1,
                source_epoch: Some(10),
            },
            None,
        );
        let t2 = est.estimate(
            LocalPassRateQuery {
                tenant_id: "t2",
                predicate_signature: "space=s1",
                query_vector: &q,
                global_eligible_docs: 100,
                total_vector_docs: 1_000,
                snapshot_generation: 1,
                source_epoch: Some(10),
            },
            None,
        );
        assert!(t1.combined_pass_rate > 0.80);
        assert_eq!(
            t2.fallback_reason,
            Some(LocalPassRateFallbackReason::ColdStart)
        );
        assert!((t2.combined_pass_rate - 0.10).abs() < 1e-12);

        // 3. Update invalidation resets stale stats immediately on generation / epoch change.
        let after_update = est.estimate(
            LocalPassRateQuery {
                tenant_id: "t1",
                predicate_signature: "space=s1",
                query_vector: &q,
                global_eligible_docs: 100,
                total_vector_docs: 1_000,
                snapshot_generation: 2,
                source_epoch: Some(11),
            },
            None,
        );
        assert_eq!(
            after_update.fallback_reason,
            Some(LocalPassRateFallbackReason::StaleEvidence)
        );
        assert_eq!(est.invalidation_count(), 1);
        assert_eq!(est.entry_count(), 0);

        // 4. Bounded memory holds under 1,000 distinct tenant/predicate inserts.
        for i in 0..1_000usize {
            let pred = format!("pred_{i:04}");
            est.observe(
                LocalPassRateQuery {
                    tenant_id: "tenant_burst",
                    predicate_signature: &pred,
                    query_vector: &q,
                    global_eligible_docs: 100,
                    total_vector_docs: 1_000,
                    snapshot_generation: 2,
                    source_epoch: Some(11),
                },
                LiveBatchObservation {
                    probed: 32,
                    passed: 16,
                },
            );
            assert!(est.entry_count() <= cfg.max_entries);
            assert!(est.current_memory_bytes() <= cfg.max_memory_bytes);
        }
        assert!(est.eviction_count() > 0);
    }

    #[test]
    fn expired_evidence_resets_before_new_observation_and_falls_back_to_sparse() {
        let mut state = 0x2967_57A1_0000_0003u64;
        let q = unit_vec(32, &mut state);
        let cfg = LocalPassRateConfig {
            max_age_queries: 2,
            ..Default::default()
        };
        let mut est = LocalPassRateEstimator::new(cfg, 1, Some(1));
        let query = LocalPassRateQuery {
            tenant_id: "tenant_a",
            predicate_signature: "space=s1",
            query_vector: &q,
            global_eligible_docs: 100,
            total_vector_docs: 1_000,
            snapshot_generation: 1,
            source_epoch: Some(1),
        };

        // Record heavy positive evidence, then advance until the entry expires.
        est.observe(
            query,
            LiveBatchObservation {
                probed: 1_000,
                passed: 1_000,
            },
        );
        // Shared Arc<BucketKey> is referenced exactly twice (map + insertion_order).
        assert_eq!(est.entries.len(), 1);
        assert_eq!(est.insertion_order.len(), 1);
        let key_arc = est.insertion_order.front().unwrap();
        assert_eq!(Arc::strong_count(key_arc), 2);
        assert_eq!(est.current_memory_bytes(), key_arc.estimated_bytes());

        let mut stale_seen = false;
        for _ in 0..4 {
            let e = est.estimate(query, None);
            if e.fallback_reason == Some(LocalPassRateFallbackReason::StaleEvidence) {
                stale_seen = true;
                break;
            }
        }
        assert!(stale_seen, "entry must expire to StaleEvidence");

        // Observing 0/1 after expiration must reset the expired 1000/1000 history
        // instead of reviving it, so the next estimate falls back to SparseEvidence.
        est.observe(
            query,
            LiveBatchObservation {
                probed: 1,
                passed: 0,
            },
        );
        let refreshed = est.estimate(query, None);
        assert_eq!(refreshed.observed_probed, 1);
        assert_eq!(refreshed.observed_passed, 0);
        assert_eq!(refreshed.observed_local_pass_rate, Some(0.0));
        assert_eq!(
            refreshed.fallback_reason,
            Some(LocalPassRateFallbackReason::SparseEvidence)
        );
        assert!((refreshed.combined_pass_rate - 0.10).abs() < 1e-12);
    }

    #[test]
    #[ignore = "manual release benchmark evaluating #2967 local pass-rate accuracy, refills, wrong-plan rate, and sampling cost"]
    fn bench_2967_local_pass_rate_evaluation() {
        let dim = 256usize;
        let n_docs = 4_000usize;
        let n_clusters = 10usize;
        let mut state = 0x2967_B34C_0000_0001u64;
        let centroids: Vec<Vec<f32>> = (0..n_clusters).map(|_| unit_vec(dim, &mut state)).collect();
        let mut docs = Vec::with_capacity(n_docs);
        for i in 0..n_docs {
            let c = i % n_clusters;
            let emb = perturbed(&centroids[c], 0.12, &mut state);
            docs.push((
                i,
                emb,
                (i / n_clusters).is_multiple_of(n_clusters),
                c == 0,
                c == 9,
            ));
        }

        let mut estimator = LocalPassRateEstimator::new(LocalPassRateConfig::default(), 1, Some(1));
        let train_qs: Vec<Vec<f32>> = (0..20)
            .map(|_| perturbed(&centroids[0], 0.04, &mut state))
            .collect();
        let eval_qs: Vec<Vec<f32>> = (0..50)
            .map(|_| perturbed(&centroids[0], 0.04, &mut state))
            .collect();

        let probe_top = |q: &[f32], pred_idx: usize, top: usize| -> (u64, u64) {
            let mut scored: Vec<(f64, bool)> = docs
                .iter()
                .map(|d| {
                    let ok = match pred_idx {
                        0 => d.2,
                        1 => d.3,
                        _ => d.4,
                    };
                    (cosine(q, &d.1), ok)
                })
                .collect();
            scored.sort_by(|a, b| b.0.total_cmp(&a.0));
            let passed = scored.iter().take(top).filter(|(_, ok)| *ok).count() as u64;
            (top as u64, passed)
        };

        for (pred_idx, pred_name) in [
            (0, "independent"),
            (1, "correlated"),
            (2, "anti_correlated"),
        ] {
            for q in &train_qs {
                let (probed, passed) = probe_top(q, pred_idx, 40);
                estimator.observe(
                    LocalPassRateQuery {
                        tenant_id: "mem_user_1",
                        predicate_signature: pred_name,
                        query_vector: q,
                        global_eligible_docs: 400,
                        total_vector_docs: n_docs,
                        snapshot_generation: 1,
                        source_epoch: Some(1),
                    },
                    LiveBatchObservation { probed, passed },
                );
            }
        }

        for (pred_idx, pred_name) in [
            (0, "independent"),
            (1, "correlated"),
            (2, "anti_correlated"),
        ] {
            let mut g_mae = 0.0;
            let mut l_mae = 0.0;
            let mut g_wrong = 0usize;
            let mut l_wrong = 0usize;
            let mut g_refills = 0usize;
            let mut l_refills = 0usize;
            let mut cost_ns = 0u64;
            for q in &eval_qs {
                let (probed, passed) = probe_top(q, pred_idx, 64);
                let actual = passed as f64 / probed as f64;
                let est = estimator.estimate(
                    LocalPassRateQuery {
                        tenant_id: "mem_user_1",
                        predicate_signature: pred_name,
                        query_vector: q,
                        global_eligible_docs: 400,
                        total_vector_docs: n_docs,
                        snapshot_generation: 1,
                        source_epoch: Some(1),
                    },
                    None,
                );
                cost_ns += est.sampling_cost_nanos;
                g_mae += (est.global_pass_rate - actual).abs();
                l_mae += (est.combined_pass_rate - actual).abs();
                let true_vf = actual >= 0.25;
                if (est.global_pass_rate >= 0.25) != true_vf {
                    g_wrong += 1;
                }
                if (est.conservative_pass_rate >= 0.25) != true_vf {
                    l_wrong += 1;
                }
                let refills = |rate: f64| -> usize {
                    let mut w = ((10.0 / rate.max(0.01)).ceil() as usize).max(10);
                    let mut r = 1;
                    while (w as f64 * actual) < 10.0 && w < n_docs {
                        w = (w * 2).min(n_docs);
                        r += 1;
                    }
                    r
                };
                g_refills += refills(est.global_pass_rate);
                l_refills += refills(est.conservative_pass_rate);
            }
            println!(
                "BENCH_2967[{pred_name}]: global_mae={:.4} local_mae={:.4} wrong_plan(global={g_wrong}/50,local={l_wrong}/50) refills(global={g_refills},local={l_refills}) avg_est_ns={}",
                g_mae / eval_qs.len() as f64,
                l_mae / eval_qs.len() as f64,
                cost_ns / eval_qs.len() as u64,
            );
        }
    }
}
