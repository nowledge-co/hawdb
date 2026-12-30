// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Offline evaluation of a learned hybrid vector plan selector against an
//! analytical cost baseline over **real measured HawDB out-of-core forced-plan
//! traces** under time, unseen-dataset, unseen-query-family, missing-feature,
//! and out-of-distribution scale drift (#2968).
//!
//! Each trace executes three real legal plans directly on HawDB's out-of-core
//! search projection (`SearchOutOfCoreReader` with DiskANN + raw Float32
//! vectors):
//!   1. `ExactPrefilter`: `SearchCandidateRequest::vector(...).with_exact_vector_search()`
//!      (also serves as the independent exhaustive reference oracle for recall
//!      and underfill).
//!   2. `FilteredDiskAnn`: `SearchCandidateRequest::vector(...)` with metadata
//!      filter pushdown through DiskANN.
//!   3. `VectorFirstPostfilter`: unfiltered DiskANN top-window retrieval
//!      followed by host-side eligible-ID membership filtering.
//!
//! Legality uses only planning-time engine capabilities (`exact_requested`,
//! `raw_vectors_available`, `diskann_available`) and NEVER leaks ground-truth
//! local survival. Local pass-rate features are estimated strictly from the
//! training split's SimHash buckets (never from test-split ground truth).
//!
//! No production dependency, persisted model, or runtime default change is
//! introduced by this offline experiment.

use hawdb::{
    EmbeddedReadSnapshot, EmbeddedReadSnapshotBudget, EmbeddedStoreHandle,
    EmbeddedStoreOpenOptions, GraphMode, IncrementalSearchMaintenanceOptions,
    SearchCandidateRequest, SearchDocument, SearchOutOfCoreGenerationBuildOptions,
    SearchOutOfCoreGenerationWriter, SearchOutOfCoreStorageFormat, SearchProjectionKind,
    SearchProjectionRow,
};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Instant;

const DEFAULT_SEED: u64 = 0x2968_E7A1_0000_0001;
const NUM_FEATURES: usize = 8;
const QUALITY_RECALL_FLOOR: f64 = 0.90;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
enum PlanKind {
    ExactPrefilter,
    FilteredDiskAnn,
    VectorFirstPostfilter,
}

impl PlanKind {
    const ALL: [Self; 3] = [
        Self::ExactPrefilter,
        Self::FilteredDiskAnn,
        Self::VectorFirstPostfilter,
    ];

    fn idx(self) -> usize {
        match self {
            Self::ExactPrefilter => 0,
            Self::FilteredDiskAnn => 1,
            Self::VectorFirstPostfilter => 2,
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
    /// Planning-time local pass-rate observation from prior training-split
    /// SimHash bucket statistics only (never test-split truth). May be `None`.
    local_pass_rate: Option<f64>,
    outcomes: [PlanOutcome; 3],
}

impl TraceSample {
    /// Plan legality derived strictly from planning-time capabilities.
    /// Ground-truth local survival is never consulted here.
    fn legal_plans(&self) -> Vec<PlanKind> {
        self.outcomes
            .iter()
            .filter(|o| {
                if !o.legal {
                    return false;
                }
                match o.plan {
                    PlanKind::ExactPrefilter => self.raw_vectors_available,
                    PlanKind::FilteredDiskAnn | PlanKind::VectorFirstPostfilter => {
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

    /// Fastest legal measured plan that satisfies quality qualification
    /// (`recall >= 0.90` and no underfill; falls back to fastest legal plan).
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

/// Standalone analytical baseline using only planning-time cardinality and
/// optional prior-observed local pass rate, calibrated to `main`'s out-of-core
/// `SearchOutOfCoreReader` paths (`ExactPrefilter`, `FilteredDiskAnn`, and
/// bounded `VectorFirstPostfilter`).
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
        .map(|l| l.clamp(0.0, 1.0))
        .unwrap_or(global_pass);
    let dim = sample.dimension.max(1) as f64;
    let eff_k = sample.top_k.saturating_add(sample.offset).max(1) as f64;

    // On `main` (prior to #2963 direct eligible-ordinal scan), scalar exact
    // scans the full raw vector segment and checks membership per row.
    let cost_exact = total * (0.45 + dim * 0.005) + eligible * 0.25 + 40.0;
    let nav_beam = eff_k.max(48.0);
    let ann_hops = total.ln().max(1.0);
    let filtered_penalty = (1.0 / pass_rate.max(0.05)).sqrt().min(3.0);
    let cost_filtered = nav_beam * ann_hops * (0.35 + dim * 0.004) * filtered_penalty;
    // Host vector-first post-filter requires high estimated local pass rate to
    // avoid underfill on its bounded 4*k window.
    let cost_vector_first = if pass_rate >= 0.70 {
        let vf_window = (eff_k * 4.0).max(32.0);
        vf_window * ann_hops * (0.35 + dim * 0.004) + vf_window * 0.4
    } else {
        f64::INFINITY
    };

    legal
        .into_iter()
        .min_by(|&a, &b| {
            let ca = match a {
                PlanKind::ExactPrefilter => cost_exact,
                PlanKind::FilteredDiskAnn => cost_filtered,
                PlanKind::VectorFirstPostfilter => cost_vector_first,
            };
            let cb = match b {
                PlanKind::ExactPrefilter => cost_exact,
                PlanKind::FilteredDiskAnn => cost_filtered,
                PlanKind::VectorFirstPostfilter => cost_vector_first,
            };
            ca.total_cmp(&cb).then_with(|| a.idx().cmp(&b.idx()))
        })
        .expect("at least one legal plan")
}

/// Extracts an 8-element planning-time feature vector. Returns `None` when
/// `local_pass_rate` is missing (triggering deterministic analytical fallback).
fn extract_features(sample: &TraceSample) -> Option<[f64; NUM_FEATURES]> {
    let local = sample.local_pass_rate?;
    if !local.is_finite() {
        return None;
    }
    let total = sample.total_docs.max(1) as f64;
    let eligible = sample.eligible_docs as f64;
    let global_pass = (eligible / total).clamp(0.0, 1.0);
    let eff_k = sample.top_k.saturating_add(sample.offset).max(1) as f64;
    Some([
        1.0,
        (total + 1.0).ln(),
        (eligible + 1.0).ln(),
        global_pass,
        local.clamp(0.0, 1.0),
        (sample.dimension as f64 + 1.0).ln(),
        (eff_k + 1.0).ln(),
        global_pass * (eligible + 1.0).ln(),
    ])
}

#[derive(Debug, Clone)]
struct LearnedSelector {
    mean: [f64; NUM_FEATURES],
    std: [f64; NUM_FEATURES],
    weights: [[f64; NUM_FEATURES]; 3],
    ood_z_limit: f64,
}

impl LearnedSelector {
    fn footprint_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn fit(train: &[TraceSample], lambda: f64) -> Self {
        let mut feats = Vec::with_capacity(train.len());
        for s in train {
            if let Some(f) = extract_features(s) {
                feats.push((f, s));
            }
        }
        assert!(
            feats.len() >= 20,
            "need enough complete training traces to fit offline model"
        );
        let n = feats.len() as f64;
        let mut mean = [0.0f64; NUM_FEATURES];
        let mut std = [1.0f64; NUM_FEATURES];
        for j in 1..NUM_FEATURES {
            mean[j] = feats.iter().map(|(f, _)| f[j]).sum::<f64>() / n;
            let var = feats
                .iter()
                .map(|(f, _)| (f[j] - mean[j]).powi(2))
                .sum::<f64>()
                / n;
            std[j] = var.sqrt().max(1e-4);
        }

        let standardize = |f: &[f64; NUM_FEATURES]| -> [f64; NUM_FEATURES] {
            let mut z = [0.0f64; NUM_FEATURES];
            z[0] = 1.0;
            for j in 1..NUM_FEATURES {
                z[j] = (f[j] - mean[j]) / std[j];
            }
            z
        };

        let mut weights = [[0.0f64; NUM_FEATURES]; 3];
        for plan in PlanKind::ALL {
            let mut xtx = [[0.0f64; NUM_FEATURES]; NUM_FEATURES];
            let mut xty = [0.0f64; NUM_FEATURES];
            for (f, sample) in &feats {
                let outcome = sample.outcome(plan);
                if !outcome.legal {
                    continue;
                }
                let z = standardize(f);
                // Latency-only objective: predicts log(latency_ms) of each legal plan.
                let y = outcome.latency_ms.max(1e-4).ln();
                for i in 0..NUM_FEATURES {
                    xty[i] += z[i] * y;
                    for j in 0..NUM_FEATURES {
                        xtx[i][j] += z[i] * z[j];
                    }
                }
            }
            for (i, row) in xtx.iter_mut().enumerate().skip(1) {
                row[i] += lambda;
            }
            xtx[0][0] += 1e-6;
            weights[plan.idx()] = solve_linear_system(xtx, xty);
        }

        Self {
            mean,
            std,
            weights,
            ood_z_limit: 3.5,
        }
    }

    fn select(&self, sample: &TraceSample) -> (PlanKind, &'static str, u64, u64) {
        let legal = sample.legal_plans();
        if legal.len() == 1 {
            return (legal[0], "only_legal_plan", 0, 0);
        }
        let t_feat = Instant::now();
        let Some(raw) = extract_features(sample) else {
            let feat_ns = u64::try_from(t_feat.elapsed().as_nanos()).unwrap_or(u64::MAX);
            return (
                analytical_select(sample),
                "fallback_missing_feature",
                feat_ns,
                0,
            );
        };
        let mut z = [0.0f64; NUM_FEATURES];
        z[0] = 1.0;
        let mut ood = false;
        for j in 1..NUM_FEATURES {
            let val = (raw[j] - self.mean[j]) / self.std[j];
            if !val.is_finite() || val.abs() > self.ood_z_limit {
                ood = true;
                break;
            }
            z[j] = val;
        }
        let feat_ns = u64::try_from(t_feat.elapsed().as_nanos()).unwrap_or(u64::MAX);
        if ood {
            return (analytical_select(sample), "fallback_ood", feat_ns, 0);
        }

        let t_inf = Instant::now();
        let chosen = legal
            .into_iter()
            .min_by(|&a, &b| {
                let pa = dot(&self.weights[a.idx()], &z);
                let pb = dot(&self.weights[b.idx()], &z);
                pa.total_cmp(&pb).then_with(|| a.idx().cmp(&b.idx()))
            })
            .expect("at least one legal plan");
        let inf_ns = u64::try_from(t_inf.elapsed().as_nanos()).unwrap_or(u64::MAX);
        (chosen, "learned_model", feat_ns, inf_ns)
    }
}

fn dot(a: &[f64; NUM_FEATURES], b: &[f64; NUM_FEATURES]) -> f64 {
    a.iter().zip(b.iter()).map(|(x, y)| x * y).sum()
}

fn solve_linear_system(
    mut a: [[f64; NUM_FEATURES]; NUM_FEATURES],
    mut b: [f64; NUM_FEATURES],
) -> [f64; NUM_FEATURES] {
    for col in 0..NUM_FEATURES {
        let mut pivot = col;
        let mut max_val = a[col][col].abs();
        for (row, row_vals) in a.iter().enumerate().skip(col + 1) {
            if row_vals[col].abs() > max_val {
                max_val = row_vals[col].abs();
                pivot = row;
            }
        }
        if max_val < 1e-12 {
            continue;
        }
        if pivot != col {
            a.swap(col, pivot);
            b.swap(col, pivot);
        }
        let diag = a[col][col];
        let (head, tail) = a.split_at_mut(col + 1);
        let pivot_row = &head[col];
        for (offset, row_vals) in tail.iter_mut().enumerate() {
            let row = col + 1 + offset;
            let factor = row_vals[col] / diag;
            for (dst, &src) in row_vals[col..].iter_mut().zip(&pivot_row[col..]) {
                *dst -= factor * src;
            }
            b[row] -= factor * b[col];
        }
    }
    let mut x = [0.0f64; NUM_FEATURES];
    for row in (0..NUM_FEATURES).rev() {
        let mut sum = b[row];
        for col in (row + 1)..NUM_FEATURES {
            sum -= a[row][col] * x[col];
        }
        x[row] = if a[row][row].abs() > 1e-12 {
            sum / a[row][row]
        } else {
            0.0
        };
    }
    x
}

// --- Deterministic PRNG & Real Clustered Corpus Builders ---

fn next_u64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn next_f64(state: &mut u64) -> f64 {
    (next_u64(state) >> 11) as f64 / ((1u64 << 53) as f64)
}

fn unit_vec(dim: usize, state: &mut u64) -> Vec<f32> {
    let mut v: Vec<f32> = (0..dim)
        .map(|_| (next_f64(state) * 2.0 - 1.0) as f32)
        .collect();
    normalize(&mut v);
    v
}

fn perturbed(center: &[f32], noise: f32, state: &mut u64) -> Vec<f32> {
    let mut v: Vec<f32> = center
        .iter()
        .map(|&c| c + ((next_f64(state) * 2.0 - 1.0) as f32) * noise)
        .collect();
    normalize(&mut v);
    v
}

fn normalize(v: &mut [f32]) {
    let norm = v
        .iter()
        .map(|&x| f64::from(x) * f64::from(x))
        .sum::<f64>()
        .sqrt();
    if norm > 1e-9 {
        for x in v.iter_mut() {
            *x = (f64::from(*x) / norm) as f32;
        }
    }
}

fn simhash_bucket(v: &[f32], bits: u32) -> u64 {
    let mut bucket = 0u64;
    for bit in 0..bits {
        let mut dot = 0.0f64;
        let mut state =
            0x2968_51A4_0000_0001u64 ^ (u64::from(bit) + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        for &coord in v {
            let sign = if (next_u64(&mut state) & 1) == 0 {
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
    bucket
}

struct TempDir(PathBuf);

impl TempDir {
    fn create(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "hawdb-learned-eval-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct MeasuredCorpus {
    name: &'static str,
    dim: usize,
    doc_count: usize,
    centroids: Vec<Vec<f32>>,
    eligible_by_filter: HashMap<(&'static str, &'static str), HashSet<String>>,
    _dir: TempDir,
    handle: EmbeddedStoreHandle,
}

impl MeasuredCorpus {
    fn build(
        name: &'static str,
        doc_count: usize,
        dim: usize,
        n_clusters: usize,
        state: &mut u64,
    ) -> Self {
        let dir = TempDir::create(name);
        let search_dir = dir.path().join("search_projection");
        std::fs::create_dir_all(&search_dir).expect("create search dir");

        let centroids: Vec<Vec<f32>> = (0..n_clusters).map(|_| unit_vec(dim, state)).collect();
        let mut eligible_by_filter: HashMap<(&'static str, &'static str), HashSet<String>> =
            HashMap::new();
        let mut docs: Vec<SearchDocument> = Vec::with_capacity(doc_count);

        for i in 0..doc_count {
            let cluster = i % n_clusters;
            let emb = perturbed(&centroids[cluster], 0.14, state);
            let ext_id = format!("{name}_doc_{i:05}");
            let mut metadata = BTreeMap::new();

            // Independent predicates across clusters:
            let sel_val = if i.is_multiple_of(20) { "yes" } else { "no" };
            let med_val = if (i % 10) < 3 { "yes" } else { "no" };
            let broad_val = if (i % 5) != 0 { "yes" } else { "no" };
            // Correlated predicate: matches cluster 0 heavily (~100% locally) + small noise.
            let corr_val = if cluster == 0 { "yes" } else { "no" };
            // Anti-correlated predicate: NEVER matches cluster 0 (0% locally!),
            // matches distant clusters 1..3 (~25-30% globally).
            let anti_val = if cluster == 1 || cluster == 2 {
                "yes"
            } else {
                "no"
            };

            metadata.insert("f_sel".to_string(), sel_val.to_string());
            metadata.insert("f_med".to_string(), med_val.to_string());
            metadata.insert("f_broad".to_string(), broad_val.to_string());
            metadata.insert("f_corr".to_string(), corr_val.to_string());
            metadata.insert("f_anti".to_string(), anti_val.to_string());

            for (k, v) in [
                ("f_sel", sel_val),
                ("f_med", med_val),
                ("f_broad", broad_val),
                ("f_corr", corr_val),
                ("f_anti", anti_val),
            ] {
                if v == "yes" {
                    eligible_by_filter
                        .entry((k, "yes"))
                        .or_default()
                        .insert(ext_id.clone());
                }
            }

            docs.push(
                SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: ext_id,
                    title: String::new(),
                    body: format!("cluster {cluster} doc {i}"),
                    embedding: Some(emb),
                    source_id: None,
                    metadata,
                }
                .into_document(),
            );
        }
        docs.sort_by(|a, b| a.id.cmp(&b.id));

        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &search_dir,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .expect("create ooc writer")
        .with_storage_format(SearchOutOfCoreStorageFormat::default());
        for doc in docs {
            writer.push(doc).expect("push doc");
        }
        writer.finish().expect("finish ooc build");

        let (handle, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::with_search_projection(
                dir.path().join("graph"),
                &search_dir,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default()),
        )
        .expect("open embedded handle");

        Self {
            name,
            dim,
            doc_count,
            centroids,
            eligible_by_filter,
            _dir: dir,
            handle,
        }
    }
}

struct QuerySpec {
    time_epoch: u32,
    query_family: &'static str,
    filter_key: &'static str,
    top_k: usize,
    query_vec: Vec<f32>,
    allow_local_feature: bool,
}

fn measure_forced_plans_on_snapshot(
    snapshot: &mut EmbeddedReadSnapshot<'_>,
    corpus: &MeasuredCorpus,
    spec: &QuerySpec,
    prior_local_pass_rate: Option<f64>,
) -> (TraceSample, f64) {
    let eligible_set = corpus
        .eligible_by_filter
        .get(&(spec.filter_key, "yes"))
        .expect("filter key exists");
    let eligible_docs = eligible_set.len();
    let mut filters = BTreeMap::new();
    filters.insert("kind".to_string(), "memory".to_string());
    filters.insert(spec.filter_key.to_string(), "yes".to_string());

    // 1. Real forced ExactPrefilter (also serves as independent exhaustive oracle).
    let exact_req = SearchCandidateRequest::vector(spec.query_vec.clone(), spec.top_k)
        .with_metadata_filters(filters.clone())
        .with_exact_vector_search();
    let t0 = Instant::now();
    let exact_out = snapshot
        .search_candidates_with_report(&exact_req)
        .expect("exact prefilter search");
    let exact_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let exact_ids: Vec<String> = exact_out
        .into_bounded()
        .result
        .hits
        .into_iter()
        .filter_map(|h| h.external_id)
        .collect();
    let oracle_set: HashSet<&str> = exact_ids.iter().map(String::as_str).collect();
    let target_hits = exact_ids.len().min(spec.top_k);

    // 2. Real forced FilteredDiskAnn.
    let diskann_req = SearchCandidateRequest::vector(spec.query_vec.clone(), spec.top_k)
        .with_metadata_filters(filters);
    let t1 = Instant::now();
    let diskann_out = snapshot
        .search_candidates_with_report(&diskann_req)
        .expect("filtered diskann search");
    let diskann_ms = t1.elapsed().as_secs_f64() * 1000.0;
    let diskann_ids: Vec<String> = diskann_out
        .into_bounded()
        .result
        .hits
        .into_iter()
        .filter_map(|h| h.external_id)
        .collect();
    let diskann_recall = compute_recall(&diskann_ids, &oracle_set, target_hits);
    let diskann_underfill = diskann_ids.len() < target_hits;

    // 3. Real forced VectorFirstPostfilter (unfiltered DiskANN bounded window +
    //    host-side membership filtering against the eligible ID set).
    let vf_window = spec.top_k.saturating_mul(4).max(32);
    let vf_req = SearchCandidateRequest::vector(spec.query_vec.clone(), vf_window);
    let t2 = Instant::now();
    let vf_out = snapshot
        .search_candidates_with_report(&vf_req)
        .expect("vector-first unfiltered diskann search");
    let vf_raw_ids: Vec<String> = vf_out
        .into_bounded()
        .result
        .hits
        .into_iter()
        .filter_map(|h| h.external_id)
        .collect();
    let vf_probed = vf_raw_ids.len().max(1);
    let vf_surviving: Vec<String> = vf_raw_ids
        .into_iter()
        .filter(|id| eligible_set.contains(id))
        .collect();
    let vf_ms = t2.elapsed().as_secs_f64() * 1000.0;
    let observed_window_survival = (vf_surviving.len() as f64 / vf_probed as f64).clamp(0.0, 1.0);
    let vf_ids: Vec<String> = vf_surviving.into_iter().take(spec.top_k).collect();
    let vf_recall = compute_recall(&vf_ids, &oracle_set, target_hits);
    let vf_underfill = vf_ids.len() < target_hits;

    let sample = TraceSample {
        time_epoch: spec.time_epoch,
        dataset: corpus.name,
        query_family: spec.query_family,
        total_docs: corpus.doc_count,
        eligible_docs,
        dimension: corpus.dim,
        top_k: spec.top_k,
        offset: 0,
        exact_requested: false,
        raw_vectors_available: true,
        diskann_available: true,
        local_pass_rate: if spec.allow_local_feature {
            prior_local_pass_rate
        } else {
            None
        },
        outcomes: [
            PlanOutcome {
                plan: PlanKind::ExactPrefilter,
                legal: true,
                latency_ms: exact_ms,
                recall: 1.0,
                underfill: false,
            },
            PlanOutcome {
                plan: PlanKind::FilteredDiskAnn,
                legal: true,
                latency_ms: diskann_ms,
                recall: diskann_recall,
                underfill: diskann_underfill,
            },
            PlanOutcome {
                plan: PlanKind::VectorFirstPostfilter,
                legal: true,
                latency_ms: vf_ms,
                recall: vf_recall,
                underfill: vf_underfill,
            },
        ],
    };
    (sample, observed_window_survival)
}

fn compute_recall(actual: &[String], oracle: &HashSet<&str>, target: usize) -> f64 {
    if target == 0 {
        return if actual.is_empty() { 1.0 } else { 0.0 };
    }
    let matched = actual
        .iter()
        .take(target)
        .filter(|id| oracle.contains(id.as_str()))
        .count();
    (matched.min(target) as f64) / (target as f64)
}

fn build_query_specs(
    corpus: &MeasuredCorpus,
    families: &[(&'static str, &'static str, usize)],
    epochs: std::ops::Range<u32>,
    queries_per_family_epoch: usize,
    top_k: usize,
    allow_local_feature: bool,
    state: &mut u64,
) -> Vec<QuerySpec> {
    let mut specs = Vec::new();
    for epoch in epochs {
        for &(family, filter_key, cluster_idx) in families {
            for _ in 0..queries_per_family_epoch {
                let c = cluster_idx % corpus.centroids.len();
                let q = perturbed(&corpus.centroids[c], 0.05, state);
                specs.push(QuerySpec {
                    time_epoch: epoch,
                    query_family: family,
                    filter_key,
                    top_k,
                    query_vec: q,
                    allow_local_feature,
                });
            }
        }
    }
    specs
}

fn collect_traces(
    corpus: &MeasuredCorpus,
    specs: &[QuerySpec],
    train_bucket_stats: &mut HashMap<(&'static str, u64), (f64, usize)>,
    update_bucket_stats: bool,
    fallback_to_global_prior: bool,
    drop_feature_rate: f64,
    state: &mut u64,
) -> Vec<TraceSample> {
    let budget = EmbeddedReadSnapshotBudget {
        max_rows: 16_384,
        max_payload_bytes: 64 * 1024 * 1024,
    };
    let mut traces = Vec::with_capacity(specs.len());
    corpus
        .handle
        .with_bounded_read_snapshot(budget, |snapshot| {
            // Warm OS page cache once before collecting measured timings.
            if let Some(first) = specs.first() {
                let _ = measure_forced_plans_on_snapshot(snapshot, corpus, first, None);
            }
            for spec in specs {
                let bucket = simhash_bucket(&spec.query_vec, 6);
                let global_prior = corpus
                    .eligible_by_filter
                    .get(&(spec.filter_key, "yes"))
                    .map_or(0.0, |s| s.len() as f64 / corpus.doc_count.max(1) as f64);
                let prior = if next_f64(state) < drop_feature_rate {
                    None
                } else {
                    train_bucket_stats
                        .get(&(spec.filter_key, bucket))
                        .map(|&(sum, cnt)| sum / (cnt.max(1) as f64))
                        .or_else(|| fallback_to_global_prior.then_some(global_prior))
                };
                let (sample, obs_survival) =
                    measure_forced_plans_on_snapshot(snapshot, corpus, spec, prior);
                if update_bucket_stats {
                    let entry = train_bucket_stats
                        .entry((spec.filter_key, bucket))
                        .or_insert((0.0, 0));
                    entry.0 += obs_survival;
                    entry.1 += 1;
                }
                traces.push(sample);
            }
            Ok(())
        })
        .expect("snapshot trace collection");
    traces
}

#[derive(Debug, Serialize)]
struct SplitMetrics {
    split: &'static str,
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
    fallback_missing_count: usize,
    fallback_ood_count: usize,
    mean_feature_ns: f64,
    mean_inference_ns: f64,
}

#[derive(Debug, Serialize)]
struct AdoptionGate {
    min_relative_regret_reduction: f64,
    min_abs_regret_reduction_ms: f64,
    max_p99_regression_ratio: f64,
    max_recall_drop_vs_analytical: f64,
    max_underfill_increase: f64,
    max_feature_plus_inference_us: f64,
    max_model_footprint_bytes: usize,
}

#[derive(Debug, Serialize)]
struct EvaluationReport {
    seed: u64,
    trace_source: &'static str,
    train_samples: usize,
    model_footprint_bytes: usize,
    gate: AdoptionGate,
    splits: Vec<SplitMetrics>,
    verdict: &'static str,
    verdict_reasons: Vec<String>,
}

fn pct(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * q).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn r4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}

fn evaluate_split(
    name: &'static str,
    traces: &[TraceSample],
    selector: &LearnedSelector,
) -> SplitMetrics {
    let n = traces.len().max(1) as f64;
    let mut o_lats = Vec::with_capacity(traces.len());
    let mut a_lats = Vec::with_capacity(traces.len());
    let mut l_lats = Vec::with_capacity(traces.len());
    let mut a_regret = 0.0;
    let mut l_regret = 0.0;
    let mut a_recall = 0.0;
    let mut l_recall = 0.0;
    let mut a_underfill = 0usize;
    let mut l_underfill = 0usize;
    let mut fb_missing = 0usize;
    let mut fb_ood = 0usize;
    let mut feat_ns_sum = 0u64;
    let mut inf_ns_sum = 0u64;

    for sample in traces {
        let oracle = sample.quality_qualified_oracle();
        o_lats.push(oracle.latency_ms);

        let a_plan = analytical_select(sample);
        assert!(sample.legal_plans().contains(&a_plan));
        let a_out = sample.outcome(a_plan);
        a_lats.push(a_out.latency_ms);
        a_regret += (a_out.latency_ms - oracle.latency_ms).max(0.0);
        a_recall += a_out.recall;
        if a_out.underfill {
            a_underfill += 1;
        }

        let (l_plan, reason, f_ns, i_ns) = selector.select(sample);
        assert!(sample.legal_plans().contains(&l_plan));
        let l_out = sample.outcome(l_plan);
        l_lats.push(l_out.latency_ms);
        l_regret += (l_out.latency_ms - oracle.latency_ms).max(0.0);
        l_recall += l_out.recall;
        if l_out.underfill {
            l_underfill += 1;
        }
        if reason == "fallback_missing_feature" {
            fb_missing += 1;
        } else if reason == "fallback_ood" {
            fb_ood += 1;
        }
        feat_ns_sum = feat_ns_sum.saturating_add(f_ns);
        inf_ns_sum = inf_ns_sum.saturating_add(i_ns);
    }

    o_lats.sort_by(f64::total_cmp);
    a_lats.sort_by(f64::total_cmp);
    l_lats.sort_by(f64::total_cmp);

    SplitMetrics {
        split: name,
        sample_count: traces.len(),
        oracle_p50_ms: r4(pct(&o_lats, 0.50)),
        oracle_p95_ms: r4(pct(&o_lats, 0.95)),
        oracle_p99_ms: r4(pct(&o_lats, 0.99)),
        analytical_p50_ms: r4(pct(&a_lats, 0.50)),
        analytical_p95_ms: r4(pct(&a_lats, 0.95)),
        analytical_p99_ms: r4(pct(&a_lats, 0.99)),
        analytical_mean_regret_ms: r4(a_regret / n),
        analytical_mean_recall: r4(a_recall / n),
        analytical_underfill_rate: r4(a_underfill as f64 / n),
        learned_p50_ms: r4(pct(&l_lats, 0.50)),
        learned_p95_ms: r4(pct(&l_lats, 0.95)),
        learned_p99_ms: r4(pct(&l_lats, 0.99)),
        learned_mean_regret_ms: r4(l_regret / n),
        learned_mean_recall: r4(l_recall / n),
        learned_underfill_rate: r4(l_underfill as f64 / n),
        fallback_missing_count: fb_missing,
        fallback_ood_count: fb_ood,
        mean_feature_ns: r4(feat_ns_sum as f64 / n),
        mean_inference_ns: r4(inf_ns_sum as f64 / n),
    }
}

fn run_evaluation(seed: u64, compact: bool) -> EvaluationReport {
    hawdb_binding_zstd::install();
    let mut state = seed;

    let (docs_a, docs_b, docs_ood, q_train, q_eval) = if compact {
        (240usize, 320usize, 400usize, 3usize, 2usize)
    } else {
        (800usize, 1_200usize, 1_600usize, 6usize, 5usize)
    };

    let corpus_a = MeasuredCorpus::build("mem_corpus_a", docs_a, 64, 8, &mut state);
    let corpus_b = MeasuredCorpus::build("mem_corpus_b_unseen", docs_b, 64, 10, &mut state);
    let corpus_ood = MeasuredCorpus::build("mem_corpus_c_ood", docs_ood, 128, 12, &mut state);

    let in_dist_families: &[(&'static str, &'static str, usize)] = &[
        ("vec_selective", "f_sel", 0),
        ("vec_medium", "f_med", 1),
        ("vec_broad", "f_broad", 2),
        ("vec_correlated", "f_corr", 0),
    ];
    let unseen_anticorr_families: &[(&'static str, &'static str, usize)] =
        &[("vec_anticorr_unseen", "f_anti", 0)];

    // 1. Training split (epochs 0..4, corpus A, in-dist families).
    //    Populates planning-time SimHash bucket survival statistics strictly
    //    from the training split so zero test-split truth ever leaks.
    let train_specs = build_query_specs(
        &corpus_a,
        in_dist_families,
        0..4,
        q_train,
        10,
        true,
        &mut state,
    );
    let mut train_buckets: HashMap<(&'static str, u64), (f64, usize)> = HashMap::new();
    let train_traces = collect_traces(
        &corpus_a,
        &train_specs,
        &mut train_buckets,
        true,
        true,
        0.0,
        &mut state,
    );

    // 2. Five strictly disjoint evaluation splits on real HawDB OOC snapshots:
    //    No test-split survival ever leaks into features or legality. When a
    //    bucket has no training history, non-missing splits supply only the
    //    planning-time global selectivity so the learned model is genuinely
    //    exercised on unseen datasets, unseen query families, and OOD scale.
    let time_specs = build_query_specs(
        &corpus_a,
        in_dist_families,
        5..8,
        q_eval,
        10,
        true,
        &mut state,
    );
    let time_split = collect_traces(
        &corpus_a,
        &time_specs,
        &mut train_buckets,
        false,
        true,
        0.0,
        &mut state,
    );

    let dataset_specs = build_query_specs(
        &corpus_b,
        in_dist_families,
        0..3,
        q_eval,
        10,
        true,
        &mut state,
    );
    let dataset_drift = collect_traces(
        &corpus_b,
        &dataset_specs,
        &mut train_buckets,
        false,
        true,
        0.0,
        &mut state,
    );

    let anticorr_specs = build_query_specs(
        &corpus_a,
        unseen_anticorr_families,
        5..8,
        q_eval * 2,
        10,
        true,
        &mut state,
    );
    let query_family_drift = collect_traces(
        &corpus_a,
        &anticorr_specs,
        &mut train_buckets,
        false,
        true,
        0.0,
        &mut state,
    );

    let missing_specs = build_query_specs(
        &corpus_a,
        in_dist_families,
        8..11,
        q_eval,
        10,
        true,
        &mut state,
    );
    let missing_features = collect_traces(
        &corpus_a,
        &missing_specs,
        &mut train_buckets,
        false,
        true,
        0.50,
        &mut state,
    );

    let ood_specs = build_query_specs(
        &corpus_ood,
        in_dist_families,
        0..2,
        q_eval,
        25,
        true,
        &mut state,
    );
    let ood_scale = collect_traces(
        &corpus_ood,
        &ood_specs,
        &mut train_buckets,
        false,
        true,
        0.0,
        &mut state,
    );

    // Zero-leakage split disjointness checks:
    let max_train_epoch = train_traces.iter().map(|s| s.time_epoch).max().unwrap_or(0);
    assert!(time_split.iter().all(|s| s.time_epoch > max_train_epoch));
    assert!(dataset_drift.iter().all(|s| s.dataset != corpus_a.name));
    let train_families: HashSet<&str> = train_traces.iter().map(|s| s.query_family).collect();
    assert!(query_family_drift
        .iter()
        .all(|s| !train_families.contains(s.query_family)));

    let selector = LearnedSelector::fit(&train_traces, 2.0);
    let splits = vec![
        evaluate_split("time_split_in_dist", &time_split, &selector),
        evaluate_split("dataset_drift_unseen", &dataset_drift, &selector),
        evaluate_split(
            "query_family_drift_anticorr",
            &query_family_drift,
            &selector,
        ),
        evaluate_split("missing_features_50pct", &missing_features, &selector),
        evaluate_split("ood_scale_128d", &ood_scale, &selector),
    ];

    let gate = AdoptionGate {
        min_relative_regret_reduction: 0.30,
        min_abs_regret_reduction_ms: 0.05,
        max_p99_regression_ratio: 1.02,
        max_recall_drop_vs_analytical: 0.005,
        max_underfill_increase: 0.0,
        max_feature_plus_inference_us: 10.0,
        max_model_footprint_bytes: 16 * 1024,
    };

    let mut reasons = Vec::new();
    let in_dist = &splits[0];
    let abs_reduction = in_dist.analytical_mean_regret_ms - in_dist.learned_mean_regret_ms;
    let rel_reduction = if in_dist.analytical_mean_regret_ms > 1e-6 {
        abs_reduction / in_dist.analytical_mean_regret_ms
    } else {
        0.0
    };
    if rel_reduction < gate.min_relative_regret_reduction {
        reasons.push(format!(
            "in-distribution relative regret reduction {:.1}% < {:.1}% threshold",
            rel_reduction * 100.0,
            gate.min_relative_regret_reduction * 100.0
        ));
    }
    if abs_reduction < gate.min_abs_regret_reduction_ms {
        reasons.push(format!(
            "in-distribution absolute regret reduction {:.4}ms < {:.4}ms threshold",
            abs_reduction, gate.min_abs_regret_reduction_ms
        ));
    }
    for sp in &splits {
        let p99_ratio = sp.learned_p99_ms / sp.analytical_p99_ms.max(1e-6);
        if p99_ratio > gate.max_p99_regression_ratio {
            reasons.push(format!(
                "split '{}' p99 latency regressed {:.3}x (> {:.3}x)",
                sp.split, p99_ratio, gate.max_p99_regression_ratio
            ));
        }
        let recall_drop = sp.analytical_mean_recall - sp.learned_mean_recall;
        if recall_drop > gate.max_recall_drop_vs_analytical {
            reasons.push(format!(
                "split '{}' recall dropped by {:.4} ({:.4} -> {:.4}, limit {:.4})",
                sp.split,
                recall_drop,
                sp.analytical_mean_recall,
                sp.learned_mean_recall,
                gate.max_recall_drop_vs_analytical
            ));
        }
        let uf_inc = sp.learned_underfill_rate - sp.analytical_underfill_rate;
        if uf_inc > gate.max_underfill_increase + 1e-9 {
            reasons.push(format!(
                "split '{}' underfill rate increased by {:.4} ({:.4} -> {:.4})",
                sp.split, uf_inc, sp.analytical_underfill_rate, sp.learned_underfill_rate
            ));
        }
        let total_us = (sp.mean_feature_ns + sp.mean_inference_ns) / 1000.0;
        if total_us > gate.max_feature_plus_inference_us {
            reasons.push(format!(
                "split '{}' feature+inference {:.2}us > {:.2}us",
                sp.split, total_us, gate.max_feature_plus_inference_us
            ));
        }
    }
    if selector.footprint_bytes() > gate.max_model_footprint_bytes {
        reasons.push(format!(
            "model footprint {} B > {} B",
            selector.footprint_bytes(),
            gate.max_model_footprint_bytes
        ));
    }

    let verdict = if reasons.is_empty() { "ADOPT" } else { "DEFER" };
    if reasons.is_empty() {
        reasons.push("all latency, regret, recall, underfill, and overhead gates passed".into());
    }

    EvaluationReport {
        seed,
        trace_source:
            "real_hawdb_ooc_forced_plans_exact_vs_filtered_diskann_vs_vector_first_postfilter",
        train_samples: train_traces.len(),
        model_footprint_bytes: selector.footprint_bytes(),
        gate,
        splits,
        verdict,
        verdict_reasons: reasons,
    }
}

fn main() {
    let report = run_evaluation(DEFAULT_SEED, false);
    println!(
        "{}",
        serde_json::to_string_pretty(&report).expect("serialize evaluation report")
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_real_measured_evaluation_is_deterministic_enforces_legality_and_fallbacks() {
        let report = run_evaluation(DEFAULT_SEED, true);
        assert_eq!(report.splits.len(), 5);
        assert!(report.train_samples >= 40);
        assert!(report.model_footprint_bytes <= 16 * 1024);
        assert_eq!(
            report.verdict, "DEFER",
            "expected DEFER on real measured traces; got reasons={:?}",
            report.verdict_reasons
        );

        let missing = report
            .splits
            .iter()
            .find(|s| s.split == "missing_features_50pct")
            .unwrap();
        assert!(
            missing.fallback_missing_count > 0,
            "missing feature split must trigger deterministic fallback"
        );

        let ood = report
            .splits
            .iter()
            .find(|s| s.split == "ood_scale_128d")
            .unwrap();
        assert!(
            ood.fallback_ood_count > 0,
            "OOD 128d split must trigger deterministic OOD fallback: {ood:?}"
        );

        // Verify legality guard never allows approximate plans when exact is requested
        // regardless of feature values.
        let exact_only = TraceSample {
            time_epoch: 9,
            dataset: "legality_check",
            query_family: "exact_forced",
            total_docs: 800,
            eligible_docs: 600,
            dimension: 64,
            top_k: 10,
            offset: 0,
            exact_requested: true,
            raw_vectors_available: true,
            diskann_available: true,
            local_pass_rate: Some(0.95),
            outcomes: [
                PlanOutcome {
                    plan: PlanKind::ExactPrefilter,
                    legal: true,
                    latency_ms: 1.0,
                    recall: 1.0,
                    underfill: false,
                },
                PlanOutcome {
                    plan: PlanKind::FilteredDiskAnn,
                    legal: true,
                    latency_ms: 0.4,
                    recall: 0.99,
                    underfill: false,
                },
                PlanOutcome {
                    plan: PlanKind::VectorFirstPostfilter,
                    legal: true,
                    latency_ms: 0.2,
                    recall: 0.99,
                    underfill: false,
                },
            ],
        };
        assert_eq!(exact_only.legal_plans(), vec![PlanKind::ExactPrefilter]);
        assert_eq!(analytical_select(&exact_only), PlanKind::ExactPrefilter);
    }
}
