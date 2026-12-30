// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Seeded hybrid query benchmark runner comparing forced plans and automatic
//! execution against exhaustive exact and weighted RRF oracles (#2962).

use super::corpus::{generate_hybrid_corpus, HybridCorpus, HybridDoc, HybridQuerySpec};
use super::oracle::{
    exact_agreement, exact_bm25_oracle_over_corpus, exact_vector_oracle, ndcg_at_k, recall_at_k,
    true_underfill_deficit, weighted_rrf_oracle, OracleHit, RRF_K,
};
use super::sqlite_fixture::SqliteIdFixture;
use crate::metrics::{pct, r2, r3, r4, read_cpu_ns, read_proc_status};
use crate::runner::ExclusiveRunDir;
use hawdb::{
    Database, EmbeddedReadSnapshot, EmbeddedReadSnapshotBudget, EmbeddedStoreHandle,
    EmbeddedStoreOpenOptions, GraphMode, HybridExecutionDiagnostics,
    IncrementalSearchMaintenanceOptions, SearchCandidateRequest, SearchDocument,
    SearchFusionWeights, SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
    SearchOutOfCoreStorageFormat, SearchProjectionKind, TypedSearchPredicate,
    TypedSearchPredicateSet, TypedSearchValue, Value,
};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::time::Instant;

const MEM_RESIDUAL_OVERFETCH_MULTIPLIER: usize = 4;
const MEM_RESIDUAL_OVERFETCH_FLOOR: usize = 64;
const LOOKUP_CHUNK_SIZE: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheProtocol {
    Warm,
    Cold,
}

impl CacheProtocol {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "warm" => Ok(Self::Warm),
            "cold" => Ok(Self::Cold),
            other => Err(format!("unsupported --cache '{other}', expected warm|cold")),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Warm => "warm",
            Self::Cold => "cold",
        }
    }
}

#[derive(Debug, Clone)]
pub struct HybridBenchConfig {
    pub docs: usize,
    pub dim: usize,
    pub k: usize,
    pub queries_per_family: usize,
    pub rounds: usize,
    pub seed: u64,
    pub cache: CacheProtocol,
    pub commit: String,
    pub workdir: std::path::PathBuf,
    pub replay_command: String,
}

#[derive(Debug, Serialize)]
pub struct HardwareInfo {
    pub os: String,
    pub arch: String,
    pub cpu_cores: usize,
    pub cpu_model: String,
}

#[derive(Debug, Serialize)]
pub struct HybridBenchMeta {
    pub commit: String,
    pub cargo_profile: &'static str,
    pub replay_command: String,
    pub hardware: HardwareInfo,
    pub seed: u64,
    pub doc_count: usize,
    pub dim: usize,
    pub k: usize,
    pub queries_per_family: usize,
    pub rounds: usize,
    pub cache_protocol: &'static str,
    pub sqlite_fixture_mode: &'static str,
    pub storage_format: String,
}

#[derive(Debug, Serialize)]
pub struct HybridBuildMetrics {
    pub corpus_gen_ms: f64,
    pub ooc_build_ms: f64,
    pub ooc_build_cpu_ms: f64,
    pub sqlite_build_ms: f64,
    pub sql_index_build_ms: f64,
    pub build_hwm_kib: u64,
}

#[derive(Debug, Default, Serialize)]
pub struct AggregatedDiagnostics {
    pub chosen_vector_paths: BTreeMap<String, usize>,
    pub chosen_text_paths: BTreeMap<String, usize>,
    pub fallback_reason_counts: BTreeMap<String, usize>,
    pub avg_estimated_eligible_rows: f64,
    pub avg_actual_eligible_rows: f64,
    pub avg_distance_evaluations: f64,
    pub avg_postings_visited: f64,
    pub avg_physical_bytes_read: f64,
    pub avg_raw_vector_bytes_read: f64,
    pub avg_lookup_batches: f64,
    pub avg_hydration_documents: f64,
    pub avg_hydration_bytes_read: f64,
    pub max_peak_admitted_memory_bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct PlanBenchmarkSummary {
    pub family: String,
    pub plan: String,
    pub sample_count: usize,
    pub global_pass_rate: f64,
    pub local_pass_rate: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub mean_ms: f64,
    pub engine_p50_ms: f64,
    pub engine_mean_ms: f64,
    pub host_or_sqlite_mean_ms: f64,
    pub id_conversion_mean_ms: f64,
    pub recall_at_k: f64,
    pub ndcg_at_k: f64,
    pub exact_agreement_rate: f64,
    pub true_underfill_rate: f64,
    pub avg_underfill_deficit: f64,
    pub diagnostics: AggregatedDiagnostics,
}

#[derive(Debug, Serialize)]
pub struct EdgeCaseSummary {
    pub case_name: String,
    pub expected_hits: usize,
    pub actual_hits: usize,
    pub recall_at_k: f64,
    pub exact_agreement: bool,
    pub true_underfill_deficit: usize,
    pub underfill_flag: bool,
    pub chosen_vector_path: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SqlExplainSample {
    pub sql: String,
    pub wall_ms: f64,
    pub rows: Vec<BTreeMap<String, String>>,
}

#[derive(Debug, Serialize)]
pub struct HybridBenchOutput {
    pub meta: HybridBenchMeta,
    pub build: HybridBuildMetrics,
    pub plans: Vec<PlanBenchmarkSummary>,
    pub edge_cases: Vec<EdgeCaseSummary>,
    pub sql_explain_analyze: Vec<SqlExplainSample>,
}

fn read_hardware_info() -> HardwareInfo {
    let cpu_cores = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    let cpu_model = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|line| line.starts_with("model name"))
                .and_then(|line| line.split_once(':'))
                .map(|(_, val)| val.trim().to_string())
        })
        .unwrap_or_else(|| "unknown".to_string());
    HardwareInfo {
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        cpu_cores,
        cpu_model,
    }
}

fn default_snapshot_budget() -> EmbeddedReadSnapshotBudget {
    EmbeddedReadSnapshotBudget {
        max_rows: 16_384,
        max_payload_bytes: 64 * 1024 * 1024,
    }
}

fn build_pushdown_filters(
    q: &HybridQuerySpec,
) -> (BTreeMap<String, String>, TypedSearchPredicateSet) {
    let mut filters = BTreeMap::new();
    filters.insert("kind".to_string(), q.kind.as_str().to_string());
    if let Some(space) = &q.space_id {
        filters.insert("space_id".to_string(), space.clone());
    }
    if let Some(thread) = &q.thread_id {
        filters.insert("thread_id".to_string(), thread.clone());
    }
    if let Some(role) = &q.role {
        filters.insert("role".to_string(), role.clone());
    }
    let mut typed = Vec::new();
    if let Some(min_ts) = q.min_created_at {
        typed.push(TypedSearchPredicate::gte(
            "created_at",
            TypedSearchValue::Int64(min_ts),
        ));
    }
    (filters, TypedSearchPredicateSet::new(typed))
}

fn doc_passes_residual(doc: &SearchDocument, q: &HybridQuerySpec) -> bool {
    if q.residual_require_semantic
        && doc
            .metadata
            .get("has_semantic_embedding")
            .map(String::as_str)
            != Some("true")
    {
        return false;
    }
    if let Some(min_imp) = q.residual_min_importance {
        let imp = doc
            .metadata
            .get("importance")
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0);
        if imp < min_imp {
            return false;
        }
    }
    true
}

fn external_id_from_doc(doc: &SearchDocument, kind: SearchProjectionKind) -> String {
    doc.metadata.get("external_id").cloned().unwrap_or_else(|| {
        let prefix = format!("{}:", kind.as_str());
        doc.id.strip_prefix(&prefix).unwrap_or(&doc.id).to_string()
    })
}

fn projection_doc_id(kind: SearchProjectionKind, ext_id: &str) -> String {
    format!("{}:{ext_id}", kind.as_str())
}

#[derive(Default)]
struct RunSample {
    ids: Vec<String>,
    /// End-to-end wall latency (including external SQLite query + ID-set
    /// conversion + HawDB execution for the SQLite semi-join path).
    wall_ms: f64,
    /// Pure HawDB engine latency excluding external SQLite query and ID-set
    /// construction.
    engine_ms: f64,
    host_or_sqlite_ms: f64,
    id_conversion_ms: f64,
    diags: Vec<HybridExecutionDiagnostics>,
    extra_lookup_batches: u64,
    extra_hydration_docs: usize,
    extra_hydration_bytes: u64,
}

fn hydrate_and_filter_hits(
    snapshot: &mut EmbeddedReadSnapshot<'_>,
    kind: SearchProjectionKind,
    raw_hits: &[(String, f64)],
    limit: usize,
    q: &HybridQuerySpec,
    cache: &mut HashMap<String, SearchDocument>,
) -> (Vec<(String, f64)>, u64, usize, u64) {
    let mut accepted = Vec::with_capacity(limit.min(raw_hits.len()));
    let mut batches = 0u64;
    let mut hydrated_docs = 0usize;
    let mut hydrated_bytes = 0u64;
    let page_size = limit.max(16);
    let mut pos = 0usize;

    while pos < raw_hits.len() && accepted.len() < limit {
        let end = (pos + page_size).min(raw_hits.len());
        let missing_ids: Vec<String> = raw_hits[pos..end]
            .iter()
            .filter(|(ext, _)| !cache.contains_key(ext))
            .map(|(ext, _)| projection_doc_id(kind, ext))
            .collect();
        for chunk in missing_ids.chunks(LOOKUP_CHUNK_SIZE) {
            if chunk.is_empty() {
                continue;
            }
            batches += 1;
            let lookup = snapshot
                .lookup_search_projection_documents(chunk)
                .expect("lookup search projection documents");
            hydrated_docs += lookup.documents.len();
            for doc in lookup.documents {
                hydrated_bytes += doc.content.len() as u64 + doc.title.len() as u64;
                let ext = external_id_from_doc(&doc, kind);
                cache.insert(ext, doc);
            }
        }
        for (ext, score) in &raw_hits[pos..end] {
            let Some(doc) = cache.get(ext) else {
                continue;
            };
            if !doc_passes_residual(doc, q) {
                continue;
            }
            accepted.push((ext.clone(), *score));
            if accepted.len() >= limit {
                break;
            }
        }
        pos = end;
    }
    (accepted, batches, hydrated_docs, hydrated_bytes)
}

fn run_single_vector_plan(
    snapshot: &mut EmbeddedReadSnapshot<'_>,
    q: &HybridQuerySpec,
    k: usize,
    exact: bool,
) -> RunSample {
    let (filters, typed) = build_pushdown_filters(q);
    let t0 = Instant::now();
    let mut req =
        SearchCandidateRequest::vector(q.query_vec.clone(), k).with_metadata_filters(filters);
    if exact {
        req = req.with_exact_vector_search();
    }
    let output = if typed.is_empty() {
        snapshot
            .search_candidates_with_report(&req)
            .expect("vector search")
    } else {
        snapshot
            .search_typed_candidates_with_report(&req.with_typed_predicates(typed))
            .expect("typed vector search")
    };
    let diag = output.execution_diagnostics();
    let ids = output
        .into_bounded()
        .result
        .hits
        .into_iter()
        .filter_map(|h| h.external_id)
        .collect();
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    RunSample {
        ids,
        wall_ms: elapsed_ms,
        engine_ms: elapsed_ms,
        host_or_sqlite_ms: 0.0,
        id_conversion_ms: 0.0,
        diags: vec![diag],
        extra_lookup_batches: 0,
        extra_hydration_docs: 0,
        extra_hydration_bytes: 0,
    }
}

/// Models Mem's exact `load_fast_memory_candidates` two-leg 4x-overfetch path:
/// separate vector call (exact-first) + paged full-doc hydration + separate BM25
/// call (duplicate predicate work) + paged full-doc hydration + weighted RRF.
fn run_mem_two_leg_4x_baseline(
    snapshot: &mut EmbeddedReadSnapshot<'_>,
    q: &HybridQuerySpec,
    k: usize,
) -> RunSample {
    let (filters, typed) = build_pushdown_filters(q);
    let vec_window = if q.has_residual() {
        k.saturating_mul(MEM_RESIDUAL_OVERFETCH_MULTIPLIER)
            .max(MEM_RESIDUAL_OVERFETCH_FLOOR)
    } else {
        k
    };
    let fts_limit = k.saturating_mul(2);
    let fts_window = if q.has_residual() {
        fts_limit
            .saturating_mul(MEM_RESIDUAL_OVERFETCH_MULTIPLIER)
            .max(MEM_RESIDUAL_OVERFETCH_FLOOR)
    } else {
        fts_limit
    };

    let t0 = Instant::now();
    let mut diags = Vec::with_capacity(2);
    let mut cache: HashMap<String, SearchDocument> = HashMap::new();
    let mut extra_batches = 0u64;
    let mut extra_docs = 0usize;
    let mut extra_bytes = 0u64;

    // Leg 1: vector (exact-first as in Mem `run_vector_candidates`).
    let vec_req = SearchCandidateRequest::vector(q.query_vec.clone(), vec_window)
        .with_metadata_filters(filters.clone())
        .with_exact_vector_search();
    let vec_out = if typed.is_empty() {
        snapshot
            .search_candidates_with_report(&vec_req)
            .expect("mem baseline vector leg")
    } else {
        snapshot
            .search_typed_candidates_with_report(&vec_req.with_typed_predicates(typed.clone()))
            .expect("mem baseline typed vector leg")
    };
    diags.push(vec_out.execution_diagnostics());
    let vec_raw: Vec<(String, f64)> = vec_out
        .into_bounded()
        .result
        .hits
        .into_iter()
        .filter_map(|h| h.external_id.map(|id| (id, h.vector_score)))
        .collect();
    let (vec_hits, b1, d1, by1) = if q.has_residual() {
        hydrate_and_filter_hits(snapshot, q.kind, &vec_raw, k, q, &mut cache)
    } else {
        (vec_raw.into_iter().take(k).collect(), 0, 0, 0)
    };
    extra_batches += b1;
    extra_docs += d1;
    extra_bytes += by1;

    // Leg 2: BM25 text (re-evaluates the exact same metadata + typed predicates).
    let txt_req = SearchCandidateRequest::text(q.query_text.clone(), fts_window)
        .with_metadata_filters(filters);
    let txt_out = if typed.is_empty() {
        snapshot
            .search_candidates_with_report(&txt_req)
            .expect("mem baseline text leg")
    } else {
        snapshot
            .search_typed_candidates_with_report(&txt_req.with_typed_predicates(typed))
            .expect("mem baseline typed text leg")
    };
    diags.push(txt_out.execution_diagnostics());
    let txt_raw: Vec<(String, f64)> = txt_out
        .into_bounded()
        .result
        .hits
        .into_iter()
        .filter_map(|h| h.external_id.map(|id| (id, h.text_score)))
        .collect();
    let (txt_hits, b2, d2, by2) = if q.has_residual() {
        hydrate_and_filter_hits(snapshot, q.kind, &txt_raw, fts_limit, q, &mut cache)
    } else {
        (txt_raw.into_iter().take(fts_limit).collect(), 0, 0, 0)
    };
    extra_batches += b2;
    extra_docs += d2;
    extra_bytes += by2;

    // Weighted RRF (0.6 vector + 0.4 text).
    let mut rrf: HashMap<String, f64> = HashMap::new();
    for (idx, (id, _)) in vec_hits.iter().enumerate() {
        *rrf.entry(id.clone()).or_insert(0.0) += 0.6 / (RRF_K + (idx + 1) as f64);
    }
    for (idx, (id, _)) in txt_hits.iter().enumerate() {
        *rrf.entry(id.clone()).or_insert(0.0) += 0.4 / (RRF_K + (idx + 1) as f64);
    }
    let mut fused: Vec<(String, f64)> = rrf.into_iter().collect();
    fused.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    fused.truncate(k);

    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    RunSample {
        ids: fused.into_iter().map(|(id, _)| id).collect(),
        wall_ms: elapsed_ms,
        engine_ms: elapsed_ms,
        host_or_sqlite_ms: 0.0,
        id_conversion_ms: 0.0,
        diags,
        extra_lookup_batches: extra_batches,
        extra_hydration_docs: extra_docs,
        extra_hydration_bytes: extra_bytes,
    }
}

/// HawDB single-call `SearchMode::Hybrid` (shared snapshot evaluation of
/// predicates across vector + BM25, followed by residual hydration if needed).
fn run_hawdb_single_hybrid(
    snapshot: &mut EmbeddedReadSnapshot<'_>,
    q: &HybridQuerySpec,
    k: usize,
    exact: bool,
) -> RunSample {
    let (filters, typed) = build_pushdown_filters(q);
    let window = if q.has_residual() {
        k.saturating_mul(MEM_RESIDUAL_OVERFETCH_MULTIPLIER)
            .max(MEM_RESIDUAL_OVERFETCH_FLOOR)
    } else {
        k
    };
    let t0 = Instant::now();
    let mut req = SearchCandidateRequest::hybrid(q.query_text.clone(), q.query_vec.clone(), window)
        .with_metadata_filters(filters)
        .with_fusion_weights(SearchFusionWeights {
            vector_weight: 0.6,
            text_weight: 0.4,
        });
    if exact {
        req = req.with_exact_vector_search();
    }
    let out = if typed.is_empty() {
        snapshot
            .search_candidates_with_report(&req)
            .expect("hawdb hybrid")
    } else {
        snapshot
            .search_typed_candidates_with_report(&req.with_typed_predicates(typed))
            .expect("hawdb typed hybrid")
    };
    let diag = out.execution_diagnostics();
    let raw: Vec<(String, f64)> = out
        .into_bounded()
        .result
        .hits
        .into_iter()
        .filter_map(|h| h.external_id.map(|id| (id, h.score)))
        .collect();
    let mut cache = HashMap::new();
    let (ids, batches, docs, bytes) = if q.has_residual() {
        let (acc, b, d, by) = hydrate_and_filter_hits(snapshot, q.kind, &raw, k, q, &mut cache);
        (acc.into_iter().map(|(id, _)| id).collect(), b, d, by)
    } else {
        (raw.into_iter().take(k).map(|(id, _)| id).collect(), 0, 0, 0)
    };
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    RunSample {
        ids,
        wall_ms: elapsed_ms,
        engine_ms: elapsed_ms,
        host_or_sqlite_ms: 0.0,
        id_conversion_ms: 0.0,
        diags: vec![diag],
        extra_lookup_batches: batches,
        extra_hydration_docs: docs,
        extra_hydration_bytes: bytes,
    }
}

/// Host-supplied SQLite eligible-ID semi-join benchmark:
/// 1) External SQLite computes the exact eligible ID set;
/// 2) HawDB retrieves hybrid candidates and intersects with the SQLite ID set.
fn run_external_sqlite_hybrid(
    snapshot: &mut EmbeddedReadSnapshot<'_>,
    sqlite: &SqliteIdFixture,
    q: &HybridQuerySpec,
    k: usize,
    exact: bool,
) -> RunSample {
    let t_total = Instant::now();
    let space = q.space_id.as_deref().unwrap_or("space_broad");
    let min_imp = q.residual_min_importance.unwrap_or(0);
    let min_ts = q.min_created_at.unwrap_or(0);
    let (eligible_ids, sqlite_ms) = sqlite
        .query_memory_eligible_ids(space, min_imp, min_ts, q.residual_require_semantic)
        .expect("sqlite eligible query");
    let t_conv = Instant::now();
    let eligible_set: HashSet<String> = eligible_ids.into_iter().collect();
    let id_conversion_ms = t_conv.elapsed().as_secs_f64() * 1000.0;

    let t_engine = Instant::now();
    if eligible_set.is_empty() {
        let engine_ms = t_engine.elapsed().as_secs_f64() * 1000.0;
        let wall_ms = t_total.elapsed().as_secs_f64() * 1000.0;
        return RunSample {
            ids: Vec::new(),
            wall_ms,
            engine_ms,
            host_or_sqlite_ms: sqlite_ms + id_conversion_ms,
            id_conversion_ms,
            diags: Vec::new(),
            extra_lookup_batches: 0,
            extra_hydration_docs: 0,
            extra_hydration_bytes: 0,
        };
    }
    let window = k
        .saturating_mul(MEM_RESIDUAL_OVERFETCH_MULTIPLIER)
        .max(MEM_RESIDUAL_OVERFETCH_FLOOR);
    let mut filters = BTreeMap::new();
    filters.insert("kind".to_string(), q.kind.as_str().to_string());
    filters.insert("space_id".to_string(), space.to_string());
    let mut req = SearchCandidateRequest::hybrid(q.query_text.clone(), q.query_vec.clone(), window)
        .with_metadata_filters(filters)
        .with_fusion_weights(SearchFusionWeights {
            vector_weight: 0.6,
            text_weight: 0.4,
        });
    if exact {
        req = req.with_exact_vector_search();
    }
    let out = snapshot
        .search_candidates_with_report(&req)
        .expect("sqlite semi-join hybrid search");
    let diag = out.execution_diagnostics();
    let ids: Vec<String> = out
        .into_bounded()
        .result
        .hits
        .into_iter()
        .filter_map(|h| h.external_id)
        .filter(|id| eligible_set.contains(id))
        .take(k)
        .collect();
    let engine_ms = t_engine.elapsed().as_secs_f64() * 1000.0;
    let wall_ms = t_total.elapsed().as_secs_f64() * 1000.0;
    RunSample {
        ids,
        wall_ms,
        engine_ms,
        host_or_sqlite_ms: sqlite_ms + id_conversion_ms,
        id_conversion_ms,
        diags: vec![diag],
        extra_lookup_batches: 0,
        extra_hydration_docs: 0,
        extra_hydration_bytes: 0,
    }
}

fn compute_oracle(corpus: &HybridCorpus, q: &HybridQuerySpec, is_hybrid: bool) -> Vec<OracleHit> {
    let eligible: Vec<&HybridDoc> = corpus.docs.iter().filter(|d| q.matches_doc(d)).collect();
    let vec_oracle = exact_vector_oracle(
        &q.query_vec,
        eligible
            .iter()
            .map(|d| (d.doc_id.as_str(), d.embedding.as_slice())),
    );
    if !is_hybrid {
        return vec_oracle;
    }
    let full_text_corpus: Vec<(&str, &str)> = corpus
        .docs
        .iter()
        .map(|d| (d.doc_id.as_str(), d.text.as_str()))
        .collect();
    let eligible_ids: HashSet<&str> = eligible.iter().map(|d| d.doc_id.as_str()).collect();
    let txt_oracle = exact_bm25_oracle_over_corpus(&q.query_text, &full_text_corpus, &eligible_ids);
    weighted_rrf_oracle(&vec_oracle, &txt_oracle, 0.6, 0.4)
}

fn summarize_plan(
    family: &str,
    plan: &str,
    samples: &[RunSample],
    oracles: &[Vec<OracleHit>],
    k: usize,
    global_pass_rate: f64,
    local_pass_rate: f64,
) -> PlanBenchmarkSummary {
    let n = samples.len().max(1) as f64;
    let mut lats: Vec<f64> = samples.iter().map(|s| s.wall_ms).collect();
    lats.sort_by(|a, b| a.total_cmp(b));
    let mean_ms = lats.iter().sum::<f64>() / n;
    let mut engine_lats: Vec<f64> = samples.iter().map(|s| s.engine_ms).collect();
    engine_lats.sort_by(|a, b| a.total_cmp(b));
    let engine_mean_ms = engine_lats.iter().sum::<f64>() / n;
    let host_mean_ms = samples.iter().map(|s| s.host_or_sqlite_ms).sum::<f64>() / n;
    let id_conversion_mean_ms = samples.iter().map(|s| s.id_conversion_ms).sum::<f64>() / n;

    let mut recalls = 0.0;
    let mut ndcgs = 0.0;
    let mut exact_agrees = 0usize;
    let mut true_underfills = 0usize;
    let mut total_deficit = 0usize;

    let mut agg = AggregatedDiagnostics::default();
    let mut sum_est = 0usize;
    let mut sum_act = 0usize;
    let mut sum_dist = 0u64;
    let mut sum_post = 0u64;
    let mut sum_phys = 0u64;
    let mut sum_raw_vec = 0u64;
    let mut sum_batches = 0u64;
    let mut sum_hyd_docs = 0usize;
    let mut sum_hyd_bytes = 0u64;

    for (sample, oracle) in samples.iter().zip(oracles.iter()) {
        recalls += recall_at_k(&sample.ids, oracle, k);
        ndcgs += ndcg_at_k(&sample.ids, oracle, k);
        if exact_agreement(&sample.ids, oracle, k) {
            exact_agrees += 1;
        }
        let deficit = true_underfill_deficit(sample.ids.len(), oracle.len(), k);
        if deficit > 0 {
            true_underfills += 1;
        }
        total_deficit += deficit;

        sum_batches += sample.extra_lookup_batches;
        sum_hyd_docs += sample.extra_hydration_docs;
        sum_hyd_bytes += sample.extra_hydration_bytes;

        for d in &sample.diags {
            if let Some(vp) = &d.chosen_vector_path {
                *agg.chosen_vector_paths.entry(vp.clone()).or_insert(0) += 1;
            }
            if let Some(tp) = &d.chosen_text_path {
                *agg.chosen_text_paths.entry(tp.clone()).or_insert(0) += 1;
            }
            for code in &d.fallback_reason_codes {
                *agg.fallback_reason_counts.entry(code.clone()).or_insert(0) += 1;
            }
            sum_est += d.estimated_eligible_rows;
            sum_act += d.actual_eligible_rows;
            sum_dist += d.vector_distance_evaluations;
            sum_post += d.postings_visited;
            sum_phys += d.physical_bytes_read;
            sum_raw_vec += d.raw_vector_bytes_read;
            sum_batches += d.lookup_batches;
            sum_hyd_docs += d.hydration_documents;
            sum_hyd_bytes += d.hydration_bytes_read;
            agg.max_peak_admitted_memory_bytes = agg
                .max_peak_admitted_memory_bytes
                .max(d.peak_admitted_memory_bytes);
        }
    }

    agg.avg_estimated_eligible_rows = r2(sum_est as f64 / n);
    agg.avg_actual_eligible_rows = r2(sum_act as f64 / n);
    agg.avg_distance_evaluations = r2(sum_dist as f64 / n);
    agg.avg_postings_visited = r2(sum_post as f64 / n);
    agg.avg_physical_bytes_read = r2(sum_phys as f64 / n);
    agg.avg_raw_vector_bytes_read = r2(sum_raw_vec as f64 / n);
    agg.avg_lookup_batches = r2(sum_batches as f64 / n);
    agg.avg_hydration_documents = r2(sum_hyd_docs as f64 / n);
    agg.avg_hydration_bytes_read = r2(sum_hyd_bytes as f64 / n);

    PlanBenchmarkSummary {
        family: family.to_string(),
        plan: plan.to_string(),
        sample_count: samples.len(),
        global_pass_rate: r4(global_pass_rate),
        local_pass_rate: r4(local_pass_rate),
        p50_ms: r3(pct(&lats, 0.50)),
        p95_ms: r3(pct(&lats, 0.95)),
        p99_ms: r3(pct(&lats, 0.99)),
        mean_ms: r3(mean_ms),
        engine_p50_ms: r3(pct(&engine_lats, 0.50)),
        engine_mean_ms: r3(engine_mean_ms),
        host_or_sqlite_mean_ms: r3(host_mean_ms),
        id_conversion_mean_ms: r3(id_conversion_mean_ms),
        recall_at_k: r4(recalls / n),
        ndcg_at_k: r4(ndcgs / n),
        exact_agreement_rate: r4(exact_agrees as f64 / n),
        true_underfill_rate: r4(true_underfills as f64 / n),
        avg_underfill_deficit: r3(total_deficit as f64 / n),
        diagnostics: agg,
    }
}

fn measure_pass_rates(corpus: &HybridCorpus, family_queries: &[&HybridQuerySpec]) -> (f64, f64) {
    if family_queries.is_empty() {
        return (0.0, 0.0);
    }
    let mut global_sum = 0.0;
    let mut local_sum = 0.0;
    for q in family_queries {
        let same_kind: Vec<&HybridDoc> = corpus.docs.iter().filter(|d| d.kind == q.kind).collect();
        let total = same_kind.len().max(1) as f64;
        let matched = same_kind.iter().filter(|d| q.matches_doc(d)).count() as f64;
        global_sum += matched / total;

        let local_docs: Vec<&HybridDoc> = same_kind
            .iter()
            .copied()
            .filter(|d| d.cluster == q.query_cluster)
            .collect();
        let local_total = local_docs.len().max(1) as f64;
        let local_matched = local_docs.iter().filter(|d| q.matches_doc(d)).count() as f64;
        local_sum += local_matched / local_total;
    }
    let qn = family_queries.len() as f64;
    (global_sum / qn, local_sum / qn)
}

fn run_sql_explain_analyze(corpus: &HybridCorpus) -> (f64, Vec<SqlExplainSample>) {
    let t_build = Instant::now();
    let mut db = Database::new();
    db.query_sql(
        "CREATE TABLE mem_messages (
            id BIGINT PRIMARY KEY,
            thread_id TEXT NOT NULL,
            role TEXT NOT NULL,
            importance BIGINT NOT NULL,
            body TEXT NOT NULL
        )",
    )
    .expect("create mem_messages");
    db.query_sql(
        "CREATE SEARCH INDEX mem_messages_body ON mem_messages (body) INCLUDE (thread_id)",
    )
    .expect("create search index");

    for (id_counter, doc) in (1i64..).zip(
        corpus
            .docs
            .iter()
            .filter(|d| d.kind == SearchProjectionKind::Message)
            .take(500),
    ) {
        let thread = doc.thread_id.as_deref().unwrap_or("thread_0000");
        let role = doc.role.as_deref().unwrap_or("user");
        let body = doc.text.replace('\'', "''");
        db.query_sql(&format!(
            "INSERT INTO mem_messages (id, thread_id, role, importance, body) \
             VALUES ({id_counter}, '{thread}', '{role}', {}, '{body}')",
            doc.importance
        ))
        .expect("insert mem_messages");
    }
    let build_ms = t_build.elapsed().as_secs_f64() * 1000.0;

    let sqls = [
        "EXPLAIN ANALYZE SELECT id, score FROM text_search('mem_messages_body', 'thread_0000 user', top_k => 10) AS m WHERE m.thread_id = 'thread_0000' AND m.role = 'user' AND m.importance >= 80",
        "EXPLAIN ANALYZE SELECT id, score FROM text_search('mem_messages_body', 'deep_lexical_anchor_token', top_k => 10) AS m WHERE m.role = 'user'",
    ];
    let mut samples = Vec::new();
    for sql in sqls {
        let t0 = Instant::now();
        let out = db.query_sql(sql).expect("explain analyze text_search");
        let wall_ms = r3(t0.elapsed().as_secs_f64() * 1000.0);
        let rows: Vec<BTreeMap<String, String>> = out
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|(k, v)| {
                        let text = match v {
                            Value::String(s) => s.clone(),
                            other => format!("{other:?}"),
                        };
                        (k.to_string(), text)
                    })
                    .collect()
            })
            .collect();
        samples.push(SqlExplainSample {
            sql: sql.to_string(),
            wall_ms,
            rows,
        });
    }
    (build_ms, samples)
}

fn run_edge_cases(
    handle: &EmbeddedStoreHandle,
    corpus: &HybridCorpus,
    k: usize,
) -> Vec<EdgeCaseSummary> {
    let budget = default_snapshot_budget();
    let mut out = Vec::new();
    handle
        .with_bounded_read_snapshot(budget, |snapshot| {
            // 1. Empty eligible set.
            let mut empty_filters = BTreeMap::new();
            empty_filters.insert("kind".to_string(), "memory".to_string());
            empty_filters.insert("space_id".to_string(), "space_does_not_exist".to_string());
            let empty_req = SearchCandidateRequest::vector(corpus.tie_query_vec.clone(), k)
                .with_metadata_filters(empty_filters)
                .with_exact_vector_search();
            let empty_res = snapshot.search_candidates_with_report(&empty_req)?;
            let empty_diag = empty_res.execution_diagnostics();
            let empty_ids: Vec<String> = empty_res
                .into_bounded()
                .result
                .hits
                .into_iter()
                .filter_map(|h| h.external_id)
                .collect();
            out.push(EdgeCaseSummary {
                case_name: "empty_eligible_set".to_string(),
                expected_hits: 0,
                actual_hits: empty_ids.len(),
                recall_at_k: recall_at_k(&empty_ids, &[], k),
                exact_agreement: exact_agreement(&empty_ids, &[], k),
                true_underfill_deficit: true_underfill_deficit(empty_ids.len(), 0, k),
                underfill_flag: empty_diag.underfill,
                chosen_vector_path: empty_diag.chosen_vector_path,
            });

            // 2. Fewer than k eligible matches (3 < k).
            let mut tiny_filters = BTreeMap::new();
            tiny_filters.insert("kind".to_string(), "memory".to_string());
            tiny_filters.insert("space_id".to_string(), "space_tiny".to_string());
            let tiny_oracle = exact_vector_oracle(
                &corpus.tie_query_vec,
                corpus
                    .docs
                    .iter()
                    .filter(|d| d.space_id.as_deref() == Some("space_tiny"))
                    .map(|d| (d.doc_id.as_str(), d.embedding.as_slice())),
            );
            let tiny_req = SearchCandidateRequest::vector(corpus.tie_query_vec.clone(), k)
                .with_metadata_filters(tiny_filters)
                .with_exact_vector_search();
            let tiny_res = snapshot.search_candidates_with_report(&tiny_req)?;
            let tiny_diag = tiny_res.execution_diagnostics();
            let tiny_ids: Vec<String> = tiny_res
                .into_bounded()
                .result
                .hits
                .into_iter()
                .filter_map(|h| h.external_id)
                .collect();
            out.push(EdgeCaseSummary {
                case_name: "fewer_than_k_matches".to_string(),
                expected_hits: tiny_oracle.len(),
                actual_hits: tiny_ids.len(),
                recall_at_k: recall_at_k(&tiny_ids, &tiny_oracle, k),
                exact_agreement: exact_agreement(&tiny_ids, &tiny_oracle, k),
                true_underfill_deficit: true_underfill_deficit(
                    tiny_ids.len(),
                    tiny_oracle.len(),
                    k,
                ),
                underfill_flag: tiny_diag.underfill,
                chosen_vector_path: tiny_diag.chosen_vector_path,
            });

            // 3. Exact distance ties (4 identical vectors with k=2).
            let mut tie_filters = BTreeMap::new();
            tie_filters.insert("kind".to_string(), "memory".to_string());
            tie_filters.insert("space_id".to_string(), corpus.tie_space_id.clone());
            let tie_oracle = exact_vector_oracle(
                &corpus.tie_query_vec,
                corpus
                    .docs
                    .iter()
                    .filter(|d| d.space_id.as_deref() == Some(corpus.tie_space_id.as_str()))
                    .map(|d| (d.doc_id.as_str(), d.embedding.as_slice())),
            );
            let tie_req = SearchCandidateRequest::vector(corpus.tie_query_vec.clone(), 2)
                .with_metadata_filters(tie_filters)
                .with_exact_vector_search();
            let tie_res = snapshot.search_candidates_with_report(&tie_req)?;
            let tie_diag = tie_res.execution_diagnostics();
            let tie_ids: Vec<String> = tie_res
                .into_bounded()
                .result
                .hits
                .into_iter()
                .filter_map(|h| h.external_id)
                .collect();
            out.push(EdgeCaseSummary {
                case_name: "exact_distance_ties".to_string(),
                expected_hits: 2,
                actual_hits: tie_ids.len(),
                recall_at_k: recall_at_k(&tie_ids, &tie_oracle, 2),
                exact_agreement: exact_agreement(&tie_ids, &tie_oracle, 2),
                true_underfill_deficit: true_underfill_deficit(tie_ids.len(), tie_oracle.len(), 2),
                underfill_flag: tie_diag.underfill,
                chosen_vector_path: tie_diag.chosen_vector_path,
            });
            Ok(())
        })
        .expect("edge cases snapshot");
    out
}

fn open_handle(store_dir: &Path, search_dir: &Path) -> EmbeddedStoreHandle {
    let (handle, _) = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::with_search_projection(
            store_dir.join("graph"),
            search_dir,
            GraphMode::WritableCutover,
        )
        .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default()),
    )
    .expect("open embedded store handle");
    handle
}

pub fn run_hybrid_benchmark(cfg: &HybridBenchConfig) -> Result<HybridBenchOutput, String> {
    hawdb_binding_zstd::install();
    let run_dir =
        ExclusiveRunDir::create_under(&cfg.workdir).map_err(|e| format!("create run dir: {e}"))?;
    let search_dir = run_dir.path().join("search_projection");
    std::fs::create_dir(&search_dir).map_err(|e| format!("create search dir: {e}"))?;

    // 1. Corpus generation (separated from build & query execution).
    let t_corpus = Instant::now();
    let corpus = generate_hybrid_corpus(cfg.docs, cfg.dim, cfg.queries_per_family, cfg.seed);
    let corpus_gen_ms = r2(t_corpus.elapsed().as_secs_f64() * 1000.0);

    // 2. Build HawDB OOC search projection (with DiskANN + lexical + typed metadata).
    let mut sdocs: Vec<SearchDocument> = corpus
        .docs
        .iter()
        .map(HybridDoc::to_search_document)
        .collect();
    sdocs.sort_by(|a, b| a.id.cmp(&b.id));
    let fmt = SearchOutOfCoreStorageFormat::default();
    let cpu0 = read_cpu_ns();
    let t_ooc = Instant::now();
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &search_dir,
        SearchOutOfCoreGenerationBuildOptions::default(),
    )
    .map_err(|e| format!("create ooc writer: {e}"))?
    .with_storage_format(fmt);
    for doc in sdocs {
        writer.push(doc).map_err(|e| format!("push ooc doc: {e}"))?;
    }
    writer
        .finish()
        .map_err(|e| format!("finish ooc build: {e}"))?;
    let ooc_build_ms = r2(t_ooc.elapsed().as_secs_f64() * 1000.0);
    let ooc_build_cpu_ms = r2(read_cpu_ns().saturating_sub(cpu0) as f64 / 1e6);

    // 3. Build host-supplied external SQLite fixture.
    let sqlite_rows: Vec<_> = corpus.docs.iter().map(HybridDoc::to_sqlite_row).collect();
    let sqlite = SqliteIdFixture::build(run_dir.path(), &sqlite_rows)?;
    let sqlite_build_ms = r2(sqlite.build_ms);

    // 4. Build SQL text_search table + run EXPLAIN ANALYZE samples.
    let (sql_index_build_ms, sql_explain_analyze) = run_sql_explain_analyze(&corpus);
    let build_hwm_kib = read_proc_status().hwm_kib;

    // 5. Compute exhaustive exact & weighted RRF oracles once for every query.
    let hybrid_families: BTreeSet<&str> = BTreeSet::from([
        "mem_memory_hybrid_residual",
        "mem_message_thread_hybrid",
        "hybrid_external_sqlite_ids",
    ]);
    let oracles_by_qid: HashMap<usize, Vec<OracleHit>> = corpus
        .queries
        .iter()
        .map(|q| {
            let is_hybrid = hybrid_families.contains(q.family);
            (q.query_id, compute_oracle(&corpus, q, is_hybrid))
        })
        .collect();

    let budget = default_snapshot_budget();
    let mut handle = open_handle(run_dir.path(), &search_dir);

    // Warmup under warm cache protocol.
    if cfg.cache == CacheProtocol::Warm {
        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                for q in corpus.queries.iter().take(8) {
                    let _ = run_single_vector_plan(snapshot, q, cfg.k, false);
                }
                Ok(())
            })
            .map_err(|e| format!("warmup failed: {e}"))?;
    }

    let edge_cases = run_edge_cases(&handle, &corpus, cfg.k);

    let families: [(&str, &[&str]); 7] = [
        (
            "vec_selective_indep",
            &["forced_exact_prefilter", "forced_filtered_diskann"],
        ),
        (
            "vec_selective_corr",
            &["forced_exact_prefilter", "forced_filtered_diskann"],
        ),
        (
            "vec_selective_anticorr",
            &["forced_exact_prefilter", "forced_filtered_diskann"],
        ),
        (
            "vec_broad",
            &["forced_exact_prefilter", "forced_filtered_diskann"],
        ),
        (
            "mem_memory_hybrid_residual",
            &[
                "mem_two_leg_4x_baseline",
                "hawdb_hybrid_exact",
                "hawdb_hybrid_diskann",
            ],
        ),
        (
            "mem_message_thread_hybrid",
            &[
                "mem_two_leg_4x_baseline",
                "hawdb_hybrid_exact",
                "hawdb_hybrid_diskann",
            ],
        ),
        (
            "hybrid_external_sqlite_ids",
            &["sqlite_semijoin_exact", "sqlite_semijoin_diskann"],
        ),
    ];

    let mut plans = Vec::new();
    for (family, plan_names) in families {
        let fam_queries: Vec<&HybridQuerySpec> = corpus
            .queries
            .iter()
            .filter(|q| q.family == family)
            .collect();
        let (global_pass, local_pass) = measure_pass_rates(&corpus, &fam_queries);
        let mut per_plan_samples: BTreeMap<&str, Vec<RunSample>> = plan_names
            .iter()
            .map(|&name| (name, Vec::with_capacity(fam_queries.len() * cfg.rounds)))
            .collect();
        let mut per_plan_oracles: Vec<Vec<OracleHit>> =
            Vec::with_capacity(fam_queries.len() * cfg.rounds);

        for round in 0..cfg.rounds {
            if cfg.cache == CacheProtocol::Cold {
                drop(handle);
                handle = open_handle(run_dir.path(), &search_dir);
            }
            // Alternate plan execution order across rounds (ABBA style) to cancel order bias.
            let mut ordered_plans: Vec<&str> = plan_names.to_vec();
            if round % 2 == 1 {
                ordered_plans.reverse();
            }
            for q in &fam_queries {
                per_plan_oracles.push(oracles_by_qid[&q.query_id].clone());
            }
            handle
                .with_bounded_read_snapshot(budget, |snapshot| {
                    for &plan_name in &ordered_plans {
                        let bucket = per_plan_samples.get_mut(plan_name).expect("plan bucket");
                        for q in &fam_queries {
                            let sample = match plan_name {
                                "forced_exact_prefilter" => {
                                    run_single_vector_plan(snapshot, q, cfg.k, true)
                                }
                                "forced_filtered_diskann" => {
                                    run_single_vector_plan(snapshot, q, cfg.k, false)
                                }
                                "mem_two_leg_4x_baseline" => {
                                    run_mem_two_leg_4x_baseline(snapshot, q, cfg.k)
                                }
                                "hawdb_hybrid_exact" => {
                                    run_hawdb_single_hybrid(snapshot, q, cfg.k, true)
                                }
                                "hawdb_hybrid_diskann" => {
                                    run_hawdb_single_hybrid(snapshot, q, cfg.k, false)
                                }
                                "sqlite_semijoin_exact" => {
                                    run_external_sqlite_hybrid(snapshot, &sqlite, q, cfg.k, true)
                                }
                                "sqlite_semijoin_diskann" => {
                                    run_external_sqlite_hybrid(snapshot, &sqlite, q, cfg.k, false)
                                }
                                other => unreachable!("unknown plan {other}"),
                            };
                            bucket.push(sample);
                        }
                    }
                    Ok(())
                })
                .map_err(|e| format!("benchmark snapshot failed for {family}: {e}"))?;
        }

        for &plan_name in plan_names {
            let samples = &per_plan_samples[plan_name];
            plans.push(summarize_plan(
                family,
                plan_name,
                samples,
                &per_plan_oracles,
                cfg.k,
                global_pass,
                local_pass,
            ));
        }
    }

    let cargo_profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };

    Ok(HybridBenchOutput {
        meta: HybridBenchMeta {
            commit: cfg.commit.clone(),
            cargo_profile,
            replay_command: cfg.replay_command.clone(),
            hardware: read_hardware_info(),
            seed: cfg.seed,
            doc_count: corpus.docs.len(),
            dim: cfg.dim,
            k: cfg.k,
            queries_per_family: cfg.queries_per_family,
            rounds: cfg.rounds,
            cache_protocol: cfg.cache.as_str(),
            sqlite_fixture_mode: sqlite.mode().as_str(),
            storage_format: format!("{fmt:?}"),
        },
        build: HybridBuildMetrics {
            corpus_gen_ms,
            ooc_build_ms,
            ooc_build_cpu_ms,
            sqlite_build_ms,
            sql_index_build_ms: r2(sql_index_build_ms),
            build_hwm_kib,
        },
        plans,
        edge_cases,
        sql_explain_analyze,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hybrid::corpus::DEFAULT_HYBRID_SEED;

    #[test]
    fn hybrid_benchmark_smoke_validates_oracles_edge_cases_and_explain_analyze() {
        let cfg = HybridBenchConfig {
            docs: 160,
            dim: 32,
            k: 5,
            queries_per_family: 4,
            rounds: 2,
            seed: DEFAULT_HYBRID_SEED,
            cache: CacheProtocol::Warm,
            commit: "test".to_string(),
            workdir: std::env::temp_dir(),
            replay_command: "cargo test --locked --manifest-path tools/perf-bench/Cargo.toml"
                .to_string(),
        };
        let out = run_hybrid_benchmark(&cfg).unwrap();
        assert!(!out.plans.is_empty());
        assert_eq!(out.edge_cases.len(), 3);
        for edge in &out.edge_cases {
            assert_eq!(edge.recall_at_k, 1.0, "{edge:?}");
            assert!(edge.exact_agreement, "{edge:?}");
            assert_eq!(edge.true_underfill_deficit, 0, "{edge:?}");
        }
        assert_eq!(out.sql_explain_analyze.len(), 2);
        // Exact prefilter plans must match exhaustive cosine oracle with 1.0 recall & exact agreement.
        for summary in out
            .plans
            .iter()
            .filter(|p| p.plan == "forced_exact_prefilter")
        {
            assert_eq!(summary.recall_at_k, 1.0, "{summary:?}");
            assert_eq!(summary.exact_agreement_rate, 1.0, "{summary:?}");
            assert_eq!(summary.true_underfill_rate, 0.0, "{summary:?}");
            assert!(summary.diagnostics.avg_distance_evaluations > 0.0);
        }
        // SQLite semi-join end-to-end wall timing must include external query + ID conversion
        // while keeping pure HawDB engine timing separate.
        for summary in out
            .plans
            .iter()
            .filter(|p| p.plan.starts_with("sqlite_semijoin_"))
        {
            assert!(
                summary.mean_ms >= summary.engine_mean_ms,
                "end-to-end mean_ms must cover engine_mean_ms: {summary:?}"
            );
            assert!(
                summary.host_or_sqlite_mean_ms >= summary.id_conversion_mean_ms,
                "host_or_sqlite_mean_ms must cover id_conversion_mean_ms: {summary:?}"
            );
        }
    }

    #[test]
    fn ooc_hybrid_exact_matches_full_corpus_bm25_oracle_when_ineligible_docs_shift_idf() {
        hawdb_binding_zstd::install();
        let dir = ExclusiveRunDir::create_under(&std::env::temp_dir()).expect("temp dir");
        let search_dir = dir.path().join("search");
        std::fs::create_dir(&search_dir).expect("create search dir");
        let vec_shared = vec![1.0_f32, 0.0, 0.0, 0.0];
        let mut raw_docs: Vec<(String, String, bool)> = vec![
            ("doc_a".to_string(), "alpha".to_string(), true),
            ("doc_b".to_string(), "beta".to_string(), true),
        ];
        for i in 0..24 {
            raw_docs.push((format!("ineligible_{i:02}"), "alpha".to_string(), false));
        }

        let mut docs: Vec<SearchDocument> = raw_docs
            .iter()
            .map(|(id, text, eligible)| {
                let mut metadata = BTreeMap::new();
                metadata.insert(
                    "space_id".to_string(),
                    if *eligible {
                        "target".to_string()
                    } else {
                        "other".to_string()
                    },
                );
                hawdb::SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: id.clone(),
                    title: String::new(),
                    body: text.clone(),
                    embedding: Some(vec_shared.clone()),
                    source_id: None,
                    metadata,
                }
                .into_document()
            })
            .collect();
        docs.sort_by(|a, b| a.id.cmp(&b.id));

        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &search_dir,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .expect("writer")
        .with_storage_format(SearchOutOfCoreStorageFormat::default());
        for doc in docs {
            writer.push(doc).expect("push doc");
        }
        writer.finish().expect("finish");

        let handle = open_handle(dir.path(), &search_dir);
        let mut filters = BTreeMap::new();
        filters.insert("kind".to_string(), "memory".to_string());
        filters.insert("space_id".to_string(), "target".to_string());
        // Use text_weight > vector_weight with identical vectors so BM25 IDF decides order.
        let req = SearchCandidateRequest::hybrid("alpha beta", vec_shared.clone(), 2)
            .with_metadata_filters(filters)
            .with_fusion_weights(SearchFusionWeights {
                vector_weight: 0.4,
                text_weight: 0.6,
            })
            .with_exact_vector_search();
        let actual_ids: Vec<String> = handle
            .with_bounded_read_snapshot(default_snapshot_budget(), |snapshot| {
                let out = snapshot.search_candidates_with_report(&req)?;
                Ok(out
                    .into_bounded()
                    .result
                    .hits
                    .into_iter()
                    .filter_map(|h| h.external_id)
                    .collect())
            })
            .expect("hybrid query");

        let full_text: Vec<(&str, &str)> = raw_docs
            .iter()
            .map(|(id, text, _)| (id.as_str(), text.as_str()))
            .collect();
        let eligible_ids: HashSet<&str> = ["doc_a", "doc_b"].into_iter().collect();
        let vec_oracle = exact_vector_oracle(
            &vec_shared,
            [
                ("doc_a", vec_shared.as_slice()),
                ("doc_b", vec_shared.as_slice()),
            ],
        );
        let txt_oracle = exact_bm25_oracle_over_corpus("alpha beta", &full_text, &eligible_ids);
        let fused_oracle = weighted_rrf_oracle(&vec_oracle, &txt_oracle, 0.4, 0.6);

        assert_eq!(actual_ids, vec!["doc_b".to_string(), "doc_a".to_string()]);
        assert_eq!(recall_at_k(&actual_ids, &fused_oracle, 2), 1.0);
        assert!(exact_agreement(&actual_ids, &fused_oracle, 2));
    }
}
