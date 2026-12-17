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

//! End-to-end single-thread HawDB benchmark runner and JSON/JUnit aggregator.

use crate::corpus::{generate_corpus, BurstOp, Corpus, QueryRecord, Scale, EMBEDDING_DIM};
use crate::junit::JunitCase;
use crate::metrics::{
    disk_planes_deduped, median, pct, r2, r3, r4, read_cpu_ns, read_proc_status, DiskPlanes,
    ProcStatus,
};
use hawdb::{
    CompressedVectorSearchMode, EmbeddedReadSnapshotBudget, EmbeddedStoreHandle,
    EmbeddedStoreOpenOptions, GraphMode, IncrementalSearchMaintenanceOptions,
    NowledgeGraphStatement, SearchCandidateRequest, SearchDocument,
    SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
    SearchOutOfCoreStorageFormat, SearchProjectionBatchPublishOptions, SearchProjectionDelta,
    SearchProjectionDurability, SearchProjectionKind, SearchProjectionRow,
};
use serde::Serialize;
use std::collections::{BTreeMap, HashSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const HYBRID_WINDOW: usize = 50;
static RUN_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Exclusively owned temporary directory created atomically under a caller-supplied
/// parent so pre-existing siblings (`base_store`, `idle_run`, `run_*`) are never
/// overwritten or deleted.
#[derive(Debug)]
pub struct ExclusiveRunDir {
    path: PathBuf,
}

impl ExclusiveRunDir {
    /// Ensures `parent` exists and atomically creates a unique child directory
    /// under `parent` via `mkdir` (`AlreadyExists` retries).
    pub fn create_under(parent: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(parent)?;
        let pid = std::process::id();
        for _ in 0..1024 {
            let seq = RUN_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let candidate = parent.join(format!(".hawdb-perf-run-{pid}-{nanos}-{seq}"));
            match std::fs::create_dir(&candidate) {
                Ok(()) => return Ok(Self { path: candidate }),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "exhausted unique run directory attempts under {}",
                parent.display()
            ),
        ))
    }

    /// Returns the path of the exclusively owned run directory.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ExclusiveRunDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

pub const QUERY_CASES: [&str; 6] = [
    "vec_unfiltered",
    "fts_only",
    "vec_filter_role_user",
    "vec_filter_thread_id",
    "hybrid_filter_role_user",
    "hybrid_filter_thread_id",
];

#[derive(Debug, Clone)]
pub struct RunConfig {
    pub scale: Scale,
    pub rounds: usize,
    pub idle_secs: u64,
    pub seed: u64,
    pub hawdb_commit: String,
    pub workdir: std::path::PathBuf,
}

#[derive(Debug, Serialize)]
pub struct BenchmarkMeta {
    pub hawdb_commit: String,
    pub scale: String,
    pub doc_count: usize,
    pub rounds: usize,
    pub seed: u64,
    pub vector_source: &'static str,
    pub embedding_dim: usize,
    pub disk_deduped_inodes: bool,
    pub storage_format: String,
    pub lexical_query_term_policy: &'static str,
    pub single_thread: bool,
    pub build_profile: &'static str,
    pub os: &'static str,
    pub arch: &'static str,
}

#[derive(Debug, Serialize)]
pub struct BulkResult {
    pub wall_ms: f64,
    pub cpu_ms: f64,
    pub vm_hwm_kib: u64,
    pub rss_kib: u64,
    pub storage_format: String,
    pub disk_planes: DiskPlanes,
}

#[derive(Debug, Serialize)]
pub struct IdleResult {
    pub idle_secs: f64,
    pub cpu_pct: f64,
    pub status_before: ProcStatus,
    pub status_after: ProcStatus,
}

#[derive(Debug, Clone, Serialize)]
pub struct QueryCaseMetrics {
    pub n_queries: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub mean_ms: f64,
    pub cpu_ms_per_req: f64,
    pub recall_at_10: Option<f64>,
    pub non_empty_rate: f64,
    pub terms_reduced_count: usize,
    pub duplicate_hits_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct PerPublishBurstResult {
    pub n_ops: usize,
    pub p50_wall_ms: f64,
    pub p95_wall_ms: f64,
    pub graph_txn_ms_p50: f64,
    pub projection_publish_ms_p50: f64,
    pub total_wall_ms: f64,
    pub p50_cpu_ms: f64,
    pub visibility_lex_ok: usize,
    pub visibility_vec_ok: usize,
    pub visibility_total: usize,
    pub disk_planes_after: DiskPlanes,
}

#[derive(Debug, Clone, Serialize)]
pub struct BatchPublishBurstResult {
    pub n_ops: usize,
    pub p50_wall_ms: f64,
    pub p95_wall_ms: f64,
    pub graph_txn_ms_p50: f64,
    pub projection_publish_ms_p50: f64,
    pub writes_only_wall_ms: f64,
    pub final_checkpoint_ms: f64,
    pub total_wall_ms: f64,
    pub flush_generations: u64,
    pub durable_lag_ms_p50: f64,
    pub durable_lag_ms_p95: f64,
    pub durable_lag_ms_max: f64,
    pub checkpoint_ms_p50: f64,
    pub visibility_lex_ok: usize,
    pub visibility_vec_ok: usize,
    pub visibility_total: usize,
    pub disk_planes_after: DiskPlanes,
}

#[derive(Debug, Clone, Serialize)]
pub struct Overlay64Result {
    pub pending_ops: usize,
    pub ryow_lex_ok: usize,
    pub ryow_vec_ok: usize,
    pub ryow_total: usize,
    pub flush_checkpoint_ms: f64,
    pub queries_0_pending: BTreeMap<String, QueryCaseMetrics>,
    pub queries_64_pending: BTreeMap<String, QueryCaseMetrics>,
}

#[derive(Debug, Serialize)]
pub struct RoundResult {
    pub round: usize,
    pub cold_open_wall_ms: f64,
    pub cold_open_cpu_ms: f64,
    pub cold_open_status: ProcStatus,
    pub warm_status: ProcStatus,
    pub queries_default: BTreeMap<String, QueryCaseMetrics>,
    pub queries_exact: Option<BTreeMap<String, QueryCaseMetrics>>,
    pub burst_per_publish: PerPublishBurstResult,
    pub burst_batch_publish: BatchPublishBurstResult,
    pub overlay_64: Overlay64Result,
}

#[derive(Debug, Serialize)]
pub struct QuerySummary {
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub recall_at_10: Option<f64>,
    pub terms_reduced_count_median: f64,
    pub non_empty_rate_min: f64,
    pub duplicate_hits_total: usize,
}

#[derive(Debug, Serialize)]
pub struct SummaryMetrics {
    pub cold_open_wall_ms: f64,
    pub cold_open_rss_kib: f64,
    pub cold_open_rss_anon_kib: f64,
    pub cold_open_rss_file_kib: f64,
    pub warm_rss_kib: f64,
    pub warm_rss_anon_kib: f64,
    pub warm_rss_file_kib: f64,
    pub per_publish_p50_ms: f64,
    pub per_publish_p95_ms: f64,
    pub per_publish_graph_txn_p50_ms: f64,
    pub per_publish_projection_p50_ms: f64,
    pub per_publish_total_wall_ms: f64,
    pub batch_publish_op_p50_ms: f64,
    pub batch_publish_op_p95_ms: f64,
    pub batch_publish_graph_txn_p50_ms: f64,
    pub batch_publish_overlay_push_p50_ms: f64,
    pub batch_publish_total_wall_ms: f64,
    pub batch_publish_final_ckpt_ms: f64,
    pub batch_publish_durable_lag_p50_ms: f64,
    pub batch_publish_durable_lag_p95_ms: f64,
    pub queries: BTreeMap<String, QuerySummary>,
    pub overlay_64_p50_ms: BTreeMap<String, f64>,
}

#[derive(Debug, Serialize)]
pub struct BenchmarkOutput {
    pub meta: BenchmarkMeta,
    pub bulk: BulkResult,
    pub idle: IdleResult,
    pub summary: SummaryMetrics,
    pub rounds: Vec<RoundResult>,
}

fn make_row(
    doc_id: &str,
    text: &str,
    role: &str,
    tid: &str,
    oidx: i64,
    emb: Vec<f32>,
) -> SearchProjectionRow {
    let mut metadata = BTreeMap::new();
    metadata.insert("role".to_string(), role.to_string());
    metadata.insert("thread_id".to_string(), tid.to_string());
    metadata.insert("order_index".to_string(), oidx.to_string());
    SearchProjectionRow {
        kind: SearchProjectionKind::Message,
        external_id: doc_id.to_string(),
        title: String::new(),
        body: text.to_string(),
        embedding: Some(emb),
        source_id: Some(tid.to_string()),
        metadata,
    }
}

fn build_deltas(burst_ops: &[BurstOp]) -> Vec<SearchProjectionDelta> {
    burst_ops
        .iter()
        .map(|b| SearchProjectionDelta {
            upserts: vec![make_row(
                &b.doc_id,
                &b.text,
                &b.role,
                &b.thread_id,
                b.order_index,
                b.embedding.clone(),
            )],
            max_operations: Some(1),
            ..Default::default()
        })
        .collect()
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &to)?;
        } else {
            std::fs::copy(entry.path(), to)?;
        }
    }
    Ok(())
}

fn exec_query(handle: &EmbeddedStoreHandle, req: &SearchCandidateRequest) -> (Vec<String>, bool) {
    let budget = EmbeddedReadSnapshotBudget {
        max_rows: 1024,
        max_payload_bytes: 64 * 1024 * 1024,
    };
    handle
        .with_bounded_read_snapshot(budget, |snap| {
            let out = snap.search_candidates_with_report(req)?.into_bounded();
            let hit_ids: Vec<String> = out.result.hits.iter().map(|h| h.id.clone()).collect();
            if !hit_ids.is_empty() {
                let _ = snap.lookup_search_projection_documents(&hit_ids)?;
            }
            let ext_ids = out
                .result
                .hits
                .iter()
                .map(|h| {
                    h.external_id.clone().unwrap_or_else(|| {
                        h.id.strip_prefix("message:").unwrap_or(&h.id).to_string()
                    })
                })
                .collect();
            Ok((ext_ids, out.report.text_query_terms_reduced))
        })
        .expect("query snapshot")
}

/// Returns `true` if any ID appears more than once in `ids`.
pub fn has_duplicate_ids(ids: &[String]) -> bool {
    let mut seen = HashSet::with_capacity(ids.len());
    ids.iter().any(|id| !seen.insert(id.as_str()))
}

/// Computes deduplicated `recall@k` (`|distinct(got) ∩ distinct(gt)| / |distinct(gt)|`)
/// and reports whether `got` contained any duplicate returned IDs.
pub fn score_recall_at_k(got: &[String], gt: &[String]) -> (f64, bool) {
    let mut seen_got = HashSet::with_capacity(got.len());
    let mut has_duplicates = false;
    for id in got {
        if !seen_got.insert(id.as_str()) {
            has_duplicates = true;
        }
    }
    if gt.is_empty() {
        return (1.0, has_duplicates);
    }
    let gt_set: HashSet<&str> = gt.iter().map(String::as_str).collect();
    let hits = seen_got.iter().filter(|id| gt_set.contains(*id)).count();
    (hits as f64 / gt_set.len() as f64, has_duplicates)
}

fn run_query_suite(
    handle: &EmbeddedStoreHandle,
    queries: &[QueryRecord],
    exact_vec: bool,
) -> BTreeMap<String, QueryCaseMetrics> {
    let mut suite = BTreeMap::new();
    for case in QUERY_CASES {
        let mut lats = Vec::new();
        let mut recalls = Vec::new();
        let mut non_empty = 0usize;
        let mut terms_reduced_count = 0usize;
        let mut duplicate_hits_count = 0usize;
        let mut cpu_start = 0u64;
        let mut started = false;

        for q in queries {
            let mut req = match case {
                "vec_unfiltered" => SearchCandidateRequest::vector(q.query_vec.clone(), 10),
                "fts_only" => SearchCandidateRequest::text(q.query_text.clone(), 10),
                "vec_filter_role_user" => {
                    SearchCandidateRequest::vector(q.query_vec.clone(), 10).with_metadata_filters(
                        BTreeMap::from([("role".to_string(), q.filter_role.clone())]),
                    )
                }
                "vec_filter_thread_id" => {
                    SearchCandidateRequest::vector(q.filter_thread_vec.clone(), 10)
                        .with_metadata_filters(BTreeMap::from([(
                            "thread_id".to_string(),
                            q.filter_thread_id.clone(),
                        )]))
                }
                "hybrid_filter_role_user" => {
                    SearchCandidateRequest::hybrid(q.query_text.clone(), q.query_vec.clone(), 10)
                        .with_metadata_filters(BTreeMap::from([(
                            "role".to_string(),
                            q.filter_role.clone(),
                        )]))
                }
                "hybrid_filter_thread_id" => SearchCandidateRequest::hybrid(
                    q.filter_thread_text.clone(),
                    q.filter_thread_vec.clone(),
                    10,
                )
                .with_metadata_filters(BTreeMap::from([(
                    "thread_id".to_string(),
                    q.filter_thread_id.clone(),
                )])),
                _ => unreachable!(),
            };
            if case.starts_with("hybrid") {
                req = req.with_rank_window(Some(HYBRID_WINDOW));
            }
            if exact_vec && case != "fts_only" {
                req = req.with_exact_vector_search();
            } else {
                req = req.with_compressed_vector_search_mode(CompressedVectorSearchMode::Disabled);
            }

            if !q.is_warmup && !started {
                started = true;
                cpu_start = read_cpu_ns();
            }
            let t0 = Instant::now();
            let (ids, reduced) = exec_query(handle, &req);
            let dt_ms = t0.elapsed().as_secs_f64() * 1000.0;
            if !q.is_warmup {
                lats.push(dt_ms);
                if !ids.is_empty() {
                    non_empty += 1;
                }
                if reduced {
                    terms_reduced_count += 1;
                }
                let has_dups = match case {
                    "vec_unfiltered" => {
                        let (rec, dups) = score_recall_at_k(&ids, &q.gt_vec_unfiltered);
                        recalls.push(rec);
                        dups
                    }
                    "vec_filter_role_user" => {
                        let (rec, dups) = score_recall_at_k(&ids, &q.gt_vec_role_user);
                        recalls.push(rec);
                        dups
                    }
                    "vec_filter_thread_id" => {
                        let (rec, dups) = score_recall_at_k(&ids, &q.gt_vec_thread_id);
                        recalls.push(rec);
                        dups
                    }
                    _ => has_duplicate_ids(&ids),
                };
                if has_dups {
                    duplicate_hits_count += 1;
                }
            }
        }
        let total_cpu_ms = read_cpu_ns().saturating_sub(cpu_start) as f64 / 1e6;
        lats.sort_by(|a, b| a.total_cmp(b));
        let n = lats.len().max(1) as f64;
        let mean_ms = lats.iter().sum::<f64>() / n;
        let recall_at_10 = if recalls.is_empty() {
            None
        } else {
            Some(r4(recalls.iter().sum::<f64>() / recalls.len() as f64))
        };
        suite.insert(
            case.to_string(),
            QueryCaseMetrics {
                n_queries: lats.len(),
                p50_ms: r3(pct(&lats, 0.50)),
                p95_ms: r3(pct(&lats, 0.95)),
                mean_ms: r3(mean_ms),
                cpu_ms_per_req: r3(total_cpu_ms / n),
                recall_at_10,
                non_empty_rate: r4(non_empty as f64 / n),
                terms_reduced_count,
                duplicate_hits_count,
            },
        );
    }
    suite
}

fn verify_visibility(
    handle: &EmbeddedStoreHandle,
    burst_ops: &[BurstOp],
    step: usize,
    take: usize,
) -> (usize, usize, usize) {
    let mut lex_ok = 0usize;
    let mut vec_ok = 0usize;
    let mut total = 0usize;
    for b in burst_ops.iter().step_by(step).take(take) {
        total += 1;
        let (lids, _) = exec_query(handle, &SearchCandidateRequest::text(b.token.clone(), 5));
        if lids.iter().any(|x| x == &b.doc_id) {
            lex_ok += 1;
        }
        let (vids, _) = exec_query(
            handle,
            &SearchCandidateRequest::vector(b.embedding.clone(), 5),
        );
        if vids.iter().any(|x| x == &b.doc_id) {
            vec_ok += 1;
        }
    }
    (lex_ok, vec_ok, total)
}

fn run_bulk(corpus: &Corpus, base_dir: &Path) -> BulkResult {
    std::fs::create_dir(base_dir).expect("create exclusive base_dir");
    let search_dir = base_dir.join("search_projection");
    std::fs::create_dir(&search_dir).expect("create search_dir");

    let mut sdocs: Vec<SearchDocument> = corpus
        .docs
        .iter()
        .map(|d| {
            make_row(
                &d.doc_id,
                &d.text,
                &d.role,
                &d.thread_id,
                d.order_index,
                d.embedding.clone(),
            )
            .into_document()
        })
        .collect();
    sdocs.sort_by(|a, b| a.id.cmp(&b.id));

    let cpu0 = read_cpu_ns();
    let t0 = Instant::now();
    let fmt = SearchOutOfCoreStorageFormat::default();
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &search_dir,
        SearchOutOfCoreGenerationBuildOptions::default(),
    )
    .expect("create generation writer")
    .with_storage_format(fmt);
    for d in sdocs {
        writer.push(d).expect("push search doc");
    }
    writer.finish().expect("finish bulk generation");
    let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let cpu_ms = read_cpu_ns().saturating_sub(cpu0) as f64 / 1e6;
    let st = read_proc_status();
    let planes = disk_planes_deduped(base_dir);
    BulkResult {
        wall_ms: r2(wall_ms),
        cpu_ms: r2(cpu_ms),
        vm_hwm_kib: st.hwm_kib,
        rss_kib: st.rss_kib,
        storage_format: format!("{fmt:?}"),
        disk_planes: planes,
    }
}

fn run_idle(base_dir: &Path, run_root: &Path, idle_secs: u64) -> IdleResult {
    let db_dir = run_root.join("idle_run");
    copy_dir_recursive(base_dir, &db_dir).expect("copy base_db for idle");
    let opts = EmbeddedStoreOpenOptions::with_search_projection(
        db_dir.join("graph"),
        db_dir.join("search_projection"),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(opts).expect("open idle store");
    std::thread::sleep(Duration::from_secs(1));
    let before = read_proc_status();
    let cpu0 = read_cpu_ns();
    let t0 = Instant::now();
    std::thread::sleep(Duration::from_secs(idle_secs));
    let wall_s = t0.elapsed().as_secs_f64();
    let cpu_s = read_cpu_ns().saturating_sub(cpu0) as f64 / 1e9;
    let after = read_proc_status();
    drop(handle);
    let _ = std::fs::remove_dir_all(&db_dir);
    IdleResult {
        idle_secs: r2(wall_s),
        cpu_pct: r2((cpu_s / wall_s.max(0.001)) * 100.0),
        status_before: before,
        status_after: after,
    }
}

struct PerPublishRoundOutput {
    cold_open_wall_ms: f64,
    cold_open_cpu_ms: f64,
    cold_open_status: ProcStatus,
    warm_status: ProcStatus,
    queries_default: BTreeMap<String, QueryCaseMetrics>,
    queries_exact: Option<BTreeMap<String, QueryCaseMetrics>>,
    burst: PerPublishBurstResult,
}

fn run_per_publish_round(
    corpus: &Corpus,
    base_dir: &Path,
    run_dir: &Path,
    run_exact: bool,
) -> PerPublishRoundOutput {
    copy_dir_recursive(base_dir, run_dir).expect("copy base for per_publish");

    let cpu0 = read_cpu_ns();
    let t0 = Instant::now();
    let opts = EmbeddedStoreOpenOptions::with_search_projection(
        run_dir.join("graph"),
        run_dir.join("search_projection"),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(opts).expect("open per_publish");
    let open_wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let open_cpu_ms = read_cpu_ns().saturating_sub(cpu0) as f64 / 1e6;
    let open_status = read_proc_status();

    let queries_default = run_query_suite(&handle, &corpus.queries, false);
    let queries_exact = if run_exact {
        Some(run_query_suite(&handle, &corpus.queries, true))
    } else {
        None
    };

    let deltas = build_deltas(&corpus.burst_ops);
    let mut op_wall = Vec::with_capacity(deltas.len());
    let mut op_cpu = Vec::with_capacity(deltas.len());
    let mut txn_ms = Vec::with_capacity(deltas.len());
    let mut pub_ms = Vec::with_capacity(deltas.len());
    let tb0 = Instant::now();
    for (opi, d) in deltas.into_iter().enumerate() {
        let oc0 = read_cpu_ns();
        let ot0 = Instant::now();
        let tx0 = Instant::now();
        handle
            .transaction(&[NowledgeGraphStatement {
                cypher: format!("CREATE (:Memory {{id: 'pp-burst-{opi}'}})"),
                parameters: BTreeMap::new(),
            }])
            .expect("per_publish graph WAL commit");
        txn_ms.push(tx0.elapsed().as_secs_f64() * 1000.0);

        let ap0 = Instant::now();
        handle
            .apply_search_projection_delta_and_checkpoint(d)
            .expect("per_publish burst delta");
        pub_ms.push(ap0.elapsed().as_secs_f64() * 1000.0);
        op_wall.push(ot0.elapsed().as_secs_f64() * 1000.0);
        op_cpu.push(read_cpu_ns().saturating_sub(oc0) as f64 / 1e6);
    }
    let total_wall_ms = tb0.elapsed().as_secs_f64() * 1000.0;
    let warm_status = read_proc_status();
    let (vis_lex, vis_vec, vis_total) = verify_visibility(&handle, &corpus.burst_ops, 6, 20);
    drop(handle);
    let planes = disk_planes_deduped(run_dir);
    let _ = std::fs::remove_dir_all(run_dir);

    for v in [&mut op_wall, &mut op_cpu, &mut txn_ms, &mut pub_ms] {
        v.sort_by(|a, b| a.total_cmp(b));
    }
    let burst = PerPublishBurstResult {
        n_ops: op_wall.len(),
        p50_wall_ms: r3(pct(&op_wall, 0.50)),
        p95_wall_ms: r3(pct(&op_wall, 0.95)),
        graph_txn_ms_p50: r3(pct(&txn_ms, 0.50)),
        projection_publish_ms_p50: r3(pct(&pub_ms, 0.50)),
        total_wall_ms: r2(total_wall_ms),
        p50_cpu_ms: r3(pct(&op_cpu, 0.50)),
        visibility_lex_ok: vis_lex,
        visibility_vec_ok: vis_vec,
        visibility_total: vis_total,
        disk_planes_after: planes,
    };
    PerPublishRoundOutput {
        cold_open_wall_ms: r2(open_wall_ms),
        cold_open_cpu_ms: r2(open_cpu_ms),
        cold_open_status: open_status,
        warm_status,
        queries_default,
        queries_exact,
        burst,
    }
}

fn run_batch_publish_round(
    corpus: &Corpus,
    base_dir: &Path,
    run_dir: &Path,
) -> BatchPublishBurstResult {
    copy_dir_recursive(base_dir, run_dir).expect("copy base for batch_publish");

    let opts = EmbeddedStoreOpenOptions::with_search_projection(
        run_dir.join("graph"),
        run_dir.join("search_projection"),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(
        IncrementalSearchMaintenanceOptions::default()
            .with_projection_durability(SearchProjectionDurability::AtCheckpoint)
            .with_batch_publish(SearchProjectionBatchPublishOptions::default()),
    );
    let (handle, _) = EmbeddedStoreHandle::open_with_options(opts).expect("open batch_publish");
    let gen0 = handle
        .search_projection_generation()
        .expect("gen0")
        .unwrap_or(0);

    let deltas = build_deltas(&corpus.burst_ops);
    let mut op_wall = Vec::with_capacity(deltas.len());
    let mut txn_ms = Vec::with_capacity(deltas.len());
    let mut pub_ms = Vec::with_capacity(deltas.len());
    let mut ckpt_ms = Vec::new();
    let mut lag_ms = Vec::with_capacity(deltas.len());
    let mut pending_ends = Vec::new();
    let mut last_ckpt = Instant::now();

    let tb0 = Instant::now();
    for (opi, d) in deltas.into_iter().enumerate() {
        let ot0 = Instant::now();
        let tx0 = Instant::now();
        handle
            .transaction(&[NowledgeGraphStatement {
                cypher: format!("CREATE (:Memory {{id: 'burst-{opi}'}})"),
                parameters: BTreeMap::new(),
            }])
            .expect("graph WAL commit");
        txn_ms.push(tx0.elapsed().as_secs_f64() * 1000.0);

        let ap0 = Instant::now();
        handle
            .apply_search_projection_delta_and_checkpoint(d)
            .expect("batch_publish delta");
        pub_ms.push(ap0.elapsed().as_secs_f64() * 1000.0);
        op_wall.push(ot0.elapsed().as_secs_f64() * 1000.0);
        pending_ends.push(Instant::now());

        if last_ckpt.elapsed() >= Duration::from_millis(1000) {
            let c0 = Instant::now();
            handle
                .checkpoint_search_projection()
                .expect("periodic ckpt");
            ckpt_ms.push(c0.elapsed().as_secs_f64() * 1000.0);
            let now = Instant::now();
            for e in pending_ends.drain(..) {
                lag_ms.push(now.duration_since(e).as_secs_f64() * 1000.0);
            }
            last_ckpt = Instant::now();
        }
    }
    let writes_only_wall_ms = tb0.elapsed().as_secs_f64() * 1000.0;
    let mut final_checkpoint_ms = 0.0;
    if !pending_ends.is_empty() {
        let c0 = Instant::now();
        handle.checkpoint_search_projection().expect("final ckpt");
        final_checkpoint_ms = c0.elapsed().as_secs_f64() * 1000.0;
        ckpt_ms.push(final_checkpoint_ms);
        let now = Instant::now();
        for e in pending_ends.drain(..) {
            lag_ms.push(now.duration_since(e).as_secs_f64() * 1000.0);
        }
    }
    let total_wall_ms = tb0.elapsed().as_secs_f64() * 1000.0;
    let gen_after = handle
        .search_projection_generation()
        .expect("gen_after")
        .unwrap_or(0);
    let (vis_lex, vis_vec, vis_total) = verify_visibility(&handle, &corpus.burst_ops, 6, 20);
    drop(handle);
    let planes = disk_planes_deduped(run_dir);
    let _ = std::fs::remove_dir_all(run_dir);

    for v in [
        &mut op_wall,
        &mut txn_ms,
        &mut pub_ms,
        &mut ckpt_ms,
        &mut lag_ms,
    ] {
        v.sort_by(|a, b| a.total_cmp(b));
    }
    BatchPublishBurstResult {
        n_ops: op_wall.len(),
        p50_wall_ms: r3(pct(&op_wall, 0.50)),
        p95_wall_ms: r3(pct(&op_wall, 0.95)),
        graph_txn_ms_p50: r3(pct(&txn_ms, 0.50)),
        projection_publish_ms_p50: r3(pct(&pub_ms, 0.50)),
        writes_only_wall_ms: r2(writes_only_wall_ms),
        final_checkpoint_ms: r2(final_checkpoint_ms),
        total_wall_ms: r2(total_wall_ms),
        flush_generations: gen_after.saturating_sub(gen0),
        durable_lag_ms_p50: r3(pct(&lag_ms, 0.50)),
        durable_lag_ms_p95: r3(pct(&lag_ms, 0.95)),
        durable_lag_ms_max: r3(lag_ms.last().copied().unwrap_or(0.0)),
        checkpoint_ms_p50: r3(pct(&ckpt_ms, 0.50)),
        visibility_lex_ok: vis_lex,
        visibility_vec_ok: vis_vec,
        visibility_total: vis_total,
        disk_planes_after: planes,
    }
}

fn run_overlay_64_round(corpus: &Corpus, base_dir: &Path, run_dir: &Path) -> Overlay64Result {
    copy_dir_recursive(base_dir, run_dir).expect("copy base for overlay_64");

    let batch_opts = SearchProjectionBatchPublishOptions::new()
        .with_max_pending_operations(NonZeroUsize::new(65).unwrap())
        .with_max_pending_bytes(NonZeroU64::new(64 * 1024 * 1024).unwrap())
        .with_max_pending_age(Duration::from_secs(3600));
    let opts = EmbeddedStoreOpenOptions::with_search_projection(
        run_dir.join("graph"),
        run_dir.join("search_projection"),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(
        IncrementalSearchMaintenanceOptions::default()
            .with_projection_durability(SearchProjectionDurability::AtCheckpoint)
            .with_batch_publish(batch_opts),
    );
    let (handle, _) = EmbeddedStoreHandle::open_with_options(opts).expect("open overlay_64");
    let gen0 = handle
        .search_projection_generation()
        .expect("gen0")
        .unwrap_or(0);

    let queries_0_pending = run_query_suite(&handle, &corpus.queries, false);

    let deltas = build_deltas(&corpus.burst_ops[..64]);
    for (opi, d) in deltas.into_iter().enumerate() {
        handle
            .transaction(&[NowledgeGraphStatement {
                cypher: format!("CREATE (:Memory {{id: 'ov-{opi}'}})"),
                parameters: BTreeMap::new(),
            }])
            .expect("graph commit overlay_64");
        handle
            .apply_search_projection_delta_and_checkpoint(d)
            .expect("overlay delta");
    }
    let gen_mid = handle
        .search_projection_generation()
        .expect("gen_mid")
        .unwrap_or(0);
    assert_eq!(
        gen_mid, gen0,
        "64 entries must stay buffered in overlay before flush"
    );

    let (ryow_lex, ryow_vec, ryow_total) =
        verify_visibility(&handle, &corpus.burst_ops[..64], 6, 10);
    let queries_64_pending = run_query_suite(&handle, &corpus.queries, false);

    let ck0 = Instant::now();
    handle
        .checkpoint_search_projection()
        .expect("overlay_64 final checkpoint");
    let flush_ms = ck0.elapsed().as_secs_f64() * 1000.0;
    drop(handle);
    let _ = std::fs::remove_dir_all(run_dir);

    Overlay64Result {
        pending_ops: 64,
        ryow_lex_ok: ryow_lex,
        ryow_vec_ok: ryow_vec,
        ryow_total,
        flush_checkpoint_ms: r2(flush_ms),
        queries_0_pending,
        queries_64_pending,
    }
}

/// Aggregates round-level metrics into summary medians and totals.
pub fn build_summary(rounds: &[RoundResult]) -> SummaryMetrics {
    let mut queries = BTreeMap::new();
    let mut overlay_64_p50_ms = BTreeMap::new();
    for case in QUERY_CASES {
        let p50s: Vec<f64> = rounds
            .iter()
            .map(|r| r.queries_default[case].p50_ms)
            .collect();
        let p95s: Vec<f64> = rounds
            .iter()
            .map(|r| r.queries_default[case].p95_ms)
            .collect();
        let recs: Vec<f64> = rounds
            .iter()
            .filter_map(|r| r.queries_default[case].recall_at_10)
            .collect();
        let reds: Vec<f64> = rounds
            .iter()
            .map(|r| r.queries_default[case].terms_reduced_count as f64)
            .collect();
        let min_ne = rounds
            .iter()
            .map(|r| r.queries_default[case].non_empty_rate)
            .fold(f64::INFINITY, f64::min);
        let duplicate_hits_total: usize = rounds
            .iter()
            .map(|r| r.queries_default[case].duplicate_hits_count)
            .sum();
        queries.insert(
            case.to_string(),
            QuerySummary {
                p50_ms: r3(median(&p50s)),
                p95_ms: r3(median(&p95s)),
                recall_at_10: if recs.is_empty() {
                    None
                } else {
                    Some(r4(median(&recs)))
                },
                terms_reduced_count_median: median(&reds),
                non_empty_rate_min: min_ne,
                duplicate_hits_total,
            },
        );

        let ov64: Vec<f64> = rounds
            .iter()
            .map(|r| r.overlay_64.queries_64_pending[case].p50_ms)
            .collect();
        overlay_64_p50_ms.insert(case.to_string(), r3(median(&ov64)));
    }

    SummaryMetrics {
        cold_open_wall_ms: r2(median(
            &rounds
                .iter()
                .map(|r| r.cold_open_wall_ms)
                .collect::<Vec<_>>(),
        )),
        cold_open_rss_kib: median(
            &rounds
                .iter()
                .map(|r| r.cold_open_status.rss_kib as f64)
                .collect::<Vec<_>>(),
        ),
        cold_open_rss_anon_kib: median(
            &rounds
                .iter()
                .map(|r| r.cold_open_status.rss_anon_kib as f64)
                .collect::<Vec<_>>(),
        ),
        cold_open_rss_file_kib: median(
            &rounds
                .iter()
                .map(|r| r.cold_open_status.rss_file_kib as f64)
                .collect::<Vec<_>>(),
        ),
        warm_rss_kib: median(
            &rounds
                .iter()
                .map(|r| r.warm_status.rss_kib as f64)
                .collect::<Vec<_>>(),
        ),
        warm_rss_anon_kib: median(
            &rounds
                .iter()
                .map(|r| r.warm_status.rss_anon_kib as f64)
                .collect::<Vec<_>>(),
        ),
        warm_rss_file_kib: median(
            &rounds
                .iter()
                .map(|r| r.warm_status.rss_file_kib as f64)
                .collect::<Vec<_>>(),
        ),
        per_publish_p50_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_per_publish.p50_wall_ms)
                .collect::<Vec<_>>(),
        )),
        per_publish_p95_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_per_publish.p95_wall_ms)
                .collect::<Vec<_>>(),
        )),
        per_publish_graph_txn_p50_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_per_publish.graph_txn_ms_p50)
                .collect::<Vec<_>>(),
        )),
        per_publish_projection_p50_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_per_publish.projection_publish_ms_p50)
                .collect::<Vec<_>>(),
        )),
        per_publish_total_wall_ms: r2(median(
            &rounds
                .iter()
                .map(|r| r.burst_per_publish.total_wall_ms)
                .collect::<Vec<_>>(),
        )),
        batch_publish_op_p50_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_batch_publish.p50_wall_ms)
                .collect::<Vec<_>>(),
        )),
        batch_publish_op_p95_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_batch_publish.p95_wall_ms)
                .collect::<Vec<_>>(),
        )),
        batch_publish_graph_txn_p50_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_batch_publish.graph_txn_ms_p50)
                .collect::<Vec<_>>(),
        )),
        batch_publish_overlay_push_p50_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_batch_publish.projection_publish_ms_p50)
                .collect::<Vec<_>>(),
        )),
        batch_publish_total_wall_ms: r2(median(
            &rounds
                .iter()
                .map(|r| r.burst_batch_publish.total_wall_ms)
                .collect::<Vec<_>>(),
        )),
        batch_publish_final_ckpt_ms: r2(median(
            &rounds
                .iter()
                .map(|r| r.burst_batch_publish.final_checkpoint_ms)
                .collect::<Vec<_>>(),
        )),
        batch_publish_durable_lag_p50_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_batch_publish.durable_lag_ms_p50)
                .collect::<Vec<_>>(),
        )),
        batch_publish_durable_lag_p95_ms: r3(median(
            &rounds
                .iter()
                .map(|r| r.burst_batch_publish.durable_lag_ms_p95)
                .collect::<Vec<_>>(),
        )),
        queries,
        overlay_64_p50_ms,
    }
}

/// Evaluates benchmark correctness gates into JUnit test cases.
pub fn evaluate_junit(out: &BenchmarkOutput) -> (Vec<JunitCase>, bool) {
    let mut cases = Vec::new();
    let cls = format!("hawdb_perf.{}", out.meta.scale);

    // 1. Bulk + disk planes
    let bulk_ok = out.bulk.storage_format == "CompactDeduplicated"
        && out.bulk.disk_planes.total_bytes > 0
        && out.bulk.disk_planes.search_bytes > 0
        && out.meta.disk_deduped_inodes;
    cases.push(JunitCase {
        name: "bulk_compact_deduplicated_and_disk_planes".to_string(),
        classname: cls.clone(),
        time_secs: out.bulk.wall_ms / 1000.0,
        failure_message: (!bulk_ok).then(|| "bulk storage_format or disk_planes invalid".into()),
        system_out: Some(format!(
            "wall_ms={:.2} hwm_kib={} total_bytes={}",
            out.bulk.wall_ms, out.bulk.vm_hwm_kib, out.bulk.disk_planes.total_bytes
        )),
    });

    // 2. Queries + Recall@10 + duplicate ID guard + #2438 MostSelective long-query term reduction
    let mut q_failures = Vec::new();
    for (qk, qs) in &out.summary.queries {
        if qs.non_empty_rate_min < 1.0 {
            q_failures.push(format!("{qk} non_empty_rate={}", qs.non_empty_rate_min));
        }
        if qs.duplicate_hits_total > 0 {
            q_failures.push(format!(
                "{qk} duplicate_hits_total={} > 0",
                qs.duplicate_hits_total
            ));
        }
        if let Some(rec) = qs.recall_at_10
            && rec < 0.95
        {
            q_failures.push(format!("{qk} recall_at_10={rec} < 0.95"));
        }
    }
    for r in &out.rounds {
        for (qk, qm) in r
            .queries_exact
            .iter()
            .flat_map(|m| m.iter())
            .chain(r.overlay_64.queries_0_pending.iter())
            .chain(r.overlay_64.queries_64_pending.iter())
        {
            if qm.duplicate_hits_count > 0 {
                q_failures.push(format!(
                    "round {} {qk} duplicate_hits_count={} > 0",
                    r.round, qm.duplicate_hits_count
                ));
            }
        }
    }
    let fts_red = out.summary.queries["fts_only"].terms_reduced_count_median;
    if fts_red <= 0.0 {
        q_failures.push(
            "fts_only terms_reduced_count_median == 0 (expected >64-term queries reduced)".into(),
        );
    }
    cases.push(JunitCase {
        name: "queries_recall_and_most_selective".to_string(),
        classname: cls.clone(),
        time_secs: out
            .summary
            .queries
            .values()
            .map(|q| q.p50_ms / 1000.0)
            .sum(),
        failure_message: (!q_failures.is_empty()).then(|| q_failures.join("; ")),
        system_out: Some(format!(
            "fts_p50_ms={:.3} terms_reduced_median={fts_red}",
            out.summary.queries["fts_only"].p50_ms
        )),
    });

    // 3. PerPublish burst write visibility
    let pp_fail = out.rounds.iter().find(|r| {
        r.burst_per_publish.visibility_lex_ok != r.burst_per_publish.visibility_total
            || r.burst_per_publish.visibility_vec_ok != r.burst_per_publish.visibility_total
    });
    cases.push(JunitCase {
        name: "burst_write_per_publish".to_string(),
        classname: cls.clone(),
        time_secs: out.summary.per_publish_total_wall_ms / 1000.0,
        failure_message: pp_fail.map(|r| {
            format!(
                "round {} visibility failed: lex {}/{} vec {}/{}",
                r.round,
                r.burst_per_publish.visibility_lex_ok,
                r.burst_per_publish.visibility_total,
                r.burst_per_publish.visibility_vec_ok,
                r.burst_per_publish.visibility_total
            )
        }),
        system_out: Some(format!(
            "p50_ms={:.3} p95_ms={:.3} total_wall_ms={:.2}",
            out.summary.per_publish_p50_ms,
            out.summary.per_publish_p95_ms,
            out.summary.per_publish_total_wall_ms
        )),
    });

    // 4. BatchPublish burst write visibility + WAL fsync
    let bp_fail = out.rounds.iter().find(|r| {
        r.burst_batch_publish.visibility_lex_ok != r.burst_batch_publish.visibility_total
            || r.burst_batch_publish.visibility_vec_ok != r.burst_batch_publish.visibility_total
            || r.burst_batch_publish.flush_generations == 0
    });
    cases.push(JunitCase {
        name: "burst_write_at_checkpoint_batch_publish".to_string(),
        classname: cls.clone(),
        time_secs: out.summary.batch_publish_total_wall_ms / 1000.0,
        failure_message: bp_fail.map(|r| {
            format!(
                "round {} batch_publish failed: lex {}/{} vec {}/{} gens={}",
                r.round,
                r.burst_batch_publish.visibility_lex_ok,
                r.burst_batch_publish.visibility_total,
                r.burst_batch_publish.visibility_vec_ok,
                r.burst_batch_publish.visibility_total,
                r.burst_batch_publish.flush_generations
            )
        }),
        system_out: Some(format!(
            "op_p50_ms={:.3} total_wall_ms={:.2} durable_lag_p50_ms={:.3} durable_lag_p95_ms={:.3}",
            out.summary.batch_publish_op_p50_ms,
            out.summary.batch_publish_total_wall_ms,
            out.summary.batch_publish_durable_lag_p50_ms,
            out.summary.batch_publish_durable_lag_p95_ms
        )),
    });

    // 5. overlay_64 read-your-own-writes pre-flush
    let ov_fail = out.rounds.iter().find(|r| {
        r.overlay_64.ryow_lex_ok != r.overlay_64.ryow_total
            || r.overlay_64.ryow_vec_ok != r.overlay_64.ryow_total
    });
    cases.push(JunitCase {
        name: "overlay_64_pre_flush_ryow_and_merge".to_string(),
        classname: cls,
        time_secs: out
            .summary
            .overlay_64_p50_ms
            .values()
            .map(|v| v / 1000.0)
            .sum(),
        failure_message: ov_fail.map(|r| {
            format!(
                "round {} ryow failed: lex {}/{} vec {}/{}",
                r.round,
                r.overlay_64.ryow_lex_ok,
                r.overlay_64.ryow_total,
                r.overlay_64.ryow_vec_ok,
                r.overlay_64.ryow_total
            )
        }),
        system_out: None,
    });

    let all_ok = cases.iter().all(|c| c.failure_message.is_none());
    (cases, all_ok)
}

/// Runs the complete single-thread benchmark suite and returns structured output
/// plus evaluated JUnit cases.
pub fn run_benchmark(cfg: &RunConfig) -> (BenchmarkOutput, Vec<JunitCase>, bool) {
    hawdb_binding_zstd::install();
    let run_root =
        ExclusiveRunDir::create_under(&cfg.workdir).expect("create exclusive run workdir");

    let corpus = generate_corpus(cfg.scale, cfg.seed);
    let base_dir = run_root.path().join("base_store");
    let bulk = run_bulk(&corpus, &base_dir);
    let idle = run_idle(&base_dir, run_root.path(), cfg.idle_secs);

    let mut rounds = Vec::with_capacity(cfg.rounds);
    for r in 1..=cfg.rounds {
        let pp_dir = run_root.path().join(format!("run_pp_{r}"));
        let bp_dir = run_root.path().join(format!("run_bp_{r}"));
        let ov_dir = run_root.path().join(format!("run_ov_{r}"));
        let pp = run_per_publish_round(&corpus, &base_dir, &pp_dir, r == 1);
        let burst_batch_publish = run_batch_publish_round(&corpus, &base_dir, &bp_dir);
        let overlay_64 = run_overlay_64_round(&corpus, &base_dir, &ov_dir);
        rounds.push(RoundResult {
            round: r,
            cold_open_wall_ms: pp.cold_open_wall_ms,
            cold_open_cpu_ms: pp.cold_open_cpu_ms,
            cold_open_status: pp.cold_open_status,
            warm_status: pp.warm_status,
            queries_default: pp.queries_default,
            queries_exact: pp.queries_exact,
            burst_per_publish: pp.burst,
            burst_batch_publish,
            overlay_64,
        });
    }
    drop(run_root);

    let summary = build_summary(&rounds);
    let output = BenchmarkOutput {
        meta: BenchmarkMeta {
            hawdb_commit: cfg.hawdb_commit.clone(),
            scale: cfg.scale.label().to_string(),
            doc_count: corpus.docs.len(),
            rounds: cfg.rounds,
            seed: cfg.seed,
            vector_source: "synthetic-deterministic",
            embedding_dim: EMBEDDING_DIM,
            disk_deduped_inodes: true,
            storage_format: bulk.storage_format.clone(),
            lexical_query_term_policy: "MostSelective",
            single_thread: true,
            build_profile: "release (opt-level=3, lto=thin, debug-assertions=false)",
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
        },
        bulk,
        idle,
        summary,
        rounds,
    };
    let (cases, all_ok) = evaluate_junit(&output);
    (output, cases, all_ok)
}
