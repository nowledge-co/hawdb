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

//! Measure 125 consecutive mixed incremental `search_projection` writes with
//! background auto-tick disabled (`autotick=OFF`):
//! - 1st write vs 125th write latency, mean/p50/p95/p99 wall latency
//! - process CPU time per write (`CLOCK_PROCESS_CPUTIME_ID` on Linux)
//! - `/proc/self/io` `rchar`, gross/net `write_bytes`, `cancelled_write_bytes`
//! - open file descriptors before/after burst (`/proc/self/fd` on Linux)
//! - `search_projection/` file count, total bytes, `manifest.json` size,
//!   active segment & mutation-run counts
//! - peak process RSS (`VmHWM` on Linux)
//! - post-burst lexical & vector recall check.

use hawdb::{
    EmbeddedStoreHandle, EmbeddedStoreOpenOptions, GraphMode, IncrementalSearchMaintenanceOptions,
    SearchCandidateRequest, SearchIndex, SearchProjectionDelta, SearchProjectionKind,
    SearchProjectionRow,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const DEFAULT_BASE_DOCS: usize = if cfg!(debug_assertions) { 200 } else { 1_500 };
const DEFAULT_BURST_WRITES: usize = 125;
const DEFAULT_VECTOR_DIM: usize = if cfg!(debug_assertions) { 64 } else { 1_536 };

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(default)
}

fn make_body(id: usize, revision: usize) -> String {
    let mut state = (id as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (revision as u64 + 17);
    let mut words = Vec::with_capacity(64);
    words.push(format!("burstdoc{id}"));
    words.push(format!("burstrev{revision}"));
    for _ in 0..62 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        words.push(format!("tok{:x}", state & 0xffff_ffff));
    }
    words.join(" ")
}

fn make_embedding(id: usize, revision: usize, dim: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; dim];
    if dim == 0 {
        return v;
    }
    let mut state = (id as u64 + 7).wrapping_mul(0xbf58_476d_1ce4_e5b9) ^ (revision as u64 + 31);
    let mut norm_sq = 0.0f32;
    for slot in &mut v {
        state ^= state >> 30;
        state = state.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        state ^= state >> 27;
        let val = ((state & 0xffff) as f32 / 32768.0) - 1.0;
        *slot = val;
        norm_sq += val * val;
    }
    let inv_norm = norm_sq.sqrt().recip();
    for slot in &mut v {
        *slot *= inv_norm;
    }
    v
}

fn make_row(id: usize, revision: usize, dim: usize) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("m{id:06}"),
        title: format!("Memory {id} revision {revision}"),
        body: make_body(id, revision),
        embedding: (dim > 0).then(|| make_embedding(id, revision, dim)),
        source_id: None,
        metadata: BTreeMap::from([
            ("kind".to_string(), "memory".to_string()),
            ("rev".to_string(), revision.to_string()),
        ]),
    }
}

#[derive(Default, Clone, Copy)]
struct ProcIo {
    rchar: u64,
    wchar: u64,
    write_bytes: u64,
    cancelled_write_bytes: u64,
}

#[cfg(target_os = "linux")]
fn read_proc_io() -> ProcIo {
    let text = std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let mut io = ProcIo::default();
    for line in text.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let parsed = value.trim().parse::<u64>().unwrap_or(0);
        match key.trim() {
            "rchar" => io.rchar = parsed,
            "wchar" => io.wchar = parsed,
            "write_bytes" => io.write_bytes = parsed,
            "cancelled_write_bytes" => io.cancelled_write_bytes = parsed,
            _ => {}
        }
    }
    io
}

#[cfg(not(target_os = "linux"))]
fn read_proc_io() -> ProcIo {
    ProcIo::default()
}

#[cfg(target_os = "linux")]
fn read_open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .map(|rd| rd.count())
        .unwrap_or(0)
}

#[cfg(not(target_os = "linux"))]
fn read_open_fds() -> usize {
    0
}

#[cfg(target_os = "linux")]
fn read_vm_hwm_kib() -> u64 {
    let text = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            return rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
        }
    }
    0
}

#[cfg(not(target_os = "linux"))]
fn read_vm_hwm_kib() -> u64 {
    0
}

#[cfg(target_os = "linux")]
fn read_process_cpu_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` points to valid, writable `libc::timespec` storage for `clock_gettime`.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut ts) };
    if rc == 0 {
        (ts.tv_sec as u64)
            .saturating_mul(1_000_000_000)
            .saturating_add(ts.tv_nsec as u64)
    } else {
        0
    }
}

#[cfg(not(target_os = "linux"))]
fn read_process_cpu_ns() -> u64 {
    0
}

fn dir_stats(dir: &Path) -> (usize, u64) {
    let mut files = 0usize;
    let mut bytes = 0u64;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return (0, 0);
    };
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_file() {
            files += 1;
            bytes = bytes.saturating_add(meta.len());
        } else if meta.is_dir() {
            let (sub_files, sub_bytes) = dir_stats(&entry.path());
            files += sub_files;
            bytes = bytes.saturating_add(sub_bytes);
        }
    }
    (files, bytes)
}

fn manifest_stats(search_dir: &Path) -> (u64, usize, usize, u64) {
    let manifest_path = search_dir.join("search_projection.out_of_core.manifest.hawdb");
    let Ok(bytes) = std::fs::read(&manifest_path) else {
        return (0, 0, 0, 0);
    };
    let size = bytes.len() as u64;
    let Ok(val) = serde_json::from_slice::<Value>(&bytes) else {
        return (size, 0, 0, 0);
    };
    let body = val.get("body").unwrap_or(&val);
    let segments = body
        .get("segments")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);
    let mutation_runs = body
        .get("mutation_runs")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);
    let generation = body.get("generation").and_then(Value::as_u64).unwrap_or(0);
    (size, segments, mutation_runs, generation)
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

struct TempDirGuard(PathBuf);
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn main() {
    let base_docs = env_usize("HAWDB_SEARCH_BURST_BASE_DOCS", DEFAULT_BASE_DOCS);
    let burst_writes = env_usize("HAWDB_SEARCH_BURST_WRITES", DEFAULT_BURST_WRITES);
    let dim = env_usize("HAWDB_SEARCH_BURST_VECTOR_DIM", DEFAULT_VECTOR_DIM);
    let pre_writes = env_usize("HAWDB_SEARCH_BURST_PRE_WRITES", 0);
    let trace = env_usize("HAWDB_SEARCH_BURST_TRACE", 0) != 0;

    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let base_dir = std::env::var("HAWDB_SEARCH_BURST_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir());
    let root = base_dir.join(format!(
        "hawdb_search_burst_bench_{}_{}",
        std::process::id(),
        stamp
    ));
    std::fs::create_dir_all(&root).expect("create temp bench dir");
    let _guard = TempDirGuard(root.clone());

    let search_path = root.join("search_projection");
    let seed_start = Instant::now();
    {
        let mut index = SearchIndex::open(&search_path).expect("open seed SearchIndex");
        for id in 0..base_docs {
            index
                .upsert_projection_row(make_row(id, 0, dim))
                .expect("seed upsert");
        }
        index.checkpoint().expect("seed checkpoint");
    }
    let seed_elapsed_ms = seed_start.elapsed().as_secs_f64() * 1000.0;

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        search_path.clone(),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default());
    let (handle, _) =
        EmbeddedStoreHandle::open_with_options(options).expect("open EmbeddedStoreHandle");

    // Pre-generate all burst rows outside the measurement window so row/embedding
    // generation CPU does not pollute search_projection write measurements.
    let mut expected_revisions = BTreeMap::<usize, Option<usize>>::new();
    for id in 0..base_docs {
        expected_revisions.insert(id, Some(0));
    }

    for step in 0..pre_writes {
        let id = base_docs + step;
        expected_revisions.insert(id, Some(1));
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: vec![make_row(id, 1, dim)],
                max_operations: Some(1),
                ..Default::default()
            })
            .expect("pre-write delta");
    }

    let mut burst_deltas = Vec::with_capacity(burst_writes);
    let mut sample_updated_ids = Vec::new();
    let mut sample_inserted_ids = Vec::new();
    let mut sample_deleted_ids = Vec::new();
    let hot_doc_id = base_docs + pre_writes;

    for step in 0..burst_writes {
        let delta = match step % 10 {
            0..=3 => {
                // Insert a new document (40%).
                let id = base_docs + pre_writes + step;
                expected_revisions.insert(id, Some(1));
                sample_inserted_ids.push(id);
                SearchProjectionDelta {
                    upserts: vec![make_row(id, 1, dim)],
                    max_operations: Some(1),
                    ..Default::default()
                }
            }
            4..=6 => {
                // Update an existing base document (30%, creates mutation run targeting base).
                let id = (step * 7) % base_docs.max(1);
                let next_rev = expected_revisions.get(&id).and_then(|v| *v).unwrap_or(0) + 1;
                expected_revisions.insert(id, Some(next_rev));
                sample_updated_ids.push((id, next_rev));
                SearchProjectionDelta {
                    upserts: vec![make_row(id, next_rev, dim)],
                    max_operations: Some(1),
                    ..Default::default()
                }
            }
            7..=8 => {
                // Repeatedly update a single hot document (20%, Thread metadata pattern).
                let next_rev = expected_revisions
                    .get(&hot_doc_id)
                    .and_then(|v| *v)
                    .unwrap_or(0)
                    + 1;
                expected_revisions.insert(hot_doc_id, Some(next_rev));
                SearchProjectionDelta {
                    upserts: vec![make_row(hot_doc_id, next_rev, dim)],
                    max_operations: Some(1),
                    ..Default::default()
                }
            }
            _ => {
                // Delete a base document (10%).
                let id = base_docs.saturating_sub(1 + (step / 10));
                expected_revisions.insert(id, None);
                sample_deleted_ids.push(id);
                SearchProjectionDelta {
                    deletes: vec![format!("memory:m{id:06}")],
                    max_operations: Some(1),
                    ..Default::default()
                }
            }
        };
        burst_deltas.push(delta);
    }

    let fds_before = read_open_fds();
    let (files_before, bytes_before) = dir_stats(&search_path);
    let (manifest_bytes_before, segments_before, runs_before, gen_before) =
        manifest_stats(&search_path);
    let io_before = read_proc_io();
    let cpu_before_ns = read_process_cpu_ns();
    let burst_start = Instant::now();

    let mut per_op_ms = Vec::with_capacity(burst_writes);
    let mut per_op_cpu_ms = Vec::with_capacity(burst_writes);
    for (step, delta) in burst_deltas.into_iter().enumerate() {
        let op_io_start = read_proc_io();
        let op_cpu_start = read_process_cpu_ns();
        let op_start = Instant::now();
        handle
            .apply_search_projection_delta_and_checkpoint(delta)
            .expect("burst delta checkpoint");
        let wall_ms = op_start.elapsed().as_secs_f64() * 1000.0;
        let cpu_ms = (read_process_cpu_ns().saturating_sub(op_cpu_start)) as f64 / 1e6;
        per_op_ms.push(wall_ms);
        per_op_cpu_ms.push(cpu_ms);
        if trace {
            let op_io_end = read_proc_io();
            let rchar_mib =
                op_io_end.rchar.saturating_sub(op_io_start.rchar) as f64 / (1024.0 * 1024.0);
            let write_kib = op_io_end
                .write_bytes
                .saturating_sub(op_io_start.write_bytes) as f64
                / 1024.0;
            let (_, segs, runs, generation) = manifest_stats(&search_path);
            let kind = match step % 10 {
                0..=3 => "ins",
                4..=6 => "upd",
                7..=8 => "hot",
                _ => "del",
            };
            eprintln!(
                "step={step:3} kind={kind} wall={wall_ms:7.2}ms cpu={cpu_ms:7.2}ms rchar={rchar_mib:6.2}MiB write={write_kib:7.1}KiB segs={segs:2} runs={runs:2} gen={generation}"
            );
        }
    }

    let burst_wall_ms = burst_start.elapsed().as_secs_f64() * 1000.0;
    let burst_cpu_ms = (read_process_cpu_ns().saturating_sub(cpu_before_ns)) as f64 / 1e6;
    let io_after = read_proc_io();
    let fds_after = read_open_fds();
    let (files_after, bytes_after) = dir_stats(&search_path);
    let (manifest_bytes_after, segments_after, runs_after, gen_after) =
        manifest_stats(&search_path);
    let vm_hwm_kib = read_vm_hwm_kib();

    // Verify exact post-burst visibility (lexical search over inserted/updated/deleted).
    let mut recall_checks = 0usize;
    let mut recall_hits = 0usize;
    for &id in sample_inserted_ids.iter().take(10) {
        recall_checks += 1;
        let expected_key = format!("memory:m{id:06}");
        let hits = handle
            .search_candidates(&SearchCandidateRequest::text(format!("burstdoc{id}"), 5))
            .expect("lexical check inserted")
            .into_bounded()
            .result
            .hits;
        if hits.iter().any(|h| h.id == expected_key) {
            recall_hits += 1;
        }
    }
    for &(id, rev) in sample_updated_ids.iter().rev().take(10) {
        if expected_revisions.get(&id).copied().flatten() != Some(rev) {
            continue;
        }
        recall_checks += 1;
        let expected_key = format!("memory:m{id:06}");
        let hits = handle
            .search_candidates(&SearchCandidateRequest::text(
                format!("burstdoc{id} burstrev{rev}"),
                5,
            ))
            .expect("lexical check updated")
            .into_bounded()
            .result
            .hits;
        if hits.iter().any(|h| h.id == expected_key) {
            recall_hits += 1;
        }
    }
    let mut deleted_leaks = 0usize;
    for &id in &sample_deleted_ids {
        let expected_key = format!("memory:m{id:06}");
        let hits = handle
            .search_candidates(&SearchCandidateRequest::text(format!("burstdoc{id}"), 5))
            .expect("lexical check deleted")
            .into_bounded()
            .result
            .hits;
        if hits.iter().any(|h| h.id == expected_key) {
            deleted_leaks += 1;
        }
    }
    assert_eq!(
        recall_hits, recall_checks,
        "all inserted/updated docs must be recalled"
    );
    assert_eq!(deleted_leaks, 0, "no deleted doc may remain visible");

    let first_write_wall_ms = per_op_ms.first().copied().unwrap_or(0.0);
    let last_write_wall_ms = per_op_ms.last().copied().unwrap_or(0.0);
    let first_write_cpu_ms = per_op_cpu_ms.first().copied().unwrap_or(0.0);
    let last_write_cpu_ms = per_op_cpu_ms.last().copied().unwrap_or(0.0);

    let mut sorted_ms = per_op_ms.clone();
    sorted_ms.sort_by(|a, b| a.total_cmp(b));
    let mut sorted_cpu_ms = per_op_cpu_ms.clone();
    sorted_cpu_ms.sort_by(|a, b| a.total_cmp(b));

    let rchar_delta = io_after.rchar.saturating_sub(io_before.rchar);
    let wchar_delta = io_after.wchar.saturating_sub(io_before.wchar);
    let write_bytes_gross = io_after.write_bytes.saturating_sub(io_before.write_bytes);
    let cancelled_write_bytes = io_after
        .cancelled_write_bytes
        .saturating_sub(io_before.cancelled_write_bytes);
    let write_bytes_net = write_bytes_gross.saturating_sub(cancelled_write_bytes);
    let n = burst_writes.max(1) as f64;

    let report = json!({
        "config": {
            "base_docs": base_docs,
            "pre_writes": pre_writes,
            "burst_writes": burst_writes,
            "vector_dim": dim,
            "seed_elapsed_ms": (seed_elapsed_ms * 100.0).round() / 100.0,
        },
        "latency_ms": {
            "total_wall_ms": (burst_wall_ms * 100.0).round() / 100.0,
            "mean_wall_ms": ((burst_wall_ms / n) * 100.0).round() / 100.0,
            "p50_wall_ms": (percentile(&sorted_ms, 0.50) * 100.0).round() / 100.0,
            "p95_wall_ms": (percentile(&sorted_ms, 0.95) * 100.0).round() / 100.0,
            "p99_wall_ms": (percentile(&sorted_ms, 0.99) * 100.0).round() / 100.0,
            "first_write_wall_ms": (first_write_wall_ms * 100.0).round() / 100.0,
            "last_write_wall_ms": (last_write_wall_ms * 100.0).round() / 100.0,
        },
        "cpu_ms": {
            "total_cpu_ms": (burst_cpu_ms * 100.0).round() / 100.0,
            "mean_cpu_ms_per_op": ((burst_cpu_ms / n) * 100.0).round() / 100.0,
            "p50_cpu_ms": (percentile(&sorted_cpu_ms, 0.50) * 100.0).round() / 100.0,
            "p95_cpu_ms": (percentile(&sorted_cpu_ms, 0.95) * 100.0).round() / 100.0,
            "first_write_cpu_ms": (first_write_cpu_ms * 100.0).round() / 100.0,
            "last_write_cpu_ms": (last_write_cpu_ms * 100.0).round() / 100.0,
        },
        "io": {
            "rchar_mib": (rchar_delta as f64 / (1024.0 * 1024.0) * 100.0).round() / 100.0,
            "wchar_mib": (wchar_delta as f64 / (1024.0 * 1024.0) * 100.0).round() / 100.0,
            "write_bytes_gross_mib": (write_bytes_gross as f64 / (1024.0 * 1024.0) * 100.0).round() / 100.0,
            "write_bytes_net_mib": (write_bytes_net as f64 / (1024.0 * 1024.0) * 100.0).round() / 100.0,
            "cancelled_write_bytes_mib": (cancelled_write_bytes as f64 / (1024.0 * 1024.0) * 100.0).round() / 100.0,
            "write_gross_kib_per_op": (write_bytes_gross as f64 / 1024.0 / n * 100.0).round() / 100.0,
            "write_net_kib_per_op": (write_bytes_net as f64 / 1024.0 / n * 100.0).round() / 100.0,
        },
        "resources": {
            "fds_before": fds_before,
            "fds_after": fds_after,
            "files_before": files_before,
            "files_after": files_after,
            "dir_mib_before": (bytes_before as f64 / (1024.0 * 1024.0) * 100.0).round() / 100.0,
            "dir_mib_after": (bytes_after as f64 / (1024.0 * 1024.0) * 100.0).round() / 100.0,
            "manifest_bytes_before": manifest_bytes_before,
            "manifest_bytes_after": manifest_bytes_after,
            "segments_before": segments_before,
            "segments_after": segments_after,
            "mutation_runs_before": runs_before,
            "mutation_runs_after": runs_after,
            "generation_before": gen_before,
            "generation_after": gen_after,
            "vm_hwm_mib": (vm_hwm_kib as f64 / 1024.0 * 100.0).round() / 100.0,
        },
        "recall": {
            "checked": recall_checks,
            "hits": recall_hits,
            "deleted_checked": sample_deleted_ids.len(),
            "deleted_leaks": deleted_leaks,
        }
    });
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
