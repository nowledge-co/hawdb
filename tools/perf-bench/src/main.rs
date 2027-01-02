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

//! CLI entrypoint for `hawdb-perf-bench`.

use hawdb_perf_bench::corpus::{parse_seed, Scale, DEFAULT_SEED};
use hawdb_perf_bench::junit::render_junit_xml;
use hawdb_perf_bench::runner::{run_benchmark, BenchmarkOutput, RunConfig, QUERY_CASES};
use std::path::PathBuf;

struct Args {
    scale: Scale,
    rounds: usize,
    idle_secs: u64,
    seed: u64,
    commit: String,
    workdir: PathBuf,
    json_out: PathBuf,
    junit_out: PathBuf,
}

fn parse_args() -> Result<Args, String> {
    let mut scale = Scale::K10;
    let mut rounds = 3usize;
    let mut idle_secs = 5u64;
    let mut seed = DEFAULT_SEED;
    let mut commit = "unknown".to_string();
    let mut workdir = std::env::temp_dir();
    let mut json_out = PathBuf::from("./artifacts/hawdb-perf/result.json");
    let mut junit_out = PathBuf::from("./artifacts/junit-hawdb-perf.xml");

    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut val = || -> Result<String, String> {
            it.next().ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag.as_str() {
            "--scale" => scale = Scale::parse(&val()?)?,
            "--rounds" => {
                rounds = val()?
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --rounds: {e}"))?;
                if rounds == 0 {
                    return Err("--rounds must be >= 1".to_string());
                }
            }
            "--idle-secs" => {
                idle_secs = val()?
                    .parse::<u64>()
                    .map_err(|e| format!("invalid --idle-secs: {e}"))?;
            }
            "--seed" => seed = parse_seed(&val()?)?,
            "--commit" => commit = val()?,
            "--workdir" => workdir = PathBuf::from(val()?),
            "--json-out" => json_out = PathBuf::from(val()?),
            "--junit-out" => junit_out = PathBuf::from(val()?),
            "-h" | "--help" => {
                println!(
                    "Usage: hawdb-perf-bench [--scale 1k|10k|100k] [--rounds N] [--idle-secs S] [--seed U64] [--commit SHA] [--workdir DIR] [--json-out PATH] [--junit-out PATH]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    Ok(Args {
        scale,
        rounds,
        idle_secs,
        seed,
        commit,
        workdir,
        json_out,
        junit_out,
    })
}

fn print_summary_table(out: &BenchmarkOutput) {
    let mib = |b: u64| b as f64 / (1024.0 * 1024.0);
    let kib_to_mib = |k: f64| k / 1024.0;
    println!(
        "=== HawDB Perf Bench ({}, docs={}, rounds={}, commit={}) ===",
        out.meta.scale,
        out.meta.doc_count,
        out.meta.rounds,
        &out.meta.hawdb_commit[..out.meta.hawdb_commit.len().min(12)]
    );
    println!(
        "bulk: wall={:.1}ms cpu={:.1}ms hwm={:.1}MiB format={}",
        out.bulk.wall_ms,
        out.bulk.cpu_ms,
        kib_to_mib(out.bulk.vm_hwm_kib as f64),
        out.bulk.storage_format
    );
    println!(
        "disk_planes (bulk, deduped): total={:.2}MiB graph={:.2}MiB rel={:.2}MiB search={:.2}MiB files={}",
        mib(out.bulk.disk_planes.total_bytes),
        mib(out.bulk.disk_planes.graph_bytes),
        mib(out.bulk.disk_planes.relational_bytes),
        mib(out.bulk.disk_planes.search_bytes),
        out.bulk.disk_planes.unique_files
    );
    if let Some(last) = out.rounds.last() {
        let p = &last.burst_batch_publish.disk_planes_after;
        println!(
            "disk_planes (post-burst, deduped): total={:.2}MiB graph={:.2}MiB rel={:.2}MiB search={:.2}MiB files={}",
            mib(p.total_bytes),
            mib(p.graph_bytes),
            mib(p.relational_bytes),
            mib(p.search_bytes),
            p.unique_files
        );
    }
    println!(
        "memory: idle_rss={:.1}MiB (anon={:.1},file={:.1}) cold_open={:.2}ms (rss={:.1}MiB) warm_rss={:.1}MiB (anon={:.1},file={:.1})",
        kib_to_mib(out.idle.status_after.rss_kib as f64),
        kib_to_mib(out.idle.status_after.rss_anon_kib as f64),
        kib_to_mib(out.idle.status_after.rss_file_kib as f64),
        out.summary.cold_open_wall_ms,
        kib_to_mib(out.summary.cold_open_rss_kib),
        kib_to_mib(out.summary.warm_rss_kib),
        kib_to_mib(out.summary.warm_rss_anon_kib),
        kib_to_mib(out.summary.warm_rss_file_kib),
    );
    println!(
        "writes: PerPublish op_p50={:.3}ms p95={:.3}ms (txn={:.3}ms, proj={:.3}ms) total_wall={:.2}ms | BatchPublish op_p50={:.3}ms p95={:.3}ms (txn={:.3}ms, overlay={:.3}ms) total_wall={:.2}ms final_ckpt={:.2}ms lag_p50={:.2}ms lag_p95={:.2}ms",
        out.summary.per_publish_p50_ms,
        out.summary.per_publish_p95_ms,
        out.summary.per_publish_graph_txn_p50_ms,
        out.summary.per_publish_projection_p50_ms,
        out.summary.per_publish_total_wall_ms,
        out.summary.batch_publish_op_p50_ms,
        out.summary.batch_publish_op_p95_ms,
        out.summary.batch_publish_graph_txn_p50_ms,
        out.summary.batch_publish_overlay_push_p50_ms,
        out.summary.batch_publish_total_wall_ms,
        out.summary.batch_publish_final_ckpt_ms,
        out.summary.batch_publish_durable_lag_p50_ms,
        out.summary.batch_publish_durable_lag_p95_ms,
    );
    println!(
        "queries (median): case | p50_ms | p95_ms | recall@10 | overlay64_p50_ms | terms_reduced | dup_hits"
    );
    for qk in QUERY_CASES {
        let q = &out.summary.queries[qk];
        let ov = out.summary.overlay_64_p50_ms[qk];
        let rec = q
            .recall_at_10
            .map_or_else(|| "-".to_string(), |r| format!("{r:.4}"));
        println!(
            "  {qk:<24} | {p50:>7.3} | {p95:>7.3} | {rec:>9} | {ov:>16.3} | {red:>13.0} | {dup}",
            p50 = q.p50_ms,
            p95 = q.p95_ms,
            red = q.terms_reduced_count_median,
            dup = q.duplicate_hits_total
        );
    }
}

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };

    let cfg = RunConfig {
        scale: args.scale,
        rounds: args.rounds,
        idle_secs: args.idle_secs,
        seed: args.seed,
        hawdb_commit: args.commit,
        workdir: args.workdir,
    };

    let (output, cases, all_ok) = run_benchmark(&cfg);
    if let Some(parent) = args.json_out.parent() {
        std::fs::create_dir_all(parent).expect("create json parent dir");
    }
    let json_bytes = serde_json::to_vec_pretty(&output).expect("serialize result JSON");
    std::fs::write(&args.json_out, json_bytes).expect("write result JSON");

    if let Some(parent) = args.junit_out.parent() {
        std::fs::create_dir_all(parent).expect("create junit parent dir");
    }
    let xml = render_junit_xml("hawdb-perf", &cases);
    std::fs::write(&args.junit_out, xml).expect("write junit XML");

    print_summary_table(&output);
    if !all_ok {
        eprintln!("FAIL: one or more benchmark assertions failed (see JUnit XML)");
        std::process::exit(1);
    }
}
