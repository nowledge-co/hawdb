// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! CLI entrypoint for the `#2962` Mem-modeled hybrid query benchmark.

use hawdb_perf_bench::corpus::parse_seed;
use hawdb_perf_bench::hybrid::corpus::DEFAULT_HYBRID_SEED;
use hawdb_perf_bench::hybrid::runner::{
    run_hybrid_benchmark, CacheProtocol, HybridBenchConfig, HybridBenchOutput,
};
use std::path::PathBuf;

fn parse_args() -> Result<(HybridBenchConfig, Option<PathBuf>), String> {
    let raw_args: Vec<String> = std::env::args().collect();
    let replay_command = raw_args.join(" ");
    let mut cfg = HybridBenchConfig {
        docs: 2_000,
        dim: 256,
        k: 10,
        queries_per_family: 16,
        rounds: 2,
        seed: DEFAULT_HYBRID_SEED,
        cache: CacheProtocol::Warm,
        commit: "unknown".to_string(),
        workdir: std::env::temp_dir(),
        replay_command,
    };
    let mut json_out: Option<PathBuf> = None;

    let mut it = raw_args.into_iter().skip(1);
    while let Some(flag) = it.next() {
        let mut val = || -> Result<String, String> {
            it.next().ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag.as_str() {
            "--docs" => {
                cfg.docs = val()?.parse().map_err(|e| format!("invalid --docs: {e}"))?;
            }
            "--dim" => {
                cfg.dim = val()?.parse().map_err(|e| format!("invalid --dim: {e}"))?;
            }
            "--k" => {
                cfg.k = val()?.parse().map_err(|e| format!("invalid --k: {e}"))?;
            }
            "--queries" => {
                cfg.queries_per_family = val()?
                    .parse()
                    .map_err(|e| format!("invalid --queries: {e}"))?;
            }
            "--rounds" => {
                cfg.rounds = val()?
                    .parse()
                    .map_err(|e| format!("invalid --rounds: {e}"))?;
            }
            "--seed" => cfg.seed = parse_seed(&val()?)?,
            "--cache" => cfg.cache = CacheProtocol::parse(&val()?)?,
            "--commit" => cfg.commit = val()?,
            "--workdir" => cfg.workdir = PathBuf::from(val()?),
            "--json-out" => json_out = Some(PathBuf::from(val()?)),
            "--quick" => {
                cfg.docs = 600;
                cfg.dim = 128;
                cfg.queries_per_family = 8;
                cfg.rounds = 2;
            }
            "-h" | "--help" => {
                println!(
                    "Usage: hybrid_bench [--docs N] [--dim D] [--k K] [--queries Q] [--rounds R] [--seed U64] [--cache warm|cold] [--commit SHA] [--workdir DIR] [--json-out PATH] [--quick]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if cfg.k == 0 || cfg.rounds == 0 || cfg.dim == 0 || cfg.docs == 0 {
        return Err("--docs, --dim, --k, and --rounds must all be >= 1".to_string());
    }
    Ok((cfg, json_out))
}

fn print_report(out: &HybridBenchOutput) {
    println!(
        "=== HawDB Hybrid Benchmark (#2962) commit={} profile={} docs={} dim={} k={} cache={} sqlite={} ===",
        &out.meta.commit[..out.meta.commit.len().min(12)],
        out.meta.cargo_profile,
        out.meta.doc_count,
        out.meta.dim,
        out.meta.k,
        out.meta.cache_protocol,
        out.meta.sqlite_fixture_mode,
    );
    println!(
        "hardware: {} {} cores={} cpu=\"{}\"",
        out.meta.hardware.os,
        out.meta.hardware.arch,
        out.meta.hardware.cpu_cores,
        out.meta.hardware.cpu_model
    );
    println!(
        "build: corpus={:.1}ms ooc={:.1}ms (cpu={:.1}ms) sqlite={:.1}ms sql_idx={:.1}ms hwm={:.1}MiB",
        out.build.corpus_gen_ms,
        out.build.ooc_build_ms,
        out.build.ooc_build_cpu_ms,
        out.build.sqlite_build_ms,
        out.build.sql_index_build_ms,
        out.build.build_hwm_kib as f64 / 1024.0
    );
    println!(
        "{:<28} {:<24} {:>6} {:>6} {:>7} {:>7} {:>7} {:>6} {:>6} {:>6} {:>8} {:>8} {:>9}",
        "family",
        "plan",
        "g_pass",
        "l_pass",
        "p50ms",
        "p95ms",
        "p99ms",
        "rec@k",
        "ndcg",
        "ufill",
        "dist",
        "post",
        "peakMiB"
    );
    for p in &out.plans {
        println!(
            "{:<28} {:<24} {:>5.1}% {:>5.1}% {:>7.3} {:>7.3} {:>7.3} {:>6.3} {:>6.3} {:>5.1}% {:>8.1} {:>8.1} {:>9.2}",
            p.family,
            p.plan,
            p.global_pass_rate * 100.0,
            p.local_pass_rate * 100.0,
            p.p50_ms,
            p.p95_ms,
            p.p99_ms,
            p.recall_at_k,
            p.ndcg_at_k,
            p.true_underfill_rate * 100.0,
            p.diagnostics.avg_distance_evaluations,
            p.diagnostics.avg_postings_visited,
            p.diagnostics.max_peak_admitted_memory_bytes as f64 / (1024.0 * 1024.0),
        );
    }
    println!("--- edge cases ---");
    for e in &out.edge_cases {
        println!(
            "  {:<22} expected={} actual={} rec@k={:.3} exact={} true_ufill_def={} diag_ufill={} vec_path={:?}",
            e.case_name,
            e.expected_hits,
            e.actual_hits,
            e.recall_at_k,
            e.exact_agreement,
            e.true_underfill_deficit,
            e.underfill_flag,
            e.chosen_vector_path
        );
    }
}

fn main() {
    let (cfg, json_out) = match parse_args() {
        Ok(v) => v,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };
    let out = match run_hybrid_benchmark(&cfg) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("benchmark failed: {e}");
            std::process::exit(1);
        }
    };
    print_report(&out);
    if let Some(path) = json_out {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let body = serde_json::to_string_pretty(&out).expect("serialize hybrid bench JSON");
        std::fs::write(&path, body).expect("write hybrid bench JSON");
        println!("wrote JSON: {}", path.display());
    }
}
