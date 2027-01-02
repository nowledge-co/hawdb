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

use hawdb_perf_bench::corpus::{generate_corpus, parse_seed, Scale, DEFAULT_SEED, EMBEDDING_DIM};
use hawdb_perf_bench::junit::{render_junit_xml, JunitCase};
use hawdb_perf_bench::metrics::{disk_planes_deduped, DiskPlanes, ProcStatus};
use hawdb_perf_bench::runner::{
    build_summary, evaluate_junit, run_benchmark, score_recall_at_k, BatchPublishBurstResult,
    BenchmarkMeta, BenchmarkOutput, BulkResult, IdleResult, Overlay64Result, PerPublishBurstResult,
    QueryCaseMetrics, RoundResult, RunConfig, QUERY_CASES,
};
use std::collections::BTreeMap;
use std::fs;

#[test]
fn corpus_is_deterministic_and_has_bilingual_and_long_queries() {
    let a = generate_corpus(Scale::K1, 42);
    let b = generate_corpus(Scale::K1, 42);
    assert_eq!(a.docs.len(), 1_000);
    assert_eq!(a.queries.len(), 110);
    assert_eq!(a.burst_ops.len(), 125);
    assert_eq!(a.docs[0].embedding.len(), EMBEDDING_DIM);
    assert_eq!(a.docs[0].embedding, b.docs[0].embedding);
    assert_eq!(a.docs[7].text, b.docs[7].text);

    let has_cjk = a
        .docs
        .iter()
        .any(|d| d.text.chars().any(|c| c as u32 >= 0x4E00));
    assert!(has_cjk, "corpus must include CJK characters");
    let long_queries = a.queries.iter().filter(|q| q.expect_long_query).count();
    assert!(long_queries >= 5, "expected >64-term queries");
    let measured = a.queries.iter().find(|q| !q.is_warmup).unwrap();
    assert_eq!(measured.gt_vec_unfiltered.len(), 10);
    assert_eq!(measured.gt_vec_role_user.len(), 10);
    assert!(!measured.gt_vec_thread_id.is_empty());
}

#[test]
fn disk_planes_deduplicate_hardlinks_across_dirs() {
    let root = std::env::temp_dir().join(format!("perf_bench_planes_{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("graph")).unwrap();
    fs::create_dir_all(root.join("search_projection")).unwrap();
    fs::create_dir_all(root.join("relational")).unwrap();

    let g_file = root.join("graph/wal.bin");
    fs::write(&g_file, vec![1u8; 4096]).unwrap();
    let s_file = root.join("search_projection/seg.bin");
    fs::write(&s_file, vec![2u8; 8192]).unwrap();
    // Hardlink inside search_projection must not double-count bytes.
    fs::hard_link(&s_file, root.join("search_projection/seg_link.bin")).unwrap();
    let r_file = root.join("relational/pages.bin");
    fs::write(&r_file, vec![3u8; 2048]).unwrap();

    let planes = disk_planes_deduped(&root);
    assert_eq!(planes.graph_bytes, 4096);
    assert_eq!(planes.search_bytes, 8192);
    assert_eq!(planes.relational_bytes, 2048);
    assert_eq!(planes.total_bytes, 4096 + 8192 + 2048);
    assert_eq!(planes.unique_files, 3);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn junit_xml_escapes_and_counts_failures() {
    let xml = render_junit_xml(
        "hawdb-perf",
        &[
            JunitCase {
                name: "ok".into(),
                classname: "c".into(),
                time_secs: 1.25,
                failure_message: None,
                system_out: Some("val < 10 & good".into()),
            },
            JunitCase {
                name: "bad".into(),
                classname: "c".into(),
                time_secs: 0.5,
                failure_message: Some("x > y & \"bad\"".into()),
                system_out: None,
            },
        ],
    );
    assert!(xml.contains(r#"tests="2" failures="1" errors="0""#));
    assert!(xml.contains("val &lt; 10 &amp; good"));
    assert!(xml.contains("x &gt; y &amp; &quot;bad&quot;"));
}

#[test]
fn end_to_end_1k_smoke_emits_valid_json_and_junit() {
    let workdir = std::env::temp_dir().join(format!("perf_bench_smoke_{}", std::process::id()));
    let _ = fs::remove_dir_all(&workdir);
    let cfg = RunConfig {
        scale: Scale::K1,
        rounds: 1,
        idle_secs: 0,
        seed: DEFAULT_SEED,
        hawdb_commit: "smoke-test".to_string(),
        workdir: workdir.clone(),
    };
    let (out, cases, all_ok) = run_benchmark(&cfg);
    assert!(all_ok, "expected all smoke assertions to pass: {cases:?}");
    assert_eq!(out.meta.seed, DEFAULT_SEED);
    assert_eq!(out.meta.vector_source, "synthetic-deterministic");
    assert_eq!(out.meta.embedding_dim, 1024);
    assert!(out.meta.disk_deduped_inodes);
    assert_eq!(out.meta.storage_format, "CompactDeduplicated");
    assert_eq!(out.rounds.len(), 1);
    let pp_case = cases
        .iter()
        .find(|c| c.name == "burst_write_per_publish")
        .unwrap();
    assert!(
        (pp_case.time_secs - out.summary.per_publish_total_wall_ms / 1000.0).abs() < 1e-6,
        "JUnit PerPublish time_secs must equal measured total_wall_ms / 1000"
    );
    let xml = render_junit_xml("hawdb-perf", &cases);
    assert!(xml.contains(r#"failures="0""#));
    let json_val = serde_json::to_value(&out).unwrap();
    assert_eq!(json_val["meta"]["doc_count"], 1000);
    let _ = fs::remove_dir_all(&workdir);
}

#[test]
fn default_seed_and_wrapper_parity() {
    assert_eq!(DEFAULT_SEED, 5_206_538_594_899_939_397);
    assert_eq!(parse_seed("0x48415744425f5045").unwrap(), DEFAULT_SEED);
    assert_eq!(parse_seed("0X48415744425F5045").unwrap(), DEFAULT_SEED);
    assert_eq!(parse_seed(&DEFAULT_SEED.to_string()).unwrap(), DEFAULT_SEED);
    assert!(parse_seed("not-a-seed").is_err());

    let dir = std::env::temp_dir().join(format!("perf_bench_seed_cli_{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let json_out = dir.join("result.json");
    let junit_out = dir.join("junit.xml");

    // Direct CLI invocation without --seed must emit DEFAULT_SEED in meta.seed.
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_hawdb-perf-bench"))
        .args([
            "--scale",
            "1k",
            "--rounds",
            "1",
            "--idle-secs",
            "0",
            "--workdir",
        ])
        .arg(&dir)
        .arg("--json-out")
        .arg(&json_out)
        .arg("--junit-out")
        .arg(&junit_out)
        .status()
        .expect("run hawdb-perf-bench binary");
    assert!(status.success(), "direct CLI run failed: {status}");
    let raw = fs::read_to_string(&json_out).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(parsed["meta"]["seed"].as_u64(), Some(DEFAULT_SEED));

    // run-ci.sh must only forward --seed when HAWDB_PERF_SEED is explicitly set.
    let script = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/run-ci.sh")).unwrap();
    assert!(
        script.contains(r#"if [[ -n "${HAWDB_PERF_SEED:-}" ]]; then"#),
        "run-ci.sh must conditionally pass --seed only when HAWDB_PERF_SEED is set"
    );
    assert!(
        !script.contains("5206540328311312453"),
        "run-ci.sh must not hardcode a stale fallback seed"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn exclusive_workdir_preserves_existing_sentinel_files_across_runs() {
    let parent = std::env::temp_dir().join(format!("perf_bench_sentinels_{}", std::process::id()));
    let _ = fs::remove_dir_all(&parent);

    let sentinel_dirs = ["base_store", "idle_run", "run_pp_1", "run_bp_1", "run_ov_1"];
    for dir in sentinel_dirs {
        let p = parent.join(dir);
        fs::create_dir_all(&p).unwrap();
        fs::write(p.join("sentinel.txt"), format!("keep-{dir}")).unwrap();
    }

    let cfg = RunConfig {
        scale: Scale::K1,
        rounds: 1,
        idle_secs: 0,
        seed: DEFAULT_SEED,
        hawdb_commit: "sentinel-test".to_string(),
        workdir: parent.clone(),
    };

    let ((out_a, _, ok_a), (out_b, _, ok_b)) = std::thread::scope(|s| {
        let h_a = s.spawn(|| run_benchmark(&cfg));
        let h_b = s.spawn(|| run_benchmark(&cfg));
        (h_a.join().unwrap(), h_b.join().unwrap())
    });

    assert!(ok_a, "first concurrent run sharing parent must pass");
    assert!(ok_b, "second concurrent run sharing parent must pass");
    assert_eq!(out_a.rounds.len(), 1);
    assert_eq!(out_b.rounds.len(), 1);

    for dir in sentinel_dirs {
        let sentinel = parent.join(dir).join("sentinel.txt");
        assert_eq!(
            fs::read_to_string(&sentinel).unwrap(),
            format!("keep-{dir}"),
            "sentinel file in {dir} must remain untouched"
        );
    }

    let remaining: Vec<String> = fs::read_dir(&parent)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    for entry in &remaining {
        assert!(
            !entry.starts_with(".hawdb-perf-run-"),
            "exclusive child dir {entry} should be cleaned up on completion"
        );
    }
    let _ = fs::remove_dir_all(&parent);
}

fn make_clean_benchmark_fixture(per_publish_total_wall_ms: f64) -> BenchmarkOutput {
    let mut qmap = BTreeMap::new();
    for case in QUERY_CASES {
        qmap.insert(
            case.to_string(),
            QueryCaseMetrics {
                n_queries: 10,
                p50_ms: 1.0,
                p95_ms: 2.0,
                mean_ms: 1.2,
                cpu_ms_per_req: 1.1,
                recall_at_10: if case.starts_with("vec_") {
                    Some(1.0)
                } else {
                    None
                },
                non_empty_rate: 1.0,
                terms_reduced_count: if case == "fts_only" { 2 } else { 0 },
                duplicate_hits_count: 0,
            },
        );
    }

    let round = RoundResult {
        round: 1,
        cold_open_wall_ms: 10.0,
        cold_open_cpu_ms: 8.0,
        cold_open_status: ProcStatus::default(),
        warm_status: ProcStatus::default(),
        queries_default: qmap.clone(),
        queries_exact: None,
        burst_per_publish: PerPublishBurstResult {
            n_ops: 125,
            p50_wall_ms: 1.0,
            p95_wall_ms: 2.0,
            graph_txn_ms_p50: 0.5,
            projection_publish_ms_p50: 0.5,
            total_wall_ms: per_publish_total_wall_ms,
            p50_cpu_ms: 1.0,
            visibility_lex_ok: 10,
            visibility_vec_ok: 10,
            visibility_total: 10,
            disk_planes_after: DiskPlanes::default(),
        },
        burst_batch_publish: BatchPublishBurstResult {
            n_ops: 125,
            p50_wall_ms: 1.0,
            p95_wall_ms: 2.0,
            graph_txn_ms_p50: 0.5,
            projection_publish_ms_p50: 0.2,
            writes_only_wall_ms: 5.0,
            final_checkpoint_ms: 5.0,
            total_wall_ms: 250.0,
            flush_generations: 1,
            durable_lag_ms_p50: 5.0,
            durable_lag_ms_p95: 8.0,
            durable_lag_ms_max: 10.0,
            checkpoint_ms_p50: 5.0,
            visibility_lex_ok: 10,
            visibility_vec_ok: 10,
            visibility_total: 10,
            disk_planes_after: DiskPlanes::default(),
        },
        overlay_64: Overlay64Result {
            pending_ops: 64,
            ryow_lex_ok: 10,
            ryow_vec_ok: 10,
            ryow_total: 10,
            flush_checkpoint_ms: 5.0,
            queries_0_pending: qmap.clone(),
            queries_64_pending: qmap,
        },
    };
    let rounds = vec![round];
    let summary = build_summary(&rounds);
    BenchmarkOutput {
        meta: BenchmarkMeta {
            hawdb_commit: "fixture".to_string(),
            scale: "1k".to_string(),
            doc_count: 1000,
            rounds: 1,
            seed: DEFAULT_SEED,
            vector_source: "synthetic-deterministic",
            embedding_dim: 1024,
            disk_deduped_inodes: true,
            storage_format: "CompactDeduplicated".to_string(),
            lexical_query_term_policy: "MostSelective",
            single_thread: true,
            build_profile: "release",
            os: "linux",
            arch: "x86_64",
        },
        bulk: BulkResult {
            wall_ms: 100.0,
            cpu_ms: 90.0,
            vm_hwm_kib: 1024,
            rss_kib: 1024,
            storage_format: "CompactDeduplicated".to_string(),
            disk_planes: DiskPlanes {
                search_bytes: 1024,
                total_bytes: 1024,
                unique_files: 1,
                ..DiskPlanes::default()
            },
        },
        idle: IdleResult {
            idle_secs: 0.0,
            cpu_pct: 0.0,
            status_before: ProcStatus::default(),
            status_after: ProcStatus::default(),
        },
        summary,
        rounds,
    }
}

#[test]
fn recall_deduplicates_hits_and_fails_junit_on_repeated_ids() {
    let gt: Vec<String> = (0..10).map(|i| format!("doc-{i}")).collect();
    let repeated_got: Vec<String> = vec!["doc-0".to_string(); 10];
    let (recall, has_dups) = score_recall_at_k(&repeated_got, &gt);
    assert!(
        (recall - 0.1).abs() < 1e-12,
        "expected 0.1 recall, got {recall}"
    );
    assert!(has_dups, "expected duplicate returned IDs to be flagged");

    let (full_recall, no_dups) = score_recall_at_k(&gt, &gt);
    assert!((full_recall - 1.0).abs() < 1e-12);
    assert!(!no_dups);

    let mut out = make_clean_benchmark_fixture(1234.5);
    let m = out.rounds[0]
        .queries_default
        .get_mut("vec_unfiltered")
        .unwrap();
    m.recall_at_10 = Some(recall);
    m.duplicate_hits_count = usize::from(has_dups);
    out.summary = build_summary(&out.rounds);

    assert_eq!(
        out.summary.queries["vec_unfiltered"].duplicate_hits_total,
        1
    );
    assert_eq!(
        out.summary.queries["vec_unfiltered"].recall_at_10,
        Some(0.1)
    );
    assert_eq!(out.summary.per_publish_total_wall_ms, 1234.5);

    let (cases, all_ok) = evaluate_junit(&out);
    assert!(
        !all_ok,
        "expected duplicate/low-recall fixture to fail gate"
    );
    let pp_case = cases
        .iter()
        .find(|c| c.name == "burst_write_per_publish")
        .unwrap();
    assert!(
        (pp_case.time_secs - 1.2345).abs() < 1e-6,
        "expected measured PerPublish total_wall_ms / 1000, got {}",
        pp_case.time_secs
    );
    let q_case = cases
        .iter()
        .find(|c| c.name == "queries_recall_and_most_selective")
        .unwrap();
    let msg = q_case.failure_message.as_deref().unwrap();
    assert!(msg.contains("duplicate_hits_total=1"), "msg={msg}");
    assert!(msg.contains("recall_at_10=0.1 < 0.95"), "msg={msg}");
    let xml = render_junit_xml("hawdb-perf", &cases);
    assert!(xml.contains(r#"failures="1""#), "xml={xml}");
}

#[test]
fn evaluate_junit_fails_when_duplicates_only_in_overlay_0_pending() {
    let mut out = make_clean_benchmark_fixture(500.0);
    let (_, baseline_ok) = evaluate_junit(&out);
    assert!(baseline_ok, "baseline fixture must pass all JUnit gates");

    out.rounds[0]
        .overlay_64
        .queries_0_pending
        .get_mut("vec_unfiltered")
        .unwrap()
        .duplicate_hits_count = 1;

    let (cases, all_ok) = evaluate_junit(&out);
    assert!(
        !all_ok,
        "duplicates in overlay_64.queries_0_pending must fail gate"
    );
    let q_case = cases
        .iter()
        .find(|c| c.name == "queries_recall_and_most_selective")
        .unwrap();
    let msg = q_case.failure_message.as_deref().unwrap();
    assert!(
        msg.contains("round 1 vec_unfiltered duplicate_hits_count=1 > 0"),
        "msg={msg}"
    );
}
