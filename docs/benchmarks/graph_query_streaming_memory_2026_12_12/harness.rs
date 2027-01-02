// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Nowledge
//! Paired full-query benchmark harness for PR #2342 (#2341).
//!
//! Replay from any checkout (merge-base `f834b84a8` or PR #2342 head):
//! ```sh
//! cp docs/benchmarks/graph_query_streaming_memory_2026_12_12/harness.rs examples/graph_streaming_bench.rs
//! ulimit -n 4096 && cargo run --locked --release --example graph_streaming_bench -- <label> [dump_dir]
//! rm examples/graph_streaming_bench.rs
//! ```

use hawdb::executor::ExecutionMemoryConfig;
use hawdb::{Database, DatabaseConfig, Value};
use std::collections::BTreeMap;
use std::io::Write;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::time::Instant;

fn nz(v: usize) -> NonZeroUsize {
    NonZeroUsize::new(v).unwrap()
}

fn fnv1a_update(h: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *h ^= u64::from(b);
        *h = h.wrapping_mul(0x1000_0000_01b3);
    }
}

fn format_canonical_rows(rows: &hawdb::executor::QueryRows, canonical_sort: bool) -> Vec<String> {
    let mut lines = Vec::with_capacity(rows.len());
    for row in rows.iter() {
        let mut line = String::new();
        for (idx, (k, v)) in row.iter().enumerate() {
            if idx > 0 {
                line.push('\t');
            }
            line.push_str(k);
            line.push('=');
            line.push_str(&format!("{v:?}"));
        }
        lines.push(line);
    }
    if canonical_sort {
        lines.sort_unstable();
    }
    lines
}

fn hash_lines(lines: &[String]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    fnv1a_update(&mut h, &(lines.len() as u64).to_le_bytes());
    for line in lines {
        fnv1a_update(&mut h, line.as_bytes());
        fnv1a_update(&mut h, b"\n");
    }
    h
}

struct BenchStats {
    name: &'static str,
    rows: usize,
    hash: u64,
    query_peak_bytes: usize,
    account_count: usize,
    blocking_peak_bytes: usize,
    spilled_bytes: u64,
    spill_runs: usize,
    median_us: f64,
    p95_us: f64,
    iters: usize,
}

fn run_workload(
    name: &'static str,
    db: &mut Database,
    query: &str,
    warmup: usize,
    iters: usize,
    canonical_sort: bool,
    dump_dir: Option<&Path>,
) -> BenchStats {
    for _ in 0..warmup {
        let _ = db.query(query).unwrap();
    }
    let analyzed = db.explain_analyze_query(query).unwrap();
    let rows = analyzed.output.rows.len();
    let lines = format_canonical_rows(&analyzed.output.rows, canonical_sort);
    let hash = hash_lines(&lines);
    if let Some(dir) = dump_dir {
        let mut file = std::fs::File::create(dir.join(format!("{name}.rows.txt"))).unwrap();
        for line in &lines {
            writeln!(file, "{line}").unwrap();
        }
    }
    let query_peak_bytes = analyzed
        .execution_profile
        .pipeline_memory_report
        .query_memory_peak_bytes;
    let account_count = analyzed
        .execution_profile
        .pipeline_memory_report
        .query_memory_account_count;
    let blocking_peak_bytes = analyzed
        .execution_profile
        .blocking_operator_memory_reports
        .iter()
        .map(|r| r.peak_tracked_bytes)
        .max()
        .unwrap_or(0);
    let spilled_bytes: u64 = analyzed
        .execution_profile
        .blocking_operator_memory_reports
        .iter()
        .map(|r| r.spilled_bytes as u64)
        .sum();
    let spill_runs: usize = analyzed
        .execution_profile
        .blocking_operator_memory_reports
        .iter()
        .map(|r| r.spill_run_count)
        .sum();

    let mut samples_us = Vec::with_capacity(iters);
    for _ in 0..iters {
        let start = Instant::now();
        let out = db.query(query).unwrap();
        let elapsed = start.elapsed().as_secs_f64() * 1_000_000.0;
        assert_eq!(out.rows.len(), rows);
        samples_us.push(elapsed);
    }
    samples_us.sort_by(|a, b| a.total_cmp(b));
    let median_us = samples_us[samples_us.len() / 2];
    let p95_idx = ((samples_us.len() as f64 * 0.95).ceil() as usize)
        .saturating_sub(1)
        .min(samples_us.len() - 1);
    let p95_us = samples_us[p95_idx];

    BenchStats {
        name,
        rows,
        hash,
        query_peak_bytes,
        account_count,
        blocking_peak_bytes,
        spilled_bytes,
        spill_runs,
        median_us,
        p95_us,
        iters,
    }
}

fn spill_db(tag: &str, blocking_bytes: usize) -> (Database, PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "hawdb-bench-2342-{tag}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = Database::new_with_config(DatabaseConfig {
        execution_memory: ExecutionMemoryConfig {
            query_memory_bytes: nz(64 * 1024 * 1024),
            blocking_operator_bytes: nz(blocking_bytes),
            batch_rows: nz(32),
            spill_directory: dir.clone(),
            min_spill_free_bytes: NonZeroU64::MIN,
            ..ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    (db, dir)
}

fn main() {
    let label = std::env::args().nth(1).unwrap_or_else(|| "run".into());
    let dump_dir = std::env::args().nth(2).map(PathBuf::from);
    if let Some(dir) = &dump_dir {
        std::fs::create_dir_all(dir).unwrap();
    }
    let dump_ref = dump_dir.as_deref();
    let mut results = Vec::new();

    // W1: Wide-property Top-N on single node (2,000 nodes x 8 KiB body, Top 10)
    {
        let (mut db, dir) = spill_db("w1", 256 * 1024);
        let pad = "B".repeat(8 * 1024);
        for id in 0..2000i64 {
            db.query_with_params(
                "CREATE (:Doc {id: $id, score: $score, body: $body})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("score".into(), Value::Int((id * 7919) % 100_000)),
                    ("body".into(), Value::String(format!("doc-{id:04}-{pad}"))),
                ]),
            )
            .unwrap();
        }
        results.push(run_workload(
            "W1_wide_topn_2k_8kib_single_node",
            &mut db,
            "MATCH (n:Doc) RETURN n.id AS id, n.score AS score, n.body AS body ORDER BY score DESC LIMIT 10",
            3,
            15,
            false,
            dump_ref,
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // W1b: Multi-node edge Top-N with wide bodies (late materialization above TopNExec)
    {
        let (mut db, dir) = spill_db("w1b", 256 * 1024);
        let pad_n = "B".repeat(8 * 1024);
        let pad_e = "E".repeat(4 * 1024);
        for id in 0..300i64 {
            db.query_with_params(
                "CREATE (:Doc {id: $id, score: $score, body: $body})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("score".into(), Value::Int((id * 7919) % 100_000)),
                    ("body".into(), Value::String(format!("doc-{id:04}-{pad_n}"))),
                ]),
            )
            .unwrap();
        }
        for id in 0..299i64 {
            db.query_with_params(
                "MATCH (a:Doc {id: $src}), (b:Doc {id: $dst}) CREATE (a)-[:REL {note: $note}]->(b)",
                &BTreeMap::from([
                    ("src".into(), Value::Int(id)),
                    ("dst".into(), Value::Int(id + 1)),
                    ("note".into(), Value::String(format!("rel-{id:04}-{pad_e}"))),
                ]),
            )
            .unwrap();
        }
        results.push(run_workload(
            "W1b_wide_edge_topn_late_mat",
            &mut db,
            "MATCH (a:Doc)-[r:REL]->(b:Doc) RETURN a.id AS aid, a.score AS score, a.body AS abody, b.body AS bbody, r.note AS rnote ORDER BY score DESC LIMIT 10",
            3,
            15,
            false,
            dump_ref,
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // W2: Multi-hop variable-length traversal 1..3 over wide-property edges/nodes
    {
        let (mut db, dir) = spill_db("w2", 512 * 1024);
        let pad = "E".repeat(4 * 1024);
        for id in 0..400i64 {
            db.query_with_params(
                "CREATE (:Chain {id: $id, body: $body})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("body".into(), Value::String(format!("node-{id:04}-{pad}"))),
                ]),
            )
            .unwrap();
        }
        for id in 0..399i64 {
            db.query_with_params(
                "MATCH (a:Chain {id: $src}), (b:Chain {id: $dst}) CREATE (a)-[:NEXT {blob: $blob}]->(b)",
                &BTreeMap::from([
                    ("src".into(), Value::Int(id)),
                    ("dst".into(), Value::Int(id + 1)),
                    ("blob".into(), Value::String(format!("edge-{id:04}-{pad}"))),
                ]),
            )
            .unwrap();
            if id + 2 < 400 && id % 3 == 0 {
                db.query_with_params(
                    "MATCH (a:Chain {id: $src}), (b:Chain {id: $dst}) CREATE (a)-[:NEXT {blob: $blob}]->(b)",
                    &BTreeMap::from([
                        ("src".into(), Value::Int(id)),
                        ("dst".into(), Value::Int(id + 2)),
                        ("blob".into(), Value::String(format!("skip-{id:04}-{pad}"))),
                    ]),
                )
                .unwrap();
            }
        }
        results.push(run_workload(
            "W2_varlen_1_3_wide_edges",
            &mut db,
            "MATCH (a:Chain)-[:NEXT*1..3]->(b:Chain) WHERE a.id < 50 RETURN a.id AS aid, b.id AS bid ORDER BY aid, bid",
            3,
            15,
            false,
            dump_ref,
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // W3: Multi-match hash join on wide nodes (400 nodes x 4 KiB payload)
    {
        let (mut db, dir) = spill_db("w3", 256 * 1024);
        let pad = "P".repeat(4 * 1024);
        for id in 0..400i64 {
            db.query_with_params(
                "CREATE (:Item {id: $id, grp: $grp, payload: $payload})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("grp".into(), Value::Int(id % 20)),
                    ("payload".into(), Value::String(format!("item-{id:04}-{pad}"))),
                ]),
            )
            .unwrap();
        }
        results.push(run_workload(
            "W3_hash_join_wide_400",
            &mut db,
            "MATCH (a:Item), (b:Item) WHERE a.grp = b.grp AND a.id < b.id AND a.id < 60 RETURN a.id AS aid, b.id AS bid ORDER BY aid, bid",
            3,
            15,
            false,
            dump_ref,
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // W4: Spill-heavy DISTINCT + ORDER BY under tight 64 KiB blocking budget
    {
        let (mut db, dir) = spill_db("w4", 64 * 1024);
        let pad = "D".repeat(512);
        for id in 0..2000i64 {
            db.query_with_params(
                "CREATE (:Entry {id: $id, val: $val, body: $body})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("val".into(), Value::String(format!("v-{:03}-{pad}", id % 200))),
                    ("body".into(), Value::String("Z".repeat(2048))),
                ]),
            )
            .unwrap();
        }
        results.push(run_workload(
            "W4_spill_distinct_sort_64kib",
            &mut db,
            "MATCH (n:Entry) RETURN DISTINCT n.val AS val ORDER BY val",
            2,
            10,
            false,
            dump_ref,
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // W5: High-duplication COUNT/SUM(DISTINCT) under tight 64 KiB blocking budget
    {
        let (mut db, dir) = spill_db("w5", 64 * 1024);
        let pad = "T".repeat(256);
        for id in 0..2000i64 {
            db.query_with_params(
                "CREATE (:Event {grp: $grp, tag: $tag, val: $val, body: $body})",
                &BTreeMap::from([
                    ("grp".into(), Value::Int(id % 8)),
                    ("tag".into(), Value::String(format!("t-{:02}-{pad}", id % 10))),
                    ("val".into(), Value::Int(((id % 10) + 1) * 10)),
                    ("body".into(), Value::String("W".repeat(2048))),
                ]),
            )
            .unwrap();
        }
        results.push(run_workload(
            "W5_count_sum_distinct_64kib",
            &mut db,
            "MATCH (e:Event) RETURN e.grp AS grp, COUNT(DISTINCT e.tag) AS dcnt, SUM(DISTINCT e.val) AS dsum ORDER BY grp",
            2,
            10,
            false,
            dump_ref,
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // W6: Ordered range-index DISTINCT and GROUP BY Aggregate
    {
        let (mut db, dir) = spill_db("w6", 256 * 1024);
        db.query("CREATE INDEX ON :Metric(bucket)").unwrap();
        for id in 0..2000i64 {
            db.query_with_params(
                "CREATE (:Metric {bucket: $bucket, v: $v, body: $body})",
                &BTreeMap::from([
                    ("bucket".into(), Value::Int(id % 200)),
                    ("v".into(), Value::Int(id)),
                    ("body".into(), Value::String("M".repeat(1024))),
                ]),
            )
            .unwrap();
        }
        results.push(run_workload(
            "W6a_ordered_index_distinct",
            &mut db,
            "MATCH (m:Metric) WHERE m.bucket >= 0 RETURN DISTINCT m.bucket AS bucket ORDER BY bucket",
            3,
            15,
            false,
            dump_ref,
        ));
        results.push(run_workload(
            "W6b_ordered_index_aggregate",
            &mut db,
            "MATCH (m:Metric) WHERE m.bucket >= 0 RETURN m.bucket AS bucket, COUNT(*) AS cnt, SUM(m.v) AS total ORDER BY bucket",
            3,
            15,
            false,
            dump_ref,
        ));
        results.push(run_workload(
            "W6c_ordered_index_distinct_direct",
            &mut db,
            "MATCH (m:Metric) WHERE m.bucket >= 0 RETURN DISTINCT m.bucket AS bucket",
            3,
            15,
            true,
            dump_ref,
        ));
        results.push(run_workload(
            "W6d_ordered_index_agg_direct",
            &mut db,
            "MATCH (m:Metric) WHERE m.bucket >= 0 RETURN m.bucket AS bucket, COUNT(*) AS cnt, SUM(m.v) AS total",
            3,
            15,
            true,
            dump_ref,
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // W7: Small-input overhead control (10 rows)
    {
        let (mut db, dir) = spill_db("w7", 256 * 1024);
        for id in 0..10i64 {
            db.query_with_params(
                "CREATE (:Small {id: $id, k: $k, label: $label})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("k".into(), Value::Int(id)),
                    ("label".into(), Value::String(format!("s-{id}"))),
                ]),
            )
            .unwrap();
        }
        results.push(run_workload(
            "W7_small_input_10rows",
            &mut db,
            "MATCH (s:Small) WHERE s.k >= 5 RETURN s.id AS id, s.k AS k, s.label AS label ORDER BY k DESC LIMIT 3",
            10,
            200,
            false,
            dump_ref,
        ));
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    println!("LABEL={label}");
    println!("workload|rows|hash|query_peak_bytes|accounts|blocking_peak_bytes|spilled_bytes|spill_runs|median_us|p95_us|iters");
    for r in results {
        println!(
            "{}|{}|{:016x}|{}|{}|{}|{}|{}|{:.1}|{:.1}|{}",
            r.name,
            r.rows,
            r.hash,
            r.query_peak_bytes,
            r.account_count,
            r.blocking_peak_bytes,
            r.spilled_bytes,
            r.spill_runs,
            r.median_us,
            r.p95_us,
            r.iters
        );
    }
}
