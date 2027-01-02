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

//! Benchmark driver for adjacency reference entries (#2161, #2221).
//!
//! Measures the callers that resolve canonical relationship records from
//! adjacency (relationship MERGE, statistics refresh, search projection
//! labels) on a store built by the `graph_csv_import` example. Compiles
//! against commits before and after #2221: metrics are read by parsing the
//! Debug output of `StorageResidencyReport::graph_index_reads`, so fields that
//! exist only on the newer commit simply appear there. Every run prints a
//! result identity hash so before/after results can be compared.
//! Reproduction and results: docs/ADJACENCY_REFERENCE_ENTRIES_BENCHMARK.md.
//!
//! adjacency_resolve_bench --database DIR --workload W [--segment-cache-bytes N]
//!     [--warmup N] [--repeat N] [--spill DIR]
//!
//! Workloads (all writes are rolled back or go to the given scratch copy):
//!   merge           relationship MERGE on the top LIKES hub sources, rolled back
//!   parallel-prep   adds 10 pairs x 200 parallel `:PAR` edges and checkpoints
//!   merge-parallel  MERGE over the parallel edges (deep match + miss), rolled back
//!   stats           Database::refresh_optimizer_statistics_external
//!                   (cap via BENCH_MAX_PATH_EXPANSIONS)
//!   search-prep     adds Memory/Label/HAS_LABEL data and checkpoints
//!   search          Database::build_search_projection_graph_delta over the Memory nodes
//!   exec-adapter    GraphExecutionRead::visit_adjacent_relationships_owned
//!   probe           runs candidate Cypher workloads once and prints metric deltas

use hawdb::{Database, DatabaseConfig, Value};
use hawdb_core::schema::Catalog;
use hawdb_executor::store::{GraphExecutionRead, ScanControl};
use hawdb_storage::adjacency::AdjacencyDirection;
use hawdb_storage::config::{DurabilityPolicy, WalReplayConfig};
use hawdb_storage::mutation::PropertyFilter;
use hawdb_storage::store::GraphStore;
use hawdb_storage::NodeId;
use std::collections::{BTreeMap, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::PathBuf;
use std::time::Instant;

type Metrics = BTreeMap<String, u64>;

/// Parses `name: 123` and `name: [1, 2, 3]` pairs of a Debug rendering.
fn parse_debug(text: &str, prefix: &str, out: &mut Metrics) {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let name = &text[start..i];
            if text[i..].starts_with(": ") {
                let rest = &text[i + 2..];
                if rest.starts_with('[') {
                    if let Some(end) = rest.find(']') {
                        let mut ok = true;
                        let mut values = Vec::new();
                        for part in rest[1..end].split(',') {
                            match part.trim().parse::<u64>() {
                                Ok(v) => values.push(v),
                                Err(_) => ok = false,
                            }
                        }
                        if ok {
                            for (k, v) in values.into_iter().enumerate() {
                                out.insert(format!("{prefix}{name}[{k}]"), v);
                            }
                        }
                    }
                } else {
                    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
                    // An empty string does not parse, so no separate emptiness check.
                    if let Ok(v) = digits.parse::<u64>() {
                        out.insert(format!("{prefix}{name}"), v);
                    }
                }
            }
        } else {
            i += 1;
        }
    }
}

fn report_metrics(report: &hawdb::store::StorageResidencyReport) -> Metrics {
    let mut out = Metrics::new();
    parse_debug(&format!("{:?}", report.graph_index_reads), "gi.", &mut out);
    out.insert("cache.hits".into(), report.segment_cache_hit_count);
    out.insert("cache.misses".into(), report.segment_cache_miss_count);
    out.insert(
        "cache.evictions".into(),
        report.segment_cache_eviction_count,
    );
    out.insert(
        "cache.admission_rejections".into(),
        report.segment_cache_admission_rejection_count,
    );
    out.insert(
        "cache.resident_bytes".into(),
        report.segment_cache_resident_bytes,
    );
    out
}

fn delta(before: &Metrics, after: &Metrics) -> Metrics {
    after
        .iter()
        .filter(|(k, _)| k.as_str() != "cache.resident_bytes")
        .map(|(k, v)| (k.clone(), v.saturating_sub(*before.get(k).unwrap_or(&0))))
        .filter(|(_, v)| *v != 0)
        .collect()
}

fn hash_str(text: &str) -> u64 {
    let mut h = DefaultHasher::new();
    text.hash(&mut h);
    h.finish()
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    // nearest-rank
    let rank = ((p * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

fn rows_fingerprint(output: &hawdb::QueryOutput) -> (usize, u64) {
    let rows = output.rows.clone().into_rows();
    let text = format!("{rows:?}");
    (rows.len(), hash_str(&text))
}

struct Opts {
    database: PathBuf,
    workload: String,
    cache: Option<u64>,
    warmup: usize,
    repeat: usize,
    spill: PathBuf,
}

fn open_db(opts: &Opts) -> Result<Database, Box<dyn std::error::Error>> {
    let mut config = DatabaseConfig {
        max_read_result_rows: Some(10_000_000),
        max_read_result_payload_bytes: Some(1 << 30),
        ..DatabaseConfig::default()
    };
    if let Some(bytes) = opts.cache {
        config.segment_cache_capacity_bytes = bytes;
    }
    let started = Instant::now();
    let db = Database::open_with_config(&opts.database, config)?;
    let report = db.storage_residency_report()?;
    eprintln!(
        "opened in {:?}: out_of_core={} generation={:?} cache_capacity={} canonical_adjacency_bytes={}",
        started.elapsed(),
        report.out_of_core,
        report.canonical_generation,
        report.segment_cache_capacity_bytes,
        report.canonical_adjacency_artifact_bytes
    );
    Ok(db)
}

/// Runs warmup + timed iterations; `run` returns an identity fingerprint.
fn timed<F>(
    opts: &Opts,
    label: &str,
    mut metrics: impl FnMut() -> Metrics,
    mut run: F,
) -> Result<(), Box<dyn std::error::Error>>
where
    F: FnMut() -> Result<String, Box<dyn std::error::Error>>,
{
    let mut identities = Vec::new();
    for _ in 0..opts.warmup {
        identities.push(run()?);
    }
    let mut samples = Vec::new();
    let mut deltas: Vec<Metrics> = Vec::new();
    for _ in 0..opts.repeat {
        let m0 = metrics();
        let start = Instant::now();
        let identity = run()?;
        let ms = start.elapsed().as_secs_f64() * 1e3;
        let m1 = metrics();
        samples.push(ms);
        deltas.push(delta(&m0, &m1));
        identities.push(identity);
    }
    let first = identities.first().cloned().unwrap_or_default();
    let stable = identities.iter().all(|i| *i == first);
    let mut sorted = samples.clone();
    sorted.sort_by(f64::total_cmp);
    // median of per-iteration metric deltas
    let mut keys: Vec<String> = deltas.iter().flat_map(|d| d.keys().cloned()).collect();
    keys.sort();
    keys.dedup();
    let mut med = serde_json::Map::new();
    for key in keys {
        let mut values: Vec<u64> = deltas.iter().map(|d| *d.get(&key).unwrap_or(&0)).collect();
        values.sort();
        med.insert(key, serde_json::json!(values[values.len() / 2]));
    }
    println!(
        "{}",
        serde_json::json!({
            "workload": label,
            "cache_bytes": opts.cache,
            "warmup": opts.warmup,
            "repeat": opts.repeat,
            "median_ms": percentile(&sorted, 0.5),
            "p90_ms": percentile(&sorted, 0.9),
            "min_ms": sorted.first(),
            "samples_ms": samples,
            "identity": first,
            "identity_stable": stable,
            "metrics_median_delta": med,
        })
    );
    Ok(())
}

// Hubs found with Cypher on the SF0.1 store (same ids in both stores, checked).
// MERGE targets: (person LDBC id, post LDBC id); post 3 is not liked by these
// persons (full adjacency scan, then create); the second of each pair is an
// existing like (scan stops at it).
const MERGE_QUERY: &str = "MATCH (p:Person {id: $p}), (m:Post {id: $m}) \
MERGE (p)-[r:LIKES]->(m) RETURN id(r) AS rid";

fn merge_pairs() -> Value {
    let pairs: [(i64, i64); 8] = [
        (26388279067534, 3),
        (24189255811566, 3),
        (6597069767242, 3),
        (2199023256816, 3),
        (32985348834375, 3),
        (26388279067534, 274877907542),
        (2199023256816, 3),
        (26388279067534, 3),
    ];
    Value::List(
        pairs
            .iter()
            .map(|(a, b)| Value::List(vec![Value::Int(*a), Value::Int(*b)]))
            .collect(),
    )
}

fn merge_param_sets() -> Vec<BTreeMap<String, Value>> {
    let Value::List(items) = merge_pairs() else {
        unreachable!()
    };
    items
        .into_iter()
        .map(|item| {
            let Value::List(pair) = item else {
                unreachable!()
            };
            BTreeMap::from([
                ("p".to_string(), pair[0].clone()),
                ("m".to_string(), pair[1].clone()),
            ])
        })
        .collect()
}

fn run_merge(opts: &Opts) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(opts)?;
    let pairs = merge_param_sets();
    let db = std::cell::RefCell::new(db);
    timed(
        opts,
        "merge",
        || report_metrics(&db.borrow().storage_residency_report().unwrap()),
        || {
            let mut db = db.borrow_mut();
            let mut tx = db.begin_transaction()?;
            let mut all = Vec::new();
            for pair in &pairs {
                let out = tx.query_with_params(MERGE_QUERY, pair)?;
                all.push(out.rows.clone().into_rows());
            }
            let check = tx.query(
                "MATCH (p:Person {id: 26388279067534})-[r:LIKES]->(m) RETURN count(r) AS c, sum(id(r)) AS s",
            )?;
            let n = all.len();
            let h = hash_str(&format!("{all:?}"));
            let (n2, h2) = rows_fingerprint(&check);
            tx.rollback();
            Ok(format!("rows={n} h={h:x} check_rows={n2} check_h={h2:x}"))
        },
    )
}

const PARALLEL_PAIRS: i64 = 10;
const PARALLEL_EDGES: i64 = 200;

/// Hubs joined to one target each by PARALLEL_EDGES parallel :PAR edges.
fn run_parallel_prep(opts: &Opts) -> Result<(), Box<dyn std::error::Error>> {
    let mut db = open_db(opts)?;
    for pair in 0..PARALLEL_PAIRS {
        let params = std::collections::BTreeMap::from([("p".to_string(), hawdb::Value::Int(pair))]);
        db.query_with_params("CREATE (:BenchHub {id: $p})", &params)?;
        db.query_with_params("CREATE (:BenchTarget {id: $p})", &params)?;
        for k in 0..PARALLEL_EDGES {
            db.query_with_params(
                "MATCH (h:BenchHub {id: $p}), (t:BenchTarget {id: $p}) CREATE (h)-[:PAR {k: $k}]->(t)",
                &std::collections::BTreeMap::from([
                    ("p".to_string(), hawdb::Value::Int(pair)),
                    ("k".to_string(), hawdb::Value::Int(k)),
                ]),
            )?;
        }
    }
    db.checkpoint()?;
    println!("{{\"prep\":\"parallel\",\"pairs\":{PARALLEL_PAIRS},\"edges\":{PARALLEL_EDGES}}}");
    Ok(())
}

/// Relationship MERGE whose endpoints match many parallel edges: each one
/// must be resolved and its properties compared (#2161). Per pair, a match
/// deep in the list and a miss (resolves all, then creates); rolled back.
fn run_merge_parallel(opts: &Opts) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(opts)?;
    let db = std::cell::RefCell::new(db);
    timed(
        opts,
        "merge-parallel",
        || report_metrics(&db.borrow().storage_residency_report().unwrap()),
        || {
            let mut db = db.borrow_mut();
            let mut tx = db.begin_transaction()?;
            let mut all = Vec::new();
            for pair in 0..PARALLEL_PAIRS {
                for k in [PARALLEL_EDGES - 7, 9_999] {
                    let out = tx.query_with_params(
                        "MATCH (h:BenchHub {id: $p}), (t:BenchTarget {id: $p}) MERGE (h)-[r:PAR {k: $k}]->(t) RETURN r.k AS k",
                        &std::collections::BTreeMap::from([
                            ("p".to_string(), hawdb::Value::Int(pair)),
                            ("k".to_string(), hawdb::Value::Int(k)),
                        ]),
                    )?;
                    all.push(out.rows.clone().into_rows());
                }
            }
            let check = tx.query("MATCH (:BenchHub)-[r:PAR]->() RETURN count(r) AS c")?;
            let h = hash_str(&format!("{all:?}"));
            let (n2, h2) = rows_fingerprint(&check);
            tx.rollback();
            Ok(format!(
                "rows={} h={h:x} check_rows={n2} check_h={h2:x}",
                all.len()
            ))
        },
    )
}

fn stats_options(spill: &std::path::Path) -> hawdb::OptimizerStatisticsRefreshOptions {
    hawdb::OptimizerStatisticsRefreshOptions {
        memory_budget_bytes: 64 << 20,
        max_spill_bytes: 16 << 30,
        max_spill_runs: 100_000,
        max_input_records: 100_000_000,
        max_generated_facts: 1_000_000_000,
        max_path_expansions: std::env::var("BENCH_MAX_PATH_EXPANSIONS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(5_000_000),
        spill_directory: spill.to_path_buf(),
    }
}

fn run_stats(opts: &Opts) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(opts)?;
    std::fs::create_dir_all(&opts.spill)?;
    let options = stats_options(&opts.spill);
    let db = std::cell::RefCell::new(db);
    timed(
        opts,
        "stats",
        || report_metrics(&db.borrow().storage_residency_report().unwrap()),
        || {
            let mut db = db.borrow_mut();
            let r = db.refresh_optimizer_statistics_external(&options)?;
            let stats = db.storage_residency_report()?;
            Ok(format!(
                "nodes={} rels={} paths={} facts={} props={} relprops={} excl={}/{} samples={} path_groups={} bpath_groups={} truncated={} persisted={} stats_complete={}",
                r.node_records_read,
                r.relationship_records_read,
                r.path_expansions,
                r.generated_facts,
                r.property_group_count,
                r.relationship_property_group_count,
                r.excluded_property_group_count,
                r.excluded_relationship_property_group_count,
                r.index_sample_count,
                r.path_group_count,
                r.bounded_path_group_count,
                r.bounded_path_truncated,
                r.checkpoint_persisted,
                stats.checkpoint_statistics_complete,
            ))
        },
    )
}

const SEARCH_MEMORIES: i64 = 2000;
const SEARCH_LABELS: i64 = 200;
const SEARCH_LABELS_PER_MEMORY: i64 = 8;

fn run_search_prep(opts: &Opts) -> Result<(), Box<dyn std::error::Error>> {
    let mut db = open_db(opts)?;
    let p = |pairs: &[(&str, Value)]| -> BTreeMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    };
    {
        let mut tx = db.begin_transaction()?;
        for i in 0..SEARCH_LABELS {
            tx.query_with_params(
                "CREATE (:Label {id: $id, name: $name})",
                &p(&[
                    ("id", Value::String(format!("lbl-{i}"))),
                    ("name", Value::String(format!("label {i}"))),
                ]),
            )?;
        }
        for i in 0..SEARCH_MEMORIES {
            tx.query_with_params(
                "CREATE (:Memory {id: $id, title: $title, content: $content})",
                &p(&[
                    ("id", Value::String(format!("mem-{i}"))),
                    ("title", Value::String(format!("memory {i}"))),
                    ("content", Value::String(format!("content of memory {i}"))),
                ]),
            )?;
        }
        tx.commit()?;
    }
    for q in [
        "CREATE INDEX FOR (n:Memory) ON (n.id)",
        "CREATE INDEX FOR (n:Label) ON (n.id)",
    ] {
        let mut tx = db.begin_transaction()?;
        match tx.query(q) {
            Ok(_) => {
                tx.commit()?;
            }
            Err(e) => eprintln!("index: {e}"),
        }
    }
    {
        let mut tx = db.begin_transaction()?;
        for i in 0..SEARCH_MEMORIES {
            for j in 0..SEARCH_LABELS_PER_MEMORY {
                tx.query_with_params(
                    "MATCH (m:Memory {id: $m}), (l:Label {id: $l}) CREATE (m)-[:HAS_LABEL {weight: $w}]->(l)",
                    &p(&[
                        ("m", Value::String(format!("mem-{i}"))),
                        ("l", Value::String(format!("lbl-{}", (i * 7 + j * 13) % SEARCH_LABELS))),
                        ("w", Value::Int(j)),
                    ]),
                )?;
            }
        }
        tx.commit()?;
    }
    let started = Instant::now();
    db.checkpoint()?;
    eprintln!("checkpoint in {:?}", started.elapsed());
    let report = db.storage_residency_report()?;
    eprintln!(
        "after prep: generation={:?} delta_rels={} canonical_rels={}",
        report.canonical_generation,
        report.delta_relationship_count,
        report.canonical_relationship_count
    );
    let mut read = db.begin_read_transaction()?;
    let out = read.query("MATCH (m:Memory)-[r:HAS_LABEL]->(l:Label) RETURN count(r) AS c")?;
    eprintln!("HAS_LABEL rows: {:?}", out.rows.clone().into_rows());
    Ok(())
}

fn run_search(opts: &Opts) -> Result<(), Box<dyn std::error::Error>> {
    let db = open_db(opts)?;
    let mut read = db.begin_read_transaction()?;
    let out = read.query("MATCH (m:Memory) RETURN id(m) AS id ORDER BY id")?;
    let ids: Vec<u64> = out
        .rows
        .clone()
        .into_rows()
        .into_iter()
        .map(|row| match row.into_iter().next() {
            Some((_, Value::Int(i))) => i as u64,
            other => panic!("unexpected id {other:?}"),
        })
        .collect();
    drop(read);
    eprintln!("memory nodes: {}", ids.len());
    let request = hawdb::SearchProjectionGraphDeltaRequest {
        upsert_node_ids: ids,
        delete_document_ids: Vec::new(),
        max_operations: None,
        complete_through_graph_commit_epoch: None,
    };
    timed(
        opts,
        "search",
        || report_metrics(&db.storage_residency_report().unwrap()),
        || {
            let delta = db.build_search_projection_graph_delta(&request)?;
            let text = format!("{:?}", delta.upserts);
            let with_labels = delta
                .upserts
                .iter()
                .filter(|row| row.metadata.contains_key("labels"))
                .count();
            Ok(format!(
                "upserts={} with_labels={} h={:x}",
                delta.upserts.len(),
                with_labels,
                hash_str(&text)
            ))
        },
    )
}

// (internal node id, rel type, direction); ids verified equal in both stores.
const ADAPTER_HUBS: [(u64, &str, bool); 8] = [
    (26951, "HAS_CREATOR", false), // person, 2652 messages
    (26902, "HAS_CREATOR", false), // person, 2238 messages
    (9492, "HAS_TAG", false),      // tag, 2258
    (26412, "LIKES", true),        // person, 1108
    (27067, "KNOWS", false),       // person, 331
    (26951, "KNOWS", true),        // person, 243
    (34656, "HAS_MEMBER", true),   // forum, 340
    (39549, "CONTAINER_OF", true), // forum, 218
];

fn run_exec_adapter(opts: &Opts) -> Result<(), Box<dyn std::error::Error>> {
    let mut catalog = Catalog::default();
    let replay = WalReplayConfig {
        segment_cache_capacity_bytes: opts
            .cache
            .unwrap_or(DatabaseConfig::default().segment_cache_capacity_bytes),
        ..WalReplayConfig::default()
    };
    let started = Instant::now();
    let store = GraphStore::open_with_durability_and_replay_config(
        &opts.database,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )?;
    let report = store.storage_residency_report();
    eprintln!(
        "graph store opened in {:?}: out_of_core={} cache_capacity={}",
        started.elapsed(),
        report.out_of_core,
        report.segment_cache_capacity_bytes
    );
    let hubs: Vec<_> = ADAPTER_HUBS
        .iter()
        .map(|(id, rt, out)| {
            (
                NodeId(*id),
                catalog.rel_type_id(rt).expect("rel type"),
                if *out {
                    AdjacencyDirection::Outgoing
                } else {
                    AdjacencyDirection::Incoming
                },
            )
        })
        .collect();
    let filter = PropertyFilter::IsNotNull {
        property: "creationDate".to_string(),
    };
    for filtered in [false, true] {
        let label = if filtered {
            "exec-adapter-filter"
        } else {
            "exec-adapter"
        };
        timed(
            opts,
            label,
            || report_metrics(&store.storage_residency_report()),
            || {
                let mut count = 0usize;
                let mut h = DefaultHasher::new();
                for (node, rt, dir) in &hubs {
                    let mut consumer = |rel: hawdb_storage::RelRecord| {
                        count += 1;
                        rel.id.0.hash(&mut h);
                        rel.source.0.hash(&mut h);
                        rel.target.0.hash(&mut h);
                        format!("{:?}", rel.properties).hash(&mut h);
                        Ok(ScanControl::Continue)
                    };
                    let read_store =
                        hawdb::executor::store_adapter::GraphStoreExecutionAdapter(&store);
                    if filtered {
                        GraphExecutionRead::visit_adjacent_relationships_with_filter_owned(
                            &read_store,
                            *node,
                            Some(*rt),
                            *dir,
                            &filter,
                            &mut consumer,
                        )?;
                    } else {
                        GraphExecutionRead::visit_adjacent_relationships_owned(
                            &read_store,
                            *node,
                            Some(*rt),
                            *dir,
                            &mut consumer,
                        )?;
                    }
                }
                Ok(format!("rels={count} h={:x}", h.finish()))
            },
        )?;
    }
    Ok(())
}

fn run_probe(opts: &Opts) -> Result<(), Box<dyn std::error::Error>> {
    let mut db = open_db(opts)?;
    let reads: Vec<(&str, String)> = vec![
        ("expand-1hop", "MATCH (p:Person {id: 26388279067534})-[r:LIKES]->(m) RETURN count(r), sum(id(r))".into()),
        ("expand-rel-props", "MATCH (p:Person {id: 26388279067534})-[r:LIKES]->(m) RETURN sum(r.creationDate.epochMillis)".into()),
        ("varlen-ic9-part", "MATCH (root:Person {id: 2199023256816})-[:KNOWS*1..2]-(f:Person) RETURN count(DISTINCT f)".into()),
        ("shortest-ic13", "MATCH (a:Person {id: 2199023256816}), (b:Person {id: 32985348834375}), path = shortestPath((a)-[:KNOWS*]-(b)) RETURN length(path)".into()),
        ("all-shortest", "MATCH (a:Person {id: 2199023256816}), (b:Person {id: 32985348834375}), path = allShortestPaths((a)-[:KNOWS*]-(b)) RETURN count(path)".into()),
        ("varlen-rel-prop", "MATCH (a:Person {id: 2199023256816})-[r:KNOWS*1..2]->(b) RETURN count(*)".into()),
        ("pattern-exists", "MATCH (m:Post) WHERE id(m) < 60000 AND NOT (:Person {id: 26388279067534})-[:LIKES]->(m) RETURN count(m)".into()),
        ("page_rank", "CALL page_rank('graph', maxIterations := 3) RETURN count(*)".into()),
    ];
    for (name, query) in &reads {
        let m0 = report_metrics(&db.storage_residency_report()?);
        let start = Instant::now();
        let result = db.begin_read_transaction().and_then(|mut r| r.query(query));
        let ms = start.elapsed().as_secs_f64() * 1e3;
        let m1 = report_metrics(&db.storage_residency_report()?);
        report_probe(name, ms, &result, &delta(&m0, &m1));
    }
    let writes: Vec<(&str, Vec<String>)> = vec![
        ("merge-rel-likes-miss", vec![MERGE_QUERY.to_string()]),
        ("detach-delete-hub", vec!["MATCH (p:Person {id: 2199023256816}) DETACH DELETE p".into()]),
        ("set-rel-prop", vec!["MATCH (p:Person {id: 26388279067534})-[r:LIKES]->(m) SET r.flag = 1".into()]),
        ("delete-rels", vec!["MATCH (p:Person {id: 26388279067534})-[r:LIKES]->(m) DELETE r RETURN count(*)".into()]),
        ("create-rel", vec!["MATCH (p:Person {id: 26388279067534}), (m:Post {id: 3}) CREATE (p)-[:LIKES]->(m)".into()]),
        ("merge-knows", vec!["MATCH (a:Person {id: 2199023256816}), (b:Person {id: 32985348834375}) MERGE (a)-[r:KNOWS]->(b) RETURN id(r)".into()]),
        ("project-graph+page_rank", vec!["CALL project_graph('g', ['Person'], ['KNOWS'])".into(), "CALL page_rank('g', maxIterations := 3) RETURN count(*)".into()]),
    ];
    let mut params = BTreeMap::new();
    params.insert("p".to_string(), Value::Int(26388279067534));
    params.insert("m".to_string(), Value::Int(3));
    for (name, statements) in &writes {
        let m0 = report_metrics(&db.storage_residency_report()?);
        let start = Instant::now();
        let result = (|| {
            let mut tx = db.begin_transaction()?;
            let mut last = None;
            for statement in statements {
                last = Some(tx.query_with_params(statement, &params)?);
            }
            tx.rollback();
            Ok::<_, hawdb::HawDBError>(last.unwrap())
        })();
        let ms = start.elapsed().as_secs_f64() * 1e3;
        let m1 = report_metrics(&db.storage_residency_report()?);
        report_probe(name, ms, &result, &delta(&m0, &m1));
    }
    Ok(())
}

fn report_probe(
    name: &str,
    ms: f64,
    result: &Result<hawdb::QueryOutput, hawdb::HawDBError>,
    d: &Metrics,
) {
    let interesting: HashMap<&str, u64> = d
        .iter()
        .filter(|(k, _)| k.contains("adjacency") || k.starts_with("cache."))
        .map(|(k, v)| (k.as_str(), *v))
        .collect();
    let mut interesting: Vec<_> = interesting.into_iter().collect();
    interesting.sort();
    match result {
        Ok(out) => {
            let (n, h) = rows_fingerprint(out);
            println!("PROBE {name}: {ms:.2} ms rows={n} h={h:x} {interesting:?}");
        }
        Err(e) => println!("PROBE {name}: {ms:.2} ms ERROR {e} {interesting:?}"),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut database = None;
    let mut workload = None;
    let mut cache = None;
    let mut warmup = 2usize;
    let mut repeat = 7usize;
    let mut spill = None;
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--database" => database = Some(PathBuf::from(value)),
            "--workload" => workload = Some(value),
            "--segment-cache-bytes" => cache = Some(value.parse()?),
            "--warmup" => warmup = value.parse()?,
            "--repeat" => repeat = value.parse()?,
            "--spill" => spill = Some(PathBuf::from(value)),
            other => return Err(format!("unknown argument {other}").into()),
        }
    }
    let database = database.ok_or("--database is required")?;
    let opts = Opts {
        spill: spill.unwrap_or_else(|| database.with_extension("spill")),
        database,
        workload: workload.ok_or("--workload is required")?,
        cache,
        warmup,
        repeat,
    };
    match opts.workload.as_str() {
        "merge" => run_merge(&opts),
        "parallel-prep" => run_parallel_prep(&opts),
        "merge-parallel" => run_merge_parallel(&opts),
        "stats" => run_stats(&opts),
        "search-prep" => run_search_prep(&opts),
        "search" => run_search(&opts),
        "exec-adapter" => run_exec_adapter(&opts),
        "probe" => run_probe(&opts),
        other => Err(format!("unknown workload {other}").into()),
    }
}
