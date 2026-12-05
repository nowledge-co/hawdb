// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Production benchmark for the Cypher plan-cache hit hot path and LFU cache
//! churn (#2197). Uses public APIs only so the identical file compiles and runs
//! unmodified against both baseline and candidate revisions.

use hawdb::{Database, Value};
use hawdb_plan_cache::LfuCache;
use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::Instant;

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0100_0000_01b3;

fn mix_u64(hash: &mut u64, value: u64) {
    *hash ^= value;
    *hash = hash.wrapping_mul(FNV_PRIME);
}

fn build_rich_catalog_database() -> Database {
    let mut db = Database::new();

    // Populate a realistic Mem-like catalog with many labels, relationship types,
    // property indexes, composite indexes, and unique constraints so catalog-key
    // rebuild overhead on plan-cache hits is directly observable.
    for i in 0..24 {
        db.query(&format!(
            "CREATE (:Entity_{i:02} {{id: 1, space_id: 's0', updated_at: 100, tag: 't{i}'}})"
        ))
        .expect("seed entity label");
        db.query(&format!("CREATE INDEX ON :Entity_{i:02}(id)"))
            .expect("create equality index");
        db.query(&format!("CREATE RANGE INDEX ON :Entity_{i:02}(updated_at)"))
            .expect("create range index");
        db.query(&format!(
            "CREATE CONSTRAINT ON :Entity_{i:02}(id) ASSERT UNIQUE"
        ))
        .expect("create unique constraint");
    }
    for i in 0..12 {
        db.query(&format!(
            "MATCH (a:Entity_{i:02}), (b:Entity_{next:02}) CREATE (a)-[:REL_{i:02} {{weight: 1}}]->(b)",
            next = (i + 1) % 24
        ))
        .expect("seed rel type");
        db.query(&format!(
            "CREATE INDEX ON :Entity_{i:02}(space_id, updated_at, id)"
        ))
        .expect("create composite index");
    }

    // Target Memory label with equality + range indexes and 64 rows (above the
    // small-label scan threshold so indexed seek is chosen).
    db.query("CREATE INDEX ON :Memory(id)")
        .expect("create Memory.id index");
    db.query("CREATE INDEX ON :Memory(space_id)")
        .expect("create Memory.space_id index");
    db.query("CREATE RANGE INDEX ON :Memory(score)")
        .expect("create Memory.score range index");
    db.query("CREATE CONSTRAINT ON :Memory(id) ASSERT UNIQUE")
        .expect("create Memory.id unique constraint");
    for id in 0..64i64 {
        let space = format!("space-{}", id % 4);
        let score = (id * 7) % 100;
        db.query(&format!(
            "CREATE (:Memory {{id: {id}, space_id: '{space}', title: 'doc-{id}', score: {score}}})"
        ))
        .expect("seed Memory node");
    }
    db
}

fn bench_cypher_point_hit_rich_catalog(db: &mut Database, iterations: usize) -> (u128, u64) {
    let query =
        "MATCH (m:Memory) WHERE m.id = $id RETURN m.id AS id, m.title AS title, m.score AS score";
    let mut params = BTreeMap::from([("id".to_owned(), Value::Int(0))]);
    // Warm up plan cache and binding cache.
    for id in 0..8i64 {
        params.insert("id".to_owned(), Value::Int(id));
        let out = db.query_with_params(query, &params).expect("warmup point");
        assert_eq!(out.rows.len(), 1);
    }

    let mut digest = FNV_OFFSET;
    let start = Instant::now();
    for i in 0..iterations {
        let id = (i as i64) & 63;
        params.insert("id".to_owned(), Value::Int(id));
        let out = db
            .query_with_params(query, &params)
            .expect("point hit query");
        let row_score = match out.rows[0].get("score") {
            Some(Value::Int(v)) => *v as u64,
            other => panic!("unexpected score: {other:?}"),
        };
        mix_u64(&mut digest, out.rows.len() as u64);
        mix_u64(&mut digest, row_score);
        black_box(&out);
    }
    (start.elapsed().as_nanos(), digest)
}

fn bench_cypher_ordered_hit_rich_catalog(db: &mut Database, iterations: usize) -> (u128, u64) {
    let query = "MATCH (m:Memory) WHERE m.space_id = $space RETURN m.id AS id, m.score AS score ORDER BY score DESC LIMIT 5";
    let spaces = [
        Value::String("space-0".into()),
        Value::String("space-1".into()),
        Value::String("space-2".into()),
        Value::String("space-3".into()),
    ];
    let mut params = BTreeMap::new();
    for space in &spaces {
        params.insert("space".to_owned(), space.clone());
        let out = db
            .query_with_params(query, &params)
            .expect("warmup ordered");
        assert_eq!(out.rows.len(), 5);
    }

    let mut digest = FNV_OFFSET;
    let start = Instant::now();
    for i in 0..iterations {
        params.insert("space".to_owned(), spaces[i & 3].clone());
        let out = db
            .query_with_params(query, &params)
            .expect("ordered hit query");
        let top_score = match out.rows[0].get("score") {
            Some(Value::Int(v)) => *v as u64,
            other => panic!("unexpected score: {other:?}"),
        };
        mix_u64(&mut digest, out.rows.len() as u64);
        mix_u64(&mut digest, top_score);
        black_box(&out);
    }
    (start.elapsed().as_nanos(), digest)
}

fn bench_cypher_read_tx_hit_rich_catalog(db: &Database, iterations: usize) -> (u128, u64) {
    let mut read = db.begin_read_transaction().expect("begin read tx");
    let query = "MATCH (m:Memory) WHERE m.id = $id RETURN m.id AS id, m.score AS score";
    let mut params = BTreeMap::from([("id".to_owned(), Value::Int(0))]);
    for id in 0..8i64 {
        params.insert("id".to_owned(), Value::Int(id));
        let out = read
            .query_with_params(query, &params)
            .expect("warmup read tx");
        assert_eq!(out.rows.len(), 1);
    }

    let mut digest = FNV_OFFSET;
    let start = Instant::now();
    for i in 0..iterations {
        let id = (i as i64) & 63;
        params.insert("id".to_owned(), Value::Int(id));
        let out = read
            .query_with_params(query, &params)
            .expect("read tx hit query");
        let row_score = match out.rows[0].get("score") {
            Some(Value::Int(v)) => *v as u64,
            other => panic!("unexpected score: {other:?}"),
        };
        mix_u64(&mut digest, out.rows.len() as u64);
        mix_u64(&mut digest, row_score);
        black_box(&out);
    }
    (start.elapsed().as_nanos(), digest)
}

fn bench_lfu_steady_state_eviction_128(iterations: usize) -> (u128, u64) {
    let keys: Vec<String> = (0..iterations)
        .map(|i| format!("MATCH (n:Memory) WHERE n.k_{i:06} = $v RETURN n.id"))
        .collect();
    let mut cache = LfuCache::<String, u64>::with_byte_limit(Some(128), Some(4 << 20));
    let mut digest = FNV_OFFSET;
    let start = Instant::now();
    for (i, key) in keys.into_iter().enumerate() {
        let charge = key.capacity();
        let admitted = cache.insert_weighted(key, i as u64, charge);
        mix_u64(&mut digest, u64::from(admitted));
    }
    let stats = cache.stats();
    mix_u64(&mut digest, stats.entries as u64);
    mix_u64(&mut digest, stats.evictions);
    black_box(&cache);
    (start.elapsed().as_nanos(), digest)
}

fn main() {
    let mut db = build_rich_catalog_database();

    let workloads: [(&str, usize, (u128, u64)); 4] = [
        (
            "cypher_point_hit_rich_catalog",
            2_000,
            bench_cypher_point_hit_rich_catalog(&mut db, 2_000),
        ),
        (
            "cypher_ordered_hit_rich_catalog",
            2_000,
            bench_cypher_ordered_hit_rich_catalog(&mut db, 2_000),
        ),
        (
            "cypher_read_tx_hit_rich_catalog",
            2_000,
            bench_cypher_read_tx_hit_rich_catalog(&db, 2_000),
        ),
        (
            "lfu_steady_state_eviction_128",
            20_000,
            bench_lfu_steady_state_eviction_128(20_000),
        ),
    ];

    for (name, iters, (elapsed_ns, digest)) in workloads {
        let ns_per_op = elapsed_ns as f64 / iters as f64;
        println!(
            "WORKLOAD {name} iters={iters} elapsed_ns={elapsed_ns} ns_per_op={ns_per_op:.2} digest={digest:#018x}"
        );
    }
}
