// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use hawdb::{
    Database, HawDBConcurrentEmbedded, HawDBEmbedded, QueryRequest, RuntimeMemorySnapshot,
    SqlQueryRequest, Value,
};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

fn measure_host_memory_detect() -> (u128, u64) {
    let mut total_digest = 0_u64;
    for _ in 0..100 {
        let snap = RuntimeMemorySnapshot::detect();
        black_box(snap);
    }
    let start = Instant::now();
    for _ in 0..2_000 {
        let snap = RuntimeMemorySnapshot::detect();
        total_digest = total_digest.wrapping_add(snap.host_total_bytes.unwrap_or(0));
        black_box(snap.host_available_bytes);
    }
    (start.elapsed().as_nanos(), total_digest)
}

fn measure_concurrent_db_sql_reads(threads: usize, iters_per_thread: usize) -> (u128, u64) {
    let db = Database::new().into_concurrent();
    db.query_sql("CREATE TABLE bench_items (id BIGINT PRIMARY KEY, score BIGINT NOT NULL)")
        .expect("create table");
    for id in 1..=256_i64 {
        db.query_sql_with_params(
            "INSERT INTO bench_items (id, score) VALUES ($1, $2)",
            &[Value::Int(id), Value::Int(id * 17 + 3)],
        )
        .expect("insert row");
    }
    // Warm the published read view and SQL template cache before timing.
    let _ = db
        .query_sql_with_params(
            "SELECT score FROM bench_items WHERE id = $1",
            &[Value::Int(1)],
        )
        .expect("warmup");

    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for worker in 0..threads {
        let db = db.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            let mut sum = 0_u64;
            for iter in 0..iters_per_thread {
                let id = ((worker * 31 + iter) % 256) as i64 + 1;
                let out = db
                    .query_sql_with_params(
                        "SELECT score FROM bench_items WHERE id = $1",
                        &[Value::Int(id)],
                    )
                    .expect("sql read");
                if let Value::Int(v) = out.rows[0]["score"] {
                    sum = sum.wrapping_add(v as u64);
                }
            }
            sum
        }));
    }

    barrier.wait();
    let start = Instant::now();
    let mut digest = 0_u64;
    for handle in handles {
        digest = digest.wrapping_add(handle.join().expect("worker join"));
    }
    (start.elapsed().as_nanos(), digest)
}

fn measure_concurrent_embedded_sql_reads(threads: usize, iters_per_thread: usize) -> (u128, u64) {
    let engine = Arc::new(HawDBConcurrentEmbedded::new(HawDBEmbedded::open_in_memory()));
    engine
        .query_sql_request_admitted(SqlQueryRequest::new(
            "CREATE TABLE bench_items (id BIGINT PRIMARY KEY, score BIGINT NOT NULL)",
        ))
        .expect("create table");
    for id in 1..=256_i64 {
        engine
            .query_sql_request_admitted(
                SqlQueryRequest::new("INSERT INTO bench_items (id, score) VALUES ($1, $2)")
                    .with_params(&[Value::Int(id), Value::Int(id * 17 + 3)]),
            )
            .expect("insert row");
    }
    let _ = engine
        .query_sql_request_admitted(
            SqlQueryRequest::new("SELECT score FROM bench_items WHERE id = $1")
                .with_params(&[Value::Int(1)]),
        )
        .expect("warmup");

    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for worker in 0..threads {
        let engine = Arc::clone(&engine);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            let mut sum = 0_u64;
            for iter in 0..iters_per_thread {
                let id = ((worker * 31 + iter) % 256) as i64 + 1;
                let out = engine
                    .query_sql_request_admitted(
                        SqlQueryRequest::new("SELECT score FROM bench_items WHERE id = $1")
                            .with_params(&[Value::Int(id)]),
                    )
                    .expect("embedded sql read");
                if let Value::Int(v) = out.rows[0]["score"] {
                    sum = sum.wrapping_add(v as u64);
                }
            }
            sum
        }));
    }

    barrier.wait();
    let start = Instant::now();
    let mut digest = 0_u64;
    for handle in handles {
        digest = digest.wrapping_add(handle.join().expect("worker join"));
    }
    (start.elapsed().as_nanos(), digest)
}

fn measure_concurrent_db_cypher_reads(threads: usize, iters_per_thread: usize) -> (u128, u64) {
    let db = Database::new().into_concurrent();
    for id in 1..=128_i64 {
        let mut params = BTreeMap::new();
        params.insert("id".to_string(), Value::Int(id));
        params.insert("score".to_string(), Value::Int(id * 13 + 5));
        db.query_request(
            QueryRequest::new("CREATE (:BenchItem {id: $id, score: $score})").with_params(&params),
        )
        .expect("insert node");
    }
    let mut warm_params = BTreeMap::new();
    warm_params.insert("id".to_string(), Value::Int(1));
    let _ = db
        .query_request(
            QueryRequest::new("MATCH (n:BenchItem {id: $id}) RETURN n.score AS score")
                .with_params(&warm_params),
        )
        .expect("warmup");

    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for worker in 0..threads {
        let db = db.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut params = BTreeMap::new();
            barrier.wait();
            let mut sum = 0_u64;
            for iter in 0..iters_per_thread {
                let id = ((worker * 19 + iter) % 128) as i64 + 1;
                params.insert("id".to_string(), Value::Int(id));
                let out = db
                    .query_request(
                        QueryRequest::new("MATCH (n:BenchItem {id: $id}) RETURN n.score AS score")
                            .with_params(&params),
                    )
                    .expect("cypher read");
                if let Value::Int(v) = out.rows[0]["score"] {
                    sum = sum.wrapping_add(v as u64);
                }
            }
            sum
        }));
    }

    barrier.wait();
    let start = Instant::now();
    let mut digest = 0_u64;
    for handle in handles {
        digest = digest.wrapping_add(handle.join().expect("worker join"));
    }
    (start.elapsed().as_nanos(), digest)
}

fn main() {
    let (ns_mem, dig_mem) = measure_host_memory_detect();
    println!("bench=host_memory_snapshot_detect ns={ns_mem} digest={dig_mem}");

    let (ns_sql, dig_sql) = measure_concurrent_db_sql_reads(8, 500);
    println!("bench=concurrent_db_sql_point_reads_8threads ns={ns_sql} digest={dig_sql}");

    let (ns_emb, dig_emb) = measure_concurrent_embedded_sql_reads(8, 500);
    println!("bench=concurrent_embedded_sql_point_reads_8threads ns={ns_emb} digest={dig_emb}");

    let (ns_cyp, dig_cyp) = measure_concurrent_db_cypher_reads(8, 400);
    println!("bench=concurrent_db_cypher_reads_8threads ns={ns_cyp} digest={dig_cyp}");
}
