// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Benchmark measuring concurrent read/write tail latency during explicit
//! `EmbeddedStoreHandle::checkpoint()` (#2203).

use hawdb::embedded_store::{EmbeddedStoreHandle, EmbeddedStoreOpenOptions, GraphMode};
use hawdb::{DatabaseConfig, RuntimeCapability, StorageResidencyMode, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Instant;

struct TempDirGuard(std::path::PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn bench_dir() -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "hawdb-bench-embedded-checkpoint-tail-{}-{nanos}",
        std::process::id()
    ))
}

fn percentile_us(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = (((sorted_ns.len() - 1) as f64) * pct).round() as usize;
    sorted_ns[idx.min(sorted_ns.len() - 1)] as f64 / 1e3
}

fn main() {
    let dir = bench_dir();
    let _guard = TempDirGuard(dir.clone());
    let graph_path = dir.join("graph");

    let mut options = EmbeddedStoreOpenOptions::graph_only(&graph_path, GraphMode::WritableCutover);
    let base_config = DatabaseConfig::default();
    options.database_config = Some(DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::Materialized,
        runtime_capabilities: base_config
            .runtime_capabilities
            .with(RuntimeCapability::BackgroundMaintenance, false),
        ..base_config
    });
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    // Create index + 3,000 nodes with ~256B payloads so each checkpoint performs
    // real segment serialization and fsync work.
    handle
        .query_with_report("CREATE INDEX ON :Doc(id)")
        .unwrap();
    let payload = "x".repeat(256);
    for batch in 0..60 {
        let mut cypher = String::from("CREATE ");
        for j in 0..50 {
            if j > 0 {
                cypher.push_str(", ");
            }
            let id = batch * 50 + j;
            cypher.push_str(&format!("(:Doc {{id: {id}, body: '{payload}-{id:05}'}})"));
        }
        handle.query_with_report(&cypher).unwrap();
    }
    handle.checkpoint().unwrap();

    let rounds = 6usize;
    let mut all_read_latencies_ns = Vec::new();
    let mut total_reads = 0u64;
    let mut digest = 0u64;

    for round in 0..rounds {
        // Dirty 400 nodes before each checkpoint so every round prepares and publishes a fresh generation.
        let mut cypher = String::from("CREATE ");
        for j in 0..400 {
            if j > 0 {
                cypher.push_str(", ");
            }
            let id = 10_000 + round * 1_000 + j;
            cypher.push_str(&format!(
                "(:Doc {{id: {id}, body: '{payload}-r{round}-{j:04}'}})"
            ));
        }
        handle.query_with_report(&cypher).unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(2));

        let cp_handle = handle.clone();
        let cp_done = Arc::clone(&done);
        let cp_barrier = Arc::clone(&barrier);
        let cp_thread = std::thread::spawn(move || {
            cp_barrier.wait();
            cp_handle.checkpoint().unwrap();
            cp_done.store(true, Ordering::Release);
        });

        let rd_handle = handle.clone();
        let rd_done = Arc::clone(&done);
        let rd_barrier = Arc::clone(&barrier);
        let rd_thread = std::thread::spawn(move || {
            let mut latencies = Vec::with_capacity(512);
            rd_barrier.wait();
            while !rd_done.load(Ordering::Acquire) {
                let t0 = Instant::now();
                let snapshot = rd_handle.storage_pressure_snapshot().unwrap();
                let elapsed = t0.elapsed().as_nanos() as u64;
                latencies.push(elapsed);
                assert!(snapshot.current_commit_epoch > 0);
            }
            latencies
        });

        cp_thread.join().unwrap();
        let latencies = rd_thread.join().unwrap();
        total_reads += latencies.len() as u64;
        all_read_latencies_ns.extend(latencies);
    }

    let final_count = handle
        .query_with_report("MATCH (d:Doc) RETURN count(d)")
        .unwrap();
    if let Some(Value::Int(v)) = final_count.output.rows.first().and_then(|r| r.value(0)) {
        digest = *v as u64;
    }

    all_read_latencies_ns.sort_unstable();
    let max_us = all_read_latencies_ns.last().copied().unwrap_or(0) as f64 / 1e3;
    let p99_us = percentile_us(&all_read_latencies_ns, 0.99);
    let p95_us = percentile_us(&all_read_latencies_ns, 0.95);
    println!(
        "{{\"workload\":\"embedded_checkpoint_reader_max_stall_us\",\"ns_per_iter\":{:.2},\"digest\":{digest}}}",
        max_us * 1e3
    );
    println!(
        "{{\"workload\":\"embedded_checkpoint_reader_p99_us\",\"ns_per_iter\":{:.2},\"digest\":{digest}}}",
        p99_us * 1e3
    );
    println!(
        "{{\"workload\":\"embedded_checkpoint_reader_p95_us\",\"ns_per_iter\":{:.2},\"digest\":{digest}}}",
        p95_us * 1e3
    );
    println!(
        "{{\"workload\":\"embedded_checkpoint_reads_completed\",\"reads\":{total_reads},\"digest\":{digest}}}"
    );
}
