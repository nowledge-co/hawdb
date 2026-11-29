// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Reproducible #2081 measurement: a 3 MiB governor, 2048 x 1 KiB nodes and
//! one handle write every 200 ms. Ignored by default; it only reports.
//!
//! `HAWDB_2081_MEASURE_SECS=30 cargo test --locked -p hawdb --lib
//!  checkpoint_stall_measure -- --ignored --nocapture`
//!
//! It uses only APIs that predate #2081, so the same file measures a base
//! without the fix.

use super::*;
use crate::{Database, DatabaseConfig};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::time::Duration;

fn governor(bytes: u64) -> RuntimeGovernor {
    let governor = RuntimeGovernor::detect(
        hawdb_qos::RuntimeGovernorConfig {
            memory_budget_bytes: Some(bytes),
            ..hawdb_qos::RuntimeGovernorConfig::shared_host()
        },
        hawdb_qos::IoConcurrencyBudget::new(4, 2),
    );
    governor.pin_resources();
    governor
}

fn process_cpu() -> Duration {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<&str> = stat.rsplit_once(") ").unwrap().1.split(' ').collect();
    let ticks = fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap();
    // USER_HZ is 100 on Linux.
    Duration::from_millis(ticks * 10)
}

#[test]
#[ignore = "#2081 measurement; set HAWDB_2081_MEASURE_SECS (default 30)"]
fn measure_memory_refused_owner_rounds_cpu_and_writes() {
    let window = Duration::from_secs(
        std::env::var("HAWDB_2081_MEASURE_SECS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(30),
    );
    let directory = std::env::temp_dir().join(format!(
        "hawdb-2081-measure-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let mut database = Database::open_with_config(
        &directory,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            max_read_result_payload_bytes: Some(16 * 1024),
            // A handle write reserves about 2.1 MiB of the 3 MiB governor.
            max_wal_record_bytes: Some(1024 * 1024),
            mutation_limits: hawdb_storage::mutation::MutationLimits {
                max_affected_rows: NonZeroUsize::new(1024).unwrap(),
                max_operations: NonZeroUsize::new(1024).unwrap(),
                max_result_rows: NonZeroUsize::new(16).unwrap(),
                max_result_payload_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
            },
            execution_memory: crate::executor::ExecutionMemoryConfig {
                query_memory_bytes: NonZeroUsize::new(1024 * 1024).unwrap(),
                ..Default::default()
            },
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    // A 1-byte governor refuses every owner round while the seed commits, so
    // no checkpoint absorbs the seed before the 3 MiB governor applies.
    database.set_runtime_governor(governor(1));
    for chunk in (0..2048).collect::<Vec<i64>>().chunks(16) {
        let mut transaction = database.begin_transaction().unwrap();
        for &id in chunk {
            transaction
                .query_with_params(
                    "CREATE (:Denied {id: $id, body: $body})",
                    &BTreeMap::from([
                        ("id".into(), Value::Int(id)),
                        ("body".into(), Value::String("s".repeat(1024))),
                    ]),
                )
                .unwrap();
        }
        transaction.commit().unwrap();
    }
    let governor = governor(3 * 1024 * 1024);
    let graph = EmbeddedGraph::from_database_with_runtime_governor(
        database,
        GraphMode::WritableCutover,
        governor.clone(),
    );
    let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap();
    let report = || {
        handle
            .read_store()
            .unwrap()
            .graph
            .database()
            .automatic_checkpoint_report()
            .unwrap()
            .unwrap()
    };
    let start = report();
    let cpu_before = process_cpu();
    let started = std::time::Instant::now();
    let (mut ok, mut refused, mut first_error) = (0, 0, None);
    let mut held = Vec::new();
    let mut id = 0;
    while started.elapsed() < window {
        held.push(governor.snapshot().admitted_memory_bytes);
        match handle.with_transaction_context(&RuntimeTaskContext::default(), |tx| {
            tx.query_with_params(
                "CREATE (:Foreground {id: $id})",
                &BTreeMap::from([("id".to_string(), Value::Int(id))]),
            )
            .map(|_| ())
        }) {
            Ok(()) => ok += 1,
            Err(error) => {
                refused += 1;
                first_error.get_or_insert(error.to_string());
            }
        }
        id += 1;
        std::thread::sleep(Duration::from_millis(200));
    }
    let cpu = process_cpu() - cpu_before;
    let end = report();
    let zero = held.iter().filter(|&&bytes| bytes == 0).count();
    println!(
        "#2081 measure: window={window:?} process_cpu={cpu:?} \
         rounds={} completions={} planning_scans={} owner_held_bytes_max={} \
         owner_held_zero_samples={zero}/{} writes_ok={ok} writes_refused={refused} \
         first_refusal={first_error:?} last_memory_denial={:?}",
        end.deferred_attempts - start.deferred_attempts,
        end.completed_checkpoints - start.completed_checkpoints,
        end.planning_scans - start.planning_scans,
        held.iter().max().copied().unwrap_or(0),
        held.len(),
        end.preparation_memory_denial,
    );
    println!("#2081 owner_held_bytes per 200 ms sample: {held:?}");
    drop(handle);
    let _ = std::fs::remove_dir_all(&directory);
}
