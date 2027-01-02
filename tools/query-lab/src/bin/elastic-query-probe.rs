// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Manual, fresh-process query samples. Never registered in CI.
use hawdb::{
    DatabaseConfig, HawDBEmbeddedOpenOptions, HawDBTokioEmbedded, OwnedQueryRequest, QueryOutput,
    RuntimeTaskContext, StorageResidencyMode,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    num::{NonZeroU64, NonZeroUsize},
    path::PathBuf,
    sync::Barrier,
    time::{Duration, Instant},
};

#[cfg(feature = "elastic-memory")]
#[path = "elastic-query-probe/diagnostics.rs"]
mod diagnostics;
#[path = "elastic-query-probe/failure.rs"]
mod failure;
#[path = "elastic-query-probe/metrics.rs"]
mod metrics;
#[path = "elastic-query-probe/receipt.rs"]
mod receipt;

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Residency {
    #[default]
    Auto,
    Materialized,
    OutOfCore,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    #[serde(default)]
    storage_residency: Residency,
    #[serde(default)]
    segment_cache_capacity_bytes: Option<u64>,
    setup: Vec<String>,
    queries: Vec<String>,
    #[serde(default)]
    worker_queries: Vec<usize>,
    concurrency: usize,
    iterations: usize,
    #[serde(default)]
    warmup_iterations: usize,
    #[serde(default)]
    diagnostics: bool,
    timeout_ms: u64,
    blocking_bytes: usize,
    #[serde(default)]
    max_spill_runs: Option<NonZeroUsize>,
    pool_bytes: u64,
    #[serde(default)]
    fixture_setup_pool_bytes: Option<NonZeroU64>,
    #[serde(default)]
    max_read_result_payload_bytes: Option<NonZeroUsize>,
    #[serde(default)]
    batch_payload_bytes: Option<NonZeroUsize>,
    #[serde(default = "default_elastic_quantum")]
    elastic_quantum_bytes: NonZeroU64,
    initial_bytes: u64,
    hard_bytes: u64,
    /// Compare ordered typed rows; unordered fixtures must explicitly ORDER BY.
    expected_sha256: Vec<String>,
}

fn default_elastic_quantum() -> NonZeroU64 {
    NonZeroU64::new(4096).unwrap()
}

fn storage_snapshot(engine: &HawDBTokioEmbedded) -> Result<Value, hawdb::HawDBError> {
    engine.with_embedded(|embedded| {
        let report = embedded.database().storage_residency_report()?;
        Ok(json!({
            "out_of_core": report.out_of_core,
            "canonical_generation": report.canonical_generation,
            "canonical_node_count": report.canonical_node_count,
            "cache_capacity_bytes": report.segment_cache_capacity_bytes,
            "cache_resident_bytes": report.segment_cache_resident_bytes,
            "cache_pinned_bytes": report.segment_cache_pinned_bytes,
            "cache_hits": report.segment_cache_hit_count,
            "cache_misses": report.segment_cache_miss_count,
            "cache_evictions": report.segment_cache_eviction_count,
            "cache_admission_rejections": report.segment_cache_admission_rejection_count,
            "cache_digest_mismatches": report.segment_cache_digest_mismatch_count,
        }))
    })
}

fn canonical(output: &QueryOutput) -> Value {
    let rows = output
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|(key, value)| (key.to_owned(), query_workloads::typed_value_json(value)))
                .collect::<BTreeMap<_, _>>()
        })
        .collect::<Vec<_>>();
    json!({"columns": output.rows.schema().columns(), "rows": rows})
}

fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn record_validation_cpu(sample: &mut Value, start: std::io::Result<Option<u64>>) {
    match (start, metrics::thread_cpu_ns()) {
        (Ok(Some(start)), Ok(Some(end))) => {
            sample["validation_cpu_ns"] = json!(end.checked_sub(start));
        }
        (Err(error), _) | (_, Err(error)) => {
            sample["validation_cpu_error"] = json!(error.to_string());
        }
        _ => {
            sample["validation_cpu_ns"] = Value::Null;
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args().collect::<Vec<_>>();
    if args.len() == 2 && args[1] == "--build-receipt" {
        println!(
            "{}",
            json!({
                "revision": env!("QUERY_LAB_BUILD_REVISION"),
                "source_sha256": env!("QUERY_LAB_BUILD_SOURCE_SHA256"),
                "source_root": env!("QUERY_LAB_BUILD_ROOT"),
            })
        );
        return Ok(());
    }
    if args.len() != 4 {
        return Err("usage: elastic-query-probe MANIFEST NEW_DATABASE_PATH fixed|elastic|v2-benefit|v2-graph|v2-cache|v2-full".into());
    }
    let raw = fs::read(&args[1])?;
    let manifest: Manifest = serde_json::from_slice(&raw)?;
    if manifest.queries.is_empty()
        || manifest.concurrency == 0
        || manifest.concurrency > 64
        || manifest.iterations == 0
        || manifest.timeout_ms == 0
        || manifest.segment_cache_capacity_bytes == Some(0)
        || manifest.blocking_bytes == 0
        || manifest.pool_bytes == 0
        || manifest
            .fixture_setup_pool_bytes
            .is_some_and(|setup| setup.get() < manifest.pool_bytes)
        || usize::try_from(manifest.elastic_quantum_bytes.get()).is_err()
        || manifest.initial_bytes == 0
        || manifest.initial_bytes > manifest.hard_bytes
        || (!manifest.worker_queries.is_empty()
            && (manifest.worker_queries.len() != manifest.concurrency
                || manifest
                    .worker_queries
                    .iter()
                    .any(|&index| index >= manifest.queries.len())))
        || manifest.expected_sha256.len() != manifest.queries.len()
        || manifest
            .expected_sha256
            .iter()
            .any(|hash| hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err("invalid manifest bounds or missing independent result digests".into());
    }
    let total_iterations = manifest
        .iterations
        .checked_add(manifest.warmup_iterations)
        .ok_or("iteration count overflow")?;
    let elastic = match args[3].as_str() {
        "fixed" => false,
        "elastic" | "v2-benefit" | "v2-graph" | "v2-cache" | "v2-full" => true,
        _ => return Err("unknown mode".into()),
    };
    #[cfg(not(feature = "elastic-memory"))]
    if elastic {
        return Err("elastic mode requires elastic-memory feature".into());
    }
    if manifest.diagnostics && !elastic {
        return Err("per-query diagnostics require an elastic mode".into());
    }
    if elastic && manifest.hard_bytes > manifest.pool_bytes {
        return Err("elastic hard_bytes exceeds pool_bytes".into());
    }
    let path = PathBuf::from(&args[2]);
    // Keep the fixture and all failure artifacts; never adopt or delete user data.
    fs::create_dir(&path)?;
    let mut config = DatabaseConfig {
        storage_residency_mode: match manifest.storage_residency {
            Residency::Auto => StorageResidencyMode::Auto,
            Residency::Materialized => StorageResidencyMode::Materialized,
            Residency::OutOfCore => StorageResidencyMode::OutOfCore,
        },
        ..DatabaseConfig::default()
    };
    if let Some(capacity) = manifest.segment_cache_capacity_bytes {
        config.segment_cache_capacity_bytes = capacity;
    }
    if let Some(result_limit) = manifest.max_read_result_payload_bytes {
        config.max_read_result_payload_bytes = Some(result_limit.get());
    }
    if let Some(batch_limit) = manifest.batch_payload_bytes {
        config.execution_memory.batch_payload_bytes = batch_limit;
    }
    config.execution_memory.blocking_operator_bytes = manifest.blocking_bytes.try_into()?;
    if let Some(limit) = manifest.max_spill_runs {
        config.execution_memory.max_spill_runs = limit;
    }
    config.execution_memory.query_memory_bytes =
        usize::try_from(manifest.hard_bytes)?.try_into()?;
    let open = |pool_bytes| {
        HawDBTokioEmbedded::open_owned(
            HawDBEmbeddedOpenOptions::new(&path)
                .with_config(config.clone())
                .with_runtime_governor_config(hawdb::RuntimeGovernorConfig {
                    memory_budget_bytes: Some(pool_bytes),
                    ..hawdb::RuntimeGovernorConfig::shared_host()
                }),
        )
    };
    let setup_pool_bytes = manifest
        .fixture_setup_pool_bytes
        .map_or(manifest.pool_bytes, NonZeroU64::get);
    let setup_start = Instant::now();
    let engine = open(setup_pool_bytes)?;
    engine.with_embedded_mut(|embedded| -> Result<(), hawdb::HawDBError> {
        for statement in &manifest.setup {
            embedded.database_mut().query(statement)?;
        }
        embedded.database_mut().checkpoint()?;
        Ok(())
    })?;
    let engine = if setup_pool_bytes > manifest.pool_bytes {
        // Prepare and checkpoint outside the measured governor. Reopening
        // also gives both policy modes the same cold cache boundary.
        drop(engine);
        open(manifest.pool_bytes)?
    } else {
        engine
    };
    let setup_ns = setup_start.elapsed().as_nanos();
    #[cfg(feature = "elastic-memory")]
    let pool = hawdb::experimental::ElasticMemoryPool::new_governed(
        engine.runtime().governor().clone(),
        manifest.pool_bytes.try_into()?,
        manifest.elastic_quantum_bytes,
        manifest
            .concurrency
            .checked_add(1)
            .ok_or("owner limit overflow")?
            .try_into()?,
    )?;
    #[cfg(feature = "elastic-memory")]
    let options = hawdb::experimental::ElasticQueryOptions::new(
        manifest.initial_bytes.try_into()?,
        manifest.hard_bytes.try_into()?,
        Duration::from_millis(manifest.timeout_ms),
    )?;
    #[cfg(feature = "elastic-memory")]
    {
        if matches!(args[3].as_str(), "v2-benefit" | "v2-full") {
            pool.set_benefit_policy(Some(hawdb::experimental::ElasticBenefitPolicy::new(
                Duration::from_secs(1),
                Duration::from_secs(5),
                4_u8.try_into()?,
            )?));
        }
        pool.set_external_graph_spill(matches!(args[3].as_str(), "v2-graph" | "v2-full"));
        if matches!(args[3].as_str(), "v2-cache" | "v2-full") {
            let cache_capacity = manifest.segment_cache_capacity_bytes.unwrap_or(u64::MAX);
            let floor = 4096_u64.min(cache_capacity).max(1);
            let reclaim_batch = 65536_u64.min(cache_capacity).max(1);
            engine.with_embedded(|embedded| {
                hawdb::experimental::attach_elastic_cache(
                    embedded.database(),
                    &pool,
                    floor.try_into().unwrap(),
                    reclaim_batch.try_into().unwrap(),
                )
            })?;
        }
    }
    let storage_before_warmup = storage_snapshot(&engine)?;
    let governor_budget_before_warmup = engine.runtime_snapshot().limits.memory_budget_bytes;
    let barrier = Barrier::new(manifest.concurrency + 1);
    let (samples, resources, storage_before, storage_after) = std::thread::scope(|scope| {
        let mut workers = Vec::new();
        for worker in 0..manifest.concurrency {
            let (engine, manifest, barrier) = (&engine, &manifest, &barrier);
            #[cfg(feature = "elastic-memory")]
            let pool = &pool;
            workers.push(scope.spawn(move || {
                let mut samples = Vec::with_capacity(total_iterations);
                for iteration in 0..total_iterations {
                    if iteration == manifest.warmup_iterations {
                        barrier.wait();
                        barrier.wait();
                    }
                    let query_index = manifest.worker_queries.get(worker).copied()
                        .unwrap_or((worker + iteration) % manifest.queries.len());
                    let request = OwnedQueryRequest::new(manifest.queries[query_index].clone())
                        .with_task_context(RuntimeTaskContext::with_timeout(Duration::from_millis(manifest.timeout_ms)));
                    #[cfg(feature = "elastic-memory")]
                    let observation = manifest.diagnostics.then(hawdb::experimental::ElasticQueryObservation::default);
                    let start = Instant::now();
                    #[cfg(feature = "elastic-memory")]
                    let result = if let Some(observation) = &observation {
                        engine.runtime().block_on(hawdb::experimental::query_elastic_tokio_observed(engine, request, pool, options, observation))
                            .map_err(failure::describe).and_then(|r| r.map(|r| r.output).map_err(failure::describe))
                    } else if elastic {
                        engine.runtime().block_on(hawdb::experimental::query_elastic_tokio(engine, request, pool, options))
                            .map_err(failure::describe).and_then(|r| r.map(|r| r.output).map_err(failure::describe))
                    } else {
                        engine.runtime().block_on(engine.query_request(request))
                            .map_err(failure::describe).and_then(|r| r.map_err(failure::describe))
                    };
                    #[cfg(not(feature = "elastic-memory"))]
                    let result = engine.runtime().block_on(engine.query_request(request))
                        .map_err(failure::describe).and_then(|r| r.map_err(failure::describe));
                    let elapsed_ns = start.elapsed().as_nanos();
                    let validation_cpu_start = metrics::thread_cpu_ns();
                    let mut sample = json!({"worker":worker,"iteration":iteration,"query":query_index,"elapsed_ns":elapsed_ns,"warmup":iteration < manifest.warmup_iterations});
                    match result {
                        Ok(output) => {
                            let hash = receipt::digest(&output);
                            sample["status"] = json!(if hash == manifest.expected_sha256[query_index] { "completed" } else { "semantic_mismatch" });
                            sample["sha256"] = json!(hash);
                            sample["rows"] = json!(output.rows.len());
                            if sample["status"] == "semantic_mismatch" { sample["actual"] = canonical(&output); }
                            record_validation_cpu(&mut sample, validation_cpu_start);
                        }
                        Err(error) => {
                            sample["status"] = json!(if error.refusal.is_some() { "resource_refused" } else { "error" });
                            sample["error"] = json!(error.message);
                            sample["refusal"] = json!(error.refusal);
                            record_validation_cpu(&mut sample, validation_cpu_start);
                        }
                    }
                    #[cfg(feature = "elastic-memory")]
                    if let Some(observation) = observation {
                        sample["diagnostics"] = diagnostics::report(observation.report());
                    }
                    samples.push(sample);
                }
                barrier.wait();
                barrier.wait();
                samples
            }));
        }
        barrier.wait();
        // Workers are parked: snapshots cannot enter the measured interval.
        let storage_before = storage_snapshot(&engine);
        let resources = metrics::Start::new();
        barrier.wait();
        barrier.wait();
        let resources = resources.and_then(metrics::Start::finish);
        let storage_after = storage_snapshot(&engine);
        barrier.wait();
        let samples = workers
            .into_iter()
            .flat_map(|worker| worker.join().expect("probe worker panicked"))
            .collect::<Vec<_>>();
        (samples, resources, storage_before, storage_after)
    });
    let storage_before = storage_before?;
    let storage_after = storage_after?;
    let resources_valid = resources.is_ok();
    let (resources, resource_error) = match resources {
        Ok(report) => (Some(report), None),
        Err(error) => (None, Some(error.to_string())),
    };
    #[cfg(feature = "elastic-memory")]
    let domain_after = elastic.then(|| {
        let snapshot = pool.snapshot();
        json!({
            "granted_bytes": snapshot.granted_bytes,
            "grant_changes": snapshot.grant_changes,
            "pressure_epoch": snapshot.pressure_epoch,
            "growth_paused": snapshot.growth_paused,
            "pending_queries": snapshot.pending_queries,
            "retained_owners": snapshot.retained_owners,
        })
    });
    #[cfg(not(feature = "elastic-memory"))]
    let domain_after = serde_json::Value::Null;
    let valid = samples.iter().all(|sample| sample["status"] == "completed");
    println!(
        "{}",
        serde_json::to_string(&json!({
            "protocol":"elastic-query-probe-v1", "mode":args[3], "manifest_sha256":digest(&raw),
            "elastic_quantum_bytes":elastic.then_some(manifest.elastic_quantum_bytes),
            "fixture_setup_pool_bytes":setup_pool_bytes,
            "governor_budget_before_warmup":governor_budget_before_warmup,
            "max_read_result_payload_bytes":config.max_read_result_payload_bytes,
            "batch_payload_bytes":config.execution_memory.batch_payload_bytes,
            "max_spill_runs":config.execution_memory.max_spill_runs,
            "revision":env!("QUERY_LAB_BUILD_REVISION"), "source_sha256":env!("QUERY_LAB_BUILD_SOURCE_SHA256"),
            "fixture_setup_ns":setup_ns, "samples":samples, "all_results_match":valid,
            "domain_after":domain_after,
            "runtime_after":format!("{:?}",engine.runtime_snapshot()),
            "storage_before_warmup":storage_before_warmup,
            "storage_before":storage_before, "storage_after":storage_after,
            "resources":resources, "resource_error":resource_error,
            "allocator_instrumented":cfg!(feature = "bench-allocations"),
            "qualification":"latency excludes normalization; phase CPU/wall/heap include normalization and receipts; RSS is lifetime peak; OS block counts are not physical bytes"
        }))?
    );
    if !valid || !resources_valid {
        std::process::exit(1);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streaming_receipt_matches_canonical_nested_wide_and_empty_results() {
        let mut database = hawdb::Database::new();
        let params = BTreeMap::from([
            (
                "payload".into(),
                hawdb::Value::List(vec![
                    hawdb::Value::String("quoted\"\n\t".repeat(1024)),
                    hawdb::Value::Map(BTreeMap::from([
                        ("nested".into(), hawdb::Value::Null),
                        ("float".into(), hawdb::Value::Float(-0.0)),
                    ])),
                ]),
            ),
            ("number".into(), hawdb::Value::Int(-42)),
        ]);
        let output = database
            .query_with_params(
                "UNWIND [0] AS ignored RETURN $payload AS z, $number AS a",
                &params,
            )
            .unwrap();
        assert_eq!(
            receipt::digest(&output),
            digest(&serde_json::to_vec(&canonical(&output)).unwrap())
        );
        let empty = database
            .query("MATCH (n:Missing) RETURN n.id AS id")
            .unwrap();
        assert!(empty.rows.is_empty());
        assert_eq!(
            receipt::digest(&empty),
            digest(&serde_json::to_vec(&canonical(&empty)).unwrap())
        );
    }

    #[test]
    fn result_receipt_retains_duplicates_nulls_types_and_order() {
        let mut database = hawdb::Database::new();
        database.query("CREATE (:Probe {position: 0, value: 1}), (:Probe {position: 1, value: 1}), (:Probe {position: 2})").unwrap();
        let output = database
            .query("MATCH (n:Probe) RETURN n.value AS value ORDER BY n.position")
            .unwrap();
        let expected = json!({"columns":["value"], "rows":[
            {"value":{"type":"int","value":1}},
            {"value":{"type":"int","value":1}},
            {"value":{"type":"null"}}
        ]});
        assert_eq!(canonical(&output), expected);
        let original = digest(&serde_json::to_vec(&expected).unwrap());
        assert_eq!(receipt::digest(&output), original);
        for changed in [
            json!({"columns":["value"],"rows":[{"value":{"type":"int","value":1}},{"value":{"type":"null"}}]}),
            json!({"columns":["value"],"rows":[{"value":{"type":"null"}},{"value":{"type":"int","value":1}},{"value":{"type":"int","value":1}}]}),
            json!({"columns":["value"],"rows":[{"value":{"type":"string","value":"1"}},{"value":{"type":"int","value":1}},{"value":{"type":"null"}}]}),
        ] {
            assert_ne!(original, digest(&serde_json::to_vec(&changed).unwrap()));
        }
    }
}
