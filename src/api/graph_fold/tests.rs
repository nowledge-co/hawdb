// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::embedded_store::{EmbeddedGraph, EmbeddedStore, EmbeddedStoreHandle, GraphMode};
use crate::{store::StorageResidencyMode, ValueRef};
use hawdb_core::{RuntimeCancellationReason, RuntimeCancellationToken};
use std::time::{Duration, Instant};

fn limits() -> GraphReadFoldLimits {
    GraphReadFoldLimits {
        batch_rows: NonZeroUsize::new(1).unwrap(),
        batch_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
        memory_bytes: NonZeroUsize::new(4 * 1024 * 1024).unwrap(),
        state_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
        work_units: NonZeroUsize::new(20_000_000).unwrap(),
    }
}

fn database(rows: usize) -> Database {
    let mut db = Database::new_with_config(DatabaseConfig {
        max_read_result_rows: Some(1),
        max_read_result_payload_bytes: Some(16 * 1024),
        ..Default::default()
    });
    seed(&mut db, rows);
    db
}

fn seed(db: &mut Database, rows: usize) {
    let mut runtime = db.runtime.get_mut().unwrap();
    let runtime = &mut *runtime;
    for start in (0..rows).step_by(10_000) {
        runtime
            .store
            .import_graph_rows_batch(
                &mut runtime.catalog,
                (start..rows.min(start + 10_000))
                    .map(|i| {
                        (
                            NodeId(i as u64),
                            "Memory".into(),
                            BTreeMap::from([
                                ("rank".into(), Value::Int(i as i64)),
                                ("source".into(), Value::String(format!("source-{}", i % 3))),
                            ]),
                        )
                    })
                    .collect(),
                vec![],
            )
            .unwrap();
    }
}

fn handle(db: Database) -> EmbeddedStoreHandle {
    EmbeddedStoreHandle::new(EmbeddedStore::new(
        EmbeddedGraph::from_database(db, GraphMode::WritableCutover),
        None,
    ))
    .unwrap()
}

fn request<'a>(cypher: &'a str, params: &'a BTreeMap<String, Value>) -> GraphReadFoldRequest<'a> {
    GraphReadFoldRequest {
        cypher,
        parameters: params,
        limits: limits(),
    }
}

#[test]
fn graph_fold_one_row_batches_pin_one_view_across_writer_commits() {
    let handle = handle(database(3));
    let params = BTreeMap::new();
    let query = request("MATCH (m:Memory) RETURN m.rank AS rank", &params);
    let result = handle
        .fold_graph_query_context(query, &RuntimeTaskContext::default(), 0usize, |sum, row| {
            if *sum == 0 {
                handle.with_transaction(|tx| {
                    tx.query("CREATE (:Memory {rank:100, source:'new'})")?;
                    Ok(())
                })?;
            }
            if let Some(ValueRef::Int(rank)) = row.get("rank") {
                *sum += rank as usize + 1;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(result.state, 6);
    assert_eq!(result.report.output_rows, 3);
    assert!(result.report.fully_streamed);
    assert!(
        result
            .report
            .execution_profile
            .pipeline_memory_report
            .peak_batch_rows
            <= 1
    );
    let next = handle
        .fold_graph_query_context(query, &RuntimeTaskContext::default(), 0usize, |count, _| {
            *count += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(next.state, 4);
    assert!(next.source_epoch > result.source_epoch);
}

#[test]
fn graph_fold_complete_large_source_and_million_row_count_keep_result_limits() {
    let params = BTreeMap::from([("minimum".into(), Value::Int(0))]);
    for count in [100_026usize, 1_000_000] {
        let db = database(count);
        let mut read = db.begin_read_transaction().unwrap();
        assert!(matches!(
            read.query("MATCH (m:Memory) RETURN m.rank").unwrap_err(),
            HawDBError::ReadBudgetExceeded(_)
        ));
        let query = if count == 1_000_000 {
            "MATCH (m:Memory) WHERE m.rank >= $minimum RETURN count(m.rank) AS total"
        } else {
            "MATCH (m:Memory) WHERE m.rank >= $minimum RETURN m.rank AS rank, m.source AS source"
        };
        let result = read
            .fold_graph_query_context(
                request(query, &params),
                &RuntimeTaskContext::default(),
                vec![0usize; 5],
                |state, row| {
                    if let Some(ValueRef::Int(total)) = row.get("total") {
                        state[0] = total as usize;
                    }
                    if let Some(ValueRef::Int(rank)) = row.get("rank") {
                        state[0] += 1;
                        state[1] += rank as usize;
                        let source = row.get("source").unwrap();
                        let bucket = source
                            .as_str()
                            .unwrap()
                            .strip_prefix("source-")
                            .unwrap()
                            .parse::<usize>()
                            .unwrap();
                        state[2 + bucket] += 1;
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(result.state[0], count);
        if count == 100_026 {
            assert_eq!(result.state[1], count * (count - 1) / 2);
            assert_eq!(&result.state[2..], &[count / 3; 3]);
        }
        assert!(result.peak_state_bytes <= limits().state_bytes.get());
        assert!(result.work_units >= count);
        assert_eq!(
            result.report.output_rows,
            if count == 1_000_000 { 1 } else { count }
        );
        let memory = &result.report.execution_profile.pipeline_memory_report;
        assert!(memory.peak_batch_rows <= 1, "{memory:?}");
        assert!(
            memory.query_memory_peak_bytes <= limits().memory_bytes.get(),
            "{memory:?}"
        );
    }
}

#[test]
fn graph_fold_terminal_failures_discard_state_and_release_admission() {
    let handle = handle(database(3));
    let params = BTreeMap::new();
    let query = request("MATCH (m:Memory) RETURN m.rank AS rank", &params);
    let mut work = query;
    work.limits.work_units = NonZeroUsize::new(1).unwrap();
    let error = handle
        .fold_graph_query_context(work, &RuntimeTaskContext::default(), 0usize, |n, _| {
            *n += 1;
            Ok(())
        })
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::ResourceBudgetExceeded(ref e) if e.resource == ResourceBudgetKind::WorkUnits),
        "{error}"
    );
    for deadline in [false, true] {
        let token = RuntimeCancellationToken::new();
        let task = RuntimeTaskContext::new(
            token.clone(),
            deadline.then(|| Instant::now() + Duration::from_millis(20)),
        );
        let error = handle
            .fold_graph_query_context(query, &task, 0usize, |n, _| {
                *n += 1;
                if deadline {
                    std::thread::sleep(Duration::from_millis(25));
                } else {
                    token.cancel();
                }
                Ok(())
            })
            .unwrap_err();
        assert!(
            matches!(error, HawDBError::RuntimeTaskStopped(reason) if reason == if deadline { RuntimeCancellationReason::DeadlineExceeded } else { RuntimeCancellationReason::Cancelled }),
            "{error}"
        );
    }
    let error = handle
        .fold_graph_query_context(query, &RuntimeTaskContext::default(), 0usize, |n, _| {
            *n += 1;
            Err(HawDBError::Execution("decoder failed".into()))
        })
        .unwrap_err();
    assert!(error.to_string().contains("decoder failed"));
    let result = handle
        .fold_graph_query_context(query, &RuntimeTaskContext::default(), 0usize, |n, _| {
            *n += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(result.state, 3);
}

#[test]
fn graph_fold_retained_copies_variable_width_and_intermediates_are_bounded() {
    let mut db = database(3);
    db.query("CREATE (:Memory {rank:4, source:'a very long variable width value'})")
        .unwrap();
    let mut read = db.begin_read_transaction().unwrap();
    let params = BTreeMap::new();
    let mut query = request("MATCH (m:Memory) RETURN m.source AS source", &params);
    query.limits.state_bytes = NonZeroUsize::new(128).unwrap();
    let error = read
        .fold_graph_query_context(
            query,
            &RuntimeTaskContext::default(),
            Vec::<crate::executor::Row>::new(),
            |state, row| {
                state.push(row.to_owned_row());
                Ok(())
            },
        )
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::ResourceBudgetExceeded(ref e) if e.budget_option == hawdb_core::ResourceBudgetOption::GraphReadFoldLimitsStateBytes),
        "{error}"
    );
    query.limits.batch_bytes = NonZeroUsize::new(8).unwrap();
    let error = read
        .fold_graph_query_context(query, &RuntimeTaskContext::default(), (), |_, _| Ok(()))
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::ResourceBudgetExceeded(ref e) if e.resource == ResourceBudgetKind::MemoryBytes)
            || matches!(error, HawDBError::ReadBudgetExceeded(ref e) if e.resource == crate::ReadBudgetResource::PayloadBytes),
        "{error}"
    );
    let mut query = request(
        "MATCH (m:Memory) RETURN m.source AS source ORDER BY source",
        &params,
    );
    query.limits.memory_bytes = NonZeroUsize::new(128).unwrap();
    query.limits.state_bytes = NonZeroUsize::new(8).unwrap();
    let error = read
        .fold_graph_query_context(query, &RuntimeTaskContext::default(), (), |_, _| Ok(()))
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::ResourceBudgetExceeded(ref e) if e.resource == ResourceBudgetKind::MemoryBytes)
            || matches!(error, HawDBError::ReadBudgetExceeded(ref e) if e.resource == crate::ReadBudgetResource::PayloadBytes),
        "{error}"
    );
    assert!(read
        .fold_graph_query_context(
            request("CREATE (:Memory {rank:5})", &params),
            &RuntimeTaskContext::default(),
            (),
            |_, _| Ok(())
        )
        .is_err());
}

#[test]
fn graph_fold_out_of_core_pinned_source_survives_checkpoint_and_reopen() {
    let root = std::env::temp_dir().join(format!(
        "hawdb-2119-fold-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let config = DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        max_read_result_rows: Some(1),
        max_read_result_payload_bytes: Some(16 * 1024),
        ..Default::default()
    };
    let mut db = Database::open_with_config(&root, config.clone()).unwrap();
    let count = 100_026usize;
    seed(&mut db, count);
    db.checkpoint().unwrap();
    drop(db);
    let handle = handle(Database::open_with_config(&root, config).unwrap());
    let params = BTreeMap::new();
    let result = handle
        .fold_graph_query_context(
            request("MATCH (m:Memory) RETURN m.rank AS rank", &params),
            &RuntimeTaskContext::default(),
            vec![0usize, 0usize],
            |state, row| {
                if state[0] == 0 {
                    handle.with_transaction(|tx| {
                        tx.query("CREATE (:Memory {rank:100026})")?;
                        tx.query("MATCH (m:Memory {rank:0}) SET m.rank = -1")?;
                        Ok(())
                    })?;
                }
                state[0] += 1;
                if let Some(ValueRef::Int(rank)) = row.get("rank") {
                    state[1] += rank as usize;
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(result.state, vec![count, count * (count - 1) / 2]);
    assert!(
        result
            .report
            .execution_profile
            .pipeline_memory_report
            .peak_batch_rows
            <= 1
    );
    let next = handle
        .fold_graph_query_context(
            request("MATCH (m:Memory) RETURN count(*) AS n", &params),
            &RuntimeTaskContext::default(),
            0usize,
            |state, row| {
                if let Some(ValueRef::Int(n)) = row.get("n") {
                    *state = n as usize;
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(next.state, count + 1);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn graph_fold_terminal_source_failure_and_last_row_stop_never_publish_state() {
    for resource_stop in [false, true] {
        let db = database(3);
        let mut read = db.begin_read_transaction().unwrap();
        let params = BTreeMap::new();
        let token = RuntimeCancellationToken::new();
        let task = RuntimeTaskContext::new(token.clone(), None);
        let mut visited = 0;
        let error = read
            .fold_graph_query_context(
                request("MATCH (m:Memory) RETURN m.rank", &params),
                &task,
                0usize,
                |n, _| {
                    *n += 1;
                    visited += 1;
                    if visited == 3 {
                        if resource_stop {
                            token.cancel_for_resource_exhaustion();
                        } else {
                            db.runtime
                                .get()
                                .unwrap()
                                .store
                                .poison_on_storage_error::<()>(&Err(HawDBError::StorageIntegrity(
                                    "injected terminal source failure".into(),
                                )));
                        }
                    }
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(visited, 3);
        if resource_stop {
            assert!(matches!(
                error,
                HawDBError::RuntimeTaskStopped(RuntimeCancellationReason::ResourceExhausted)
            ));
        } else {
            assert_eq!(
                error,
                db.runtime.get().unwrap().store.ensure_usable().unwrap_err()
            );
        }
        drop(read);
        assert!(db
            .runtime
            .get()
            .unwrap()
            .reader_pins
            .lock()
            .unwrap()
            .active_views
            .is_empty());
    }
}

#[test]
fn graph_fold_parent_limits_and_unknown_state_size_fail_closed() {
    struct Unknown;
    impl GraphReadFoldState for Unknown {
        fn retained_bytes(&self) -> Option<usize> {
            None
        }
    }
    impl std::fmt::Debug for Unknown {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Unknown")
        }
    }
    let db = database(3);
    let parent = RuntimeTaskContext::default().with_work_limit(1);
    let mut read = db.begin_read_transaction_with_context(&parent).unwrap();
    let params = BTreeMap::new();
    let query = request("MATCH (m:Memory) RETURN m.rank", &params);
    let error = read
        .fold_graph_query_context(query, &RuntimeTaskContext::default(), 0usize, |n, _| {
            *n += 1;
            Ok(())
        })
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::ResourceBudgetExceeded(ref e) if e.resource == ResourceBudgetKind::WorkUnits && e.budget == 1)
    );
    let mut read = db.begin_read_transaction().unwrap();
    let mut unknown = query;
    unknown.limits.state_bytes = NonZeroUsize::new(usize::MAX).unwrap();
    assert!(read
        .fold_graph_query_context(
            unknown,
            &RuntimeTaskContext::default(),
            Unknown,
            |_, _| panic!("unknown state must be refused before callbacks")
        )
        .is_err());
}

#[test]
fn graph_fold_embedded_admission_is_independent_of_ordinary_output_ceiling() {
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
    };
    for ordinary_payload in [Some(1024), None] {
        let mut db = Database::new_with_config(DatabaseConfig {
            max_read_result_rows: Some(1),
            max_read_result_payload_bytes: ordinary_payload,
            ..Default::default()
        });
        seed(&mut db, 3);
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(8 * 1024 * 1024),
                result_budget_bytes: 1024 * 1024,
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(8).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(8 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(8, 2),
        );
        let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(
            EmbeddedGraph::from_database_with_runtime_governor(
                db,
                GraphMode::WritableCutover,
                governor.clone(),
            ),
            None,
        ))
        .unwrap();
        let params = BTreeMap::new();
        let query = request("MATCH (m:Memory) RETURN m.rank AS rank", &params);
        // The configured ordinary query workspace is much larger than this
        // governor. A fold must reserve its own live request, not that workspace
        // or the ordinary result quota (which may be absent).
        let held = governor
            .try_admit(RuntimeWorkRequest::foreground_query(6 * 1024 * 1024, 0))
            .unwrap();
        let mut callbacks = 0;
        let error = handle
            .fold_graph_query_context(query, &RuntimeTaskContext::default(), 0usize, |_, _| {
                callbacks += 1;
                Ok(())
            })
            .unwrap_err();
        assert!(
            matches!(error, HawDBError::RuntimeAdmissionRefused(ref cause)
            if cause.code == hawdb_core::RuntimeAdmissionCode::MemorySaturated.as_str() && cause.retryable),
            "{error}"
        );
        assert_eq!(callbacks, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 6 * 1024 * 1024);
        drop(held);
        let output = handle
            .fold_graph_query_context(query, &RuntimeTaskContext::default(), 0usize, |count, _| {
                assert_eq!(
                    governor.snapshot().admitted_memory_bytes,
                    (query.limits.memory_bytes.get() + query.limits.batch_bytes.get()) as u64
                );
                *count += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(output.state, 3);
        assert_eq!(output.report.output_rows, 3);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        assert!(
            handle
                .with_read_transaction(query.limits.batch_bytes.get(), |_| Ok(()))
                .is_err(),
            "ordinary admission must keep its existing contract"
        );
    }
}

fn governed_handle(
    rows: usize,
    cpus: usize,
    memory_budget_bytes: u64,
    policy: Option<hawdb_qos::ProcessMemoryPolicy>,
) -> (EmbeddedStoreHandle, hawdb_qos::RuntimeGovernor) {
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot,
    };
    let db = database(rows);
    let config = RuntimeGovernorConfig {
        memory_budget_bytes: Some(memory_budget_bytes),
        result_budget_bytes: 1024 * 1024,
        ..RuntimeGovernorConfig::shared_host()
    };
    let resources = RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(NonZeroUsize::new(cpus).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(8 << 30), None, None, None),
    );
    let io = IoConcurrencyBudget::new(8, 2);
    let governor = match policy {
        Some(policy) => {
            RuntimeGovernor::new_with_process_memory_policy(config, resources, io, policy)
        }
        None => RuntimeGovernor::new(config, resources, io),
    };
    let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(
        EmbeddedGraph::from_database_with_runtime_governor(
            db,
            GraphMode::WritableCutover,
            governor.clone(),
        ),
        None,
    ))
    .unwrap();
    (handle, governor)
}

#[derive(Debug, Default)]
struct AccountedAggregate {
    simulated_bytes: usize,
    rows: usize,
}

impl GraphReadFoldState for AccountedAggregate {
    fn retained_bytes(&self) -> Option<usize> {
        Some(self.simulated_bytes)
    }
}

#[test]
fn graph_fold_admitted_preflight_refuses_before_allocation_on_state_cap_and_governor_limit() {
    use hawdb_qos::RuntimeWorkRequest;

    let (handle, governor) = governed_handle(5, 4, 8 * 1024 * 1024, None);
    let params = BTreeMap::new();
    let mut query = request("MATCH (m:Memory) RETURN m.rank AS rank", &params);
    query.limits.memory_bytes = NonZeroUsize::new(4 * 1024 * 1024).unwrap();
    query.limits.state_bytes = NonZeroUsize::new(4096).unwrap();

    // 1. Per-fold state_bytes refusal happens BEFORE host allocation.
    let mut host_allocations = 0usize;
    let error = handle
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                let needed = if agg.rows == 0 { 2048 } else { 3000 };
                lease.reserve(needed)?;
                host_allocations += 1;
                agg.simulated_bytes += needed;
                agg.rows += 1;
                Ok(())
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            error,
            HawDBError::ResourceBudgetExceeded(ref e)
                if e.budget_option == hawdb_core::ResourceBudgetOption::GraphReadFoldLimitsStateBytes && !e.retryable
        ),
        "{error}"
    );
    assert_eq!(
        host_allocations, 1,
        "second allocation must be prevented by preflight refusal"
    );
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // 2. Runtime governor contention refusal happens BEFORE host allocation
    //    and leaks zero admitted bytes.
    query.limits.memory_bytes = NonZeroUsize::new(4 * 1024 * 1024 + 512 * 1024).unwrap();
    query.limits.state_bytes = NonZeroUsize::new(512 * 1024).unwrap();
    // Hold 3.75 MiB so execution (4 MiB + 16 KiB) fits, leaving ~240 KiB headroom.
    let held_bytes = 3 * 1024 * 1024 + 768 * 1024;
    let held = governor
        .try_admit(RuntimeWorkRequest::foreground_query(held_bytes, 0))
        .unwrap();
    let mut governor_allocations = 0usize;
    let error = handle
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                let needed = if agg.rows == 0 { 64 * 1024 } else { 256 * 1024 };
                lease.reserve(needed)?;
                governor_allocations += 1;
                agg.simulated_bytes += needed;
                agg.rows += 1;
                Ok(())
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            error,
            HawDBError::RuntimeAdmissionRefused(ref cause)
                if cause.code == hawdb_core::RuntimeAdmissionCode::MemorySaturated.as_str()
                    && cause.retryable
        ),
        "{error}"
    );
    assert_eq!(
        governor_allocations, 1,
        "governor refusal must occur before host allocation"
    );
    assert_eq!(governor.snapshot().admitted_memory_bytes, held_bytes);
    drop(held);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // 3. Exceeding total governor capacity including already-reserved bytes
    //    reports non-retryable refusal before host allocation and leaks nothing.
    query.limits.memory_bytes = NonZeroUsize::new(20 * 1024 * 1024).unwrap();
    query.limits.state_bytes = NonZeroUsize::new(16 * 1024 * 1024).unwrap();
    let mut cap_allocations = 0usize;
    let error = handle
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                let needed = if agg.rows == 0 { 1024 } else { 9 * 1024 * 1024 };
                lease.reserve(needed)?;
                cap_allocations += 1;
                agg.simulated_bytes += needed;
                agg.rows += 1;
                Ok(())
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            error,
            HawDBError::RuntimeAdmissionRefused(ref cause)
                if cause.code == hawdb_core::RuntimeAdmissionCode::MemorySaturated.as_str()
                    && !cause.retryable
        ),
        "{error}"
    );
    assert_eq!(cap_allocations, 1);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn graph_fold_admitted_dynamic_growth_release_and_large_state_cap_on_small_governor() {
    // Small 8 MiB governor with a 64 MiB state_bytes ceiling: execution only
    // reserves 4 MiB + batch_bytes upfront rather than demanding 64 MiB upfront.
    let (handle, governor) = governed_handle(6, 4, 8 * 1024 * 1024, None);
    let params = BTreeMap::new();
    let query = GraphReadFoldRequest {
        cypher: "MATCH (m:Memory) RETURN m.source AS source",
        parameters: &params,
        limits: GraphReadFoldLimits {
            batch_rows: NonZeroUsize::new(1).unwrap(),
            batch_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
            memory_bytes: NonZeroUsize::new(68 * 1024 * 1024).unwrap(),
            state_bytes: NonZeroUsize::new(64 * 1024 * 1024).unwrap(),
            work_units: NonZeroUsize::new(20_000_000).unwrap(),
        },
    };
    let expected_exec = (4 * 1024 * 1024 + 16 * 1024) as u64;
    let admitted = handle
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                // Transient per-row conversion buffer grows then releases cleanly.
                let before_reserved = lease.reserved_bytes();
                let before_admitted = governor.snapshot().admitted_memory_bytes;
                assert_eq!(before_admitted, expected_exec + before_reserved as u64);

                lease.reserve(16 * 1024)?;
                assert_eq!(lease.reserved_bytes(), before_reserved + 16 * 1024);
                assert_eq!(
                    governor.snapshot().admitted_memory_bytes,
                    expected_exec + (before_reserved + 16 * 1024) as u64
                );
                lease.release(16 * 1024);
                assert_eq!(lease.reserved_bytes(), before_reserved);
                assert_eq!(governor.snapshot().admitted_memory_bytes, before_admitted);

                // Permanent aggregate growth stays charged.
                lease.reserve(512)?;
                agg.simulated_bytes += 512;
                agg.rows += 1;
                Ok(())
            },
        )
        .unwrap();

    assert_eq!(admitted.state().rows, 6);
    assert_eq!(admitted.state().simulated_bytes, 6 * 512);
    assert_eq!(admitted.memory_lease().reserved_bytes(), 6 * 512);
    assert_eq!(admitted.memory_lease().limit_bytes(), 64 * 1024 * 1024);
    assert!(admitted.memory_lease().is_runtime_governed());
    // Peak includes the last row's transient 16 KiB buffer on top of prior 5*512 bytes.
    assert_eq!(
        admitted.memory_lease().peak_reserved_bytes(),
        5 * 512 + 16 * 1024
    );
    assert_eq!(admitted.peak_state_bytes(), 5 * 512 + 16 * 1024);

    // Execution slots and buffers dropped, while retained aggregate bytes remain charged.
    let snap = governor.snapshot();
    assert_eq!(snap.active_foreground_tasks, 0);
    assert_eq!(snap.active_cpu_slots, 0);
    assert_eq!(snap.admitted_memory_bytes, (6 * 512) as u64);

    drop(admitted);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn graph_fold_admitted_retains_admission_through_serialization_drops_state_first_and_unblocks_one_cpu(
) {
    use hawdb_qos::{
        ProcessMemoryCapabilities, ProcessMemoryPolicy, ProcessMemoryPolicyConfig,
        ProcessMemorySnapshot,
    };
    use std::num::NonZeroU64;
    use std::sync::{Arc, Mutex};

    let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(
        NonZeroU64::new(8 * 1024 * 1024).unwrap(),
    ));
    policy.update(ProcessMemorySnapshot {
        capabilities: ProcessMemoryCapabilities {
            resident_memory: true,
            ..Default::default()
        },
        resident_bytes: 0,
        peak_resident_bytes: 0,
        total_page_faults: None,
        minor_page_faults: None,
        major_page_faults: None,
    });
    // Single-CPU governor proves retained output does not hold CPU/I/O slots.
    let (handle, governor) = governed_handle(3, 1, 8 * 1024 * 1024, Some(policy.clone()));

    #[derive(Debug)]
    struct DropWitnessState {
        bytes: usize,
        items: Vec<String>,
        governor: hawdb_qos::RuntimeGovernor,
        observed_on_drop: Arc<Mutex<Option<u64>>>,
    }
    impl GraphReadFoldState for DropWitnessState {
        fn retained_bytes(&self) -> Option<usize> {
            Some(self.bytes)
        }
    }
    impl Drop for DropWitnessState {
        fn drop(&mut self) {
            *self.observed_on_drop.lock().unwrap() =
                Some(self.governor.snapshot().admitted_memory_bytes);
        }
    }

    let params = BTreeMap::new();
    let query = request("MATCH (m:Memory) RETURN m.source AS source", &params);

    // Part A: Direct drop of GraphReadFoldAdmittedOutput drops state BEFORE lease.
    let observed_direct = Arc::new(Mutex::new(None));
    let admitted = handle
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            DropWitnessState {
                bytes: 0,
                items: Vec::new(),
                governor: governor.clone(),
                observed_on_drop: Arc::clone(&observed_direct),
            },
            |state, row, lease| {
                let source = row.get("source").and_then(|v| v.as_str()).unwrap();
                lease.reserve(1024)?;
                state.bytes += 1024;
                state.items.push(source.to_owned());
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(admitted.state().items.len(), 3);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 3072);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 3072);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    assert_eq!(governor.snapshot().active_foreground_io_slots, 0);

    // Another fold can run immediately on the 1-CPU governor while `admitted` is held.
    let concurrent = handle
        .fold_graph_query_context(query, &RuntimeTaskContext::default(), 0usize, |n, _| {
            *n += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(concurrent.state, 3);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 3072);

    drop(admitted);
    assert_eq!(
        *observed_direct.lock().unwrap(),
        Some(3072),
        "state must be dropped while admission lease is still live"
    );
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 0);

    // Part B: Serialization via map_state retains & adjusts live admission through response lifetime.
    let observed_map = Arc::new(Mutex::new(None));
    let admitted = handle
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            DropWitnessState {
                bytes: 0,
                items: Vec::new(),
                governor: governor.clone(),
                observed_on_drop: Arc::clone(&observed_map),
            },
            |state, row, lease| {
                let source = row.get("source").and_then(|v| v.as_str()).unwrap();
                lease.reserve(1024)?;
                state.bytes += 1024;
                state.items.push(source.to_owned());
                Ok(())
            },
        )
        .unwrap();
    let serialized = admitted
        .map_state(|state, lease| {
            // Preflight serialization buffer while aggregate is still live.
            lease.reserve(2048)?;
            assert_eq!(governor.snapshot().admitted_memory_bytes, 5120);
            assert_eq!(policy.snapshot().unobserved_reserved_bytes, 5120);
            let payload = state.items.join(",");
            drop(state);
            // Shrink admission down to retained serialized payload bytes.
            let retained = payload.len().max(1);
            lease.shrink_to(retained);
            Ok(payload)
        })
        .unwrap();
    assert_eq!(
        *observed_map.lock().unwrap(),
        Some(5120),
        "aggregate state must drop before serialization lease shrinks"
    );
    let expected_payload_bytes = serialized.state().len() as u64;
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        expected_payload_bytes
    );
    assert_eq!(
        policy.snapshot().unobserved_reserved_bytes,
        expected_payload_bytes
    );

    // Explicit destructuring via into_parts keeps lease alive until dropped.
    let (output, mut lease) = serialized.into_parts();
    assert_eq!(output.state.split(',').count(), 3);
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        expected_payload_bytes
    );
    drop(output);
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        expected_payload_bytes
    );
    lease.release_all();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 0);
    drop(lease);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn graph_fold_admitted_cancellation_deadline_errors_and_reconciliation_never_leak() {
    let (handle, governor) = governed_handle(3, 4, 8 * 1024 * 1024, None);
    let params = BTreeMap::new();
    let query = request("MATCH (m:Memory) RETURN m.source AS source", &params);

    // Work-unit exhaustion after reserving state bytes releases cleanly.
    let mut work_query = query;
    work_query.limits.work_units = NonZeroUsize::new(1).unwrap();
    let error = handle
        .fold_graph_query_admitted_context(
            work_query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                lease.reserve(1024)?;
                agg.simulated_bytes += 1024;
                Ok(())
            },
        )
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::ResourceBudgetExceeded(ref e) if e.resource == ResourceBudgetKind::WorkUnits),
        "{error}"
    );
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Cancellation and deadline after reserving state bytes release cleanly.
    for deadline in [false, true] {
        let token = RuntimeCancellationToken::new();
        let task = RuntimeTaskContext::new(
            token.clone(),
            deadline.then(|| Instant::now() + Duration::from_millis(20)),
        );
        let error = handle
            .fold_graph_query_admitted_context(
                query,
                &task,
                AccountedAggregate::default(),
                |agg, _, lease| {
                    lease.reserve(2048)?;
                    agg.simulated_bytes += 2048;
                    if deadline {
                        std::thread::sleep(Duration::from_millis(25));
                    } else {
                        token.cancel();
                    }
                    Ok(())
                },
            )
            .unwrap_err();
        assert!(
            matches!(
                error,
                HawDBError::RuntimeTaskStopped(reason)
                    if reason
                        == if deadline {
                            RuntimeCancellationReason::DeadlineExceeded
                        } else {
                            RuntimeCancellationReason::Cancelled
                        }
            ),
            "{error}"
        );
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }

    // Callback error after reserving releases cleanly.
    let error = handle
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                lease.reserve(4096)?;
                agg.simulated_bytes += 4096;
                Err(HawDBError::Execution("decoder failed".into()))
            },
        )
        .unwrap_err();
    assert!(error.to_string().contains("decoder failed"));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Post-fold map_state error releases all admitted bytes cleanly.
    let admitted = handle
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                lease.reserve(1024)?;
                agg.simulated_bytes += 1024;
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 3072);
    let err = admitted
        .map_state::<String>(|_, lease| {
            lease.reserve(2048)?;
            assert_eq!(governor.snapshot().admitted_memory_bytes, 5120);
            Err(HawDBError::Execution("serialization failed".into()))
        })
        .unwrap_err();
    assert!(err.to_string().contains("serialization failed"));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Post-callback reconciliation closes any under-reservation or premature release loophole.
    let reconciled = handle
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                agg.simulated_bytes += 700;
                // Deliberately try to drop reservation while keeping state allocated.
                lease.release_all();
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(reconciled.memory_lease().reserved_bytes(), 2100);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 2100);
    drop(reconciled);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Zero-row query still admits initial state bytes and releases them on drop.
    let empty_query = request(
        "MATCH (m:Memory) WHERE m.rank < 0 RETURN m.source AS source",
        &params,
    );
    let empty_output = handle
        .fold_graph_query_admitted_context(
            empty_query,
            &RuntimeTaskContext::default(),
            AccountedAggregate {
                simulated_bytes: 512,
                rows: 0,
            },
            |_, _, _| panic!("zero-row query must not invoke callback"),
        )
        .unwrap();
    assert_eq!(empty_output.memory_lease().reserved_bytes(), 512);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 512);
    drop(empty_output);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Batch-bytes refusal after reserving on an earlier row leaks zero bytes.
    let mut wide_db = database(2);
    wide_db
        .query("CREATE (:Memory {rank:10, source:'a very long variable width source payload'})")
        .unwrap();
    let (wide_handle, wide_governor) = {
        use hawdb_qos::{
            IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
            RuntimeResourceBudget, RuntimeResourceSnapshot,
        };
        let gov = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(8 * 1024 * 1024),
                result_budget_bytes: 1024 * 1024,
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(8 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(8, 2),
        );
        let h = EmbeddedStoreHandle::new(EmbeddedStore::new(
            EmbeddedGraph::from_database_with_runtime_governor(
                wide_db,
                GraphMode::WritableCutover,
                gov.clone(),
            ),
            None,
        ))
        .unwrap();
        (h, gov)
    };
    let mut small_batch = query;
    small_batch.limits.batch_bytes = NonZeroUsize::new(24).unwrap();
    let err = wide_handle
        .fold_graph_query_admitted_context(
            small_batch,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                lease.reserve(1024)?;
                agg.simulated_bytes += 1024;
                Ok(())
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, HawDBError::ReadBudgetExceeded(ref e) if e.resource == crate::ReadBudgetResource::PayloadBytes)
            || matches!(err, HawDBError::ResourceBudgetExceeded(ref e) if e.resource == ResourceBudgetKind::MemoryBytes),
        "{err}"
    );
    assert_eq!(wide_governor.snapshot().admitted_memory_bytes, 0);

    // Terminal storage failure on the final row discards admitted state and leaks zero bytes.
    let mut poisoned_db = database(3);
    let poisoned_governor = {
        use hawdb_qos::{
            IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
            RuntimeResourceBudget, RuntimeResourceSnapshot,
        };
        let gov = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(8 * 1024 * 1024),
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(8 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        poisoned_db.set_runtime_governor(gov.clone());
        gov
    };
    let mut poisoned_read = poisoned_db.begin_read_transaction().unwrap();
    let mut visited = 0usize;
    let err = poisoned_read
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                lease.reserve(1024)?;
                agg.simulated_bytes += 1024;
                visited += 1;
                if visited == 3 {
                    poisoned_db
                        .runtime
                        .get()
                        .unwrap()
                        .store
                        .poison_on_storage_error::<()>(&Err(HawDBError::StorageIntegrity(
                            "injected terminal storage failure".into(),
                        )));
                }
                Ok(())
            },
        )
        .unwrap_err();
    assert_eq!(visited, 3);
    assert_eq!(
        err,
        poisoned_db
            .runtime
            .get()
            .unwrap()
            .store
            .ensure_usable()
            .unwrap_err()
    );
    assert_eq!(poisoned_governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn graph_fold_admitted_direct_read_transaction_governed_and_ungoverned() {
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot,
    };

    let params = BTreeMap::new();
    let mut query = request("MATCH (m:Memory) RETURN m.rank AS rank", &params);
    query.limits.state_bytes = NonZeroUsize::new(2048).unwrap();

    // Ungoverned DatabaseReadTransaction enforces state_bytes preflight before allocation.
    let db = database(3);
    let mut read = db.begin_read_transaction().unwrap();
    let mut allocations = 0usize;
    let err = read
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                lease.reserve(1500)?;
                allocations += 1;
                agg.simulated_bytes += 1500;
                Ok(())
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        HawDBError::ResourceBudgetExceeded(ref e)
            if e.budget_option == hawdb_core::ResourceBudgetOption::GraphReadFoldLimitsStateBytes
    ));
    assert_eq!(allocations, 1);

    let ungoverned = read
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                lease.reserve(512)?;
                agg.simulated_bytes += 512;
                agg.rows += 1;
                Ok(())
            },
        )
        .unwrap();
    assert!(!ungoverned.memory_lease().is_runtime_governed());
    assert_eq!(ungoverned.memory_lease().reserved_bytes(), 1536);
    assert_eq!(ungoverned.state().rows, 3);
    drop(ungoverned);
    drop(read);

    // Governed DatabaseReadTransaction charges Database's runtime governor and
    // keeps the charge alive even after the read transaction itself is dropped.
    let mut db = database(3);
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(8 * 1024 * 1024),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(8 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
    );
    db.set_runtime_governor(governor.clone());
    let mut read = db.begin_read_transaction().unwrap();
    let governed = read
        .fold_graph_query_admitted_context(
            query,
            &RuntimeTaskContext::default(),
            AccountedAggregate::default(),
            |agg, _, lease| {
                lease.reserve(512)?;
                agg.simulated_bytes += 512;
                agg.rows += 1;
                Ok(())
            },
        )
        .unwrap();
    assert!(governed.memory_lease().is_runtime_governed());
    assert_eq!(governor.snapshot().admitted_memory_bytes, 1536);
    drop(read);
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        1536,
        "retained host aggregate stays admitted after read transaction drops"
    );
    drop(governed);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

fn checked_debug_map_upper_bound(counts: &BTreeMap<String, usize>) -> Result<usize> {
    let mut max_bytes = 2usize; // "{}"
    for key in counts.keys() {
        let escaped_key = key
            .len()
            .checked_mul(6)
            .ok_or_else(|| HawDBError::Execution("serialized output size overflow".into()))?;
        max_bytes = max_bytes
            .checked_add(escaped_key)
            .and_then(|n| n.checked_add(32))
            .ok_or_else(|| HawDBError::Execution("serialized output size overflow".into()))?;
    }
    Ok(max_bytes)
}

#[test]
fn graph_fold_admitted_serialization_refuses_long_escaped_keys_before_buffer_growth() {
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot,
    };
    use std::fmt::Write as _;

    // Construct a long key rich in control chars, quotes, backslashes, and
    // multi-byte UTF-8 whose `Debug` representation expands substantially.
    let long_escaped_key = "\x01\"\\\u{0007}\u{2603}long-source-key-".repeat(200);
    let mut db = Database::new();
    db.query_with_params(
        "CREATE (:Memory {source: $source})",
        &BTreeMap::from([("source".into(), Value::String(long_escaped_key.clone()))]),
    )
    .unwrap();

    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(8 * 1024 * 1024),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(8 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
    );
    db.set_runtime_governor(governor.clone());

    let params = BTreeMap::new();
    let fold_limits = |state_bytes: usize| GraphReadFoldLimits {
        batch_rows: NonZeroUsize::new(16).unwrap(),
        batch_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
        memory_bytes: NonZeroUsize::new(4 * 1024 * 1024 + state_bytes).unwrap(),
        state_bytes: NonZeroUsize::new(state_bytes).unwrap(),
        work_units: NonZeroUsize::new(20_000_000).unwrap(),
    };

    // Case 1: tight state_bytes admits the folded map entry but refuses the
    // checked serialization bound *before* the output String allocates anything.
    let map_entry_charge = long_escaped_key.len() + 64;
    let tight_state_bytes = map_entry_charge + 1024;
    let mut read = db.begin_read_transaction().unwrap();
    let admitted = read
        .fold_graph_query_admitted_context(
            GraphReadFoldRequest {
                cypher: "MATCH (m:Memory) RETURN m.source AS source",
                parameters: &params,
                limits: fold_limits(tight_state_bytes),
            },
            &RuntimeTaskContext::default(),
            BTreeMap::<String, usize>::new(),
            |counts, row, lease| {
                if let Some(source) = row.get("source").and_then(|v| v.as_str())
                    && !counts.contains_key(source)
                {
                    lease.reserve(source.len() + 64)?;
                    counts.insert(source.to_owned(), 1);
                }
                Ok(())
            },
        )
        .unwrap();
    drop(read);

    let mut buffer_capacity_on_failure = 0usize;
    let err = admitted
        .map_state(|counts, lease| {
            let max_bytes = checked_debug_map_upper_bound(&counts)?;
            let mut json = String::new();
            let reserve_result = lease.reserve(max_bytes);
            buffer_capacity_on_failure = json.capacity();
            reserve_result?;
            json.try_reserve_exact(max_bytes).map_err(|e| {
                HawDBError::Execution(format!("serialized buffer reserve failed: {e}"))
            })?;
            write!(&mut json, "{counts:?}").expect("writing to String cannot fail");
            drop(counts);
            lease.shrink_to(json.capacity());
            Ok(json)
        })
        .unwrap_err();
    assert!(
        matches!(
            err,
            HawDBError::ResourceBudgetExceeded(ref e)
                if e.budget_option == hawdb_core::ResourceBudgetOption::GraphReadFoldLimitsStateBytes
        ),
        "expected state_bytes refusal, got {err}"
    );
    assert_eq!(
        buffer_capacity_on_failure, 0,
        "refusal must happen before the serialization buffer allocates or grows"
    );
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Case 2: sufficient budget admits the exact conservative upper bound up front
    // and formats without reallocating the String buffer.
    let mut read = db.begin_read_transaction().unwrap();
    let admitted = read
        .fold_graph_query_admitted_context(
            GraphReadFoldRequest {
                cypher: "MATCH (m:Memory) RETURN m.source AS source",
                parameters: &params,
                limits: fold_limits(256 * 1024),
            },
            &RuntimeTaskContext::default(),
            BTreeMap::<String, usize>::new(),
            |counts, row, lease| {
                if let Some(source) = row.get("source").and_then(|v| v.as_str())
                    && !counts.contains_key(source)
                {
                    lease.reserve(source.len() + 64)?;
                    counts.insert(source.to_owned(), 1);
                }
                Ok(())
            },
        )
        .unwrap();
    drop(read);

    let mut preallocated_cap = 0usize;
    let serialized = admitted
        .map_state(|counts, lease| {
            let max_bytes = checked_debug_map_upper_bound(&counts)?;
            let mut json = String::new();
            lease.reserve(max_bytes)?;
            json.try_reserve_exact(max_bytes).map_err(|e| {
                HawDBError::Execution(format!("serialized buffer reserve failed: {e}"))
            })?;
            preallocated_cap = json.capacity();
            write!(&mut json, "{counts:?}").expect("writing to String cannot fail");
            assert_eq!(
                json.capacity(),
                preallocated_cap,
                "formatting must fit within the pre-admitted buffer without reallocation"
            );
            assert!(json.len() <= max_bytes);
            drop(counts);
            lease.shrink_to(json.capacity());
            Ok(json)
        })
        .unwrap();
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        serialized.state().capacity() as u64
    );
    drop(serialized);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}
