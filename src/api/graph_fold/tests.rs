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
        matches!(error, HawDBError::ResourceBudgetExceeded(ref e) if e.budget_option == "GraphReadFoldLimits.state_bytes"),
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
