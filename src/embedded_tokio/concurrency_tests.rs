// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::api::AutocommitMutationPhase;
use crate::{Database, OwnedSqlQueryRequest};
use hawdb_qos::{RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

struct Fixture {
    engine: HawDBTokioEmbedded,
    path: std::path::PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "hawdb-tokio-writers-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let resources = RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(8).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(4 << 30), None, None, None),
        );
        let engine = HawDBTokioEmbedded::open_owned(
            HawDBEmbeddedOpenOptions::new(&path).with_resource_snapshot(resources),
        )
        .unwrap();
        engine.with_embedded_mut(|embedded| {
            let database = embedded.database_mut();
            database
                .query("CREATE (:Counter {id: 1, counter: 10})")
                .unwrap();
            database
                .query("CREATE (:Counter {id: 2, counter: 20})")
                .unwrap();
            database
                .query("CREATE CONSTRAINT ON :Counter(id) ASSERT UNIQUE")
                .unwrap();
            database.query("CREATE INDEX ON :Counter(id)").unwrap();
            database
                .query_sql("CREATE TABLE counters (id BIGINT PRIMARY KEY, counter BIGINT NOT NULL)")
                .unwrap();
            database
                .query_sql("INSERT INTO counters (id, counter) VALUES (1, 10), (2, 20)")
                .unwrap();
        });
        Self { engine, path }
    }

    fn close(self) {
        let snapshot = self.engine.runtime_snapshot();
        assert_eq!(snapshot.admitted_memory_bytes, 0);
        assert_eq!(snapshot.active_cpu_slots, 0);
        assert_eq!(snapshot.active_blocking_tasks, 0);
        drop(self.engine);
        std::fs::remove_dir_all(self.path).unwrap();
    }
}

fn write(
    engine: &HawDBTokioEmbedded,
    sql: bool,
    id: i64,
    value: i64,
) -> Result<QueryOutput, HawDBTokioEmbeddedError> {
    engine.runtime().block_on(async {
        if sql {
            engine.query_sql_request(OwnedSqlQueryRequest::new("UPDATE counters SET counter = $2 WHERE id = $1")
                .with_params(vec![Value::Int(id), Value::Int(value)])).await
        } else {
            engine.query_request(OwnedQueryRequest::new("MATCH (n:Counter) WHERE n.id = $id SET n.counter = $value RETURN count(n) AS total")
                .with_params(BTreeMap::from([("id".into(), Value::Int(id)), ("value".into(), Value::Int(value))]))).await
        }
    }).unwrap()
}

fn read(engine: &HawDBTokioEmbedded, sql: bool, id: i64) -> Value {
    let output = engine
        .runtime()
        .block_on(async {
            if sql {
                engine
                    .query_sql_request(
                        OwnedSqlQueryRequest::new("SELECT counter FROM counters WHERE id = $1")
                            .with_params(vec![Value::Int(id)]),
                    )
                    .await
            } else {
                engine
                    .query_request(
                        OwnedQueryRequest::new(
                            "MATCH (n:Counter) WHERE n.id = $id RETURN n.counter AS counter",
                        )
                        .with_params(BTreeMap::from([("id".into(), Value::Int(id))])),
                    )
                    .await
            }
        })
        .unwrap()
        .unwrap();
    output.rows[0]["counter"].clone()
}

fn elastic_read_policy(
    engine: &HawDBTokioEmbedded,
) -> (
    crate::experimental::ElasticMemoryPool,
    crate::experimental::ElasticQueryOptions,
) {
    use crate::experimental::{ElasticMemoryPool, ElasticQueryOptions};
    let n = |bytes| std::num::NonZeroU64::new(bytes).unwrap();
    let pool = ElasticMemoryPool::new_governed(
        engine.runtime().governor().clone(),
        n(8 << 20),
        n(4096),
        NonZeroUsize::new(4).unwrap(),
    )
    .unwrap();
    let options = ElasticQueryOptions::new(n(4096), n(4 << 20), Duration::from_secs(5)).unwrap();
    (pool, options)
}

#[test]
fn elastic_prepared_batch_reads_keep_private_limits_and_generations() {
    use crate::experimental::query_elastic_tokio;
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    let (pool, options) = elastic_read_policy(engine);
    // A borrowed generation must not retain query-local limits or memory
    // controllers. Old results keep their values after a new publication.
    let scan = "MATCH (n:Counter) WHERE n.counter > 0 RETURN n.counter AS counter";
    assert!(engine
        .embedded
        .view()
        .unwrap()
        .prepare(crate::QueryRequest::new(scan))
        .unwrap()
        .uses_borrowed_read());
    for limits in [
        QueryStreamOptions {
            max_rows: Some(1),
            max_payload_bytes: None,
        },
        QueryStreamOptions {
            max_rows: None,
            max_payload_bytes: Some(1),
        },
    ] {
        let rejected = engine
            .runtime()
            .block_on(query_elastic_tokio(
                engine,
                OwnedQueryRequest::new(scan).with_output_limits(limits),
                &pool,
                options,
            ))
            .unwrap();
        let expected = if limits.max_rows.is_some() {
            crate::ReadBudgetResource::Rows
        } else {
            crate::ReadBudgetResource::PayloadBytes
        };
        assert!(matches!(
            rejected,
            Err(crate::experimental::ElasticTokioQueryError::Task(
                TokioTaskError::Operation(crate::experimental::ElasticQueryError::Query(
                    HawDBError::ReadBudgetExceeded(cause)
                ))
            )) if cause.resource == expected && cause.limit == 1
        ));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }
    let run = || {
        engine
            .runtime()
            .block_on(query_elastic_tokio(
                engine,
                OwnedQueryRequest::new(scan),
                &pool,
                options,
            ))
            .unwrap()
            .unwrap()
    };
    let old = run();
    write(engine, false, 1, 30).unwrap();
    let new = run();
    for (result, expected) in [(&old, [10, 20]), (&new, [20, 30])] {
        assert_eq!(result.output.rows.len(), 2);
        for value in expected {
            assert!(result
                .output
                .rows
                .iter()
                .any(|row| row["counter"] == Value::Int(value)));
        }
    }
    drop(new);
    assert!(pool.snapshot().granted_bytes > 0);
    drop(old);
    assert_eq!(pool.snapshot().granted_bytes, 0);
    fixture.close();
}

#[test]
fn elastic_prepared_reads_keep_scheduler_and_retained_result_ownership() {
    use crate::experimental::{
        query_elastic_tokio, query_elastic_tokio_observed, ElasticQueryObservation,
        ElasticQueryOutcome, ElasticQueryPhase,
    };
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    let (pool, options) = elastic_read_policy(engine);
    let before = engine.runtime().query_scheduling_snapshot();
    let observation = ElasticQueryObservation::default();
    let output = engine
        .runtime()
        .block_on(query_elastic_tokio_observed(
            engine,
            OwnedQueryRequest::new("MATCH (n:Counter) WHERE id(n) = 0 RETURN n.counter AS counter"),
            &pool,
            options,
            &observation,
        ))
        .unwrap()
        .unwrap();
    let report = observation.report();
    assert_eq!(report.phase, ElasticQueryPhase::Finished);
    assert_eq!(report.outcome, Some(ElasticQueryOutcome::Succeeded));
    assert!(!report.caller_abandoned);
    assert!(report.execution.is_some());
    assert!(report.memory.unwrap().retained_charge_bytes > 0);
    assert_eq!(output.output.rows[0]["counter"], Value::Int(10));
    assert_eq!(
        engine.runtime().query_scheduling_snapshot().high,
        before.high + 1
    );
    let snapshot = engine.runtime_snapshot();
    assert_eq!(snapshot.active_cpu_slots, 0);
    assert_eq!(snapshot.active_blocking_tasks, 0);
    assert!(pool.snapshot().granted_bytes > 0);
    assert_eq!(
        snapshot.admitted_memory_bytes,
        pool.snapshot().granted_bytes
    );
    drop(output);
    assert_eq!(pool.snapshot().granted_bytes, 0);
    let released = observation.report();
    assert_eq!(released.elapsed, report.elapsed);
    assert_eq!(released.outcome, report.outcome);
    assert_eq!(released.memory.unwrap().retained_charge_bytes, 0);
    let error = engine
        .runtime()
        .block_on(query_elastic_tokio(
            engine,
            OwnedQueryRequest::new("CREATE (:Counter {id: 3, counter: 30})"),
            &pool,
            options,
        ))
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error,
        crate::experimental::ElasticTokioQueryError::Query(
            crate::experimental::ElasticQueryError::UnsupportedStatement
        )
    ));
    let count = engine
        .runtime()
        .block_on(engine.query(
            "MATCH (n:Counter) RETURN count(n) AS total",
            RuntimeTaskContext::default(),
        ))
        .unwrap()
        .unwrap();
    assert_eq!(count.rows[0]["total"], Value::Int(2));
    drop(count);
    fixture.close();
}

#[test]
fn elastic_prepared_queue_waits_before_taking_cpu_or_governor_memory() {
    use crate::experimental::{
        query_elastic_tokio_observed, ElasticMemoryPool, ElasticQueryObservation,
        ElasticQueryOptions, ElasticQueryPhase,
    };
    use std::future::Future;
    use std::task::Poll;
    let mut fixture = Fixture::new();
    // Keep fixture initialization independent of the scheduling threshold.
    let mut limits = fixture.engine.runtime_snapshot().limits;
    limits.memory_capacity_bytes = 4 << 20;
    limits.foreground_task_limit = NonZeroUsize::new(4).unwrap();
    fixture.engine.elastic_planning =
        hawdb_runtime_tokio::ElasticPlanningGate::for_governor(&limits);
    let engine = &fixture.engine;
    let n = |bytes| std::num::NonZeroU64::new(bytes).unwrap();
    let pool = ElasticMemoryPool::new_governed(
        engine.runtime().governor().clone(),
        n(8 << 20),
        n(4096),
        NonZeroUsize::new(4).unwrap(),
    )
    .unwrap();
    let options = ElasticQueryOptions::new(n(4096), n(4 << 20), Duration::from_secs(5)).unwrap();
    engine
        .runtime()
        .block_on(async {
            enum Action {
                DropPreparing,
                DropQueued,
                CompleteDirect,
                CompleteRebuilt,
            }
            for action in [
                Action::DropPreparing,
                Action::DropQueued,
                Action::CompleteDirect,
                Action::CompleteRebuilt,
            ] {
                let before = engine.runtime_snapshot();
                let held = engine
                    .clone()
                    .elastic_planning
                    .acquire(u64::MAX, &RuntimeTaskContext::default(), Duration::ZERO)
                    .await
                    .unwrap()
                    .0;
                let observation = ElasticQueryObservation::default();
                let mut pending = Box::pin(query_elastic_tokio_observed(
                    engine,
                    OwnedQueryRequest::new("MATCH (n:Counter) RETURN n.id AS id ORDER BY id"),
                    &pool,
                    options,
                    &observation,
                ));
                std::future::poll_fn(|cx| {
                    assert!(pending.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                assert_eq!(observation.report().phase, ElasticQueryPhase::Preparing);
                let queued = engine.runtime_snapshot();
                assert_eq!(queued.admissions, before.admissions);
                assert_eq!(queued.active_cpu_slots, 0);
                assert_eq!(queued.admitted_memory_bytes, before.admitted_memory_bytes);
                assert_eq!(pool.snapshot().pending_queries, 0);
                assert_eq!(pool.snapshot().granted_bytes, 0);
                if matches!(action, Action::DropPreparing) {
                    drop(pending);
                    assert!(observation.report().caller_abandoned);
                    continue;
                }
                if matches!(action, Action::CompleteDirect) {
                    drop(held);
                } else {
                    let bytes = n(8 << 20);
                    let other = pool
                        .request(
                            crate::experimental::ElasticMemoryPolicy::new(bytes, bytes, bytes)
                                .unwrap(),
                        )
                        .unwrap()
                        .try_admit()
                        .unwrap()
                        .unwrap();
                    drop(held);
                    std::future::poll_fn(|cx| {
                        assert!(pending.as_mut().poll(cx).is_pending());
                        if pool.snapshot().pending_queries == 1 {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                    // The pending query released its plan and CPU but still needs
                    // a slot to rebuild. The only byte charge is the other owner.
                    let blocked = engine.runtime_snapshot();
                    assert_eq!(blocked.admitted_memory_bytes, bytes.get());
                    assert_eq!(blocked.active_cpu_slots, 0);
                    assert!(matches!(
                        engine
                            .elastic_planning
                            .acquire(u64::MAX, &RuntimeTaskContext::default(), Duration::ZERO)
                            .await,
                        Err(crate::experimental::ElasticMemoryError::TimedOut)
                    ));
                    if matches!(action, Action::DropQueued) {
                        drop(pending);
                        assert!(observation.report().caller_abandoned);
                        assert_eq!(pool.snapshot().pending_queries, 0);
                        drop(other);
                        assert_eq!(pool.snapshot().granted_bytes, 0);
                        // The next iteration immediately needs the entire gate.
                        continue;
                    }
                    drop(other);
                }
                let result = pending.await.unwrap();
                assert_eq!(
                    result
                        .output
                        .rows
                        .iter()
                        .map(|row| row["id"].clone())
                        .collect::<Vec<_>>(),
                    vec![Value::Int(1), Value::Int(2)]
                );
                let _all = engine
                    .elastic_planning
                    .acquire(u64::MAX, &RuntimeTaskContext::default(), Duration::ZERO)
                    .await
                    .unwrap();
                drop(result);
                assert_eq!(pool.snapshot().granted_bytes, 0);
            }
        })
        .unwrap();
    fixture.close();
}

#[test]
fn elastic_prepared_wait_releases_plans_and_rebuilds_after_capacity_returns() {
    use crate::experimental::{
        query_elastic_tokio_observed, ElasticMemoryPolicy, ElasticMemoryPool,
        ElasticQueryObservation, ElasticQueryOptions, ElasticQueryOutcome, ElasticQueryPhase,
    };
    use std::future::Future;
    use std::task::Poll;
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    let n = |bytes| std::num::NonZeroU64::new(bytes).unwrap();
    let pool = ElasticMemoryPool::new_governed(
        engine.runtime().governor().clone(),
        n(8 << 20),
        n(4096),
        NonZeroUsize::new(4).unwrap(),
    )
    .unwrap();
    let options = ElasticQueryOptions::new(n(4096), n(4 << 20), Duration::from_secs(5)).unwrap();
    let cypher = "MATCH (n:Counter) RETURN n.id AS id ORDER BY id";
    let planning_bytes =
        crate::api::runtime_planning_request(cypher.len(), RuntimeWorkPriority::Foreground)
            .memory_bytes;
    engine
        .runtime()
        .block_on(async {
            for action in ["drop", "cancel", "release", "refuse", "advance"] {
                let full_pool = 8 << 20;
                let competing_floor = if action == "release" {
                    full_pool - 4096
                } else {
                    full_pool
                };
                let other = pool
                    .request(
                        ElasticMemoryPolicy::new(n(competing_floor), n(full_pool), n(full_pool))
                            .unwrap(),
                    )
                    .unwrap()
                    .try_admit()
                    .unwrap()
                    .unwrap();
                let context = RuntimeTaskContext::default();
                let options = if action == "refuse" {
                    ElasticQueryOptions::new(n(4096), n(64 << 10), Duration::from_secs(5)).unwrap()
                } else {
                    options
                };
                let observation = ElasticQueryObservation::default();
                let mut pending = Box::pin(query_elastic_tokio_observed(
                    engine,
                    OwnedQueryRequest::new(cypher).with_task_context(context.clone()),
                    &pool,
                    options,
                    &observation,
                ));
                std::future::poll_fn(|cx| {
                    assert!(pending.as_mut().poll(cx).is_pending());
                    if pool.snapshot().pending_queries == 1 {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
                // Only the competing grant may remain: neither preparation nor
                // a CPU permit belongs to the queued query.
                assert_eq!(engine.runtime_snapshot().admitted_memory_bytes, 8 << 20);
                assert_eq!(engine.runtime_snapshot().active_cpu_slots, 0);
                let queued = observation.report();
                assert_eq!(queued.phase, ElasticQueryPhase::Queued);
                let queued_floor = queued.memory.unwrap().protected_floor_bytes;
                match action {
                    "drop" => {
                        drop(pending);
                        let report = observation.report();
                        assert!(report.caller_abandoned);
                        assert_eq!(report.phase, ElasticQueryPhase::Finished);
                        assert_eq!(report.outcome, Some(ElasticQueryOutcome::Abandoned));
                    }
                    "cancel" => {
                        context.cancellation().cancel();
                        assert!(matches!(
                            pending.await,
                            Err(crate::experimental::ElasticTokioQueryError::Query(
                                crate::experimental::ElasticQueryError::Memory(
                                    crate::experimental::ElasticMemoryError::Stopped(_)
                                )
                            ))
                        ));
                        let report = observation.report();
                        assert_eq!(report.phase, ElasticQueryPhase::Finished);
                        assert_eq!(
                            report.outcome,
                            Some(ElasticQueryOutcome::Stopped(
                                context.checkpoint().unwrap_err()
                            ))
                        );
                        assert!(!report.caller_abandoned);
                    }
                    "release" | "refuse" | "advance" => {
                        if action == "release" {
                            // The execution floor alone fits after the refund.
                            // Preparation must remain queued with no CPU slot.
                            assert_eq!(other.reclaim_to_floor(), 4096);
                            std::future::poll_fn(|cx| {
                                assert!(pending.as_mut().poll(cx).is_pending());
                                Poll::Ready(())
                            })
                            .await;
                            assert_eq!(pool.snapshot().pending_queries, 1);
                            assert_eq!(engine.runtime_snapshot().active_cpu_slots, 0);
                        }
                        if action == "advance" {
                            for statement in [
                                "CREATE (:Counter {id: 3, counter: 30})",
                                "CREATE INDEX ON :Counter(counter)",
                            ] {
                                engine
                                    .query(statement, RuntimeTaskContext::default())
                                    .await
                                    .unwrap();
                            }
                            assert_eq!(pool.snapshot().pending_queries, 1);
                        }
                        drop(other);
                        let outcome = pending.await;
                        if action == "refuse" {
                            assert!(matches!(
                                outcome,
                                Err(crate::experimental::ElasticTokioQueryError::Task(
                                    TokioTaskError::Operation(
                                        crate::experimental::ElasticQueryError::Memory(
                                            crate::experimental::ElasticMemoryError::HardLimit
                                        )
                                    )
                                ))
                            ));
                            assert_eq!(
                                observation.report().outcome,
                                Some(ElasticQueryOutcome::Memory(
                                    crate::experimental::ElasticMemoryError::HardLimit
                                ))
                            );
                            assert_eq!(pool.snapshot().granted_bytes, 0);
                            continue;
                        }
                        let output = outcome.unwrap();
                        assert_eq!(
                            queued_floor,
                            output.requirements.startup_bytes().max(1) + planning_bytes
                        );
                        if action == "release" {
                            assert!(output.requirements.startup_bytes() <= 4096);
                        }
                        assert_eq!(
                            output
                                .output
                                .rows
                                .iter()
                                .map(|row| row["id"].clone())
                                .collect::<Vec<_>>(),
                            if action == "advance" {
                                vec![Value::Int(1), Value::Int(2), Value::Int(3)]
                            } else {
                                vec![Value::Int(1), Value::Int(2)]
                            }
                        );
                        // A discarded plan must be re-admitted before rebuilding.
                        assert!(output.memory.peak_bytes >= 1 << 20);
                        drop(output);
                        assert_eq!(pool.snapshot().granted_bytes, 0);
                        continue;
                    }
                    _ => unreachable!(),
                }
                assert_eq!(pool.snapshot().pending_queries, 0);
                drop(other);
                assert_eq!(pool.snapshot().granted_bytes, 0);
            }
        })
        .unwrap();
    fixture.close();
}

#[test]
fn point_read_and_general_queries_enter_distinct_scheduling_levels() {
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    let before = engine.runtime().query_scheduling_snapshot();
    let (point, lowered, scan, sql) = engine
        .runtime()
        .block_on(async {
            let point = engine
                .query(
                    "MATCH (n:Counter) WHERE id(n) = 0 RETURN n.counter AS counter",
                    RuntimeTaskContext::default(),
                )
                .await
                .unwrap();
            let lowered = engine
                .query(
                    "MATCH (n:Counter) WHERE id(n) = 0 RETURN n.counter AS counter",
                    RuntimeTaskContext::default()
                        .with_admission_queue_priority(RuntimeWorkPriority::Background),
                )
                .await
                .unwrap();
            let scan = engine
                .query(
                    "MATCH (n:Counter) RETURN n.counter AS counter ORDER BY counter",
                    RuntimeTaskContext::default(),
                )
                .await
                .unwrap();
            let sql = engine
                .query_sql_request(OwnedSqlQueryRequest::new(
                    "SELECT counter FROM counters ORDER BY counter",
                ))
                .await
                .unwrap();
            (point, lowered, scan, sql)
        })
        .unwrap();
    assert_eq!(point.rows[0]["counter"], Value::Int(10));
    assert_eq!(lowered.rows, point.rows);
    assert_eq!(scan.rows.len(), 2);
    assert_eq!(sql.rows.len(), 2);
    let after = engine.runtime().query_scheduling_snapshot();
    assert_eq!(after.high - before.high, 1);
    assert_eq!(after.normal - before.normal, 3);
    fixture.close();
}

#[test]
fn sql_autocommit_clock_advances_without_a_write_on_tokio_workers() {
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    let query = || {
        engine
            .runtime()
            .block_on(engine.query_sql_request(OwnedSqlQueryRequest::new(
                "SELECT CURRENT_TIMESTAMP AS t, now() AS n",
            )))
            .unwrap()
            .unwrap()
    };
    let first = query();
    assert_eq!(first.rows[0]["t"], first.rows[0]["n"]);
    thread::sleep(Duration::from_millis(20));
    let second = query();
    assert_eq!(second.rows[0]["t"], second.rows[0]["n"]);
    assert_ne!(first.rows[0]["t"], second.rows[0]["t"]);
    fixture.close();
}

#[test]
fn replacement_keeps_tokio_and_inner_admission_on_one_governor() {
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    engine.with_embedded_mut(|embedded| *embedded = HawDBEmbedded::open_in_memory());
    let governor = engine.runtime().governor();
    let permit = governor
        .try_admit(
            RuntimeWorkRequest::new(RuntimeWorkPriority::Foreground, RuntimeWorkKind::Control)
                .with_cpu_slots(governor.snapshot().limits.effective_cpu_slots.get()),
        )
        .unwrap();
    let result = engine.with_embedded_mut(|embedded| {
        embedded.query_sql_request_admitted(crate::SqlQueryRequest::new("SELECT 1"))
    });
    assert!(
        matches!(result, Err(crate::EmbeddedQueryError::Admission(ref error))
        if error.code == hawdb_qos::RuntimeAdmissionCode::CpuSaturated),
        "{result:?}"
    );
    drop(permit);
    engine
        .runtime()
        .block_on(engine.query_sql_request(OwnedSqlQueryRequest::new("SELECT 1")))
        .unwrap()
        .unwrap();
    fixture.close();
}

#[test]
fn ordinary_sql_and_cypher_writers_overlap_with_reads_and_refund_admission() {
    for sql in [false, true] {
        let fixture = Fixture::new();
        let engine = &fixture.engine;
        let concurrent = engine.embedded.concurrent(&engine.concurrent).unwrap();
        let (ready, resume) =
            concurrent.pause_next_autocommit_mutation(AutocommitMutationPhase::BeforeExecution);
        let first_engine = engine.clone();
        let first = thread::spawn(move || write(&first_engine, sql, 1, 99));
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        let other_engine = engine.clone();
        let (done, completed) = mpsc::channel();
        let other = thread::spawn(move || {
            let result = (|| {
                for value in 1..=8 {
                    write(&other_engine, sql, 2, value)?;
                }
                Ok::<_, HawDBTokioEmbeddedError>((
                    read(&other_engine, sql, 1),
                    read(&other_engine, sql, 2),
                ))
            })();
            done.send(result).unwrap();
        });
        let progress = completed.recv_timeout(Duration::from_secs(10));
        resume.send(()).unwrap();
        first.join().unwrap().unwrap();
        other.join().unwrap();
        assert_eq!(
            progress.unwrap().unwrap(),
            (Value::Int(10), Value::Int(8)),
            "sql={sql}"
        );
        assert_eq!(read(engine, sql, 1), Value::Int(99));
        drop(concurrent);
        fixture.close();
    }
}

#[test]
fn new_sql_cypher_and_stream_reads_bypass_the_held_commit_owner() {
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    assert_eq!(read(engine, false, 1), Value::Int(10));
    let concurrent = engine.embedded.concurrent(&engine.concurrent).unwrap();
    let (held, acquired) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let writer = thread::spawn(move || {
        concurrent.with_autocommit_exclusive(|database| {
            database.query_sql("UPDATE counters SET counter = 99 WHERE id = 1")?;
            held.send(()).unwrap();
            resume.recv().unwrap();
            database.query_sql("SELECT counter FROM counters WHERE id = 1")
        })
    });
    acquired.recv_timeout(Duration::from_secs(10)).unwrap();
    let reader = engine.clone();
    let (done, completed) = mpsc::channel();
    let reads = thread::spawn(move || {
        let sql = read(&reader, true, 1);
        let graph = read(&reader, false, 1);
        let rows = reader
            .runtime()
            .block_on(async {
                let mut stream = reader
                    .query_stream(
                        "MATCH (n:Counter) RETURN n.id",
                        RuntimeTaskContext::default(),
                    )
                    .await
                    .unwrap();
                let mut rows = 0;
                while let Some(batch) = stream.next_batch().await.unwrap() {
                    rows += batch.len();
                }
                rows
            })
            .unwrap();
        done.send((sql, graph, rows)).unwrap();
    });
    let progress = completed.recv_timeout(Duration::from_secs(10));
    release.send(()).unwrap();
    writer.join().unwrap().unwrap();
    reads.join().unwrap();
    assert_eq!(progress.unwrap(), (Value::Int(10), Value::Int(10), 2));
    assert_eq!(read(engine, true, 1), Value::Int(99));
    fixture.close();
}

#[test]
fn data_commits_during_scope_wait_reuse_one_cypher_preparation() {
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    let concurrent = engine.embedded.concurrent(&engine.concurrent).unwrap();
    let (ready, resume) =
        concurrent.pause_next_autocommit_mutation(AutocommitMutationPhase::BeforeLocks);
    let writer_engine = engine.clone();
    let writer = thread::spawn(move || {
        writer_engine.runtime().block_on(writer_engine.query(
            "MATCH (n:Counter) WHERE n.id = 1 SET n.counter = n.counter + 1 RETURN n.counter AS counter",
            RuntimeTaskContext::default(),
        )).unwrap()
    });
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    write(engine, false, 1, 40).unwrap();
    let cache = engine.with_embedded(|embedded| embedded.database().plan_cache_stats().unwrap());
    resume.send(()).unwrap();
    assert_eq!(
        writer.join().unwrap().unwrap().rows[0]["counter"],
        Value::Int(41)
    );
    let after = engine.with_embedded(|embedded| embedded.database().plan_cache_stats().unwrap());
    assert_eq!(
        after, cache,
        "execution must consume the admitted preparation"
    );
    drop(concurrent);
    fixture.close();
}

#[test]
fn direct_host_mutation_waits_for_private_writers_and_refreshes_publication() {
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    let concurrent = engine.embedded.concurrent(&engine.concurrent).unwrap();
    let (ready, resume) =
        concurrent.pause_next_autocommit_mutation(AutocommitMutationPhase::BeforeExecution);
    let writer_engine = engine.clone();
    let writer = thread::spawn(move || write(&writer_engine, true, 1, 99));
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    let direct_engine = engine.clone();
    let (started, starting) = mpsc::channel();
    let (done, completed) = mpsc::channel();
    let direct = thread::spawn(move || {
        started.send(()).unwrap();
        direct_engine.with_embedded_mut(|embedded| {
            done.send(
                embedded
                    .database_mut()
                    .query_sql("UPDATE counters SET counter = counter + 1 WHERE id = 1"),
            )
            .unwrap();
        });
    });
    starting.recv_timeout(Duration::from_secs(10)).unwrap();
    let premature = completed.recv_timeout(Duration::from_millis(50));
    resume.send(()).unwrap();
    writer.join().unwrap().unwrap();
    direct.join().unwrap();
    assert!(matches!(premature, Err(mpsc::RecvTimeoutError::Timeout)));
    completed
        .recv_timeout(Duration::from_secs(10))
        .unwrap()
        .unwrap();
    assert_eq!(read(engine, true, 1), Value::Int(100));
    drop(concurrent);
    fixture.close();
}

#[test]
fn source_replacement_after_preparation_rejects_the_old_request() {
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    engine
        .runtime()
        .block_on(async {
            let input = Arc::new(RuntimeQueryInput::new(OwnedQueryRequest::new(
                "CREATE (:Marker {id: 1})",
            )));
            let prepared = engine
                .prepare_query(
                    Arc::clone(&input),
                    RuntimeWorkPriority::Foreground,
                    RuntimeTaskContext::default(),
                )
                .await
                .unwrap();
            let admission = prepared.admission().clone();
            engine.with_embedded_mut(|embedded| *embedded.database_mut() = Database::new());
            let snapshot = engine.runtime_snapshot();
            let request = admission.runtime_work_request_for_snapshot(0, snapshot);
            let result = engine
                .execute_query_with_request_factory(
                    input,
                    prepared,
                    request,
                    move |_| request,
                    RuntimeTaskContext::default(),
                )
                .await;
            assert!(result.unwrap_err().to_string().contains("instance changed"));
            engine
                .query("CREATE (:Marker {id: 2})", RuntimeTaskContext::default())
                .await
                .unwrap();
            let rows = engine
                .query(
                    "MATCH (n:Marker) RETURN n.id AS id",
                    RuntimeTaskContext::default(),
                )
                .await
                .unwrap();
            assert_eq!(rows.rows.len(), 1);
            assert_eq!(rows.rows[0]["id"], Value::Int(2));
        })
        .unwrap();
    fixture.close();
}

#[test]
fn cancelled_sql_staging_releases_owner_and_runtime_capacity() {
    let fixture = Fixture::new();
    let engine = &fixture.engine;
    let concurrent = engine.embedded.concurrent(&engine.concurrent).unwrap();
    let (ready, resume) =
        concurrent.pause_next_autocommit_mutation(AutocommitMutationPhase::Staged);
    let task = RuntimeTaskContext::default();
    let writer_task = task.clone();
    let writer_engine = engine.clone();
    let writer = thread::spawn(move || {
        writer_engine
            .runtime()
            .block_on(
                writer_engine.query_sql_request(
                    OwnedSqlQueryRequest::new("UPDATE counters SET counter = 99 WHERE id = 1")
                        .with_task_context(writer_task),
                ),
            )
            .unwrap()
    });
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    task.cancellation().cancel();
    resume.send(()).unwrap();
    assert!(writer.join().unwrap().is_err());
    assert_eq!(read(engine, true, 1), Value::Int(10));
    write(engine, true, 1, 11).unwrap();
    drop(concurrent);
    fixture.close();
}
