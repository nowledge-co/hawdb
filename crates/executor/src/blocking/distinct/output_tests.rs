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

use super::*;
use crate::observer::ExecutionObserver;
use std::cell::RefCell;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

struct Rows(Vec<Binding>);

impl BindingBatchSource<()> for Rows {
    fn execute(
        &mut self,
        _: &(),
        _: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        emit(std::mem::take(&mut self.0))
    }
}

#[derive(Default)]
struct Reports(RefCell<Vec<BlockingOperatorMemoryReport>>);

impl ExecutionObserver for Reports {
    fn record_blocking_memory_report(&self, report: BlockingOperatorMemoryReport) {
        self.0.borrow_mut().push(report);
    }
}

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let path = std::env::temp_dir().join(format!(
                "hawdb-distinct-output-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, AtomicOrdering::Relaxed)
            ));
            match std::fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create distinct fixture: {error}"),
            }
        }
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn binding(value: i64) -> Binding {
    Binding::scalar("value", Value::Int(value))
}

fn memory(directory: &Directory, spilled: bool) -> ExecutionMemoryConfig {
    ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(if spilled { 1024 } else { 4096 }).unwrap(),
        query_memory_bytes: NonZeroUsize::new(8192).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(200).unwrap(),
        batch_rows: NonZeroUsize::new(4).unwrap(),
        min_spill_free_bytes: NonZeroU64::MIN,
        spill_directory: directory.0.clone(),
        ..ExecutionMemoryConfig::default()
    }
}

fn assert_output_payload_is_bounded(spilled: bool) {
    let directory = Directory::new();
    let memory = memory(&directory, spilled);
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let reports = Reports::default();
    let catalog = Catalog::default();
    let expected = (0..4).map(binding).collect::<Vec<_>>();
    let mut source = Rows([expected.clone(), expected.clone()].concat());
    let mut actual = Vec::new();
    stream_distinct_batches(
        &(),
        &mut source,
        BlockingExecutionContext {
            catalog: &catalog,
            memory: &memory,
            memory_ledger: &ledger,
            task_context: None,
            observer: &reports,
            graph: None,
        },
        ExecutionLimit::unlimited(),
        &mut |batch| {
            let bytes = batch.iter().map(binding_memory_bytes).sum::<usize>();
            assert!(
                bytes <= memory.batch_payload_bytes.get(),
                "batch uses {bytes} bytes"
            );
            assert!(batch.len() <= memory.batch_rows.get());
            actual.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(reports.0.borrow()[0].spill_run_count > 0, spilled);
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.used_bytes, 0);
    assert!(snapshot
        .classes
        .iter()
        .any(|class| { class.class == QueryMemoryClass::PipelineBatch && class.peak_bytes > 0 }));
}

#[test]
fn resident_output_obeys_the_transfer_payload_budget() {
    assert_output_payload_is_bounded(false);
}

#[test]
fn spilled_output_obeys_the_transfer_payload_budget() {
    assert_output_payload_is_bounded(true);
}

#[test]
fn output_preserves_mixed_schema_order_and_batches_variable_widths() {
    let expected = vec![
        Binding::scalar("x", Value::Int(3)),
        Binding::scalar("y", Value::Null),
        Binding::scalar("x", Value::String("h".repeat(8))),
        Binding::scalar("x", Value::Int(1)),
        Binding::scalar("y", Value::String("h".repeat(90))),
    ];
    let mut schemas = DistinctSchemaInterner::default();
    for binding in &expected {
        if schemas.find(binding).is_none() {
            schemas.insert(
                binding,
                DistinctSchemaInterner::next_schema_memory_bytes(binding),
            );
        }
    }
    for spilled in [false, true] {
        let directory = Directory::new();
        let memory = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(if spilled { 1024 } else { 8192 }).unwrap(),
            batch_rows: NonZeroUsize::new(3).unwrap(),
            batch_payload_bytes: NonZeroUsize::new(300).unwrap(),
            ..memory(&directory, spilled)
        };
        let catalog = Catalog::default();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let reports = Reports::default();
        let mut source = Rows([expected.clone(), expected.clone()].concat());
        let mut actual = Vec::new();
        stream_distinct_batches(
            &(),
            &mut source,
            BlockingExecutionContext {
                catalog: &catalog,
                memory: &memory,
                memory_ledger: &ledger,
                task_context: None,
                observer: &reports,
                graph: None,
            },
            ExecutionLimit::unlimited(),
            &mut |batch| {
                assert!(batch.len() <= 3);
                assert!(batch.iter().map(binding_memory_bytes).sum::<usize>() <= 300);
                actual.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        let mut expected = expected.clone();
        if spilled {
            expected.sort_by_key(|binding| {
                distinct_binding_key(binding, schemas.find(binding).unwrap())
            });
        }
        assert_eq!(actual, expected);
        assert_eq!(reports.0.borrow()[0].spill_run_count > 0, spilled);
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.used_bytes, 0);
        assert!(snapshot.peak_bytes <= memory.query_memory_bytes.get());
        assert!(snapshot.classes.iter().any(|class| {
            class.class == QueryMemoryClass::PipelineBatch
                && class.peak_bytes > 0
                && class.peak_bytes <= 300
        }));
        assert_runs_released(&directory);
    }
}

#[test]
fn capped_resident_output_releases_discarded_state_before_parent_admission() {
    assert_capped_output_releases_state(false);
}

#[test]
fn capped_spilled_output_releases_discarded_state_before_parent_admission() {
    assert_capped_output_releases_state(true);
}

fn assert_capped_output_releases_state(spilled: bool) {
    for batch_rows in [1, 2, 4] {
        for cap in [0, 1, 2, 4] {
            let directory = Directory::new();
            let memory = ExecutionMemoryConfig {
                batch_rows: NonZeroUsize::new(batch_rows).unwrap(),
                batch_payload_bytes: NonZeroUsize::new(1024).unwrap(),
                ..memory(&directory, spilled)
            };
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let parent = ledger.account(
                QueryMemoryClass::PipelineBatch,
                "parent output",
                memory.query_memory_bytes,
            );
            let catalog = Catalog::default();
            let reports = Reports::default();
            let mut source = Rows((0..4).map(binding).collect());
            let mut count = 0;
            stream_distinct_batches(
                &(),
                &mut source,
                BlockingExecutionContext {
                    catalog: &catalog,
                    memory: &memory,
                    memory_ledger: &ledger,
                    task_context: None,
                    observer: &reports,
                    graph: None,
                },
                ExecutionLimit {
                    output_rows: Some(cap),
                },
                &mut |batch| {
                    count += batch.len();
                    if count == cap {
                        assert_eq!(ledger.snapshot().used_bytes, 0);
                        let reservation = parent.reserve(memory.query_memory_bytes.get() - 1)?;
                        drop(reservation);
                    }
                    Ok(BatchControl::Continue)
                },
            )
            .unwrap();
            assert_eq!(count, cap);
            assert_eq!(ledger.snapshot().used_bytes, 0);
            // Early-stop at LIMIT avoids spilling when fewer than 4 distinct
            // rows fit in the 1024-byte budget (#2341); `cap == 4` still
            // exercises the spilled capped-output cleanup path.
            if spilled && cap == 4 {
                assert!(reports.0.borrow()[0].spill_run_count > 0);
            } else {
                assert_eq!(reports.0.borrow()[0].spill_run_count, 0);
            }
            assert_runs_released(&directory);
        }
    }
}

fn assert_runs_released(directory: &Directory) {
    assert!(std::fs::read_dir(&directory.0).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".spill")
    }));
}

#[test]
fn empty_distinct_does_not_require_output_admission() {
    let directory = Directory::new();
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: NonZeroUsize::MIN,
        ..memory(&directory, false)
    };
    let catalog = Catalog::default();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let reports = Reports::default();
    let mut source = Rows(Vec::new());
    let control = stream_distinct_batches(
        &(),
        &mut source,
        BlockingExecutionContext {
            catalog: &catalog,
            memory: &memory,
            memory_ledger: &ledger,
            task_context: None,
            observer: &reports,
            graph: None,
        },
        ExecutionLimit::unlimited(),
        &mut |_| panic!("empty distinct must not emit"),
    )
    .unwrap();
    assert_eq!(control, BatchControl::Continue);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(ledger.snapshot().peak_bytes, 0);
}

#[test]
fn distinct_output_releases_state_and_runs_on_stop_error_and_cancellation() {
    for spilled in [false, true] {
        for exit in 0..3 {
            let directory = Directory::new();
            let memory = memory(&directory, spilled);
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let catalog = Catalog::default();
            let reports = Reports::default();
            let cancellation = hawdb_core::RuntimeCancellationToken::new();
            let task = RuntimeTaskContext::without_deadline(cancellation.clone());
            let mut source = Rows((0..4).map(binding).collect());
            let mut calls = 0;
            let result = stream_distinct_batches(
                &(),
                &mut source,
                BlockingExecutionContext {
                    catalog: &catalog,
                    memory: &memory,
                    memory_ledger: &ledger,
                    task_context: Some(&task),
                    observer: &reports,
                    graph: None,
                },
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    calls += 1;
                    assert_eq!(batch.len(), 1);
                    match exit {
                        0 => Ok(BatchControl::Stop),
                        1 => Err(HawDBError::Execution("distinct consumer failure".into())),
                        _ => {
                            cancellation.cancel();
                            Ok(BatchControl::Continue)
                        }
                    }
                },
            );
            match exit {
                0 => assert_eq!(result.unwrap(), BatchControl::Stop),
                1 => assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("distinct consumer failure")),
                _ => assert!(result.unwrap_err().to_string().contains("cancelled")),
            }
            assert_eq!(calls, 1);
            assert_eq!(ledger.snapshot().used_bytes, 0);
            assert_eq!(reports.0.borrow()[0].spill_run_count > 0, spilled);
            assert_runs_released(&directory);
        }
    }
}

#[test]
fn distinct_rejects_an_oversized_transfer_row_and_releases_all_state() {
    for spilled in [false, true] {
        let directory = Directory::new();
        let memory = memory(&directory, spilled);
        let catalog = Catalog::default();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let reports = Reports::default();
        let mut source = Rows(
            (0..if spilled { 4 } else { 1 })
                .map(|index| {
                    Binding::scalar(
                        "value",
                        Value::String(format!("{index}{}", "x".repeat(128))),
                    )
                })
                .collect(),
        );
        let error = stream_distinct_batches(
            &(),
            &mut source,
            BlockingExecutionContext {
                catalog: &catalog,
                memory: &memory,
                memory_ledger: &ledger,
                task_context: None,
                observer: &reports,
                graph: None,
            },
            ExecutionLimit::unlimited(),
            &mut |_| panic!("oversized output must not emit"),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("batch_payload_bytes 200"),
            "{error}"
        );
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(reports.0.borrow()[0].spill_run_count > 0, spilled);
        assert_runs_released(&directory);
    }
}

#[test]
fn elastic_distinct_spill_matches_fixed_results_with_competing_memory() {
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let pool = ElasticMemoryPool::new(n(64 * 1024), n(64), NonZeroUsize::new(4).unwrap()).unwrap();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(64), n(64), n(32 * 1024)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let other = pool
        .request(ElasticMemoryPolicy::new(n(32 * 1024), n(32 * 1024), n(32 * 1024)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let task = owner
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    let expected = (0..64).map(binding).collect::<Vec<_>>();
    for context in [None, Some(&task)] {
        let directory = Directory::new();
        let mut memory = memory(&directory, true);
        memory.max_spill_runs = NonZeroUsize::new(512).unwrap();
        memory.query_memory_bytes = NonZeroUsize::new(32 * 1024).unwrap();
        let ledger = QueryMemoryLedger::for_query(&memory, context).unwrap();
        let reports = Reports::default();
        let catalog = Catalog::default();
        let mut source = Rows([expected.clone(), expected.clone()].concat());
        let mut actual = Vec::new();
        stream_distinct_batches(
            &(),
            &mut source,
            BlockingExecutionContext {
                catalog: &catalog,
                memory: &memory,
                memory_ledger: &ledger,
                task_context: context,
                observer: &reports,
                graph: None,
            },
            ExecutionLimit::unlimited(),
            &mut |batch| {
                actual.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        assert_eq!(actual, expected);
        assert!(reports.0.borrow()[0].spill_run_count > 0);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
    }
    drop((owner, other));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn distinct_deduplicates_node_and_relationship_slots_by_identity_in_memory_and_spill() {
    use hawdb_storage_contracts::{NodeId, NodeRecord, RelId, RelRecord};

    let node = |id: u64, tag: &str| {
        let mut binding = Binding::values(BTreeMap::new());
        binding.nodes.insert(
            "n".to_string(),
            NodeRecord {
                id: NodeId(id),
                labels: std::collections::BTreeSet::new(),
                properties: BTreeMap::from([("tag".to_string(), Value::String(tag.to_string()))]),
            },
        );
        binding
    };
    let rel = |id: u64, tag: &str| {
        let mut binding = Binding::values(BTreeMap::new());
        binding.relationships.insert(
            "n".to_string(),
            RelRecord {
                id: RelId(id),
                rel_type: hawdb_core::RelTypeId(1),
                source: NodeId(1),
                target: NodeId(2),
                properties: BTreeMap::from([("tag".to_string(), Value::String(tag.to_string()))]),
            },
        );
        binding
    };
    let null_value = || Binding::scalar("n", Value::Null);

    let wide = "x".repeat(256);
    let rows = vec![
        node(1, &format!("first-{wide}")),
        node(1, &format!("second-{wide}")),
        node(2, &format!("first-{wide}")),
        rel(10, &format!("r-first-{wide}")),
        rel(10, &format!("r-second-{wide}")),
        rel(20, &format!("r-first-{wide}")),
        null_value(),
        null_value(),
    ];

    for spill in [false, true] {
        let directory = Directory::new();
        let mut memory = memory(&directory, spill);
        memory.batch_payload_bytes = NonZeroUsize::new(4096).unwrap();
        if spill {
            memory.blocking_operator_bytes = NonZeroUsize::new(1800).unwrap();
            memory.max_spill_runs = NonZeroUsize::new(64).unwrap();
        } else {
            memory.blocking_operator_bytes = NonZeroUsize::new(16 * 1024).unwrap();
        }
        let ledger = QueryMemoryLedger::for_query(&memory, None).unwrap();
        let reports = Reports::default();
        let catalog = Catalog::default();
        let mut source = Rows(rows.clone());
        let mut actual = Vec::new();
        stream_distinct_batches(
            &(),
            &mut source,
            BlockingExecutionContext {
                catalog: &catalog,
                memory: &memory,
                memory_ledger: &ledger,
                task_context: None,
                observer: &reports,
                graph: None,
            },
            ExecutionLimit::unlimited(),
            &mut |batch| {
                actual.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();

        assert_eq!(actual.len(), 5, "spill={spill}");
        assert_eq!(actual[0].nodes.get("n").unwrap().id, NodeId(1));
        assert_eq!(
            actual[0].nodes.get("n").unwrap().properties.get("tag"),
            Some(&Value::String(format!("first-{wide}")))
        );
        assert_eq!(actual[1].nodes.get("n").unwrap().id, NodeId(2));
        assert_eq!(actual[2].relationships.get("n").unwrap().id, RelId(10));
        assert_eq!(
            actual[2]
                .relationships
                .get("n")
                .unwrap()
                .properties
                .get("tag"),
            Some(&Value::String(format!("r-first-{wide}")))
        );
        assert_eq!(actual[3].relationships.get("n").unwrap().id, RelId(20));
        assert_eq!(actual[4].values.get("n"), Some(&Value::Null));
        if spill {
            assert!(reports.0.borrow()[0].spill_run_count > 0);
            assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
        }
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}

#[test]
fn ordered_distinct_distinguishes_graph_slots_by_entity_identity() {
    use hawdb_storage_contracts::{NodeId, NodeRecord, RelId, RelRecord};

    let node = |id: u64, tag: &str| {
        let mut binding = Binding::values(BTreeMap::new());
        binding.nodes.insert(
            "n".to_string(),
            NodeRecord {
                id: NodeId(id),
                labels: std::collections::BTreeSet::new(),
                properties: BTreeMap::from([("tag".to_string(), Value::String(tag.to_string()))]),
            },
        );
        binding
    };
    let rel = |id: u64, tag: &str| {
        let mut binding = Binding::values(BTreeMap::new());
        binding.relationships.insert(
            "r".to_string(),
            RelRecord {
                id: RelId(id),
                rel_type: hawdb_core::RelTypeId(1),
                source: NodeId(1),
                target: NodeId(2),
                properties: BTreeMap::from([("tag".to_string(), Value::String(tag.to_string()))]),
            },
        );
        binding
    };
    let rows = vec![
        node(1, "first"),
        node(1, "second"),
        node(2, "first"),
        node(2, "second"),
        rel(10, "r-first"),
        rel(10, "r-second"),
        rel(20, "r-first"),
    ];
    let directory = Directory::new();
    let mut memory = memory(&directory, false);
    memory.batch_payload_bytes = NonZeroUsize::new(4096).unwrap();
    memory.blocking_operator_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    let ledger = QueryMemoryLedger::for_query(&memory, None).unwrap();
    let reports = Reports::default();
    let catalog = Catalog::default();
    let mut source = Rows(rows);
    let mut actual = Vec::new();
    stream_ordered_distinct_batches(
        &(),
        &mut source,
        BlockingExecutionContext {
            catalog: &catalog,
            memory: &memory,
            memory_ledger: &ledger,
            task_context: None,
            observer: &reports,
            graph: None,
        },
        ExecutionLimit::unlimited(),
        &mut |batch| {
            actual.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(actual.len(), 4);
    assert_eq!(actual[0].nodes.get("n").unwrap().id, NodeId(1));
    assert_eq!(
        actual[0].nodes.get("n").unwrap().properties.get("tag"),
        Some(&Value::String("first".to_string()))
    );
    assert_eq!(actual[1].nodes.get("n").unwrap().id, NodeId(2));
    assert_eq!(actual[2].relationships.get("r").unwrap().id, RelId(10));
    assert_eq!(actual[3].relationships.get("r").unwrap().id, RelId(20));
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn ordered_distinct_accounts_for_retained_long_slot_names_across_output_flush() {
    use hawdb_storage_contracts::{NodeId, NodeRecord};

    let long_alias = "a".repeat(4096);
    let make_row = |id: u64| {
        let mut binding = Binding::values(BTreeMap::new());
        binding.nodes.insert(
            long_alias.clone(),
            NodeRecord {
                id: NodeId(id),
                labels: std::collections::BTreeSet::new(),
                properties: BTreeMap::new(),
            },
        );
        binding
    };

    let directory = Directory::new();
    let catalog = Catalog::default();

    // Tight blocking cap below the 4 KiB retained slot name must refuse the
    // row even though the slot key is shared via `Arc<str>` (which becomes
    // solely owned by `last_node_ids` once the 1-row output batch flushes).
    let mut tight_memory = memory(&directory, false);
    tight_memory.query_memory_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    tight_memory.batch_rows = NonZeroUsize::new(1).unwrap();
    tight_memory.batch_payload_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    tight_memory.blocking_operator_bytes = NonZeroUsize::new(2048).unwrap();
    let tight_ledger = QueryMemoryLedger::for_query(&tight_memory, None).unwrap();
    let tight_reports = Reports::default();
    let mut tight_source = Rows(vec![make_row(1), make_row(2)]);
    let err = stream_ordered_distinct_batches(
        &(),
        &mut tight_source,
        BlockingExecutionContext {
            catalog: &catalog,
            memory: &tight_memory,
            memory_ledger: &tight_ledger,
            task_context: None,
            observer: &tight_reports,
            graph: None,
        },
        ExecutionLimit::unlimited(),
        &mut |_batch| Ok(BatchControl::Continue),
    )
    .unwrap_err();
    assert!(
        matches!(err, HawDBError::ResourceBudgetExceeded(_)),
        "expected blocking budget refusal for 4 KiB slot alias, got: {err}"
    );
    assert_eq!(tight_ledger.snapshot().used_bytes, 0);

    // With budget fitting one retained 4 KiB slot name, rows stream across
    // 1-row output flushes (dropping each emitted batch immediately), report
    // peak tracked bytes >= 4 KiB, and release all bytes at completion.
    let mut fit_memory = memory(&directory, false);
    fit_memory.query_memory_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    fit_memory.batch_rows = NonZeroUsize::new(1).unwrap();
    fit_memory.batch_payload_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    fit_memory.blocking_operator_bytes = NonZeroUsize::new(6 * 1024).unwrap();
    let fit_ledger = QueryMemoryLedger::for_query(&fit_memory, None).unwrap();
    let fit_reports = Reports::default();
    let mut fit_source = Rows(vec![make_row(1), make_row(1), make_row(2)]);
    let mut emitted_ids = Vec::new();
    stream_ordered_distinct_batches(
        &(),
        &mut fit_source,
        BlockingExecutionContext {
            catalog: &catalog,
            memory: &fit_memory,
            memory_ledger: &fit_ledger,
            task_context: None,
            observer: &fit_reports,
            graph: None,
        },
        ExecutionLimit::unlimited(),
        &mut |batch| {
            for row in batch {
                emitted_ids.push(row.nodes.get(long_alias.as_str()).unwrap().id);
            }
            // Emitted batch drops here so `last_node_ids` retains the sole
            // `Arc<str>` reference until the next distinct row replaces it.
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(emitted_ids, vec![NodeId(1), NodeId(2)]);
    let reports = fit_reports.0.borrow();
    let report = reports.last().expect("distinct report");
    assert!(
        report.peak_tracked_bytes >= long_alias.len(),
        "expected peak_tracked_bytes ({}) >= slot alias length ({})",
        report.peak_tracked_bytes,
        long_alias.len()
    );
    assert_eq!(fit_ledger.snapshot().used_bytes, 0);
}

#[test]
fn fused_resident_node_scan_distinct_matches_source_and_guards_contract() {
    use crate::batch::tests::store::ReadFixture;
    use hawdb_plan_cypher::ProjectionExpression;
    use hawdb_storage_contracts::scan::ScanPruningReport;
    use hawdb_storage_contracts::{NodeId, NodeRecord};
    use std::cell::Cell;

    struct RecordingObserver {
        pruning_reports: Cell<usize>,
        borrowed_rows: Cell<usize>,
        memory_reports: RefCell<Vec<BlockingOperatorMemoryReport>>,
    }
    impl ExecutionObserver for RecordingObserver {
        fn record_scan_pruning_report(&self, _report: ScanPruningReport) {
            self.pruning_reports.set(self.pruning_reports.get() + 1);
        }
        fn record_borrowed_node_projection_rows(&self, rows: usize) {
            self.borrowed_rows.set(self.borrowed_rows.get() + rows);
        }
        fn record_blocking_memory_report(&self, report: BlockingOperatorMemoryReport) {
            self.memory_reports.borrow_mut().push(report);
        }
    }

    struct PanicIfCalled;
    impl BindingBatchSource for PanicIfCalled {
        fn execute(
            &mut self,
            _: &PhysicalPlan,
            _: ExecutionLimit,
            _: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            panic!("fused resident node-scan distinct must not call source.execute");
        }

        fn allows_fused_resident_node_scan(&self) -> bool {
            true
        }
    }

    struct CountingSource {
        calls: usize,
        allow_fused: bool,
    }
    impl BindingBatchSource for CountingSource {
        fn execute(
            &mut self,
            _: &PhysicalPlan,
            _: ExecutionLimit,
            _: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            self.calls += 1;
            Ok(BatchControl::Continue)
        }

        fn allows_fused_resident_node_scan(&self) -> bool {
            self.allow_fused
        }
    }

    struct VecSource(Vec<Binding>);
    impl BindingBatchSource for VecSource {
        fn execute(
            &mut self,
            _: &PhysicalPlan,
            _: ExecutionLimit,
            emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            emit(std::mem::take(&mut self.0))
        }
    }

    let mut cat = Catalog::default();
    let label = cat.get_or_create_label("Person");
    let mut nodes = Vec::new();
    for i in 0..48u64 {
        let mut props = BTreeMap::from([("grp".to_string(), Value::Int((i % 4) as i64))]);
        if i % 7 == 0 {
            props.insert("tag".to_string(), Value::Null);
        } else if i % 9 != 0 {
            props.insert("tag".to_string(), Value::String(format!("tag_{}", i % 5)));
        }
        nodes.push(NodeRecord {
            id: NodeId(i + 1),
            labels: [label].into_iter().collect(),
            properties: props,
        });
    }
    let fixture = ReadFixture {
        nodes: nodes.clone(),
        allow_borrowed_scan: true,
        supports_projected_node_scans: true,
        ..Default::default()
    };
    let items = vec![
        Projection {
            expression: ProjectionExpression::Property {
                variable: "p".to_string(),
                property: "tag".to_string(),
            },
            name: "z_tag".to_string(),
        },
        Projection {
            expression: ProjectionExpression::Property {
                variable: "p".to_string(),
                property: "grp".to_string(),
            },
            name: "a_grp".to_string(),
        },
        Projection {
            expression: ProjectionExpression::Literal(Value::Int(7)),
            name: "m_lit".to_string(),
        },
    ];
    let scan_plan = PhysicalPlan::NodeProjectionScanExec {
        variable: "p".to_string(),
        label: "Person".to_string(),
        access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
        required_properties: vec!["grp".to_string(), "tag".to_string()],
        predicate: None,
        items: items.clone(),
    };
    let expected_bindings = || -> Vec<Binding> {
        nodes
            .iter()
            .map(|node| {
                Binding::values(BTreeMap::from([
                    (
                        "a_grp".to_string(),
                        node.properties.get("grp").cloned().unwrap_or(Value::Null),
                    ),
                    ("m_lit".to_string(), Value::Int(7)),
                    (
                        "z_tag".to_string(),
                        node.properties.get("tag").cloned().unwrap_or(Value::Null),
                    ),
                ]))
            })
            .collect()
    };

    let directory = Directory::new();
    let run_case = |fused: bool,
                    memory: &ExecutionMemoryConfig,
                    limit: ExecutionLimit,
                    task_context: Option<&RuntimeTaskContext>| {
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let observer = RecordingObserver {
            pruning_reports: Cell::new(0),
            borrowed_rows: Cell::new(0),
            memory_reports: RefCell::new(Vec::new()),
        };
        let mut out = Vec::new();
        let ctx = BlockingExecutionContext {
            catalog: &cat,
            memory,
            memory_ledger: &ledger,
            task_context,
            observer: &observer,
            graph: fused.then_some(&fixture as &dyn crate::store::GraphExecutionRead),
        };
        let result = if fused {
            let mut source = PanicIfCalled;
            stream_distinct_batches_plan(&scan_plan, &mut source, ctx, limit, &mut |batch| {
                out.extend(batch);
                Ok(BatchControl::Continue)
            })
        } else {
            let mut source = VecSource(expected_bindings());
            stream_distinct_batches_plan(&scan_plan, &mut source, ctx, limit, &mut |batch| {
                out.extend(batch);
                Ok(BatchControl::Continue)
            })
        };
        (
            result.map(|_| out),
            ledger.snapshot().used_bytes,
            observer.pruning_reports.get(),
            observer.borrowed_rows.get(),
            observer.memory_reports.borrow().clone(),
        )
    };

    // 1. Exact in-memory parity (order, NULL/missing, unsorted alias names, literal).
    let in_mem = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
        query_memory_bytes: NonZeroUsize::new(128 * 1024).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
        batch_rows: NonZeroUsize::new(16).unwrap(),
        min_spill_free_bytes: NonZeroU64::MIN,
        spill_directory: directory.0.clone(),
        ..ExecutionMemoryConfig::default()
    };
    let (fused_res, fused_used, pruning, borrowed, fused_reports) =
        run_case(true, &in_mem, ExecutionLimit::unlimited(), None);
    let (ref_res, ref_used, _, _, _) = run_case(false, &in_mem, ExecutionLimit::unlimited(), None);
    let fused_rows = fused_res.unwrap();
    let ref_rows = ref_res.unwrap();
    assert_eq!(fused_rows, ref_rows);
    assert!(fused_rows.len() < nodes.len());
    assert_eq!(fused_used, 0);
    assert_eq!(ref_used, 0);
    assert_eq!(pruning, 1);
    assert_eq!(borrowed, nodes.len());
    assert_eq!(fused_reports[0].spill_run_count, 0);

    // 2. Tight-budget spill parity and zero ledger leak.
    let tight = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(2048).unwrap(),
        query_memory_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(2048).unwrap(),
        batch_rows: NonZeroUsize::new(4).unwrap(),
        min_spill_free_bytes: NonZeroU64::MIN,
        spill_directory: directory.0.clone(),
        ..ExecutionMemoryConfig::default()
    };
    let (fused_spill, spill_used, _, _, spill_reports) =
        run_case(true, &tight, ExecutionLimit::unlimited(), None);
    let (ref_spill, ref_spill_used, _, _, _) =
        run_case(false, &tight, ExecutionLimit::unlimited(), None);
    assert_eq!(fused_spill.unwrap(), ref_spill.unwrap());
    assert_eq!(spill_used, 0);
    assert_eq!(ref_spill_used, 0);
    assert!(spill_reports[0].spill_run_count > 0);

    // 3. LIMIT early stop matches unfused rows and reports exact scanned rows.
    let limit = ExecutionLimit {
        output_rows: Some(5),
    };
    let (fused_lim, lim_used, _, lim_borrowed, _) = run_case(true, &in_mem, limit, None);
    let (ref_lim, _, _, _, _) = run_case(false, &in_mem, limit, None);
    assert_eq!(fused_lim.unwrap(), ref_lim.unwrap());
    assert_eq!(lim_used, 0);
    assert!(lim_borrowed < nodes.len());

    // 4. Cancelled RuntimeTaskContext stops cleanly and settles ledger to zero.
    let token = hawdb_core::RuntimeCancellationToken::new();
    token.cancel();
    let stopped = hawdb_core::RuntimeTaskContext::new(token, None);
    let (cancel_res, cancel_used, _, _, _) =
        run_case(true, &in_mem, ExecutionLimit::unlimited(), Some(&stopped));
    assert!(matches!(cancel_res, Err(HawDBError::RuntimeTaskStopped(_))));
    assert_eq!(cancel_used, 0);

    // 5. QueryExecutionObserver / EXPLAIN ANALYZE records child scan actual_rows
    //    (both full scan and 0-row empty label scan).
    for (plan, expected_rows) in [
        (&scan_plan, nodes.len()),
        (
            &PhysicalPlan::NodeProjectionScanExec {
                variable: "p".to_string(),
                label: "Person".to_string(),
                access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
                required_properties: vec!["grp".to_string(), "tag".to_string()],
                predicate: None,
                items: items.clone(),
            },
            nodes.len(),
        ),
    ] {
        let ledger = QueryMemoryLedger::new(in_mem.query_memory_bytes);
        let observer = crate::observer::QueryExecutionObserver::new(plan);
        let ctx = BlockingExecutionContext {
            catalog: &cat,
            memory: &in_mem,
            memory_ledger: &ledger,
            task_context: None,
            observer: &observer,
            graph: Some(&fixture as &dyn crate::store::GraphExecutionRead),
        };
        let mut source = PanicIfCalled;
        stream_distinct_batches_plan(
            plan,
            &mut source,
            ctx,
            ExecutionLimit::unlimited(),
            &mut |_| Ok(BatchControl::Continue),
        )
        .unwrap();
        let reports = observer.into_reports();
        assert_eq!(reports.operator_cardinality.len(), 1);
        assert_eq!(
            reports.operator_cardinality[0].actual_rows,
            Some(expected_rows)
        );
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
    // 0-row label scan still records actual_rows == Some(0).
    let mut empty_cat = Catalog::default();
    let _empty_label = empty_cat.get_or_create_label("Ghost");
    let empty_plan = PhysicalPlan::NodeProjectionScanExec {
        variable: "p".to_string(),
        label: "Ghost".to_string(),
        access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
        required_properties: vec!["grp".to_string()],
        predicate: None,
        items: vec![Projection {
            expression: ProjectionExpression::Property {
                variable: "p".to_string(),
                property: "grp".to_string(),
            },
            name: "g".to_string(),
        }],
    };
    let empty_fixture = ReadFixture {
        nodes: Vec::new(),
        allow_borrowed_scan: true,
        supports_projected_node_scans: true,
        ..Default::default()
    };
    let empty_ledger = QueryMemoryLedger::new(in_mem.query_memory_bytes);
    let empty_observer = crate::observer::QueryExecutionObserver::new(&empty_plan);
    let empty_ctx = BlockingExecutionContext {
        catalog: &empty_cat,
        memory: &in_mem,
        memory_ledger: &empty_ledger,
        task_context: None,
        observer: &empty_observer,
        graph: Some(&empty_fixture as &dyn crate::store::GraphExecutionRead),
    };
    let mut empty_source = PanicIfCalled;
    stream_distinct_batches_plan(
        &empty_plan,
        &mut empty_source,
        empty_ctx,
        ExecutionLimit::unlimited(),
        &mut |_| Ok(BatchControl::Continue),
    )
    .unwrap();
    let empty_reports = empty_observer.into_reports();
    assert_eq!(empty_reports.operator_cardinality.len(), 1);
    assert_eq!(empty_reports.operator_cardinality[0].actual_rows, Some(0));
    assert_eq!(empty_ledger.snapshot().used_bytes, 0);

    // 6. Contract guards: missing required_properties, default allows_fused=false,
    //    and duplicate output aliases must all fall back to source.execute.
    let ledger = QueryMemoryLedger::new(in_mem.query_memory_bytes);
    let noop = crate::observer::NoopExecutionObserver;
    let guard_ctx = BlockingExecutionContext {
        catalog: &cat,
        memory: &in_mem,
        memory_ledger: &ledger,
        task_context: None,
        observer: &noop,
        graph: Some(&fixture as &dyn crate::store::GraphExecutionRead),
    };
    let partial_proj_plan = PhysicalPlan::NodeProjectionScanExec {
        variable: "p".to_string(),
        label: "Person".to_string(),
        access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
        required_properties: vec!["grp".to_string()], // omits "tag"
        predicate: None,
        items: items.clone(),
    };
    let mut partial_source = CountingSource {
        calls: 0,
        allow_fused: true,
    };
    stream_distinct_batches_plan(
        &partial_proj_plan,
        &mut partial_source,
        guard_ctx,
        ExecutionLimit::unlimited(),
        &mut |_| Ok(BatchControl::Continue),
    )
    .unwrap();
    assert_eq!(partial_source.calls, 1);

    let mut custom_source = CountingSource {
        calls: 0,
        allow_fused: false,
    };
    stream_distinct_batches_plan(
        &scan_plan,
        &mut custom_source,
        guard_ctx,
        ExecutionLimit::unlimited(),
        &mut |_| Ok(BatchControl::Continue),
    )
    .unwrap();
    assert_eq!(custom_source.calls, 1);

    let dup_alias_plan = PhysicalPlan::NodeProjectionScanExec {
        variable: "p".to_string(),
        label: "Person".to_string(),
        access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
        required_properties: vec!["grp".to_string(), "tag".to_string()],
        predicate: None,
        items: vec![
            Projection {
                expression: ProjectionExpression::Property {
                    variable: "p".to_string(),
                    property: "grp".to_string(),
                },
                name: "x".to_string(),
            },
            Projection {
                expression: ProjectionExpression::Property {
                    variable: "p".to_string(),
                    property: "tag".to_string(),
                },
                name: "x".to_string(),
            },
        ],
    };
    let mut dup_source = CountingSource {
        calls: 0,
        allow_fused: true,
    };
    stream_distinct_batches_plan(
        &dup_alias_plan,
        &mut dup_source,
        guard_ctx,
        ExecutionLimit::unlimited(),
        &mut |_| Ok(BatchControl::Continue),
    )
    .unwrap();
    assert_eq!(dup_source.calls, 1);

    // 7. Also verify id(p) projection parity through the fused path.
    let id_plan = PhysicalPlan::NodeProjectionScanExec {
        variable: "p".to_string(),
        label: "Person".to_string(),
        access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
        required_properties: vec!["grp".to_string()],
        predicate: None,
        items: vec![
            Projection {
                expression: ProjectionExpression::Id {
                    variable: "p".to_string(),
                },
                name: "id".to_string(),
            },
            Projection {
                expression: ProjectionExpression::Property {
                    variable: "p".to_string(),
                    property: "grp".to_string(),
                },
                name: "g".to_string(),
            },
        ],
    };
    let id_ledger = QueryMemoryLedger::new(in_mem.query_memory_bytes);
    let id_ctx = BlockingExecutionContext {
        catalog: &cat,
        memory: &in_mem,
        memory_ledger: &id_ledger,
        task_context: None,
        observer: &noop,
        graph: Some(&fixture as &dyn crate::store::GraphExecutionRead),
    };
    let mut id_out = Vec::new();
    let mut id_source = PanicIfCalled;
    stream_distinct_batches_plan(
        &id_plan,
        &mut id_source,
        id_ctx,
        ExecutionLimit::unlimited(),
        &mut |batch| {
            id_out.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(id_out.len(), nodes.len());
    assert_eq!(id_out[0].values.get("id"), Some(&Value::Int(1)));
    assert_eq!(id_ledger.snapshot().used_bytes, 0);
}

#[test]
fn distinct_compact_output_matches_standard_across_limit_spill_and_tight_budget() {
    use crate::batch::tests::store::ReadFixture;
    use hawdb_core::Catalog;
    use hawdb_plan_cypher::ProjectionExpression;
    use hawdb_storage_contracts::scan::ScanPruningReport;
    use hawdb_storage_contracts::{NodeId, NodeRecord};
    use std::cell::Cell;

    struct PanicIfCalled;
    impl BindingBatchSource for PanicIfCalled {
        fn execute(
            &mut self,
            _: &PhysicalPlan,
            _: ExecutionLimit,
            _: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            panic!("fused distinct compact path must not invoke child source");
        }

        fn allows_fused_resident_node_scan(&self) -> bool {
            true
        }
    }

    struct CountingObserver {
        pruning_reports: Cell<usize>,
        borrowed_rows: Cell<usize>,
        memory_reports: RefCell<Vec<BlockingOperatorMemoryReport>>,
        started: RefCell<usize>,
        output_rows: Cell<usize>,
    }
    impl ExecutionObserver for CountingObserver {
        fn record_operator_start(&self, _: &PhysicalPlan) {
            *self.started.borrow_mut() += 1;
        }
        fn record_operator_output(&self, _: &PhysicalPlan, rows: usize) {
            self.output_rows.set(rows);
        }
        fn record_scan_pruning_report(&self, _: ScanPruningReport) {
            self.pruning_reports.set(self.pruning_reports.get() + 1);
        }
        fn record_borrowed_node_projection_rows(&self, rows: usize) {
            self.borrowed_rows.set(self.borrowed_rows.get() + rows);
        }
        fn record_blocking_memory_report(&self, report: BlockingOperatorMemoryReport) {
            self.memory_reports.borrow_mut().push(report);
        }
    }

    let mut cat = Catalog::default();
    let label = cat.get_or_create_label("Person");
    let mut nodes = Vec::new();
    for i in 0..48u64 {
        let mut props = BTreeMap::from([("grp".to_string(), Value::Int((i % 4) as i64))]);
        if i % 7 == 0 {
            props.insert("tag".to_string(), Value::Null);
        } else if i % 9 != 0 {
            props.insert("tag".to_string(), Value::String(format!("tag_{}", i % 5)));
        }
        nodes.push(NodeRecord {
            id: NodeId(i + 1),
            labels: [label].into_iter().collect(),
            properties: props,
        });
    }
    let fixture = ReadFixture {
        nodes: nodes.clone(),
        allow_borrowed_scan: true,
        supports_projected_node_scans: true,
        ..Default::default()
    };
    let scan_plan = PhysicalPlan::NodeProjectionScanExec {
        variable: "p".to_string(),
        label: "Person".to_string(),
        access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
        required_properties: vec!["grp".to_string(), "tag".to_string()],
        predicate: None,
        items: vec![
            Projection {
                expression: ProjectionExpression::Property {
                    variable: "p".to_string(),
                    property: "tag".to_string(),
                },
                name: "z_tag".to_string(),
            },
            Projection {
                expression: ProjectionExpression::Property {
                    variable: "p".to_string(),
                    property: "grp".to_string(),
                },
                name: "a_grp".to_string(),
            },
            Projection {
                expression: ProjectionExpression::Literal(Value::Int(7)),
                name: "m_lit".to_string(),
            },
        ],
    };
    let distinct_plan = PhysicalPlan::DistinctExec {
        input: Box::new(scan_plan.clone()),
    };

    let directory = Directory::new();
    let run_compact =
        |store: &ReadFixture, memory: &ExecutionMemoryConfig, limit: ExecutionLimit| {
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let observer = CountingObserver {
                pruning_reports: Cell::new(0),
                borrowed_rows: Cell::new(0),
                memory_reports: RefCell::new(Vec::new()),
                started: RefCell::new(0),
                output_rows: Cell::new(0),
            };
            let mut out = crate::result_delivery::QueryOutputAccumulator::new_owned(
                crate::result_delivery::OutputLimits::default(),
                memory.query_memory_bytes,
                &ledger,
            )
            .unwrap();
            let mut saw_projected = 0usize;
            let mut saw_map = 0usize;
            let ctx = BlockingExecutionContext {
                catalog: &cat,
                memory,
                memory_ledger: &ledger,
                task_context: None,
                observer: &observer,
                graph: Some(store as &dyn crate::store::GraphExecutionRead),
            };
            let mut source = PanicIfCalled;
            let result = try_stream_distinct_compact_rows(
                &distinct_plan,
                &scan_plan,
                &mut source,
                ctx,
                limit,
                &mut |row| {
                    match row {
                        DistinctOutputRow::OwnedProjected { columns, values } => {
                            saw_projected += 1;
                            out.emit_owned_projected(columns, values)?;
                        }
                        DistinctOutputRow::Map(values) => {
                            saw_map += 1;
                            out.emit(Binding::values(values))?;
                        }
                    }
                    Ok(BatchControl::Continue)
                },
            )
            .expect("fused compact path should activate");
            let rows = result.map(|_| out.take_owned_rows().unwrap());
            drop(out);
            let retained = rows
                .as_ref()
                .map(crate::profile::QueryRows::retained_memory_bytes);
            let used_while_live = ledger.snapshot().used_bytes;
            if let Ok(retained) = retained {
                assert_eq!(used_while_live, retained);
            }
            (
                rows,
                saw_projected,
                saw_map,
                used_while_live,
                observer.memory_reports.borrow().clone(),
            )
        };

    let run_standard = |memory: &ExecutionMemoryConfig, limit: ExecutionLimit| {
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let observer = CountingObserver {
            pruning_reports: Cell::new(0),
            borrowed_rows: Cell::new(0),
            memory_reports: RefCell::new(Vec::new()),
            started: RefCell::new(0),
            output_rows: Cell::new(0),
        };
        let mut rows = Vec::new();
        let ctx = BlockingExecutionContext {
            catalog: &cat,
            memory,
            memory_ledger: &ledger,
            task_context: None,
            observer: &observer,
            graph: Some(&fixture as &dyn crate::store::GraphExecutionRead),
        };
        let mut source = PanicIfCalled;
        stream_distinct_batches_plan(&scan_plan, &mut source, ctx, limit, &mut |batch| {
            rows.extend(batch.into_iter().map(|b| b.values));
            Ok(BatchControl::Continue)
        })
        .unwrap();
        assert_eq!(ledger.snapshot().used_bytes, 0);
        rows
    };

    let in_mem = ExecutionMemoryConfig::default();
    let collect_owned = |rows: &crate::profile::QueryRows| -> Vec<BTreeMap<String, Value>> {
        rows.iter()
            .map(|r| {
                r.schema()
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(idx, col)| (col.clone(), r.value(idx).unwrap().clone()))
                    .collect()
            })
            .collect()
    };

    // 1. Full in-memory parity via RowRef::Projected (zero Map rows).
    let (compact_res, saw_projected, saw_map, used, reports) =
        run_compact(&fixture, &in_mem, ExecutionLimit::unlimited());
    let compact_rows = compact_res.unwrap();
    let std_rows = run_standard(&in_mem, ExecutionLimit::unlimited());
    assert_eq!(saw_projected, std_rows.len());
    assert_eq!(saw_map, 0);
    assert_eq!(collect_owned(&compact_rows), std_rows);
    assert_eq!(
        compact_rows.schema().columns(),
        &[
            "a_grp".to_string(),
            "m_lit".to_string(),
            "z_tag".to_string()
        ]
    );
    assert_eq!(reports[0].spilled_rows, 0);
    let compact_retained = compact_rows.retained_memory_bytes();
    assert_eq!(used, compact_retained);
    drop(compact_rows);

    // 2. LIMIT early-stop (Some(3) and Some(0)).
    for lim in [0usize, 3usize] {
        let limit = ExecutionLimit {
            output_rows: Some(lim),
        };
        let (res, proj, map, _, _) = run_compact(&fixture, &in_mem, limit);
        let rows = res.unwrap();
        let expected = run_standard(&in_mem, limit);
        assert_eq!(proj, lim);
        assert_eq!(map, 0);
        assert_eq!(collect_owned(&rows), expected);
    }

    // 3. Empty input emits 0 rows and releases all memory.
    let empty_fixture = ReadFixture {
        nodes: Vec::new(),
        allow_borrowed_scan: true,
        supports_projected_node_scans: true,
        ..Default::default()
    };
    let (empty_res, proj, map, _, _) =
        run_compact(&empty_fixture, &in_mem, ExecutionLimit::unlimited());
    let empty_rows = empty_res.unwrap();
    assert_eq!(empty_rows.len(), 0);
    assert_eq!(proj, 0);
    assert_eq!(map, 0);
    drop(empty_rows);

    // 4. Forced spill fallback emits RowRef::Map and matches standard output exactly.
    let spill_mem = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(768).unwrap(),
        spill_directory: directory.0.clone(),
        ..ExecutionMemoryConfig::default()
    };
    let (spill_res, proj, map, _, spill_reports) =
        run_compact(&fixture, &spill_mem, ExecutionLimit::unlimited());
    let spill_rows = spill_res.unwrap();
    assert_eq!(proj, 0);
    assert_eq!(map, std_rows.len());
    assert!(spill_reports.iter().any(|r| r.spilled_rows > 0));
    let mut got_spill = collect_owned(&spill_rows);
    let mut want_spill = std_rows.clone();
    got_spill.sort_by_key(|row| format!("{row:?}"));
    want_spill.sort_by_key(|row| format!("{row:?}"));
    assert_eq!(got_spill, want_spill);

    // 5. Tight budget fails closed with zero leaked bytes.
    let tight_mem = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(64).unwrap(),
        max_spill_runs: NonZeroUsize::new(1).unwrap(),
        spill_directory: directory.0.clone(),
        ..ExecutionMemoryConfig::default()
    };
    let (tight_res, _, _, tight_used, _) =
        run_compact(&fixture, &tight_mem, ExecutionLimit::unlimited());
    assert!(matches!(
        tight_res,
        Err(HawDBError::ResourceBudgetExceeded(_))
    ));
    assert_eq!(tight_used, 0);
}

#[test]
fn fused_distinct_project_owned_compact_preserves_order_accounting_and_spill() {
    use hawdb_core::Catalog;
    use hawdb_plan_cypher::ProjectionExpression;
    use hawdb_storage_contracts::{NodeId, NodeRecord};

    struct StaticBindingSource(Vec<Binding>);

    impl BindingBatchSource for StaticBindingSource {
        fn execute(
            &mut self,
            _plan: &PhysicalPlan,
            _execution_limit: ExecutionLimit,
            emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            emit(self.0.clone())
        }
    }

    struct NoopObserver;
    impl ExecutionObserver for NoopObserver {}

    let mut cat = Catalog::default();
    let label = cat.get_or_create_label("Item");
    let make_binding = |id: u64, tag: &str| {
        let mut props = BTreeMap::new();
        props.insert("tag".to_string(), Value::String(tag.to_string()));
        let mut binding = Binding::values(BTreeMap::new());
        binding.nodes.insert(
            "p".to_string(),
            NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: props,
            },
        );
        binding
    };
    let bindings = vec![
        make_binding(1, "z"),
        make_binding(2, "a"),
        make_binding(1, "z"),
        make_binding(3, "m"),
        make_binding(4, "k"),
        make_binding(5, "b"),
        make_binding(6, "c"),
    ];
    let items = vec![
        Projection {
            expression: ProjectionExpression::Property {
                variable: "p".to_string(),
                property: "tag".to_string(),
            },
            name: "z_tag".to_string(),
        },
        Projection {
            expression: ProjectionExpression::Variable {
                variable: "p".to_string(),
            },
            name: "a_node".to_string(),
        },
    ];
    let dummy_inner = PhysicalPlan::NodeProjectionScanExec {
        variable: "p".to_string(),
        label: "Item".to_string(),
        access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
        required_properties: vec!["tag".to_string()],
        predicate: None,
        items: Vec::new(),
    };
    let project_plan = PhysicalPlan::ProjectExec {
        input: Box::new(dummy_inner.clone()),
        items: items.clone(),
    };
    let distinct_plan = PhysicalPlan::DistinctExec {
        input: Box::new(project_plan.clone()),
    };
    let directory = Directory::new();
    let in_mem = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(1024 * 1024).unwrap(),
        spill_directory: directory.0.clone(),
        ..ExecutionMemoryConfig::default()
    };

    // 1. Owned compact output moves `Value::Map` nodes, keeps columns sorted
    //    ascending (`a_node`, `z_tag`), and accounts exact retained bytes.
    let run_owned = |memory: &ExecutionMemoryConfig, limit: ExecutionLimit| {
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let observer = NoopObserver;
        let mut out = crate::result_delivery::QueryOutputAccumulator::new_owned(
            crate::result_delivery::OutputLimits::default(),
            memory.query_memory_bytes,
            &ledger,
        )
        .unwrap();
        let mut saw_owned_compact = 0usize;
        let mut saw_map = 0usize;
        let mut source = StaticBindingSource(bindings.clone());
        let ctx = BlockingExecutionContext {
            catalog: &cat,
            memory,
            memory_ledger: &ledger,
            task_context: None,
            observer: &observer,
            graph: None,
        };
        let res = try_stream_distinct_project_compact_rows(
            &distinct_plan,
            &project_plan,
            &items,
            &mut source,
            ctx,
            limit,
            &mut |row| {
                match row {
                    DistinctOutputRow::OwnedProjected { columns, values } => {
                        assert_eq!(columns[0].0, "a_node");
                        assert_eq!(columns[1].0, "z_tag");
                        assert_eq!(columns[0].1, 0);
                        assert_eq!(columns[1].1, 1);
                        saw_owned_compact += 1;
                        out.emit_owned_projected(columns, values)?;
                    }
                    DistinctOutputRow::Map(values) => {
                        saw_map += 1;
                        out.emit(Binding::values(values))?;
                    }
                }
                Ok(BatchControl::Continue)
            },
        )
        .expect("fused distinct+project path should activate");
        let rows = res.map(|_| out.take_owned_rows().unwrap());
        drop(out);
        let used = ledger.snapshot().used_bytes;
        if let Ok(ref rows) = rows {
            assert_eq!(used, rows.retained_memory_bytes());
        }
        (rows, saw_owned_compact, saw_map, used)
    };

    let (rows_res, compact_count, map_count, used) =
        run_owned(&in_mem, ExecutionLimit::unlimited());
    let rows = rows_res.unwrap();
    assert_eq!(compact_count, 6);
    assert_eq!(map_count, 0);
    assert_eq!(
        rows.schema().columns(),
        &["a_node".to_string(), "z_tag".to_string()]
    );
    assert_eq!(used, rows.retained_memory_bytes());
    drop(rows);

    // 2. Borrowed streaming consumer (ReleasedAfterCall) supports binary search
    //    on sorted columns without cloning row maps.
    let ledger = QueryMemoryLedger::new(in_mem.query_memory_bytes);
    let mut borrowed_seen = Vec::new();
    {
        let mut consumer = |row: crate::RowRef<'_>| {
            let tag = row.get("z_tag").unwrap().to_owned_value();
            let node = row.get("a_node").unwrap();
            assert!(matches!(node, hawdb_core::ValueRef::Map(_)));
            borrowed_seen.push(tag);
            Ok(())
        };
        let mut out =
            crate::result_delivery::QueryOutputAccumulator::new_borrowed_with_budget_option(
                crate::result_delivery::OutputLimits::default(),
                in_mem.query_memory_bytes,
                &ledger,
                hawdb_core::ResourceBudgetOption::QueryMemoryLedgerAccountBudgetBytes,
                crate::result_delivery::StreamDelivery::Incremental,
                &mut consumer,
            )
            .unwrap();
        let columns = vec![("a_node".to_string(), 0), ("z_tag".to_string(), 1)];
        let mut node_map = BTreeMap::new();
        node_map.insert("id".to_string(), Value::Int(1));
        out.emit_owned_projected(
            &columns,
            vec![Value::Map(node_map), Value::String("z".into())],
        )
        .unwrap();
    }
    assert_eq!(borrowed_seen, vec![Value::String("z".into())]);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // 3. LIMIT 0 and duplicate column names fall back (return None).
    let observer = NoopObserver;
    let mut source = StaticBindingSource(bindings.clone());
    let ctx = BlockingExecutionContext {
        catalog: &cat,
        memory: &in_mem,
        memory_ledger: &ledger,
        task_context: None,
        observer: &observer,
        graph: None,
    };
    assert!(try_stream_distinct_project_compact_rows(
        &distinct_plan,
        &project_plan,
        &items,
        &mut source,
        ctx,
        ExecutionLimit {
            output_rows: Some(0)
        },
        &mut |_| Ok(BatchControl::Continue),
    )
    .is_none());
    let dup_items = vec![items[0].clone(), items[0].clone()];
    let dup_plan = PhysicalPlan::ProjectExec {
        input: Box::new(dummy_inner),
        items: dup_items.clone(),
    };
    assert!(try_stream_distinct_project_compact_rows(
        &distinct_plan,
        &dup_plan,
        &dup_items,
        &mut source,
        ctx,
        ExecutionLimit::unlimited(),
        &mut |_| Ok(BatchControl::Continue),
    )
    .is_none());

    // 4. Forced spill falls back to `DistinctOutputRow::Map`.
    let spill_mem = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(2048).unwrap(),
        spill_directory: directory.0.clone(),
        ..ExecutionMemoryConfig::default()
    };
    let (spill_res, spill_compact, spill_map, _) =
        run_owned(&spill_mem, ExecutionLimit::unlimited());
    assert_eq!(spill_res.unwrap().len(), 6);
    assert_eq!(spill_compact, 0);
    assert_eq!(spill_map, 6);
}
