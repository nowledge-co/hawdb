// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};

#[test]
fn score_heap_transfers_funded_ids_to_map_and_refunds_replaced_payloads() {
    let budget = NonZeroUsize::new(64 << 10).unwrap();
    let ledger = QueryMemoryLedger::new(budget);
    let memory = ledger.account(QueryMemoryClass::BlockingState, "score collector", budget);
    let task = crate::RuntimeTaskContext::default();
    for limit in [Some(0), Some(2), None] {
        let mut collector = BoundedScoreCollector::with_context(
            limit,
            10,
            hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxScoreEntries,
            Some(QueryContext {
                memory: &memory,
                task: &task,
                execution: None,
                io_scope: None,
            }),
        )
        .unwrap();
        for (id, score) in [("long-old-id", 1.0), ("b", 2.0), ("a", 2.0), ("z", 0.5)] {
            collector.push_borrowed(id, score).unwrap();
        }
        assert_eq!(collector.matching_count, 4);
        let scores = collector.finish().unwrap();
        let expected = match limit {
            Some(0) => vec![],
            Some(2) => vec!["a", "b"],
            _ => vec!["a", "b", "long-old-id", "z"],
        };
        assert_eq!(
            scores.values.keys().map(String::as_str).collect::<Vec<_>>(),
            expected
        );
        if !scores.values.is_empty() {
            assert!(ledger.snapshot().used_bytes >= scores.values.len() * SCORE_MAP_ENTRY_BYTES);
        }
        drop(scores);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}

#[test]
fn score_heap_map_admission_failure_drops_heap_before_refunding() {
    let budget = NonZeroUsize::new(32 << 10).unwrap();
    let ledger = QueryMemoryLedger::new(budget);
    let memory = ledger.account(QueryMemoryClass::BlockingState, "score failure", budget);
    let task = crate::RuntimeTaskContext::default();
    let mut collector = BoundedScoreCollector::with_context(
        Some(2),
        10,
        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxScoreEntries,
        Some(QueryContext {
            memory: &memory,
            task: &task,
            execution: None,
            io_scope: None,
        }),
    )
    .unwrap();
    collector.push_borrowed("a", 1.0).unwrap();
    collector.push_borrowed("b", 2.0).unwrap();
    let blocked = memory.reserve(memory.available_bytes()).unwrap();
    assert!(matches!(
        collector.finish(),
        Err(HawDBError::ResourceBudgetExceeded(_))
    ));
    assert_eq!(ledger.snapshot().used_bytes, blocked.bytes());
    drop(blocked);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn score_heap_reuses_evicted_id_buffer_and_keeps_oom_safety() {
    let budget = NonZeroUsize::new(64 << 10).unwrap();
    let ledger = QueryMemoryLedger::new(budget);
    let memory = ledger.account(QueryMemoryClass::BlockingState, "score reuse", budget);
    let task = crate::RuntimeTaskContext::default();
    let mut collector = BoundedScoreCollector::with_context(
        Some(2),
        10,
        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxScoreEntries,
        Some(QueryContext {
            memory: &memory,
            task: &task,
            execution: None,
            io_scope: None,
        }),
    )
    .unwrap();
    collector.push_borrowed("doc:0001", 1.0).unwrap();
    collector.push_borrowed("doc:0002", 2.0).unwrap();
    let (original_ptr, used_before_reuse) = match &collector.storage {
        Storage::TopK { heap, .. } => (
            heap.peek().expect("full heap").0.id.as_ptr(),
            ledger.snapshot().used_bytes,
        ),
        Storage::Full(_) => unreachable!(),
    };
    // Equal-length eviction reuses the exact backing buffer with zero ledger churn.
    collector.push_borrowed("doc:0003", 1.5).unwrap();
    let reused_ptr = match &collector.storage {
        Storage::TopK { heap, .. } => heap.peek().expect("full heap").0.id.as_ptr(),
        Storage::Full(_) => unreachable!(),
    };
    assert_eq!(reused_ptr, original_ptr);
    assert_eq!(ledger.snapshot().used_bytes, used_before_reuse);

    // OOM on a longer replacement leaves the heap top intact and accounting exact.
    let blocked = memory.reserve(memory.available_bytes()).unwrap();
    assert!(matches!(
        collector.push_borrowed("doc:much-longer-0004", 3.0),
        Err(HawDBError::ResourceBudgetExceeded(_))
    ));
    match &collector.storage {
        Storage::TopK { heap, .. } => assert_eq!(heap.peek().unwrap().0.id, "doc:0003"),
        Storage::Full(_) => unreachable!(),
    }
    drop(blocked);
    assert_eq!(ledger.snapshot().used_bytes, used_before_reuse);

    // After budget frees, longer replacement succeeds and shrinks old capacity.
    collector
        .push_borrowed("doc:much-longer-0004", 3.0)
        .unwrap();
    assert_eq!(
        ledger.snapshot().used_bytes,
        used_before_reuse - "doc:0001".len() + "doc:much-longer-0004".len()
    );
    let scores = collector.finish().unwrap();
    assert_eq!(
        scores.values.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["doc:0002", "doc:much-longer-0004"]
    );
    drop(scores);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}
