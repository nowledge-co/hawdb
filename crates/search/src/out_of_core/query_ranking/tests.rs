// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};

#[test]
#[ignore = "manual allocation measurement; excludes input construction"]
fn rank_id_allocation_measurement() {
    let _serial = crate::test_allocation::serial();
    let scores = BTreeMap::from([
        (format!("a{}", "x".repeat(65536)), 2.0),
        (format!("b{}", "x".repeat(65536)), 1.0),
    ]);
    let before = crate::test_allocation::live();
    let ((ranks, window), peak) = crate::test_allocation::measure(|| {
        let ranks = Ranks::new(&scores, None).unwrap();
        let window = ranks.window(Some(2), None).unwrap();
        (ranks, window)
    });
    assert_eq!(window.len(), 2);
    eprintln!(
        "ranking input_id_bytes={} retained_peak_bytes={}",
        scores.keys().map(String::len).sum::<usize>(),
        peak.saturating_sub(before)
    );
    drop(window);
    drop(ranks);
    assert_eq!(crate::test_allocation::live(), before);
}

#[test]
fn ranks_and_windows_borrow_wide_ids_with_a_small_working_budget() {
    let budget = NonZeroUsize::new(32 << 10).unwrap();
    let ledger = QueryMemoryLedger::new(budget);
    let memory = ledger.account(QueryMemoryClass::BlockingState, "borrowed ranks", budget);
    let task = crate::RuntimeTaskContext::default();
    let context = Some(QueryContext {
        memory: &memory,
        task: &task,
        execution: None,
        io_scope: None,
    });
    let scores = BTreeMap::from([
        (format!("a{}", "x".repeat(65536)), 1.0),
        (format!("b{}", "x".repeat(65536)), 1.0),
    ]);
    let ranks = Ranks::new(&scores, context).unwrap();
    let window = ranks.window(Some(1), context).unwrap();
    assert_eq!(window.len(), 1);
    let (&id, &rank) = window.first_key_value().unwrap();
    assert_eq!(rank, 1);
    assert_eq!(id.as_ptr(), scores.first_key_value().unwrap().0.as_ptr());
    drop(window);
    drop(ranks);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn admitted_ranking_preserves_ties_windows_offsets_and_payload_lifetime() {
    let budget = NonZeroUsize::new(256 << 10).unwrap();
    let ledger = QueryMemoryLedger::new(budget);
    let memory = ledger.account(QueryMemoryClass::BlockingState, "query ranking", budget);
    let task = crate::RuntimeTaskContext::default();
    let context = Some(QueryContext {
        memory: &memory,
        task: &task,
        execution: None,
        io_scope: None,
    });
    let text = BTreeMap::from([("a".into(), 2.0), ("b".into(), 2.0), ("c".into(), 1.0)]);
    let vector = BTreeMap::from([("b".into(), 0.9), ("c".into(), 0.9), ("d".into(), 0.1)]);
    for mode in [SearchMode::Text, SearchMode::Vector, SearchMode::Hybrid] {
        for window in [None, Some(0), Some(1), Some(2)] {
            let text_ranks = Ranks::new(&text, context).unwrap();
            let vector_ranks = Ranks::new(&vector, context).unwrap();
            assert_eq!(
                text_ranks.values,
                crate::ranked_scores(&text)
                    .iter()
                    .map(|(&id, &rank)| (id, rank))
                    .collect()
            );
            let text_window = text_ranks.window(window, context).unwrap();
            let vector_window = vector_ranks.window(window, context).unwrap();
            let expected = match (mode, window) {
                (SearchMode::Text, _) => vec!["a", "b", "c"],
                (SearchMode::Vector, _) => vec!["b", "c", "d"],
                (_, Some(0)) => vec![],
                (_, Some(1)) => vec!["a", "b"],
                (_, Some(2)) => vec!["b", "a", "c"],
                _ => vec!["b", "c", "a", "d"],
            };
            for offset in [0, 1, 9] {
                let mut candidates = Candidates::new(
                    Inputs {
                        vector_scores: &vector,
                        text_scores: &text,
                        vector_ranks: &vector_ranks,
                        text_ranks: &text_ranks,
                        vector_window: &vector_window,
                        text_window: &text_window,
                        mode,
                        weights: Default::default(),
                    },
                    context,
                )
                .unwrap();
                assert_eq!(
                    candidates
                        .values
                        .iter()
                        .map(|candidate| candidate.id.as_str())
                        .collect::<Vec<_>>(),
                    expected
                );
                candidates.page(offset, 2).unwrap();
                assert_eq!(
                    candidates
                        .values
                        .iter()
                        .map(|candidate| candidate.id.as_str())
                        .collect::<Vec<_>>(),
                    expected
                        .iter()
                        .copied()
                        .skip(offset)
                        .take(2)
                        .collect::<Vec<_>>()
                );
            }
        }
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}

#[test]
fn ranking_window_refusal_preserves_existing_ranks_and_refunds() {
    let budget = NonZeroUsize::new(64 << 10).unwrap();
    let ledger = QueryMemoryLedger::new(budget);
    let memory = ledger.account(QueryMemoryClass::BlockingState, "rank refusal", budget);
    let task = crate::RuntimeTaskContext::default();
    let context = Some(QueryContext {
        memory: &memory,
        task: &task,
        execution: None,
        io_scope: None,
    });
    let scores = BTreeMap::from([("a".into(), 1.0), ("b".into(), 1.0)]);
    let ranks = Ranks::new(&scores, context).unwrap();
    let before = ledger.snapshot().used_bytes;
    let blocked = memory.reserve(memory.available_bytes()).unwrap();
    assert!(matches!(
        ranks.window(Some(1), context),
        Err(HawDBError::ResourceBudgetExceeded(_))
    ));
    assert_eq!(ranks.values["a"], 1);
    drop(blocked);
    assert_eq!(ledger.snapshot().used_bytes, before);
    drop(ranks);
    task.cancellation().cancel();
    assert!(matches!(
        Ranks::new(&BTreeMap::new(), context),
        Err(HawDBError::RuntimeTaskStopped(_))
    ));
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn merged_candidates_exact_reserve_handles_overlap_zero_scores_refusal_and_cancel() {
    let vector = BTreeMap::from([
        ("a".into(), 1.0),
        ("b".into(), 0.0),
        ("c".into(), 0.5),
        ("d".into(), 0.2),
    ]);
    let text = BTreeMap::from([("a".into(), 2.0), ("c".into(), 1.5), ("e".into(), 0.0)]);
    let empty = BTreeMap::new();
    let vector_ranks = Ranks::new(&vector, None).unwrap();
    let text_ranks = Ranks::new(&text, None).unwrap();
    let empty_ranks = Ranks::new(&empty, None).unwrap();

    // Hybrid with overlap & window=2 excludes zero-rrf keys, reserving exact
    // positive union (2: "a" and "c", not 5).
    let vector_window = vector_ranks.window(Some(2), None).unwrap();
    let text_window = text_ranks.window(Some(2), None).unwrap();
    let expected_ids = ["a", "c"];
    let exact_bytes = expected_ids.len() * size_of::<SearchScoredCandidate>()
        + expected_ids.iter().map(|id| id.len()).sum::<usize>();
    let tight = NonZeroUsize::new(exact_bytes).unwrap();
    let ledger = QueryMemoryLedger::new(tight);
    let memory = ledger.account(QueryMemoryClass::BlockingState, "tight hybrid", tight);
    let task = crate::RuntimeTaskContext::default();
    let context = Some(QueryContext {
        memory: &memory,
        task: &task,
        execution: None,
        io_scope: None,
    });
    let candidates = Candidates::new(
        Inputs {
            vector_scores: &vector,
            text_scores: &text,
            vector_ranks: &vector_ranks,
            text_ranks: &text_ranks,
            vector_window: &vector_window,
            text_window: &text_window,
            mode: SearchMode::Hybrid,
            weights: Default::default(),
        },
        context,
    )
    .unwrap();
    assert_eq!(candidates.values.len(), 2);
    assert_eq!(candidates.values.capacity(), 2);
    assert_eq!(
        candidates
            .values
            .iter()
            .map(|c| c.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "c"]
    );
    drop(candidates);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // One byte short refuses cleanly and refunds everything.
    let too_tight = NonZeroUsize::new(exact_bytes - 1).unwrap();
    let small_ledger = QueryMemoryLedger::new(too_tight);
    let small_memory =
        small_ledger.account(QueryMemoryClass::BlockingState, "too tight", too_tight);
    let small_context = Some(QueryContext {
        memory: &small_memory,
        task: &task,
        execution: None,
        io_scope: None,
    });
    assert!(matches!(
        Candidates::new(
            Inputs {
                vector_scores: &vector,
                text_scores: &text,
                vector_ranks: &vector_ranks,
                text_ranks: &text_ranks,
                vector_window: &vector_window,
                text_window: &text_window,
                mode: SearchMode::Hybrid,
                weights: Default::default(),
            },
            small_context,
        ),
        Err(HawDBError::ResourceBudgetExceeded(_))
    ));
    assert_eq!(small_ledger.snapshot().used_bytes, 0);

    // All-zero scores allocate nothing.
    let zeros = BTreeMap::from([("x".into(), 0.0)]);
    let zero_ranks = Ranks::new(&zeros, None).unwrap();
    let none = Candidates::new(
        Inputs {
            vector_scores: &zeros,
            text_scores: &empty,
            vector_ranks: &zero_ranks,
            text_ranks: &empty_ranks,
            vector_window: &zero_ranks,
            text_window: &empty_ranks,
            mode: SearchMode::Vector,
            weights: Default::default(),
        },
        context,
    )
    .unwrap();
    assert!(none.values.is_empty());
    assert_eq!(none.values.capacity(), 0);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // Cancellation exits cleanly with zero leaked bytes.
    task.cancellation().cancel();
    assert!(matches!(
        Candidates::new(
            Inputs {
                vector_scores: &vector,
                text_scores: &text,
                vector_ranks: &vector_ranks,
                text_ranks: &text_ranks,
                vector_window: &vector_ranks,
                text_window: &text_ranks,
                mode: SearchMode::Hybrid,
                weights: Default::default(),
            },
            context,
        ),
        Err(HawDBError::RuntimeTaskStopped(_))
    ));
    assert_eq!(ledger.snapshot().used_bytes, 0);
}
