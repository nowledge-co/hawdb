// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::RuntimeTaskContext;
use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool, ElasticQueryMemory};
use std::num::NonZeroU64;

fn setup(
    limit: u64,
    hard: u64,
    quantum: u64,
) -> (ElasticMemoryPool, ElasticQueryMemory, RuntimeTaskContext) {
    let nz = |v| NonZeroU64::new(v).unwrap();
    let pool =
        ElasticMemoryPool::new(nz(limit), nz(quantum), NonZeroUsize::new(4).unwrap()).unwrap();
    let policy = ElasticMemoryPolicy::new(nz(1), nz(1), nz(hard)).unwrap();
    let query = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
    let task = query
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    (pool, query, task)
}

fn ledger(task: &RuntimeTaskContext) -> QueryMemoryLedger {
    QueryMemoryLedger::for_query(&crate::ExecutionMemoryConfig::default(), Some(task)).unwrap()
}

fn account(ledger: &QueryMemoryLedger) -> QueryMemoryAccount {
    ledger.account(
        QueryMemoryClass::BlockingState,
        "test",
        NonZeroUsize::new(1024).unwrap(),
    )
}

#[test]
fn elastic_query_root_enforces_hard_cap_and_grows_past_initial_target() {
    let (pool, query, task) = setup(128, 64, 16);
    let ledger = ledger(&task);
    assert_eq!(ledger.budget_bytes().get(), 64);
    let account = account(&ledger);
    let mut lease = account.reserve(33).unwrap();
    assert_eq!(query.snapshot().used_bytes, 48);
    assert_eq!(ledger.snapshot().used_bytes, 33);
    assert!(lease.grow(32).is_err());
    lease.grow(31).unwrap();
    assert_eq!(pool.snapshot().granted_bytes, 64);
    drop(lease);
    drop(query);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn multiple_roots_and_children_share_one_admission() {
    let (_, query, task) = setup(128, 64, 1);
    let first = ledger(&task);
    let second = ledger(&task.child());
    let a = account(&first);
    let b = account(&second);
    let a_live = a.reserve(40).unwrap();
    assert!(b.reserve(25).is_err());
    let b_live = b.reserve(24).unwrap();
    assert_eq!(query.snapshot().used_bytes, 64);
    drop(a_live);
    assert_eq!(query.snapshot().used_bytes, 24);
    drop(b_live);
    assert_eq!(query.snapshot().used_bytes, 0);
}

#[test]
fn subaccounts_and_transfers_do_not_double_charge_the_pool() {
    let (_, query, task) = setup(64, 64, 1);
    let ledger = ledger(&task);
    let account = account(&ledger);
    let sub = account.sub_account(NonZeroUsize::new(32).unwrap()).unwrap();
    let live = sub.reserve(32).unwrap();
    assert_eq!(query.snapshot().used_bytes, 32);
    drop((sub, live));
    let target = ledger.account(
        QueryMemoryClass::PipelineBatch,
        "output",
        NonZeroUsize::new(64).unwrap(),
    );
    let mut source_lease = account.reserve(64).unwrap();
    let mut target_lease = target.reserve(0).unwrap();
    source_lease.transfer_to(64, &mut target_lease, 64).unwrap();
    assert_eq!(query.snapshot().used_bytes, 64);
    drop(target_lease);
    assert_eq!(query.snapshot().used_bytes, 0);
}

#[test]
fn retained_ledger_lease_outlives_query_and_releases_domain_capacity() {
    let (pool, query, task) = setup(64, 64, 16);
    let ledger = ledger(&task);
    let account = account(&ledger);
    let mut result = account.reserve(40).unwrap();
    drop((query, ledger, account, task));
    assert_eq!(pool.snapshot().retained_owners, 1);
    assert_eq!(pool.snapshot().granted_bytes, 48);
    assert!(result.grow(1).is_err());
    drop(result);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn speculative_quantum_refusal_retries_exact_live_requirement() {
    let (pool, first, first_task) = setup(100, 100, 32);
    let nz = |v| NonZeroU64::new(v).unwrap();
    let second = pool
        .request(ElasticMemoryPolicy::new(nz(1), nz(1), nz(100)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let held = second.reserve(70).unwrap();
    second.release_unused();
    let root = ledger(&first_task);
    let account = account(&root);
    // 32 bytes would exceed the pool; the 25-byte request is still viable.
    let lease = account.reserve(25).unwrap();
    assert_eq!(root.snapshot().used_bytes, 25);
    assert!(pool.snapshot().granted_bytes <= 100);
    drop((lease, held, first, second));
}

#[test]
fn rejected_growth_does_not_mutate_root_or_account_counters() {
    let (pool, query, task) = setup(64, 64, 1);
    let root = ledger(&task);
    let account = account(&root);
    let _live = account.reserve(16).unwrap();
    pool.set_growth_paused(true);
    query.reclaim_unused();
    let before = root.snapshot();
    assert!(account.reserve(49).is_err());
    assert_eq!(root.snapshot(), before);
    assert!(account.reserve(1).is_err());
    assert_eq!(root.snapshot(), before);
}

#[test]
fn configuration_hard_limit_and_governor_admission_cannot_be_widened() {
    let (_, query, task) = setup(64, 64, 1);
    let memory = crate::ExecutionMemoryConfig {
        query_memory_bytes: NonZeroUsize::new(8).unwrap(),
        ..Default::default()
    };
    let root = QueryMemoryLedger::for_query(&memory, Some(&task)).unwrap();
    assert!(account(&root).reserve(9).is_err());
    let task = task.with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(128, 128));
    assert!(QueryMemoryLedger::for_query(&memory, Some(&task)).is_err());
    assert!(query.bind_task_context(task).is_err());
}

#[test]
fn contended_unit_admission_reduces_batch_without_losing_progress_headroom() {
    let (pool, first, task) = setup(64, 64, 1);
    let nz = |v| NonZeroU64::new(v).unwrap();
    let second = pool
        .request(ElasticMemoryPolicy::new(nz(1), nz(1), nz(64)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let other = second.reserve(40).unwrap();
    let root = ledger(&task);
    let account = account(&root);
    let mut lease = account.reserve(0).unwrap();
    let units = lease.grow_up_to_units(64, 1, 8);
    assert!(units > 0 && units <= 24);
    assert_eq!(root.snapshot().used_bytes, units);
    assert!(root.snapshot().used_bytes + 8 <= root.snapshot().budget_bytes);
    assert_eq!(first.snapshot().used_bytes, units as u64);
    drop((lease, other));
}

#[test]
fn elastic_pool_refusal_reclaims_query_cache_before_retrying() {
    struct Cache(std::sync::Mutex<Option<QueryMemoryLease>>);
    impl QueryMemoryReclaimer for Cache {
        fn reclaim(&self, _needed: usize) -> usize {
            let lease = self.0.lock().unwrap().take();
            let bytes = lease.as_ref().map_or(0, QueryMemoryLease::bytes);
            drop(lease);
            bytes
        }
    }
    let (pool, query, task) = setup(128, 128, 1);
    let ledger = ledger(&task);
    let cache = Arc::new(Cache(std::sync::Mutex::new(Some(
        account(&ledger).reserve(64).unwrap(),
    ))));
    let _registration = ledger
        .register_reclaimer(Arc::downgrade(&cache) as std::sync::Weak<dyn QueryMemoryReclaimer>);
    let n = |value| NonZeroU64::new(value).unwrap();
    let competitor = pool
        .request(ElasticMemoryPolicy::new(n(32), n(32), n(32)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    // The root hard cap permits 128 bytes, but the other query leaves only
    // 96 globally. The mandatory reservation must reclaim outside its lock.
    let mandatory = account(&ledger).reserve(64).unwrap();
    assert!(cache.0.lock().unwrap().is_none());
    assert_eq!(ledger.snapshot().used_bytes, 64);
    assert_eq!(pool.snapshot().granted_bytes, 96);
    drop((mandatory, competitor, query));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn nested_prepaid_children_refuse_new_growth_after_owner_closure() {
    let (pool, query, task) = setup(256, 256, 1);
    let ledger = ledger(&task);
    let root = account(&ledger);
    let child = root.sub_account(NonZeroUsize::new(128).unwrap()).unwrap();
    let nested = child.sub_account(NonZeroUsize::new(64).unwrap()).unwrap();
    let mut live = nested.reserve(16).unwrap();
    let (quantum, closed) = nested.ledger.elastic_batch_policy().unwrap();
    assert_eq!(
        quantum, 0,
        "prepaid children must not recharge the root controller"
    );
    assert_eq!(query.snapshot().used_bytes, 128);
    drop(query);
    assert!(closed.load(std::sync::atomic::Ordering::Acquire));
    assert!(nested.reserve(1).is_err());
    assert!(child.reserve(1).is_err());
    assert!(live.grow(1).is_err());
    assert_eq!(live.bytes(), 16);
    assert_eq!(nested.ledger.snapshot().used_bytes, 16);
    assert_eq!(pool.snapshot().granted_bytes, 128);
    drop((live, nested, child, root));
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn spill_summary_waits_for_merge_children_and_survives_unwind() {
    let (pool, query, task) = setup(1 << 20, 1 << 20, 4096);
    let ledger = ledger(&task);
    let memory = crate::ExecutionMemoryConfig::default();
    let spill = crate::kernel::SpillBudgetTracker::with_ledger("summary-test", &memory, &ledger);
    let child = spill.for_merge(NonZeroUsize::new(4096).unwrap()).unwrap();
    spill.seed_usage(123, 2);
    drop(spill);
    assert_eq!(query.memory_events().completed_spill_trackers, 0);
    child.seed_usage(456, 3);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _child = child;
        panic!("spill worker failed");
    }));
    assert!(panic.is_err());
    let events = query.memory_events();
    assert_eq!(events.completed_spill_trackers, 1);
    assert_eq!(events.logical_spill_bytes, 456);
    assert_eq!(events.spill_runs, 3);
    let attribution = query.observation().report().spill_attribution;
    let entry = attribution.operators[0].unwrap();
    assert_eq!(entry.operator, "summary-test");
    assert_eq!(entry.counters.settled_trackers, 1);
    assert_eq!(entry.counters.logical_bytes, 456);
    assert_eq!(entry.counters.created_runs, 3);
    assert_eq!(attribution.operators.iter().flatten().count(), 1);
    assert_eq!(attribution.overflow, Default::default());
    drop((ledger, task, query));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn cached_debits_share_the_last_credit_and_cannot_refill_or_outlive_the_owner() {
    let (pool, query, task) = setup(128, 64, 16);
    let ledger = ledger(&task);
    let a = account(&ledger);
    let b = account(&ledger);
    let seed = a.reserve(1).unwrap();
    assert_eq!(query.snapshot().used_bytes, 16);
    let small = ledger.account(QueryMemoryClass::BlockingState, "small", NonZeroUsize::MIN);
    assert!(!small.reserve(0).unwrap().try_grow_from_credit(2));
    let start = std::sync::Barrier::new(2);
    let debit = |mut lease: QueryMemoryLease| {
        start.wait();
        let ok = lease.try_grow_from_credit(10);
        (lease, ok)
    };
    let ((mut left, first), (right, second)) = std::thread::scope(|scope| {
        let worker = scope.spawn(|| debit(a.reserve(0).unwrap()));
        let other = debit(b.reserve(0).unwrap());
        (worker.join().unwrap(), other)
    });
    assert_ne!(first, second);
    assert_eq!(ledger.snapshot().used_bytes, 11);
    assert_eq!(query.snapshot().used_bytes, 16);
    assert!(!left.try_grow_from_credit(6));
    assert!(left.try_grow_from_credit(4));
    drop(query);
    assert!(!left.try_grow_from_credit(1));
    assert_eq!(ledger.snapshot().used_bytes, 15);
    drop((left, right, seed));
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn local_reclaim_keeps_freed_credit_for_retry_under_growth_pause() {
    struct Cache(std::sync::Mutex<Option<QueryMemoryLease>>);
    impl QueryMemoryReclaimer for Cache {
        fn reclaim(&self, _needed: usize) -> usize {
            let lease = self.0.lock().unwrap().take();
            let bytes = lease.as_ref().map_or(0, QueryMemoryLease::bytes);
            drop(lease);
            bytes
        }
    }
    let (pool, query, task) = setup(128, 128, 16);
    let ledger = ledger(&task);
    let cache = Arc::new(Cache(std::sync::Mutex::new(Some(
        account(&ledger).reserve(64).unwrap(),
    ))));
    let _registration = ledger
        .register_reclaimer(Arc::downgrade(&cache) as std::sync::Weak<dyn QueryMemoryReclaimer>);
    // Pause pool growth: if trim_elastic surrendered the reclaimed 64 bytes back
    // to the pool during self.reclaim(), the immediate retry would fail!
    pool.set_growth_paused(true);
    let mandatory = account(&ledger).reserve(48).unwrap();
    assert!(cache.0.lock().unwrap().is_none());
    assert_eq!(ledger.snapshot().used_bytes, 48);
    drop((mandatory, query));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn adaptive_ledger_trims_speculative_credit_to_quantum_for_retained_results() {
    let quantum = 4096u64;
    let hard = 1024 * 1024u64;
    let (pool, query, task) = setup(2 * 1024 * 1024, hard, quantum);
    let ledger = ledger(&task);
    let result_account = ledger.account(
        QueryMemoryClass::ResultMaterialization,
        "retained-result",
        ledger.budget_bytes(),
    );
    let work_account = ledger.account(
        QueryMemoryClass::BlockingState,
        "working-state",
        ledger.budget_bytes(),
    );

    let retained_a = result_account.reserve(4096).unwrap();
    let retained_b = result_account.reserve(4096).unwrap();
    // Grow repeatedly across refills so adaptive ledger step widens above 1 * quantum.
    let mut work_leases = Vec::new();
    for _ in 0..24 {
        work_leases.push(work_account.reserve(4096).unwrap());
    }
    // Release working memory while keeping small retained results live.
    drop(work_leases);
    // Explicit handoff trim must release speculative adaptive hysteresis down to
    // quantum alignment (`8 KiB` for `8 KiB` retained) before closing the owner.
    ledger.trim_elastic_to_quantum();
    drop(query);
    assert_eq!(
        pool.snapshot().granted_bytes,
        8192,
        "retained result must not hold speculative adaptive credit after trim_elastic_to_quantum"
    );

    // Dropping one retained lease after the query owner is closed must trim
    // tightly to quantum alignment without waiting for adaptive hysteresis.
    drop(retained_b);
    assert_eq!(pool.snapshot().granted_bytes, 4096);
    drop(retained_a);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}
