// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn nz(bytes: u64) -> NonZeroU64 {
    NonZeroU64::new(bytes).unwrap()
}
fn policy(floor: u64, initial: u64, hard: u64) -> ElasticMemoryPolicy {
    ElasticMemoryPolicy::new(nz(floor), nz(initial), nz(hard)).unwrap()
}
fn pool(limit: u64, quantum: u64) -> ElasticMemoryPool {
    ElasticMemoryPool::new(nz(limit), nz(quantum), NonZeroUsize::new(8).unwrap()).unwrap()
}
fn admit(pool: &ElasticMemoryPool, policy: ElasticMemoryPolicy) -> ElasticQueryMemory {
    pool.request(policy).unwrap().try_admit().unwrap().unwrap()
}

#[test]
fn async_notifications_follow_selected_waiters_after_refund_and_queue_changes() {
    use std::future::Future;
    use std::task::{Context, Poll, Wake, Waker};

    struct WakeProbe {
        pool: ElasticMemoryPool,
        count: AtomicUsize,
    }
    impl Wake for WakeProbe {
        fn wake(self: Arc<Self>) {
            assert!(self.pool.inner.state.try_lock().is_ok());
            self.count.fetch_add(1, Ordering::Relaxed);
        }
    }

    let pool = pool(128, 8);
    let holder = admit(&pool, policy(128, 128, 128));
    let mut first = pool.request(policy(16, 16, 16)).unwrap();
    let mut second = pool.request(policy(16, 16, 16)).unwrap();
    let mut third = pool.request(policy(16, 16, 16)).unwrap();
    let mut first_signal = first.admission_notification().unwrap();
    let mut second_signal = second.admission_notification().unwrap();
    let mut third_signal = third.admission_notification().unwrap();
    let first_wake = Arc::new(WakeProbe {
        pool: pool.clone(),
        count: AtomicUsize::new(0),
    });
    let third_wake = Arc::new(WakeProbe {
        pool: pool.clone(),
        count: AtomicUsize::new(0),
    });
    let first_waker = Waker::from(first_wake.clone());
    let third_waker = Waker::from(third_wake.clone());
    let mut first_context = Context::from_waker(&first_waker);
    let mut third_context = Context::from_waker(&third_waker);
    let mut first_poll = std::pin::pin!(first_signal.notified());
    let mut third_poll = std::pin::pin!(third_signal.notified());
    assert_eq!(first_poll.as_mut().poll(&mut first_context), Poll::Pending);
    assert_eq!(third_poll.as_mut().poll(&mut third_context), Poll::Pending);

    pool.set_growth_paused(true);
    drop(holder);
    assert_eq!(first_wake.count.load(Ordering::Relaxed), 0);
    pool.set_growth_paused(false);
    assert_eq!(first_wake.count.load(Ordering::Relaxed), 1);
    assert_eq!(third_wake.count.load(Ordering::Relaxed), 0);
    assert_eq!(
        first_poll.as_mut().poll(&mut first_context),
        Poll::Ready(())
    );

    let active = first.try_admit().unwrap().unwrap();
    // The signal arrives before the second Waker is registered.
    let mut second_poll = std::pin::pin!(second_signal.notified());
    assert_eq!(
        second_poll.as_mut().poll(&mut first_context),
        Poll::Ready(())
    );
    drop(second);
    assert_eq!(third_wake.count.load(Ordering::Relaxed), 1);
    assert_eq!(
        third_poll.as_mut().poll(&mut third_context),
        Poll::Ready(())
    );
    let third_owner = third.try_admit().unwrap().unwrap();
    assert_eq!(pool.inner.async_waiters.load(Ordering::Acquire), 0);
    drop((active, third_owner));
    assert_eq!(pool.snapshot().granted_bytes, 0);

    let holder = admit(&pool, policy(128, 128, 128));
    let mut waiting = pool.request(policy(16, 16, 16)).unwrap();
    let mut signal = waiting.admission_notification().unwrap();
    let mut notified = std::pin::pin!(signal.notified());
    assert_eq!(notified.as_mut().poll(&mut first_context), Poll::Pending);
    drop(holder);
    assert_eq!(first_wake.count.load(Ordering::Relaxed), 2);
    assert_eq!(notified.as_mut().poll(&mut first_context), Poll::Ready(()));
    let admitted = waiting.try_admit().unwrap().unwrap();
    drop(admitted);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn pending_workspace_waits_for_full_capacity_and_retains_original_queue_age() {
    let pool = pool(128, 8);
    let other = admit(&pool, policy(96, 120, 128));
    let mut first = pool.request(policy(8, 12, 80)).unwrap();
    let mut second = pool.request(policy(48, 48, 48)).unwrap();
    assert!(first.set_pending_workspace(nz(40)).unwrap());
    assert!(!first.set_pending_workspace(nz(73)).unwrap());
    assert_eq!(first.observation().unwrap().report().memory.used_bytes, 0);
    assert_eq!(pool.snapshot().granted_bytes, 120);
    assert!(first.try_admit().unwrap().is_none());
    assert_eq!(other.reclaim_to_floor(), 24);
    assert!(first.try_admit().unwrap().is_none());
    drop(other);
    assert!(second.try_admit().unwrap().is_none());
    let owner = first.try_admit().unwrap().unwrap();
    assert_eq!(owner.snapshot().granted_bytes, 48);
    assert_eq!(owner.observation().report().protected_floor_bytes, 48);
    let lease = owner.reserve(40).unwrap();
    assert_eq!(owner.release_unused(), 0);
    assert_eq!(owner.reserve(8).unwrap().bytes(), 8);
    drop((lease, owner, second));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn idle_capacity_grows_beyond_initial_target_but_not_hard_limit() {
    let pool = pool(100, 8);
    let query = admit(&pool, policy(8, 16, 80));
    let mut lease = query.reserve(65).unwrap();
    assert_eq!(pool.snapshot().granted_bytes, 72);
    assert_eq!(query.snapshot().used_bytes, 65);
    lease.grow(15).unwrap();
    assert_eq!(lease.grow(1), Err(ElasticMemoryError::HardLimit));
    assert_eq!(query.snapshot().used_bytes, 80);
    assert_eq!(pool.snapshot().granted_bytes, 80);
    drop((lease, query));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn clean_reclaimer_callbacks_cannot_publish_capacity_without_release() {
    #[derive(Debug)]
    struct Noop(AtomicU64);
    impl ElasticMemoryReclaimer for Noop {
        fn reclaim(&self, _: u64) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let pool = pool(64, 1);
    let cache = admit(&pool, policy(1, 64, 64));
    let live = cache.reserve(64).unwrap();
    let donor = Arc::new(Noop(AtomicU64::new(0)));
    let callback: Arc<dyn ElasticMemoryReclaimer> = donor.clone();
    cache.register_reclaimer(Arc::downgrade(&callback)).unwrap();
    let mut request = pool.request(policy(16, 16, 32)).unwrap();
    assert!(request.try_admit().unwrap().is_none());
    assert_eq!(donor.0.load(Ordering::Relaxed), 1);
    assert_eq!(pool.snapshot().granted_bytes, 64);
    drop((callback, donor));
    assert!(request.try_admit().unwrap().is_none());
    drop(live);
    let query = request.try_admit().unwrap().unwrap();
    drop((query, cache));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn local_draws_do_not_coordinate_with_pool() {
    let pool = pool(64, 8);
    let query = admit(&pool, policy(8, 64, 64));
    // Holding the global lock must not block allocations or releases that fit
    // the grant and do not need reclamation. A hidden pool lock deadlocks here.
    let _global = lock(&pool.inner.state);
    for _ in 0..100 {
        let mut lease = query.reserve(8).unwrap();
        lease.grow(8).unwrap();
        lease.shrink(4);
    }
}

#[test]
fn reclaim_requests_are_not_free_capacity_until_actual_release() {
    let pool = pool(100, 4);
    let large = admit(&pool, policy(10, 100, 100));
    let mut live = large.reserve(100).unwrap();
    let mut request = pool.request(policy(20, 20, 100)).unwrap();
    assert!(request.try_admit().unwrap().is_none());
    assert_eq!(large.target_bytes(), 80);
    assert_eq!(large.reclaim_unused(), 0);
    assert_eq!(pool.snapshot().granted_bytes, 100);
    live.shrink(20);
    assert_eq!(pool.snapshot().granted_bytes, 80);
    let small = request.try_admit().unwrap().unwrap();
    assert_eq!(small.snapshot().granted_bytes, 20);
    assert_eq!(pool.snapshot().granted_bytes, 100);
    assert!(large.reserve(1).is_err());
}

#[test]
fn unused_credits_are_reclaimed_without_touching_live_state() {
    let pool = pool(100, 4);
    let query = admit(&pool, policy(10, 100, 100));
    let live = query.reserve(30).unwrap();
    let mut request = pool.request(policy(40, 40, 100)).unwrap();
    assert_eq!(query.reclaim_unused(), 40);
    assert_eq!(query.snapshot().used_bytes, 30);
    let other = request.try_admit().unwrap().unwrap();
    assert_eq!(other.snapshot().granted_bytes, 40);
    drop(live);
}

#[test]
fn queue_cancellation_restores_targets_and_does_not_bypass_fifo() {
    let pool = pool(100, 4);
    let query = admit(&pool, policy(10, 100, 100));
    let first = pool.request(policy(40, 40, 100)).unwrap();
    let mut second = pool.request(policy(10, 10, 100)).unwrap();
    assert_eq!(query.target_bytes(), 60);
    query.reclaim_unused();
    assert!(second.try_admit().unwrap().is_none());
    drop(first);
    let other = second.try_admit().unwrap().unwrap();
    assert_eq!(other.snapshot().granted_bytes, 10);
    assert_eq!(pool.snapshot().pending_queries, 0);
    assert!(matches!(
        second.try_admit(),
        Err(ElasticMemoryError::Closed)
    ));
}

#[test]
fn retained_leases_outlive_execution_and_block_new_admission() {
    let pool = pool(100, 4);
    let query = admit(&pool, policy(20, 100, 100));
    let mut result = query.reserve(70).unwrap();
    drop(query);
    assert_eq!(pool.snapshot().active_queries, 0);
    assert_eq!(pool.snapshot().retained_owners, 1);
    assert_eq!(pool.snapshot().granted_bytes, 70);
    assert_eq!(result.grow(1), Err(ElasticMemoryError::Closed));
    let mut request = pool.request(policy(40, 40, 100)).unwrap();
    assert!(request.try_admit().unwrap().is_none());
    result.shrink(10);
    let other = request.try_admit().unwrap().unwrap();
    drop(result);
    assert_eq!(pool.snapshot().retained_owners, 0);
    assert_eq!(pool.snapshot().granted_bytes, 40);
    drop(other);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn blocked_head_allows_four_small_bypasses_then_protects_returned_capacity() {
    let pool = pool(100, 1);
    let active = admit(&pool, policy(10, 70, 100));
    let mut live = active.reserve(70).unwrap();
    let mut head = pool.request(policy(80, 80, 100)).unwrap();
    for _ in 0..4 {
        assert!(head.try_admit().unwrap().is_none());
        let small = admit(&pool, policy(10, 100, 100));
        assert_eq!(small.snapshot().granted_bytes, 10);
        drop(small);
    }
    let mut fifth = pool.request(policy(10, 10, 100)).unwrap();
    assert!(fifth.try_admit().unwrap().is_none());
    live.shrink(60);
    active.release_unused();
    let oldest = head.try_admit().unwrap().unwrap();
    assert_eq!(oldest.snapshot().granted_bytes, 80);
    let last = fifth.try_admit().unwrap().unwrap();
    drop((last, oldest, live, active));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn pressure_refuses_growth_but_never_revokes_existing_lease() {
    let pool = pool(100, 4);
    let query = admit(&pool, policy(10, 80, 100));
    let mut lease = query.reserve(50).unwrap();
    pool.set_growth_paused(true);
    assert_eq!(query.target_bytes(), 10);
    assert_eq!(query.reclaim_unused(), 30);
    assert_eq!(lease.grow(1), Err(ElasticMemoryError::Capacity));
    assert_eq!(query.snapshot().used_bytes, 50);
    let mut request = pool.request(policy(10, 10, 100)).unwrap();
    assert!(request.try_admit().unwrap().is_none());
    pool.set_growth_paused(false);
    let other = request.try_admit().unwrap().unwrap();
    lease.grow(1).unwrap();
    drop(other);
}

#[test]
fn hard_limit_and_overflow_leave_accounting_unchanged() {
    let pool = pool(u64::MAX, 8);
    let query = admit(&pool, policy(1, 1, u64::MAX));
    let mut lease = query.reserve(u64::MAX).unwrap();
    let before = query.snapshot();
    assert_eq!(lease.grow(1), Err(ElasticMemoryError::HardLimit));
    assert_eq!(before, query.snapshot());
    assert_eq!(pool.snapshot().granted_bytes, u64::MAX);
    lease.shrink(u64::MAX);
    drop(query);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn runtime_permit_growth_preserves_ownership_on_refusal_and_close() {
    let pool = pool(64, 1);
    let query = admit(&pool, policy(1, 1, 64));
    let controller = QueryController(query.inner.clone());
    let mut lease = controller.reserve(16, 64).unwrap();
    lease.try_grow(32, 64).unwrap().unwrap();
    assert_eq!(lease.bytes(), 48);
    assert!(lease.try_grow(17, 64).unwrap().is_err());
    assert_eq!(lease.bytes(), 48);
    assert_eq!(query.snapshot().used_bytes, 48);
    assert!(lease.try_grow(8, 4).unwrap().is_err());
    assert_eq!(lease.bytes(), 48);
    assert!(lease.shrink_to(32));
    lease.try_grow(32, 64).unwrap().unwrap();
    assert_eq!(pool.snapshot().granted_bytes, 64);
    drop(query);
    assert_eq!(lease.try_grow(1, 64), Some(Err(RuntimeMemoryError::Closed)));
    assert_eq!(lease.bytes(), 64);
    assert_eq!(pool.snapshot().retained_owners, 1);
    drop(lease);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn max_min_targets_respect_small_demands_and_distinct_query_weights() {
    let pool = pool(100, 1);
    let a = admit(&pool, policy(10, 10, 100));
    let b = admit(&pool, policy(10, 10, 100));
    let c = admit(&pool, policy(10, 10, 100));
    let a_live = a.reserve(70).unwrap();
    assert!(b.reserve(70).is_err());
    assert_eq!(a.target_bytes(), 45);
    assert_eq!(b.target_bytes(), 45);
    assert_eq!(c.target_bytes(), 10);
    assert!(c.reserve(70).is_err());
    let targets = [a.target_bytes(), b.target_bytes(), c.target_bytes()];
    assert_eq!(targets.iter().sum::<u64>(), 100);
    assert!(targets.iter().all(|t| (33..=34).contains(t)));
    // Merely asking for more never makes the existing 70-byte allocation vanish.
    assert_eq!(a.snapshot().used_bytes, 70);
    drop(a_live);
    assert_eq!(a.snapshot().granted_bytes, a.target_bytes());
}

#[test]
fn owner_capacity_and_identity_exhaustion_are_explicit() {
    let pool = ElasticMemoryPool::new(nz(16), nz(1), NonZeroUsize::MIN).unwrap();
    let request = pool.request(policy(1, 1, 16)).unwrap();
    assert!(matches!(
        pool.request(policy(1, 1, 16)),
        Err(ElasticMemoryError::Capacity)
    ));
    drop(request);
    lock(&pool.inner.state).next_id = u64::MAX;
    assert!(matches!(
        pool.request(policy(1, 1, 16)),
        Err(ElasticMemoryError::IdentityExhausted)
    ));
    assert_eq!(pool.snapshot().pending_queries, 0);
}

#[test]
fn targets_match_round_robin_water_filling_with_and_without_contention() {
    for limit in 3..=16 {
        let pool = pool(limit, 1);
        let owners: Vec<_> = (0..3).map(|_| admit(&pool, policy(1, 1, limit))).collect();
        for a in 0..=6 {
            for b in 0..=6 {
                for c in 0..=6 {
                    let demands = [a, b, c];
                    let mut expected = [1; 3];
                    let mut remaining = limit - 3;
                    while remaining > 0 {
                        let before = remaining;
                        for (target, demand) in expected.iter_mut().zip(demands) {
                            if remaining > 0 && *target < 1 + demand {
                                *target += 1;
                                remaining -= 1;
                            }
                        }
                        if remaining == before {
                            break;
                        }
                    }
                    let state = &mut *lock(&pool.inner.state);
                    for (entry, demand) in state.entries.iter_mut().flatten().zip(demands) {
                        entry.demand = 1 + demand;
                    }
                    state.retarget(limit);
                    assert_eq!(
                        owners.iter().map(|q| q.target_bytes()).collect::<Vec<_>>(),
                        expected
                    );
                }
            }
        }
    }
}

#[test]
fn zero_byte_lease_cannot_affect_reused_slot() {
    let pool = ElasticMemoryPool::new(nz(16), nz(1), NonZeroUsize::MIN).unwrap();
    let query = admit(&pool, policy(1, 1, 16));
    let mut old = query.reserve(0).unwrap();
    drop(query);
    let new = admit(&pool, policy(8, 8, 16));
    assert_eq!(old.grow(1), Err(ElasticMemoryError::Closed));
    drop(old);
    assert_eq!(pool.snapshot().granted_bytes, 8);
    drop(new);
}

#[test]
fn impossible_floor_combination_preserves_active_progress_floor() {
    let pool = pool(100, 4);
    let active = admit(&pool, policy(80, 100, 100));
    let mut request = pool.request(policy(30, 30, 100)).unwrap();
    assert!(request.try_admit().unwrap().is_none());
    pool.set_growth_paused(true);
    active.reclaim_unused();
    assert_eq!(active.snapshot().granted_bytes, 80);
    drop(active);
    pool.set_growth_paused(false);
    assert!(request.try_admit().unwrap().is_some());
}

#[test]
fn panics_release_owned_capacity_without_releasing_other_queries() {
    let pool = pool(100, 4);
    let other = admit(&pool, policy(10, 10, 100));
    let result = std::panic::catch_unwind(|| {
        let query = admit(&pool, policy(10, 10, 100));
        let _lease = query.reserve(50).unwrap();
        panic!("injected failure");
    });
    assert!(result.is_err());
    assert_eq!(pool.snapshot().granted_bytes, 10);
    assert_eq!(pool.snapshot().active_queries, 1);
    drop(other);
}

#[test]
fn concurrent_growth_and_pressure_never_overcommit_or_leak() {
    let pool = pool(256, 8);
    let barrier = Arc::new(std::sync::Barrier::new(5));
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let query = admit(&pool, policy(8, 8, 256));
            let barrier = barrier.clone();
            let pool = pool.clone();
            scope.spawn(move || {
                barrier.wait();
                for index in 0..500 {
                    if let Ok(mut lease) = query.reserve(1 + index % 64) {
                        let _ = lease.grow(index % 32);
                        lease.shrink(index % 8);
                    }
                    query.reclaim_unused();
                    assert!(pool.snapshot().granted_bytes <= 256);
                }
            });
        }
        barrier.wait();
        for index in 0..500 {
            pool.set_growth_paused(index % 2 == 0);
        }
    });
    assert_eq!(pool.snapshot().granted_bytes, 0);
    assert_eq!(pool.snapshot().active_queries, 0);
}

#[test]
fn exhaustive_small_capacity_ownership_transitions() {
    // Independent model: live lease sizes and observed grants, not the pool's
    // internal counters. Enumerate shrink/close orders across every small charge.
    for a_bytes in 0..=8 {
        for b_bytes in 0..=8 {
            for close_first in [false, true] {
                let pool = pool(12, 2);
                let a = admit(&pool, policy(2, 2, 10));
                let b = admit(&pool, policy(2, 2, 10));
                let mut a_lease = a.reserve(a_bytes).ok();
                let mut b_lease = b.reserve(b_bytes).ok();
                let live = |a: &Option<ElasticMemoryLease>, b: &Option<ElasticMemoryLease>| {
                    a.as_ref().map_or(0, ElasticMemoryLease::bytes)
                        + b.as_ref().map_or(0, ElasticMemoryLease::bytes)
                };
                assert!(live(&a_lease, &b_lease) <= pool.snapshot().granted_bytes);
                assert_eq!(
                    a.snapshot().granted_bytes + b.snapshot().granted_bytes,
                    pool.snapshot().granted_bytes
                );
                if close_first {
                    drop((a, b));
                } else {
                    if let Some(lease) = &mut a_lease {
                        lease.shrink(1);
                    }
                    if let Some(lease) = &mut b_lease {
                        lease.shrink(1);
                    }
                    drop((a, b));
                }
                assert_eq!(pool.snapshot().granted_bytes, live(&a_lease, &b_lease));
                drop(a_lease);
                assert_eq!(
                    pool.snapshot().granted_bytes,
                    b_lease.as_ref().map_or(0, ElasticMemoryLease::bytes)
                );
                drop(b_lease);
                assert_eq!(pool.snapshot().granted_bytes, 0);
            }
        }
    }
}

#[test]
fn cancelled_and_expired_waiters_release_queue_ownership() {
    let pool = pool(16, 1);
    let held = admit(&pool, policy(16, 16, 16));
    let task = RuntimeTaskContext::default();
    task.cancellation().cancel();
    let request = pool.request(policy(1, 1, 16)).unwrap();
    assert!(matches!(
        request.admit_waiting(&task, Duration::from_secs(1)),
        Err(ElasticMemoryError::Stopped(_))
    ));
    assert_eq!(pool.snapshot().pending_queries, 0);
    let request = pool.request(policy(1, 1, 16)).unwrap();
    assert!(matches!(
        request.admit_waiting(&RuntimeTaskContext::default(), Duration::ZERO),
        Err(ElasticMemoryError::TimedOut)
    ));
    assert_eq!(pool.snapshot().pending_queries, 0);
    assert_eq!(pool.snapshot().granted_bytes, 16);
    drop(held);
}

#[test]
fn capacity_release_wakes_a_waiting_admission() {
    let pool = pool(16, 1);
    let held = admit(&pool, policy(16, 16, 16));
    let request = pool.request(policy(8, 8, 16)).unwrap();
    std::thread::scope(|scope| {
        let worker = scope.spawn(move || {
            request
                .admit_waiting(&RuntimeTaskContext::default(), Duration::from_secs(5))
                .unwrap()
        });
        drop(held);
        let owner = worker.join().unwrap();
        assert_eq!(pool.snapshot().active_queries, 1);
        assert_eq!(owner.snapshot().granted_bytes, 8);
    });
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn percentage_capacity_is_explicit_validated_and_overflow_safe() {
    let make = |allowance, percent| {
        ElasticMemoryPool::from_allowance_percent(nz(allowance), percent, nz(1), NonZeroUsize::MIN)
    };
    assert_eq!(make(1000, 25).unwrap().snapshot().limit_bytes, 250);
    assert_eq!(
        make(u64::MAX, 100).unwrap().snapshot().limit_bytes,
        u64::MAX
    );
    assert_eq!(
        make(u64::MAX, 50).unwrap().snapshot().limit_bytes,
        u64::MAX / 2
    );
    for percent in [0, 101, 255] {
        assert!(make(1000, percent).is_err());
    }
    assert!(make(1, 1).is_err());
}

#[test]
fn concurrent_waiters_reach_admission_in_fifo_order() {
    let pool = pool(64, 1);
    let requests = (0..4)
        .map(|_| pool.request(policy(8, 8, 64)).unwrap())
        .collect::<Vec<_>>();
    std::thread::scope(|scope| {
        let workers = requests
            .into_iter()
            .rev()
            .map(|request| {
                scope.spawn(move || {
                    request
                        .admit_waiting(&RuntimeTaskContext::default(), Duration::from_secs(5))
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        let owners = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(pool.snapshot().active_queries, 4);
        assert_eq!(pool.snapshot().granted_bytes, 32);
        drop(owners);
    });
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn diagnostics_follow_confirmed_grants_and_retained_custody() {
    let pool = pool(100, 8);
    let query = admit(&pool, policy(8, 16, 100));
    let mut live = query.reserve(65).unwrap();
    let initial = query.diagnostics();
    assert_eq!(initial.initial_grant_bytes, 16);
    assert_eq!(initial.peak_grant_bytes, 72);
    assert_eq!(initial.growth_refusals, 0);
    assert_eq!(initial.released_grant_bytes, 0);
    let competitor = admit(&pool, policy(28, 28, 100));
    assert_eq!(live.grow(8), Err(ElasticMemoryError::Capacity));
    assert_eq!(query.diagnostics().growth_refusals, 1);
    assert_eq!(query.diagnostics().peak_grant_bytes, 72);
    assert_eq!(query.release_unused(), 7);
    assert_eq!(query.diagnostics().released_grant_bytes, 7);
    drop(query);
    let retained = live.diagnostics();
    assert!(retained.closed);
    assert_eq!(retained.queue_duration, initial.queue_duration);
    assert_eq!(retained.initial_grant_bytes, 16);
    assert_eq!(retained.peak_grant_bytes, 72);
    live.shrink(65);
    assert_eq!(live.diagnostics().released_grant_bytes, 72);
    drop((live, competitor));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn nested_phase_floors_protect_workspace_without_double_charging_draws() {
    let pool = pool(100, 1);
    let query = admit(&pool, policy(10, 20, 100));
    let outer = query.enter_phase(nz(30)).unwrap();
    let inner = query.enter_phase(nz(20)).unwrap();
    assert_eq!(pool.snapshot().granted_bytes, 60);
    let live = query.reserve(45).unwrap();
    assert_eq!(pool.snapshot().granted_bytes, 60);
    assert_eq!(query.release_unused(), 0);
    pool.set_growth_paused(true);
    assert_eq!(query.reclaim_unused(), 0);
    assert_eq!(query.target_bytes(), 60);
    drop(outer);
    assert_eq!(pool.snapshot().granted_bytes, 45);
    drop(live);
    assert_eq!(pool.snapshot().granted_bytes, 30);
    drop(inner);
    assert_eq!(pool.snapshot().granted_bytes, 10);
    drop(query);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn phase_refusal_preserves_previous_floor_and_waiter_capacity() {
    let pool = pool(100, 1);
    let query = admit(&pool, policy(10, 20, 100));
    let phase = query.enter_phase(nz(20)).unwrap();
    let pending = pool.request(policy(60, 60, 100)).unwrap();
    assert!(matches!(
        query.enter_phase(nz(20)),
        Err(ElasticMemoryError::Capacity)
    ));
    assert!(matches!(
        query.enter_phase(nz(u64::MAX)),
        Err(ElasticMemoryError::HardLimit)
    ));
    assert_eq!(query.snapshot().granted_bytes, 30);
    assert_eq!(query.release_unused(), 0);
    drop(pending);
    let next = query.enter_phase(nz(20)).unwrap();
    assert_eq!(query.snapshot().granted_bytes, 50);
    drop((phase, next, query));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn phase_guards_do_not_retain_unused_capacity_after_query_close_or_touch_reused_slots() {
    let pool = pool(32, 1);
    let query = admit(&pool, policy(4, 4, 32));
    let phase = query.enter_phase(nz(20)).unwrap();
    let live = query.reserve(8).unwrap();
    drop(query);
    assert_eq!(pool.snapshot().granted_bytes, 8);
    drop(live);
    assert_eq!(pool.snapshot().granted_bytes, 0);
    let replacement = admit(&pool, policy(4, 32, 32));
    drop(phase);
    assert_eq!(replacement.snapshot().granted_bytes, 32);
    drop(replacement);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn bound_task_safe_point_returns_only_unused_credit_and_preserves_phase_floor() {
    let pool = pool(100, 1);
    let query = admit(&pool, policy(10, 100, 100));
    let phase = query.enter_phase(nz(20)).unwrap();
    let task = query
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    let live = query.reserve(20).unwrap();
    let mut pending = pool.request(policy(60, 60, 100)).unwrap();
    assert!(pending.try_admit().unwrap().is_none());
    assert_eq!(task.reclaim_unused_memory(), 60);
    let other = pending.try_admit().unwrap().unwrap();
    pool.set_growth_paused(true);
    assert_eq!(task.reclaim_unused_memory(), 10);
    assert_eq!(query.snapshot().granted_bytes, 30);
    assert_eq!(query.snapshot().used_bytes, 20);
    drop((phase, query));
    assert_eq!(task.reclaim_unused_memory(), 0);
    assert_eq!(pool.snapshot().granted_bytes, 80);
    drop((live, other, task));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn phase_exit_returns_credit_when_its_last_live_allocation_drops() {
    let pool = pool(64, 1);
    let query = admit(&pool, policy(8, 8, 64));
    let phase = query.enter_phase(nz(8)).unwrap();
    let live = query.reserve(16).unwrap();
    drop(phase);
    assert_eq!(query.snapshot().used_bytes, 16);
    assert_eq!(query.snapshot().granted_bytes, 16);
    drop(live);
    assert_eq!(query.snapshot().used_bytes, 0);
    assert_eq!(query.snapshot().granted_bytes, 8);
    drop(query);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn parallel_phase_guards_sum_floors_and_unwind_returns_them() {
    let pool = pool(64, 1);
    let query = admit(&pool, policy(8, 8, 64));
    let ready = std::sync::Barrier::new(5);
    let release = std::sync::Barrier::new(5);
    let during = std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let phase = query.enter_phase(nz(8)).unwrap();
                let live = query.reserve(8).unwrap();
                ready.wait();
                release.wait();
                drop((phase, live));
            });
        }
        ready.wait();
        let snapshot = query.snapshot();
        release.wait();
        snapshot
    });
    assert_eq!(during.granted_bytes, 40);
    assert_eq!(during.used_bytes, 32);
    assert_eq!(query.snapshot().granted_bytes, 8);
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _phase = query.enter_phase(nz(16)).unwrap();
        let _live = query.reserve(16).unwrap();
        panic!("phase failure");
    }));
    assert!(unwound.is_err());
    assert_eq!(query.snapshot().granted_bytes, 8);
    drop(query);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn phase_entry_protects_existing_live_state_plus_new_workspace() {
    let pool = pool(100, 1);
    let query = admit(&pool, policy(10, 10, 100));
    let live = query.reserve(60).unwrap();
    let phase = query.enter_phase(nz(20)).unwrap();
    assert_eq!(query.snapshot().granted_bytes, 80);
    assert_eq!(query.snapshot().used_bytes, 60);
    let workspace = query.reserve(20).unwrap();
    assert_eq!(query.snapshot().granted_bytes, 80);
    assert!(matches!(
        query.enter_phase(nz(21)),
        Err(ElasticMemoryError::HardLimit)
    ));
    drop(phase);
    assert_eq!(query.snapshot().granted_bytes, 80);
    drop(workspace);
    query.release_unused();
    assert_eq!(query.snapshot().granted_bytes, 60);
    drop((live, query));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn observations_preserve_history_without_retaining_queue_slots_or_grants() {
    let pool = ElasticMemoryPool::new(nz(64), nz(1), NonZeroUsize::new(1).unwrap()).unwrap();
    let pending = pool.request(policy(8, 16, 64)).unwrap();
    let cancelled = pending.observation().unwrap();
    assert!(cancelled.report().queued);
    assert_eq!(cancelled.report().memory.granted_bytes, 0);
    drop(pending);
    assert!(!cancelled.report().queued);
    assert!(cancelled.report().diagnostics.closed);
    assert_eq!(cancelled.report().protected_floor_bytes, 0);
    assert_eq!(pool.snapshot().pending_queries, 0);

    let owner = admit(&pool, policy(8, 16, 64));
    let observation = owner.observation();
    let live = owner.reserve(8).unwrap();
    let report = observation.report();
    assert_eq!(report.protected_floor_bytes, 8);
    assert_eq!(report.unused_grant_bytes, 8);
    assert_eq!(report.retained_charge_bytes, 0);
    assert!(!report.queued);
    drop(owner);
    let retained = observation.report();
    assert!(retained.diagnostics.closed);
    assert_eq!(retained.memory.granted_bytes, 8);
    assert_eq!(retained.retained_charge_bytes, 8);
    assert_eq!(retained.unused_grant_bytes, 0);
    assert_eq!(retained.protected_floor_bytes, 0);
    drop(live);
    assert_eq!(observation.report().memory.granted_bytes, 0);
    assert_eq!(observation.report().retained_charge_bytes, 0);
    assert_eq!(pool.snapshot().retained_owners, 0);

    let replacement = admit(&pool, policy(8, 64, 64));
    assert_eq!(observation.report().memory.granted_bytes, 0);
    assert_eq!(cancelled.report().memory.granted_bytes, 0);
    drop((observation, cancelled));
    assert_eq!(replacement.snapshot().granted_bytes, 64);
    drop(replacement);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn refused_draws_preserve_causes_and_retained_events() {
    let pool = pool(64, 1);
    let owner = admit(&pool, policy(8, 8, 32));
    let mut live = owner.reserve(8).unwrap();
    assert_eq!(live.grow(25), Err(ElasticMemoryError::HardLimit));
    pool.set_growth_paused(true);
    assert_eq!(live.grow(1), Err(ElasticMemoryError::Capacity));
    assert_eq!(owner.snapshot().used_bytes, 8);
    assert_eq!(owner.snapshot().granted_bytes, 8);
    let events = owner.memory_events();
    assert_eq!(events.hard_limit_refusals, 1);
    assert_eq!(events.capacity_refusals, 1);
    assert_eq!(events.reclaim_attempts, 1);
    assert_eq!(events.reclaim_callback_passes, 0);
    assert_eq!(events.recovered_retries, 0);
    assert_eq!(events.last_refusal, Some(ElasticMemoryError::Capacity));
    drop(owner);
    assert_eq!(live.grow(1), Err(ElasticMemoryError::Closed));
    assert_eq!(live.memory_events().closed_refusals, 1);
    assert_eq!(
        live.memory_events().last_refusal,
        Some(ElasticMemoryError::Closed)
    );
    assert_eq!(pool.snapshot().granted_bytes, 8);
    drop(live);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[derive(Debug)]
struct Donor {
    owner: Arc<ElasticQueryMemory>,
    allocation: Mutex<Option<ElasticMemoryLease>>,
}

impl ElasticMemoryReclaimer for Donor {
    fn reclaim(&self, _: u64) {
        drop(lock(&self.allocation).take());
        self.owner.release_unused();
    }
}

#[test]
fn donor_recovery_is_distinct_from_terminal_failure_for_draws_and_phases() {
    for phase in [false, true] {
        let pool = pool(64, 1);
        let owner = admit(&pool, policy(8, 8, 64));
        let donor_owner = Arc::new(admit(&pool, policy(1, 56, 64)));
        let donor: Arc<dyn ElasticMemoryReclaimer> = Arc::new(Donor {
            allocation: Mutex::new(Some(donor_owner.reserve(56).unwrap())),
            owner: donor_owner.clone(),
        });
        donor_owner
            .register_reclaimer(Arc::downgrade(&donor))
            .unwrap();
        if phase {
            let guard = owner.enter_phase(nz(16)).unwrap();
            let live = owner.reserve(24).unwrap();
            assert_eq!(owner.snapshot().used_bytes, 24);
            drop((live, guard));
        } else {
            let live = owner.reserve(16).unwrap();
            assert_eq!(owner.snapshot().used_bytes, 16);
            drop(live);
        }
        let events = owner.memory_events();
        assert_eq!(events.capacity_refusals, 1);
        assert_eq!(events.phase_refusals, u64::from(phase));
        assert_eq!(events.reclaim_attempts, 1);
        assert_eq!(events.reclaim_callback_passes, 1);
        assert_eq!(events.reclaim_requested_bytes, 16);
        assert_eq!(events.donor_released_bytes, 55);
        assert_eq!(events.recovered_retries, 1);
        assert_eq!(events.last_refusal, Some(ElasticMemoryError::Capacity));
        drop((owner, donor, donor_owner));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }
}

#[test]
fn compaction_events_are_separate_from_created_runs_and_saturate() {
    let pool = pool(64, 8);
    let query = admit(&pool, policy(8, 16, 64));
    let controller = QueryController(query.inner.clone());
    controller.record_query_spill_pass(true);
    controller.record_query_spill_pass(false);
    controller.record_query_spill(1024, 8);
    let events = query.memory_events();
    assert_eq!(events.completed_compaction_passes, 1);
    assert_eq!(events.interrupted_compaction_passes, 1);
    assert_eq!(events.spill_runs, 8);
    lock(&query.inner.state).events.completed_compaction_passes = u64::MAX;
    controller.record_query_spill_pass(true);
    assert_eq!(query.memory_events().completed_compaction_passes, u64::MAX);
}

#[test]
fn spill_attribution_is_bounded_and_overflow_preserves_query_totals() {
    let pool = pool(64, 8);
    let query = admit(&pool, policy(8, 16, 64));
    let observation = query.observation();
    let controller = QueryController(query.inner.clone());
    for (index, label) in ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"]
        .into_iter()
        .enumerate()
    {
        controller.record_query_operator_spill_pass(label, index % 2 == 0);
        controller.record_query_operator_spill(label, index as u64 + 1, 2);
    }
    // Existing labels remain attributed after capacity is exhausted. Legacy
    // callbacks lack a label and share the explicit overflow bucket.
    controller.record_query_operator_spill("a", 10, 3);
    controller.record_query_spill(7, 1);
    controller.record_query_spill_pass(false);
    drop((controller, query));
    assert_eq!(pool.snapshot().granted_bytes, 0);
    let report = observation.report();
    let attribution = report.spill_attribution;
    assert_eq!(attribution.operators.iter().flatten().count(), 8);
    assert_eq!(attribution.operators[0].unwrap().operator, "a");
    assert_eq!(attribution.operators[0].unwrap().counters.logical_bytes, 11);
    assert_eq!(
        attribution.overflow,
        ElasticSpillCounters {
            settled_trackers: 3,
            logical_bytes: 26,
            created_runs: 5,
            completed_compaction_passes: 1,
            interrupted_compaction_passes: 2,
        }
    );
    let all = attribution
        .operators
        .into_iter()
        .flatten()
        .map(|entry| entry.counters)
        .chain([attribution.overflow])
        .collect::<Vec<_>>();
    assert_eq!(all.iter().map(|entry| entry.logical_bytes).sum::<u64>(), 72);
    assert_eq!(report.events.logical_spill_bytes, 72);
    assert_eq!(
        all.iter().map(|entry| entry.created_runs).sum::<u64>(),
        report.events.spill_runs
    );
    assert_eq!(
        all.iter().map(|entry| entry.settled_trackers).sum::<u64>(),
        report.events.completed_spill_trackers
    );
    assert_eq!(
        all.iter()
            .map(|entry| entry.completed_compaction_passes)
            .sum::<u64>(),
        report.events.completed_compaction_passes
    );
    assert_eq!(
        all.iter()
            .map(|entry| entry.interrupted_compaction_passes)
            .sum::<u64>(),
        report.events.interrupted_compaction_passes
    );
}

#[test]
fn spill_attribution_saturates_and_concurrent_operators_remain_distinct() {
    let pool = pool(64, 8);
    let query = admit(&pool, policy(8, 16, 64));
    std::thread::scope(|scope| {
        for label in ["sort", "join", "aggregate", "graph"] {
            let controller = QueryController(query.inner.clone());
            scope.spawn(move || {
                for _ in 0..32 {
                    controller.record_query_operator_spill(label, 1, 2);
                    controller.record_query_operator_spill_pass(label, true);
                }
            });
        }
    });
    let report = query.observation().report();
    assert_eq!(report.events.logical_spill_bytes, 128);
    for entry in report.spill_attribution.operators.into_iter().flatten() {
        assert_eq!(entry.counters.logical_bytes, 32);
        assert_eq!(entry.counters.created_runs, 64);
        assert_eq!(entry.counters.completed_compaction_passes, 32);
    }
    let controller = QueryController(query.inner.clone());
    controller.record_query_operator_spill("sort", u64::MAX, u64::MAX);
    controller.record_query_operator_spill("sort", 1, 1);
    let report = query.observation().report();
    let sort = report
        .spill_attribution
        .operators
        .into_iter()
        .flatten()
        .find(|entry| entry.operator == "sort")
        .unwrap();
    assert_eq!(sort.counters.logical_bytes, u64::MAX);
    assert_eq!(sort.counters.created_runs, u64::MAX);
}

#[test]
fn growth_preserves_pending_capacity_and_retained_ownership() {
    let pool = pool(100, 1);
    let active = admit(&pool, policy(10, 10, 100));
    let other = admit(&pool, policy(10, 10, 100));
    let retained = admit(&pool, policy(10, 20, 100));
    let retained_live = retained.reserve(20).unwrap();
    drop(retained);
    let mut pending = pool.request(policy(30, 30, 100)).unwrap();
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 30);

    let mut live = active.reserve(35).unwrap();
    assert_eq!(pool.snapshot().granted_bytes, 65);
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 5);
    assert_eq!(live.grow(10), Err(ElasticMemoryError::Capacity));
    assert_eq!(active.snapshot().used_bytes, 35);
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 5);
    assert_eq!(other.target_bytes(), 10);

    live.shrink(10);
    assert_eq!(active.release_unused(), 10);
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 15);
    let admitted = pending.try_admit().unwrap().unwrap();
    assert_eq!(admitted.snapshot().granted_bytes, 30);
    assert_eq!(pool.snapshot().retained_owners, 1);
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 15);
    drop((live, active, other, retained_live, admitted));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn uncongested_targets_preserve_pending_retained_and_paused_owners() {
    let pool = pool(100, 1);
    let active = admit(&pool, policy(10, 10, 100));
    let active_live = active.reserve(35).unwrap();
    let other = admit(&pool, policy(5, 5, 100));
    let retained = admit(&pool, policy(10, 20, 100));
    let retained_live = retained.reserve(20).unwrap();
    let retained_target = retained.inner.target.clone();
    drop(retained);
    let pending = pool.request(policy(30, 30, 100)).unwrap();
    pool.set_benefit_policy(Some(
        ElasticBenefitPolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(60),
            std::num::NonZeroU8::new(4).unwrap(),
        )
        .unwrap(),
    ));
    let benefit = active
        .observe_benefit(hawdb_core::RuntimeMemoryBenefit::new(1, 4, 4).unwrap())
        .unwrap();
    assert_eq!((active.target_bytes(), other.target_bytes()), (36, 5));
    assert_eq!(retained_target.load(Ordering::Acquire), 20);
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 10);
    let granted = pool.snapshot().granted_bytes;
    pool.set_growth_paused(true);
    assert_eq!((active.target_bytes(), other.target_bytes()), (10, 5));
    assert_eq!(retained_target.load(Ordering::Acquire), 20);
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 0);
    assert_eq!(pool.snapshot().granted_bytes, granted);
    pool.set_growth_paused(false);
    assert_eq!((active.target_bytes(), other.target_bytes()), (36, 5));
    drop(pending);
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 40);
    drop((benefit, active_live, active, other, retained_live));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn overflowing_total_demand_keeps_fair_bounded_targets() {
    let pool = pool(u64::MAX, 1);
    let first = admit(&pool, policy(1, 1, u64::MAX));
    let second = admit(&pool, policy(1, 1, u64::MAX));
    {
        let mut state = lock(&pool.inner.state);
        for entry in state.entries.iter_mut().flatten() {
            entry.demand = u64::MAX;
        }
        state.retarget(u64::MAX);
    }
    assert_eq!(first.target_bytes(), u64::MAX / 2 + 1);
    assert_eq!(second.target_bytes(), u64::MAX / 2);
    assert_eq!(pool.snapshot().granted_bytes, 2);
}

#[test]
fn pressure_epoch_counts_only_transitions() {
    let pool = pool(64, 1);
    for (paused, epoch) in [(false, 0), (true, 1), (true, 1), (false, 2), (false, 2)] {
        pool.set_growth_paused(paused);
        let snapshot = pool.snapshot();
        assert_eq!(snapshot.growth_paused, paused);
        assert_eq!(snapshot.pressure_epoch, epoch);
    }
}

#[test]
fn donor_refund_survives_slot_reuse_even_when_retry_fails() {
    #[derive(Debug)]
    struct Replacement {
        pool: ElasticMemoryPool,
        owner: Mutex<Option<ElasticQueryMemory>>,
    }
    impl ElasticMemoryReclaimer for Replacement {
        fn reclaim(&self, _: u64) {
            let old = lock(&self.owner).take().unwrap();
            let slot = old.inner.slot;
            drop(old);
            let new = admit(&self.pool, policy(56, 56, 64));
            assert_eq!(new.inner.slot, slot);
            *lock(&self.owner) = Some(new);
        }
    }
    let pool = pool(64, 1);
    let requester = admit(&pool, policy(8, 8, 64));
    let original = admit(&pool, policy(1, 56, 64));
    let donor = Arc::new(Replacement {
        pool: pool.clone(),
        owner: Mutex::new(Some(original)),
    });
    let callback: Arc<dyn ElasticMemoryReclaimer> = donor.clone();
    lock(&donor.owner)
        .as_ref()
        .unwrap()
        .register_reclaimer(Arc::downgrade(&callback))
        .unwrap();
    assert!(matches!(
        requester.reserve(16),
        Err(ElasticMemoryError::Capacity)
    ));
    assert_eq!(pool.snapshot().granted_bytes, 64);
    let events = requester.memory_events();
    assert_eq!(events.reclaim_callback_passes, 1);
    assert_eq!(events.donor_released_bytes, 56);
    assert_eq!(events.recovered_retries, 0);
    drop((callback, donor, requester));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn reserve_once_respects_pending_floor_when_peer_exceeds_target() {
    let pool = pool(100, 1);
    let a = admit(&pool, policy(10, 10, 100));
    let b = admit(&pool, policy(10, 10, 100));
    let a_live = a.reserve(70).unwrap();
    // Pool granted is 80 (a=70, b=10); 20 bytes remain free.
    // Pending waiter C needs floor 20: those 20 bytes are protected for C.
    let mut c = pool.request(policy(20, 20, 20)).unwrap();
    // B must NOT steal C's protected 20 bytes even though B's fair target > 10.
    assert_eq!(b.reserve(20).unwrap_err(), ElasticMemoryError::Capacity);
    // C can still be admitted into its protected 20-byte floor.
    let c_owner = c.try_admit().unwrap().expect("pending head must fit");
    assert_eq!(pool.snapshot().granted_bytes, 100);
    drop((a_live, c_owner, a, b));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn runtime_controller_enforces_cumulative_ceiling_and_handles_u64_max_pool() {
    let pool = pool(u64::MAX, 1);
    let owner = admit(&pool, policy(10, 20, 100));
    let task = owner
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    let controller = task.memory_controller().unwrap();
    let first = controller.reserve(30, 50).unwrap();
    // Second draw of 30 fits single-call ceiling 50 and hard 100, but exceeds
    // cumulative ceiling 50 (30 + 30 = 60 > 50).
    assert!(matches!(
        controller.reserve(30, 50),
        Err(RuntimeMemoryError::ReservationExceeded {
            requested_bytes: 30,
            available_bytes: 20,
        })
    ));
    // Hard-limit refusal on a u64::MAX pool must not overflow available calculation.
    assert!(matches!(
        controller.reserve(80, 100),
        Err(RuntimeMemoryError::AdmissionDenied {
            requested_bytes: 80,
            retryable: false,
            ..
        })
    ));
    drop((first, task, owner));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn take_pending_workspace_phase_releases_floor_on_drop() {
    let pool = pool(100, 1);
    let blocker = admit(&pool, policy(100, 100, 100));
    let mut pending = pool.request(policy(10, 10, 60)).unwrap();
    assert!(pending.try_admit().unwrap().is_none());
    assert!(pending.set_pending_workspace(nz(30)).unwrap());
    drop(blocker);
    let owner = pending.try_admit().unwrap().unwrap();
    assert_eq!(owner.snapshot().granted_bytes, 40);
    let phase = owner
        .take_pending_workspace_phase()
        .expect("pending workspace transfers to a phase guard");
    assert!(owner.take_pending_workspace_phase().is_none());
    drop(phase);
    // Dropping the transferred phase guard releases the 30-byte workspace floor.
    assert_eq!(owner.snapshot().granted_bytes, 10);
    drop(owner);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn uncontended_fast_paths_maintain_exact_slot_bounds_and_projections() {
    let pool = ElasticMemoryPool::new(nz(1024), nz(16), NonZeroUsize::new(64).unwrap()).unwrap();
    let p = policy(16, 32, 256);
    let a = pool.try_admit_or_request(p).unwrap().unwrap();
    let b = pool.try_admit_or_request(p).unwrap().unwrap();
    let c = pool.try_admit_or_request(p).unwrap().unwrap();
    assert_eq!(lock(&pool.inner.state).occupied_end, 3);
    assert!(lock(&pool.inner.state).all_demands_fit);
    // Grow through O(1) demand-change and no-demand-change paths.
    let lease_b = b.reserve(80).unwrap();
    assert_eq!(b.target_bytes(), 80);
    assert!(lock(&pool.inner.state).all_demands_fit);
    let task_a = a.bind_task_context(RuntimeTaskContext::default()).unwrap();
    // Uncontended O(1) projection matches full hard cap.
    assert_eq!(task_a.memory_benefit_target(256), 256);
    // Drop middle owner and verify slot reuse via first_free_hint and high-water shrink.
    drop(lease_b);
    drop(b);
    assert_eq!(lock(&pool.inner.state).occupied_end, 3);
    let reused = pool.try_admit_or_request(p).unwrap().unwrap();
    assert_eq!(reused.inner.slot, 1);
    drop(c);
    assert_eq!(lock(&pool.inner.state).occupied_end, 2);
    // Transition into contended projection (`32 + 32 + 992 > 1024`) and back.
    let big = policy(16, 32, 992);
    let d = pool.try_admit_or_request(big).unwrap().unwrap();
    let task_d = d.bind_task_context(RuntimeTaskContext::default()).unwrap();
    assert_eq!(task_d.memory_benefit_target(992), 960);
    drop((task_d, d, reused, task_a, a));
    assert_eq!(lock(&pool.inner.state).occupied_end, 0);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn adaptive_geometric_growth_reduces_grant_changes_and_stays_quantum_aligned() {
    for quantum in [3000u64, 4096] {
        let pool = ElasticMemoryPool::new(nz(16 << 20), nz(quantum), NonZeroUsize::new(8).unwrap())
            .unwrap();
        let owner = pool
            .try_admit_or_request(policy(quantum, quantum, 1 << 20))
            .unwrap()
            .unwrap();
        let mut leases = Vec::new();
        // Grow ~512 KiB in small steps; adaptive geometric grant steps keep
        // grant_changes logarithmic and every grant an exact multiple of quantum.
        for _ in 0..128 {
            leases.push(owner.reserve(4096).unwrap());
            let snap = owner.snapshot();
            assert_eq!(snap.granted_bytes % quantum, 0);
            assert!(snap.granted_bytes <= 1 << 20);
        }
        let changes = pool.snapshot().grant_changes;
        assert!(
            changes <= 20,
            "expected adaptive growth to avoid linear grant_changes (quantum={quantum}, changes={changes})"
        );
        // Contention (pending waiter) reverts immediately to single-quantum steps.
        let _pending = pool.request(policy(16 << 20, 16 << 20, 16 << 20)).unwrap();
        let before = owner.snapshot().granted_bytes;
        leases.push(
            owner
                .reserve(before - owner.snapshot().used_bytes + 1)
                .unwrap(),
        );
        assert_eq!(owner.snapshot().granted_bytes, before + quantum);
        drop((leases, _pending, owner));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }
}
