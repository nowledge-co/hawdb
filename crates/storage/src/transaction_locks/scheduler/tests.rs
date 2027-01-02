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
use crate::transaction_locks::LockMode::{Exclusive, Shared};

fn node(id: u64) -> LockRequest {
    LockRequest::graph_node(Exclusive, id)
}

fn verify(s: &LockScheduler) {
    let graph = s.index.as_ref().unwrap();
    assert_eq!(graph.outgoing.len(), s.queue.requests.len());
    let mut inverse = BTreeMap::<u64, BTreeSet<u64>>::new();
    let mut count = 0;
    for r in &s.queue.requests {
        let id = r.transaction_id;
        let deps = &graph.outgoing[&id];
        let mut expected = s.locks.blockers(id, &r.request);
        assert_eq!(deps.hard, expected);
        assert_eq!(deps.fifo, s.queue.blockers(id, &r.request));
        count += deps.hard.len() + deps.fifo.len();
        for owner in deps.hard.union(&deps.fifo) {
            inverse.entry(*owner).or_default().insert(id);
        }
        expected.extend(s.queue.blockers_for_holder(id, &r.request, &s.locks));
        assert_eq!(graph.blockers(id, deps), expected);
        assert_eq!(
            graph.check(id, &s.queue).err().map(|e| e.to_string()),
            s.queue
                .check_deadlock(id, &s.locks)
                .err()
                .map(|e| e.to_string())
        );
    }
    assert_eq!(graph.incoming, inverse);
    assert_eq!(graph.edges, count);
}

#[test]
fn wait_queue_index_matches_scan_after_each_transition() {
    let mut s = LockScheduler::default();
    let mut seed = 42u64;
    for _ in 0..4096 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let id = (seed >> 32) % 10;
        let key = seed >> 61;
        match (seed >> 16) % 8 {
            0 | 1 => s.release(id, |_| {}),
            2 => s.cancel(id, |_| {}),
            3 => {
                let mut snapshot = s.table().savepoint(id);
                snapshot.pop();
                s.restore(id, snapshot, |_| {});
            }
            _ => {
                let mode = if seed & 1 == 0 { Exclusive } else { Shared };
                let request = s
                    .queue
                    .requests
                    .iter()
                    .find(|r| r.transaction_id == id)
                    .map(|r| r.request.clone())
                    .unwrap_or_else(|| match key {
                        0 => LockRequest::database(mode),
                        1 => LockRequest::graph_all_nodes(mode),
                        _ => LockRequest::graph_node(mode, key),
                    });
                let mut blockers = s.table().blockers(id, &request);
                blockers.extend(s.queue.blockers_for_holder(id, &request, s.table()));
                let mut scan = LockWaitQueue::default();
                for pending in &s.queue.requests {
                    scan.enqueue(pending.transaction_id, &pending.request)
                        .unwrap();
                }
                let cycle = if blockers.is_empty() {
                    None
                } else {
                    scan.enqueue(id, &request).unwrap();
                    scan.check_deadlock(id, s.table()).err()
                };
                let result = s.acquire_or_wait(id, request, |_| {});
                assert_eq!(matches!(result, Ok(None)), blockers.is_empty());
                assert_eq!(
                    result.as_ref().err().map(ToString::to_string),
                    cycle.as_ref().map(ToString::to_string)
                );
                if result.is_err() {
                    assert!(!s.waiting(id));
                    s.release(id, |_| {});
                }
            }
        }
        verify(&s);
    }
}

#[test]
fn wait_queue_restore_retains_conflicts_and_wakes_only_dependents() {
    let mut s = LockScheduler::default();
    assert!(s.try_acquire(1, &node(1), |_| {}).unwrap());
    let saved = s.table().savepoint(1);
    assert!(s.try_acquire(1, &node(2), |_| {}).unwrap());
    assert!(s.try_acquire(2, &node(3), |_| {}).unwrap());
    for (w, key) in [(3, 1), (4, 2), (5, 3)] {
        assert!(!s.try_acquire(w, &node(key), |_| {}).unwrap());
    }
    let mut wakes = Vec::new();
    s.restore(1, saved, |w| wakes.push(w));
    assert_eq!(wakes, vec![3, 4]);
    verify(&s);
    assert!(!s.try_acquire(3, &node(1), |_| {}).unwrap());
    assert!(s.try_acquire(4, &node(2), |_| {}).unwrap());
    wakes.clear();
    s.release(2, |w| wakes.push(w));
    assert_eq!(wakes, vec![5]);
    verify(&s);
}

#[test]
fn wait_queue_index_falls_back_without_dropping_priority() {
    let mut s = LockScheduler::default();
    s.queue.limits.max_entries = 2;
    for owner in 1..=3 {
        assert!(s.try_acquire(owner, &node(owner), |_| {}).unwrap());
    }
    let db = LockRequest::database(Exclusive);
    assert!(!s.try_acquire(4, &db, |_| {}).unwrap());
    assert!(s.index.is_none());
    assert!(!s.try_acquire(5, &node(5), |_| {}).unwrap());
    assert!(s.try_acquire(6, &node(6), |_| {}).is_err());
    s.cancel(4, |_| {});
    assert!(s.try_acquire(5, &node(5), |_| {}).unwrap());
    verify(&s);
}

#[test]
#[ignore = "manual lock scheduler comparison"]
fn measure_wait_queue_index() {
    for (n, mixed) in [
        (8, false),
        (32, false),
        (64, false),
        (128, false),
        (512, false),
        (64, true),
    ] {
        let mut s = LockScheduler::default();
        for id in 1..=513 {
            assert!(s.try_acquire(id, &node(id), |_| {}).unwrap());
        }
        if mixed {
            assert!(!s
                .try_acquire(0, &LockRequest::database(Exclusive), |_| {})
                .unwrap());
        }
        for id in 1..=n - u64::from(mixed) {
            assert!(!s.try_acquire(id, &node(id + 1), |_| {}).unwrap());
        }
        let g = s.index.as_ref().unwrap();
        for indexed in [false, true] {
            let mut samples = Vec::new();
            let start = std::time::Instant::now();
            for _ in 0..101 {
                let t = std::time::Instant::now();
                if indexed {
                    g.check(1, &s.queue).unwrap();
                } else {
                    s.queue.check_deadlock(1, &s.locks).unwrap();
                }
                samples.push(t.elapsed().as_nanos());
            }
            let rate = 101.0 / start.elapsed().as_secs_f64();
            samples.sort_unstable();
            println!(
                "waiters={n} mixed={mixed} indexed={indexed} checks_per_sec={rate:.0} p50_ns={} p99_ns={}",
                samples[50], samples[99]
            );
        }
    }
}

#[test]
fn wait_queue_crossing_indirect_limit_rechecks_queued_requests() {
    let mut s = LockScheduler::default();
    assert!(s.try_acquire(1, &node(1), |_| {}).unwrap());
    let req = LockRequest::graph_node(Shared, 1);
    for id in 2..=65 {
        assert!(!s.try_acquire(id, &req, |_| {}).unwrap());
    }
    let mut notified = BTreeSet::new();
    assert!(!s
        .try_acquire(66, &req, |id| {
            notified.insert(id);
        })
        .unwrap());
    assert!((2..=65).all(|id| notified.contains(&id)));
    verify(&s);
    notified.clear();
    s.cancel(66, |id| {
        notified.insert(id);
    });
    assert!((2..=65).all(|id| notified.contains(&id)));
    verify(&s);
    s.release(1, |_| {});
    for id in 2..=65 {
        assert!(s.try_acquire(id, &req, |_| {}).unwrap());
    }
    verify(&s);
}

/// Which queued requests a full scan would grant right now.
fn grantable(s: &LockScheduler) -> BTreeMap<u64, bool> {
    s.queue
        .requests
        .iter()
        .map(|r| {
            let mut blockers = s.locks.blockers(r.transaction_id, &r.request);
            blockers.extend(
                s.queue
                    .blockers_for_holder(r.transaction_id, &r.request, &s.locks),
            );
            (r.transaction_id, blockers.is_empty())
        })
        .collect()
}

/// Random transitions; after each one every waiter that was blocked and is
/// grantable now (and still queued) must have been woken, otherwise it would
/// sleep until its lock-wait timeout. Waking more than needed is allowed.
/// Returns (largest queue seen, whether the wait index was ever dropped).
fn wake_is_complete(
    ids: u64,
    hold_database: bool,
    max_entries: Option<usize>,
    steps: usize,
) -> (usize, bool) {
    let mut s = LockScheduler::default();
    if let Some(max_entries) = max_entries {
        s.queue.limits.max_entries = max_entries;
    }
    let holder = 10_000;
    if hold_database {
        assert!(s
            .try_acquire(holder, &LockRequest::database(Exclusive), |_| {})
            .unwrap());
    }
    let (mut largest, mut dropped) = (0, false);
    let mut seed = 7u64;
    for _ in 0..steps {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let id = (seed >> 32) % ids;
        let before = grantable(&s);
        let mut woken = BTreeSet::new();
        let mut actor = Some(id);
        match (seed >> 16) % 10 {
            0 | 1 => s.release(id, |w| {
                woken.insert(w);
            }),
            2 => s.cancel(id, |w| {
                woken.insert(w);
            }),
            3 => {
                let mut snapshot = s.table().savepoint(id);
                snapshot.pop();
                s.restore(id, snapshot, |w| {
                    woken.insert(w);
                });
            }
            // The database holder commits now and then, freeing the queue.
            4 if hold_database && seed & 0x700 == 0 => {
                actor = Some(holder);
                s.release(holder, |w| {
                    woken.insert(w);
                });
                let _ = s.try_acquire(holder, &LockRequest::database(Exclusive), |_| {});
            }
            _ => {
                let key = seed >> 61;
                let request = s
                    .queue
                    .requests
                    .iter()
                    .find(|r| r.transaction_id == id)
                    .map(|r| r.request.clone())
                    .unwrap_or_else(|| match key {
                        0 => LockRequest::graph_all_nodes(Exclusive),
                        k => LockRequest::graph_node(
                            if seed & 1 == 0 { Exclusive } else { Shared },
                            k,
                        ),
                    });
                let result = s.acquire_or_wait(id, request, |w| {
                    woken.insert(w);
                });
                if result.is_err() {
                    s.release(id, |w| {
                        woken.insert(w);
                    });
                }
            }
        }
        let after = grantable(&s);
        for (waiter, now) in &after {
            if Some(*waiter) == actor {
                continue;
            }
            if before.get(waiter) == Some(&false) && *now {
                assert!(
                    woken.contains(waiter),
                    "waiter {waiter} became grantable without a wake (woken: {woken:?})"
                );
            }
        }
        largest = largest.max(s.queue.requests.len());
        dropped |= s.index.is_none();
        if s.index.is_some() {
            verify(&s);
        }
    }
    (largest, dropped)
}

#[test]
fn wakes_cover_every_waiter_that_becomes_grantable_below_the_indirect_limit() {
    let (largest, dropped) = wake_is_complete(10, false, None, 4096);
    assert!(largest > 0 && largest <= MAX_INDIRECT_WAITERS);
    assert!(!dropped);
}

#[test]
fn wakes_cover_every_waiter_that_becomes_grantable_across_the_indirect_limit() {
    // A database holder blocks everyone, so the queue grows past the limit
    // and shrinks back across it as the holder commits.
    let (largest, dropped) = wake_is_complete(100, true, None, 3000);
    assert!(
        largest > MAX_INDIRECT_WAITERS,
        "the queue never crossed the limit ({largest})"
    );
    assert!(!dropped);
}

#[test]
fn wakes_cover_every_waiter_that_becomes_grantable_in_fallback_mode() {
    let (_, dropped) = wake_is_complete(10, true, Some(3), 4096);
    assert!(dropped, "the wait index was never dropped");
}

#[test]
#[ignore = "manual dense fallback comparison"]
fn measure_wait_queue_dense_fallback() {
    for n in [65_u64, 128, 256, 512] {
        let mut s = LockScheduler::default();
        let db = LockRequest::database(Exclusive);
        for id in 1..=n {
            s.locks.grant(id, node(id)).unwrap();
            s.queue.enqueue(n + id, &db).unwrap();
        }
        s.index = None;
        for cycle in [false, true] {
            let mut samples = Vec::new();
            for _ in 0..11 {
                let start = std::time::Instant::now();
                if cycle {
                    s.queue.check_deadlock(2 * n, &s.locks).unwrap();
                } else {
                    assert_eq!(
                        s.queue.blockers_for_holder(1, &node(n + 1), &s.locks).len(),
                        0
                    );
                }
                samples.push(start.elapsed().as_micros());
            }
            samples.sort_unstable();
            println!(
                "dense waiters={n} owners={n} cycle={cycle} p50_us={}",
                samples[5]
            );
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn wait_queue_dense_fallback_bounds_allocation_traffic() {
    use crate::test_allocator::AllocationObservation;

    let mut s = LockScheduler::default();
    let n = 512;
    let db = LockRequest::database(Exclusive);
    for id in 1..=n {
        s.locks.grant(id, node(id)).unwrap();
    }
    // One row uses all the edge credits. The next must not materialize
    // another full row before falling back.
    s.queue.limits.max_entries = n as usize;
    assert!(!s.try_acquire(n + 1, &db, |_| {}).unwrap());
    assert_eq!(s.index.as_ref().unwrap().edges, n as usize);
    let observation = AllocationObservation::start_all();
    assert!(!s.try_acquire(n + 2, &db, |_| {}).unwrap());
    let admission = observation.finish_bytes();
    assert!(s.index.is_none());
    assert!(
        admission < 4096,
        "fallback admission allocated {admission} bytes"
    );
    for id in 3..=n {
        s.queue.enqueue(n + id, &db).unwrap();
    }
    // Every pending request conflicts with all owners and all older rows.
    // Bound cumulative allocation including freed rows, not just live bytes.
    let observation = AllocationObservation::start_all();
    assert!(s
        .queue
        .blockers_for_holder(1, &node(n + 1), &s.locks)
        .is_empty());
    assert!(!s.try_acquire(2 * n, &db, |_| {}).unwrap());
    let bytes = observation.finish_bytes();
    assert!(
        bytes <= 512 * n as usize,
        "dense fallback allocated {bytes} bytes"
    );
    assert!(s.index.is_none());
}

#[test]
fn wait_queue_direct_scan_preserves_shortest_cycle_and_fifo() {
    let mut s = LockScheduler::default();
    s.locks.grant(1, node(1)).unwrap();
    s.locks.grant(2, node(2)).unwrap();
    s.queue.enqueue(2, &node(1)).unwrap();
    for id in 3..=66 {
        s.queue.enqueue(id, &node(id)).unwrap();
    }
    s.queue.enqueue(1, &node(2)).unwrap();
    let cycle = s.queue.check_deadlock(1, &s.locks).unwrap_err();
    let cycle_text = cycle.to_string();
    assert!(
        cycle_text.starts_with(&super::super::deadlock_error(1, &[1, 2, 1]).to_string()),
        "{cycle_text}"
    );
    assert!(cycle_text.contains("graph_node(2)"), "{cycle_text}");
    assert!(cycle_text.contains("graph_node(1)"), "{cycle_text}");
    s.queue.remove(1);
    s.queue.remove(2);
    s.queue
        .enqueue(70, &LockRequest::database(Exclusive))
        .unwrap();
    s.queue.enqueue(71, &node(80)).unwrap();
    s.queue.enqueue(1, &node(80)).unwrap();
    let cycle = s.queue.check_deadlock(1, &s.locks).unwrap_err();
    let cycle_text = cycle.to_string();
    assert!(
        cycle_text.starts_with(&super::super::deadlock_error(1, &[1, 71, 70, 1]).to_string()),
        "{cycle_text}"
    );
    assert!(cycle_text.contains("graph_node(80)"), "{cycle_text}");
    assert!(cycle_text.contains("database"), "{cycle_text}");
}

#[test]
fn wait_queue_fifo_only_path_cannot_promote_a_non_holder() {
    for fallback in [false, true] {
        let mut s = LockScheduler::default();
        let shared = LockRequest::graph_node(Shared, 2);
        let db = LockRequest::database(Exclusive);
        assert!(s.try_acquire(1, &node(1), |_| {}).unwrap());
        assert!(s.try_acquire(2, &shared, |_| {}).unwrap());
        assert!(!s.try_acquire(3, &db, |_| {}).unwrap());
        if fallback {
            s.index = None;
        }
        assert!(!s.try_acquire(4, &shared, |_| {}).unwrap());
        assert!(!s.try_acquire(1, &node(2), |_| {}).unwrap());
        // T1's FIFO edge to T4 cannot make T4 a holder. T4 must still
        // wait for maintenance, including after a spurious notification.
        assert!(
            !s.try_acquire(4, &shared, |_| {}).unwrap(),
            "fallback={fallback}"
        );
        assert_eq!(
            s.queue.blockers_for_holder(4, &shared, &s.locks),
            BTreeSet::from([3])
        );
        s.release(2, |_| {});
        assert!(s.try_acquire(1, &node(2), |_| {}).unwrap());
        s.release(1, |_| {});
        assert!(!s.try_acquire(4, &shared, |_| {}).unwrap());
        assert!(s.try_acquire(3, &db, |_| {}).unwrap());
        assert!(!s.try_acquire(4, &shared, |_| {}).unwrap());
        s.release(3, |_| {});
        assert!(s.try_acquire(4, &shared, |_| {}).unwrap());
    }
}
