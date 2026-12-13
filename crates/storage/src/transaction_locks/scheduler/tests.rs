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
            graph.check(id).err().map(|e| e.to_string()),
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
                    g.check(1).unwrap();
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
