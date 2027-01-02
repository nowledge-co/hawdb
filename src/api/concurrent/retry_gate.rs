// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// Cooperative admission for a group of optimistic transaction callers.
///
/// Share one gate across competing workers. Enter before taking a snapshot or
/// acquiring any database resources, and drop the permit after commit or
/// rollback, before backoff. Never nest attempts. Unrelated callers, including
/// ordinary database methods, are unaffected. This gate neither classifies
/// errors nor retries transactions. Only replay a known-safe conflict.
///
/// Ordinary attempts overlap until a protected retry queues. Existing attempts
/// drain, then protected retries run one at a time in queue order. Sustained
/// protected traffic can delay ordinary attempts up to their wait budget.
#[derive(Default)]
pub struct TransactionRetryGate {
    state: Mutex<State>,
    ordinary: Condvar,
}

#[derive(Default)]
struct State {
    active: usize,
    exclusive: bool,
    queue: VecDeque<Arc<Condvar>>,
}

impl State {
    // Only the FIFO head can acquire exclusive admission. Ordinary callers
    // may resume together once the last protected ticket leaves the queue.
    fn wake_eligible(&self, ordinary: &Condvar) {
        if let Some(head) = self.queue.front() {
            if self.active == 0 {
                head.notify_one();
            }
        } else if !self.exclusive {
            ordinary.notify_all();
        }
    }
}

/// Releases one admission on drop, including during unwinding.
#[must_use]
pub struct TransactionAttemptPermit<'a> {
    gate: &'a TransactionRetryGate,
}

impl TransactionRetryGate {
    /// Pass `protected` only after repeated retryable conflicts on the same
    /// logical transaction. Returns None on admission timeout, before any
    /// database operation. A zero budget only tries immediate admission.
    /// The wait budget does not limit execution once admitted.
    pub fn enter(&self, protected: bool, wait: Duration) -> Option<TransactionAttemptPermit<'_>> {
        let start = Instant::now();
        let mut state = if wait.is_zero() {
            self.state.try_lock().ok()?
        } else {
            self.state.lock().unwrap_or_else(|e| e.into_inner())
        };
        let ticket = protected.then(|| {
            let ticket = Arc::new(Condvar::new());
            state.queue.push_back(Arc::clone(&ticket));
            ticket
        });
        loop {
            let remaining = wait.saturating_sub(start.elapsed());
            let ready = match &ticket {
                Some(t) => {
                    state.active == 0 && state.queue.front().is_some_and(|q| Arc::ptr_eq(q, t))
                }
                None => !state.exclusive && state.queue.is_empty(),
            };
            if ready && (!remaining.is_zero() || wait.is_zero()) {
                if protected {
                    state.queue.pop_front();
                    state.exclusive = true;
                }
                state.active += 1;
                return Some(TransactionAttemptPermit { gate: self });
            }
            if remaining.is_zero() {
                if let Some(ticket) = &ticket {
                    state.queue.retain(|t| !Arc::ptr_eq(t, ticket));
                    state.wake_eligible(&self.ordinary);
                }
                return None;
            }
            state = ticket
                .as_deref()
                .unwrap_or(&self.ordinary)
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

impl Drop for TransactionAttemptPermit<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap_or_else(|e| e.into_inner());
        state.active -= 1;
        if state.active == 0 {
            let wake = state.exclusive || !state.queue.is_empty();
            state.exclusive = false;
            if wake {
                state.wake_eligible(&self.gate.ordinary);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;

    const WAIT: Duration = Duration::from_secs(10);

    fn queued(gate: &TransactionRetryGate, count: usize) {
        let start = Instant::now();
        while gate.state.lock().unwrap().queue.len() != count {
            assert!(start.elapsed() < WAIT);
            thread::yield_now();
        }
    }

    #[test]
    fn drains_all_writers_then_protects_retries_in_arrival_order() {
        let gate = TransactionRetryGate::default();
        let first = gate.enter(false, WAIT).unwrap();
        let second = gate.enter(false, WAIT).unwrap();
        let (tx, rx) = mpsc::channel();
        thread::scope(|scope| {
            for id in 1..=2 {
                let tx = tx.clone();
                let gate = &gate;
                scope.spawn(move || {
                    let _permit = gate.enter(true, WAIT).unwrap();
                    assert!(gate.enter(false, Duration::ZERO).is_none());
                    tx.send(id).unwrap();
                });
                queued(gate, id);
            }
            assert!(gate.enter(false, Duration::ZERO).is_none());
            scope.spawn(|| {
                let _permit = gate.enter(false, WAIT).unwrap();
                tx.send(3).unwrap();
            });
            drop(first);
            queued(&gate, 2);
            drop(second);
            for i in 1..=3 {
                assert_eq!(rx.recv_timeout(WAIT).unwrap(), i);
            }
        });
    }

    #[test]
    fn cancelled_tail_does_not_displace_the_waiting_head() {
        let gate = TransactionRetryGate::default();
        let active = gate.enter(false, WAIT).unwrap();
        thread::scope(|scope| {
            let next = scope.spawn(|| {
                let _protected = gate.enter(true, WAIT).unwrap();
                assert!(gate.enter(false, Duration::ZERO).is_none());
            });
            queued(&gate, 1);
            assert!(gate.enter(true, Duration::from_millis(1)).is_none());
            assert_eq!(gate.state.lock().unwrap().queue.len(), 1);
            drop(active);
            next.join().unwrap();
            assert!(gate.enter(false, Duration::ZERO).is_some());
        });
    }

    #[test]
    fn timed_out_retry_does_not_block_later_attempts() {
        let gate = TransactionRetryGate::default();
        let active = gate.enter(false, Duration::ZERO).unwrap();
        assert!(gate.enter(true, Duration::from_millis(1)).is_none());
        assert!(gate.enter(false, Duration::ZERO).is_some());
        drop(active);
        assert!(gate.enter(true, Duration::ZERO).is_some());
    }
}
