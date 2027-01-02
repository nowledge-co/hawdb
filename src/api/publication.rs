// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Shared ownership of a canonical database and its host-owned projections.

#[cfg(any(test, feature = "qualification"))]
mod metrics;
#[cfg(feature = "qualification")]
pub use metrics::PublicationLockDurationSnapshot;
#[cfg(any(test, feature = "qualification"))]
pub use metrics::PublicationLockMetricsSnapshot;
#[cfg(any(test, feature = "qualification"))]
use metrics::{LockTiming, PublicationLockMetrics};

use super::{Database, DatabaseReadTransaction};
use crate::{HawDBError, Result};
use hawdb_core::time::Instant;
use std::collections::VecDeque;
use std::ops::{Deref, DerefMut};
use std::sync::{Condvar, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
#[cfg(any(test, feature = "nowledge-integration"))]
use std::sync::{PoisonError, TryLockError};
use std::time::Duration;

const TASK_WAIT_SLICE: Duration = Duration::from_millis(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaiterKind {
    Read,
    Write,
}

#[derive(Debug, Default)]
struct PublicationGateState {
    next_ticket: u64,
    active_readers: usize,
    active_writer: bool,
    poisoned: bool,
    waiters: VecDeque<(u64, WaiterKind)>,
}

impl PublicationGateState {
    fn next_ticket(&mut self) -> u64 {
        let ticket = self.next_ticket;
        self.next_ticket = self.next_ticket.wrapping_add(1);
        ticket
    }

    fn remove_waiter(&mut self, ticket: u64) {
        if let Some(pos) = self.waiters.iter().position(|(t, _)| *t == ticket) {
            self.waiters.remove(pos);
        }
    }
}

/// State whose graph mutations and projection publications share one owner.
/// The canonical database must remain the same instance throughout a validated
/// publication. Application-specific binding and receipt predicates belong in
/// the validation callback, rather than in this interface.
pub trait DatabasePublicationState {
    fn database(&self) -> &Database;
}

/// Owns the database and projections under a shared publication boundary.
///
/// All mutations of the owned state go through this owner. A validated
/// publication holds exclusive ownership from validation through the complete
/// callback, including any projection checkpoint. Validation receives a pinned
/// canonical read transaction; rejection prevents the publication callback.
///
/// Callbacks must keep reads and work bounded and must not reenter this owner.
/// This lock coordinates publication with graph mutations; it does not add a
/// cross-store rollback or durability protocol. A failed publication retains
/// the underlying operation's existing retry and recovery semantics.
#[derive(Debug)]
pub struct DatabasePublicationOwner<S> {
    gate: Mutex<PublicationGateState>,
    available: Condvar,
    state: RwLock<S>,
    #[cfg(any(test, feature = "qualification"))]
    metrics: PublicationLockMetrics,
}

impl<S> DatabasePublicationOwner<S> {
    pub fn new(state: S) -> Self {
        Self {
            gate: Mutex::new(PublicationGateState::default()),
            available: Condvar::new(),
            state: RwLock::new(state),
            #[cfg(any(test, feature = "qualification"))]
            metrics: PublicationLockMetrics::default(),
        }
    }

    pub fn with_read<T>(&self, operation: impl FnOnce(&S) -> Result<T>) -> Result<T> {
        let state = self.read()?;
        operation(&state)
    }

    pub fn with_write<T>(&self, operation: impl FnOnce(&mut S) -> Result<T>) -> Result<T> {
        let mut state = self.write()?;
        operation(&mut state)
    }

    /// Qualification-only observations of this owner, without acquiring its lock.
    #[cfg(any(test, feature = "qualification"))]
    pub fn lock_metrics(&self) -> PublicationLockMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub(crate) fn read(&self) -> Result<DatabasePublicationReadGuard<'_, S>> {
        #[cfg(any(test, feature = "qualification"))]
        let started = Instant::now();
        let mut gate = self.gate.lock().map_err(|_| poisoned())?;
        if gate.poisoned {
            return Err(poisoned());
        }
        if gate.active_writer || !gate.waiters.is_empty() {
            let ticket = gate.next_ticket();
            gate.waiters.push_back((ticket, WaiterKind::Read));
            loop {
                if gate.poisoned {
                    gate.remove_waiter(ticket);
                    drop(gate);
                    self.available.notify_all();
                    return Err(poisoned());
                }
                if !gate.active_writer && gate.waiters.front() == Some(&(ticket, WaiterKind::Read))
                {
                    gate.waiters.pop_front();
                    break;
                }
                gate = self.available.wait(gate).map_err(|_| poisoned())?;
            }
        }
        gate.active_readers += 1;
        let wake_more_readers = gate
            .waiters
            .front()
            .is_some_and(|(_, kind)| *kind == WaiterKind::Read);
        drop(gate);
        if wake_more_readers {
            self.available.notify_all();
        }
        let state = match self.state.read() {
            Ok(state) => state,
            Err(_) => {
                let mut gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
                gate.active_readers = gate.active_readers.saturating_sub(1);
                gate.poisoned = true;
                drop(gate);
                self.available.notify_all();
                return Err(poisoned());
            }
        };
        Ok(DatabasePublicationReadGuard {
            owner: self,
            state: Some(state),
            #[cfg(any(test, feature = "qualification"))]
            timing: LockTiming::acquired(&self.metrics.read, started),
        })
    }

    /// [`Self::read`] without waiting: `Ok(None)` while a writer holds or is
    /// queued for the state, so callers that must not stall behind a long
    /// write can report busy instead.
    #[cfg(feature = "nowledge-integration")]
    pub(crate) fn try_read(&self) -> Result<Option<DatabasePublicationReadGuard<'_, S>>> {
        #[cfg(any(test, feature = "qualification"))]
        let started = Instant::now();
        let mut gate = self.gate.lock().map_err(|_| poisoned())?;
        if gate.poisoned {
            return Err(poisoned());
        }
        if gate.active_writer || !gate.waiters.is_empty() {
            return Ok(None);
        }
        gate.active_readers += 1;
        drop(gate);
        let state = match self.state.try_read() {
            Ok(state) => state,
            Err(TryLockError::Poisoned(_)) => {
                let mut gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
                gate.active_readers = gate.active_readers.saturating_sub(1);
                gate.poisoned = true;
                drop(gate);
                self.available.notify_all();
                return Err(poisoned());
            }
            Err(TryLockError::WouldBlock) => {
                let mut gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
                gate.active_readers = gate.active_readers.saturating_sub(1);
                let notify = gate.active_readers == 0 && !gate.waiters.is_empty();
                drop(gate);
                if notify {
                    self.available.notify_all();
                }
                return Ok(None);
            }
        };
        Ok(Some(DatabasePublicationReadGuard {
            owner: self,
            state: Some(state),
            #[cfg(any(test, feature = "qualification"))]
            timing: LockTiming::acquired(&self.metrics.read, started),
        }))
    }

    pub(crate) fn write(&self) -> Result<DatabasePublicationWriteGuard<'_, S>> {
        self.write_inner(None, None)
    }

    /// Like [`Self::write`], but participates in the FIFO admission queue
    /// while honoring `task` cancellation and deadlines without busy-polling.
    #[cfg(any(test, feature = "nowledge-integration"))]
    pub(crate) fn write_with_task(
        &self,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> Result<DatabasePublicationWriteGuard<'_, S>> {
        self.write_inner(Some(task), None)
    }

    /// Acquires the write lock like [`Self::write_with_task`], returning
    /// `Ok(None)` if `deadline` passes before the lock is granted (#2145).
    #[cfg(feature = "nowledge-integration")]
    pub(crate) fn write_with_task_and_deadline(
        &self,
        task: &hawdb_core::RuntimeTaskContext,
        deadline: Instant,
    ) -> Result<Option<DatabasePublicationWriteGuard<'_, S>>> {
        self.write_inner_opt(Some(task), Some(deadline))
    }

    fn write_inner(
        &self,
        task: Option<&hawdb_core::RuntimeTaskContext>,
        deadline: Option<Instant>,
    ) -> Result<DatabasePublicationWriteGuard<'_, S>> {
        self.write_inner_opt(task, deadline)?
            .ok_or_else(|| HawDBError::branch_busy("embedded store write lock"))
    }

    fn write_inner_opt(
        &self,
        task: Option<&hawdb_core::RuntimeTaskContext>,
        deadline: Option<Instant>,
    ) -> Result<Option<DatabasePublicationWriteGuard<'_, S>>> {
        #[cfg(any(test, feature = "qualification"))]
        let started = Instant::now();
        if let Some(task) = task {
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        }
        let mut gate = self.gate.lock().map_err(|_| poisoned())?;
        if gate.poisoned {
            return Err(poisoned());
        }
        if gate.active_writer || gate.active_readers > 0 || !gate.waiters.is_empty() {
            if let Some(deadline) = deadline
                && Instant::now() >= deadline
            {
                return Ok(None);
            }
            let ticket = gate.next_ticket();
            gate.waiters.push_back((ticket, WaiterKind::Write));
            loop {
                if gate.poisoned {
                    gate.remove_waiter(ticket);
                    drop(gate);
                    self.available.notify_all();
                    return Err(poisoned());
                }
                if let Some(task) = task
                    && let Err(reason) = task.checkpoint()
                {
                    gate.remove_waiter(ticket);
                    drop(gate);
                    self.available.notify_all();
                    return Err(HawDBError::RuntimeTaskStopped(reason));
                }
                if !gate.active_writer
                    && gate.active_readers == 0
                    && gate.waiters.front() == Some(&(ticket, WaiterKind::Write))
                {
                    gate.waiters.pop_front();
                    break;
                }
                if let Some(deadline) = deadline
                    && Instant::now() >= deadline
                {
                    gate.remove_waiter(ticket);
                    drop(gate);
                    self.available.notify_all();
                    return Ok(None);
                }
                let mut wait_for = task.map(|task| {
                    task.remaining()
                        .map_or(TASK_WAIT_SLICE, |remaining| remaining.min(TASK_WAIT_SLICE))
                });
                if let Some(deadline) = deadline {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    wait_for = Some(wait_for.map_or(remaining, |w| w.min(remaining)));
                }
                if let Some(wait_for) = wait_for {
                    let (next, _) = self
                        .available
                        .wait_timeout(gate, wait_for)
                        .map_err(|_| poisoned())?;
                    gate = next;
                } else {
                    gate = self.available.wait(gate).map_err(|_| poisoned())?;
                }
            }
        } else if let Some(task) = task {
            task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        }
        gate.active_writer = true;
        drop(gate);
        let state = match self.state.write() {
            Ok(state) => state,
            Err(_) => {
                let mut gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
                gate.active_writer = false;
                gate.poisoned = true;
                drop(gate);
                self.available.notify_all();
                return Err(poisoned());
            }
        };
        Ok(Some(DatabasePublicationWriteGuard {
            owner: self,
            state: Some(state),
            #[cfg(any(test, feature = "qualification"))]
            timing: Some(LockTiming::acquired(&self.metrics.write, started)),
        }))
    }

    #[cfg(any(test, feature = "nowledge-integration"))]
    pub(crate) fn try_write(
        &self,
    ) -> std::sync::TryLockResult<DatabasePublicationWriteGuard<'_, S>> {
        #[cfg(any(test, feature = "qualification"))]
        let started = Instant::now();
        let (mut gate, gate_poisoned) = match self.gate.try_lock() {
            Ok(guard) => (guard, false),
            Err(TryLockError::Poisoned(error)) => (error.into_inner(), true),
            Err(TryLockError::WouldBlock) => {
                #[cfg(any(test, feature = "qualification"))]
                self.metrics.busy_try_write();
                return Err(TryLockError::WouldBlock);
            }
        };
        if gate_poisoned || gate.poisoned {
            gate.poisoned = true;
            drop(gate);
            let state = match self.state.try_write() {
                Ok(state) => state,
                Err(TryLockError::Poisoned(error)) => error.into_inner(),
                Err(TryLockError::WouldBlock) => {
                    return Err(TryLockError::Poisoned(PoisonError::new(
                        DatabasePublicationWriteGuard {
                            owner: self,
                            state: None,
                            #[cfg(any(test, feature = "qualification"))]
                            timing: None,
                        },
                    )));
                }
            };
            return Err(TryLockError::Poisoned(PoisonError::new(
                DatabasePublicationWriteGuard {
                    owner: self,
                    state: Some(state),
                    #[cfg(any(test, feature = "qualification"))]
                    timing: None,
                },
            )));
        }
        if gate.active_writer || gate.active_readers > 0 || !gate.waiters.is_empty() {
            drop(gate);
            #[cfg(any(test, feature = "qualification"))]
            self.metrics.busy_try_write();
            return Err(TryLockError::WouldBlock);
        }
        gate.active_writer = true;
        drop(gate);
        match self.state.try_write() {
            Ok(state) => Ok(DatabasePublicationWriteGuard {
                owner: self,
                state: Some(state),
                #[cfg(any(test, feature = "qualification"))]
                timing: Some(LockTiming::acquired(&self.metrics.write, started)),
            }),
            Err(TryLockError::WouldBlock) => {
                let mut gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
                gate.active_writer = false;
                drop(gate);
                self.available.notify_all();
                #[cfg(any(test, feature = "qualification"))]
                self.metrics.busy_try_write();
                Err(TryLockError::WouldBlock)
            }
            Err(TryLockError::Poisoned(error)) => {
                let mut gate = self.gate.lock().unwrap_or_else(|e| e.into_inner());
                gate.active_writer = false;
                gate.poisoned = true;
                drop(gate);
                self.available.notify_all();
                Err(TryLockError::Poisoned(PoisonError::new(
                    DatabasePublicationWriteGuard {
                        owner: self,
                        state: Some(error.into_inner()),
                        #[cfg(any(test, feature = "qualification"))]
                        timing: None,
                    },
                )))
            }
        }
    }

    #[cfg(any(test, feature = "nowledge-integration"))]
    pub(crate) fn is_poisoned(&self) -> bool {
        self.state.is_poisoned()
            || match self.gate.lock() {
                Ok(gate) => gate.poisoned,
                Err(_) => true,
            }
    }
}

impl<S: DatabasePublicationState> DatabasePublicationOwner<S> {
    pub fn with_validated_publication<T>(
        &self,
        validate: impl FnOnce(&mut DatabaseReadTransaction) -> Result<()>,
        publish: impl FnOnce(&mut S) -> Result<T>,
    ) -> Result<T> {
        let mut state = self.write()?;
        state.validate(validate)?;
        publish(&mut state)
    }
}

pub(crate) struct DatabasePublicationReadGuard<'a, S> {
    owner: &'a DatabasePublicationOwner<S>,
    state: Option<RwLockReadGuard<'a, S>>,
    #[cfg(any(test, feature = "qualification"))]
    timing: LockTiming<'a>,
}

impl<S> Deref for DatabasePublicationReadGuard<'_, S> {
    type Target = S;

    fn deref(&self) -> &S {
        self.state.as_ref().expect("publication read guard active")
    }
}

impl<S> Drop for DatabasePublicationReadGuard<'_, S> {
    fn drop(&mut self) {
        drop(self.state.take());
        let mut gate = self
            .owner
            .gate
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        gate.active_readers = gate.active_readers.saturating_sub(1);
        let notify = gate.active_readers == 0 && !gate.waiters.is_empty();
        drop(gate);
        if notify {
            self.owner.available.notify_all();
        }
        #[cfg(any(test, feature = "qualification"))]
        self.timing.stop();
    }
}

pub(crate) struct DatabasePublicationWriteGuard<'a, S> {
    owner: &'a DatabasePublicationOwner<S>,
    state: Option<RwLockWriteGuard<'a, S>>,
    #[cfg(any(test, feature = "qualification"))]
    timing: Option<LockTiming<'a>>,
}

impl<S> Drop for DatabasePublicationWriteGuard<'_, S> {
    fn drop(&mut self) {
        let held = self.state.take().is_some();
        if held {
            let mut gate = self
                .owner
                .gate
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            gate.active_writer = false;
            if std::thread::panicking() {
                gate.poisoned = true;
            }
            drop(gate);
            self.owner.available.notify_all();
        }
        #[cfg(any(test, feature = "qualification"))]
        if let Some(timing) = &mut self.timing {
            timing.stop();
        }
    }
}

impl<S: DatabasePublicationState> DatabasePublicationWriteGuard<'_, S> {
    pub(crate) fn validate(
        &self,
        validate: impl FnOnce(&mut DatabaseReadTransaction) -> Result<()>,
    ) -> Result<()> {
        let mut snapshot = self
            .state
            .as_ref()
            .expect("publication write guard active")
            .database()
            .begin_read_transaction()?;
        validate(&mut snapshot)
    }
}

impl<S> Deref for DatabasePublicationWriteGuard<'_, S> {
    type Target = S;

    fn deref(&self) -> &S {
        self.state.as_ref().expect("publication write guard active")
    }
}

impl<S> DerefMut for DatabasePublicationWriteGuard<'_, S> {
    fn deref_mut(&mut self) -> &mut S {
        self.state.as_mut().expect("publication write guard active")
    }
}

fn poisoned() -> HawDBError {
    HawDBError::Execution("database publication owner lock poisoned".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Value;
    use hawdb_core::time::Instant;
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::time::Duration;

    fn wait_for_queued_waiters<S>(owner: &DatabasePublicationOwner<S>, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if owner.gate.lock().unwrap().waiters.len() >= expected {
                return;
            }
            assert!(Instant::now() < deadline, "owner did not enter queue");
            std::thread::yield_now();
        }
    }

    #[test]
    fn admitted_reader_precedes_a_later_writer() {
        let owner = DatabasePublicationOwner::new(0);
        std::thread::scope(|scope| {
            let initial = owner.write().unwrap();
            let (events, received) = mpsc::channel();
            let (release, released) = mpsc::channel();
            let reader_events = events.clone();
            let reader_owner = &owner;
            let reader = scope.spawn(move || {
                reader_owner
                    .with_read(|state| {
                        reader_events.send(("read", *state)).unwrap();
                        released.recv_timeout(Duration::from_secs(5)).unwrap();
                        Ok(())
                    })
                    .unwrap();
            });
            wait_for_queued_waiters(&owner, 1);
            let writer_owner = &owner;
            let writer = scope.spawn(move || {
                writer_owner
                    .with_write(|state| {
                        *state += 1;
                        events.send(("write", *state)).unwrap();
                        Ok(())
                    })
                    .unwrap();
            });
            wait_for_queued_waiters(&owner, 2);
            drop(initial);
            assert_eq!(
                received.recv_timeout(Duration::from_secs(5)).unwrap(),
                ("read", 0)
            );
            assert!(received.try_recv().is_err());
            release.send(()).unwrap();
            reader.join().unwrap();
            writer.join().unwrap();
            assert_eq!(
                received.recv_timeout(Duration::from_secs(5)).unwrap(),
                ("write", 1)
            );
        });
    }

    #[test]
    fn admitted_writer_precedes_a_later_reader() {
        let owner = DatabasePublicationOwner::new(0);
        std::thread::scope(|scope| {
            let initial = owner.read().unwrap();
            let (events, received) = mpsc::channel();
            let (release, released) = mpsc::channel();
            let writer_events = events.clone();
            let writer_owner = &owner;
            let writer = scope.spawn(move || {
                writer_owner
                    .with_write(|state| {
                        *state += 1;
                        writer_events.send(("write", *state)).unwrap();
                        released.recv_timeout(Duration::from_secs(5)).unwrap();
                        Ok(())
                    })
                    .unwrap();
            });
            wait_for_queued_waiters(&owner, 1);
            let reader_owner = &owner;
            let reader = scope.spawn(move || {
                reader_owner
                    .with_read(|state| {
                        events.send(("read", *state)).unwrap();
                        Ok(())
                    })
                    .unwrap();
            });
            wait_for_queued_waiters(&owner, 2);
            drop(initial);
            assert_eq!(
                received.recv_timeout(Duration::from_secs(5)).unwrap(),
                ("write", 1)
            );
            assert!(received.try_recv().is_err());
            release.send(()).unwrap();
            writer.join().unwrap();
            reader.join().unwrap();
            assert_eq!(
                received.recv_timeout(Duration::from_secs(5)).unwrap(),
                ("read", 1)
            );
        });
    }

    #[test]
    fn write_with_task_cancels_cleanly_and_wakes_subsequent_waiters() {
        let owner = DatabasePublicationOwner::new(0);
        let task = hawdb_core::RuntimeTaskContext::default();
        let token = task.cancellation().clone();
        std::thread::scope(|scope| {
            let initial = owner.read().unwrap();
            let owner_ref = &owner;
            let waiter = scope.spawn(move || owner_ref.write_with_task(&task).map(|_| ()));
            wait_for_queued_waiters(&owner, 1);
            // A second reader queues behind the waiting writer.
            let (reader_done_tx, reader_done_rx) = mpsc::channel();
            let reader = scope.spawn(move || {
                owner_ref
                    .with_read(|value| {
                        reader_done_tx.send(*value).unwrap();
                        Ok(())
                    })
                    .unwrap();
            });
            wait_for_queued_waiters(&owner, 2);
            token.cancel();
            let result = waiter.join().unwrap();
            assert!(matches!(result, Err(HawDBError::RuntimeTaskStopped(_))));
            // Once the cancelled writer leaves the queue, the queued reader
            // behind it proceeds immediately even while `initial` is still held.
            assert_eq!(
                reader_done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
                0
            );
            reader.join().unwrap();
            drop(initial);
        });
    }

    #[test]
    fn read_callbacks_remain_concurrent_after_admission() {
        let owner = DatabasePublicationOwner::new(0);
        std::thread::scope(|scope| {
            let (events, received) = mpsc::channel();
            let mut releases = Vec::new();
            let mut readers = Vec::new();
            for _ in 0..2 {
                let (release, released) = mpsc::channel();
                releases.push(release);
                let events = events.clone();
                let owner = &owner;
                readers.push(scope.spawn(move || {
                    owner
                        .with_read(|_| {
                            events.send(()).unwrap();
                            released.recv_timeout(Duration::from_secs(5)).unwrap();
                            Ok(())
                        })
                        .unwrap();
                }));
            }
            for _ in 0..2 {
                received.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            for release in releases {
                release.send(()).unwrap();
            }
            for reader in readers {
                reader.join().unwrap();
            }
        });
    }

    struct State {
        graph: Database,
        projection: usize,
    }

    impl DatabasePublicationState for State {
        fn database(&self) -> &Database {
            &self.graph
        }
    }

    #[test]
    fn try_write_respects_admission_and_retries_after_release() {
        let owner = DatabasePublicationOwner::new(0);
        let gate = owner.gate.lock().unwrap();
        assert!(matches!(owner.try_write(), Err(TryLockError::WouldBlock)));
        assert_eq!(owner.lock_metrics().busy_try_writes, 1);
        assert_eq!(
            owner.lock_metrics().write_hold.buckets.iter().sum::<u64>(),
            0
        );
        drop(gate);
        *owner.try_write().unwrap() = 1;
        assert_eq!(owner.with_read(|state| Ok(*state)).unwrap(), 1);
        assert_eq!(
            owner.lock_metrics().write_hold.buckets.iter().sum::<u64>(),
            1
        );
    }

    #[test]
    fn poisoned_admission_rejects_all_acquisition_paths() {
        let owner = DatabasePublicationOwner::new(0);
        let failed = std::panic::catch_unwind(|| {
            let _gate = owner.gate.lock().unwrap();
            panic!("admission unwind");
        });
        assert!(failed.is_err());
        assert!(owner.is_poisoned());
        assert!(owner.read().is_err());
        assert!(owner.write().is_err());
        assert!(matches!(owner.try_write(), Err(TryLockError::Poisoned(_))));
        assert_eq!(
            owner.lock_metrics().write_hold.buckets.iter().sum::<u64>(),
            0
        );
    }

    #[test]
    fn lock_metrics_count_completed_guards_and_exclude_busy_attempts() {
        let owner = DatabasePublicationOwner::new(0);
        let read = owner.read().unwrap();
        assert_eq!(
            owner.lock_metrics().read_hold.buckets.iter().sum::<u64>(),
            0
        );
        assert!(matches!(owner.try_write(), Err(TryLockError::WouldBlock)));
        drop(read);
        let write = owner.try_write().unwrap();
        assert_eq!(
            owner.lock_metrics().write_hold.buckets.iter().sum::<u64>(),
            0
        );
        drop(write);
        let metrics = owner.lock_metrics();
        for duration in [
            metrics.read_wait,
            metrics.read_hold,
            metrics.write_wait,
            metrics.write_hold,
        ] {
            assert_eq!(duration.buckets.iter().sum::<u64>(), 1);
            assert!(duration.total_nanos >= duration.max_nanos);
        }
        assert_eq!(metrics.busy_try_writes, 1);
    }

    #[test]
    fn lock_metrics_record_unwind_but_not_poisoned_acquisition() {
        let owner = DatabasePublicationOwner::new(0);
        let failed = std::panic::catch_unwind(|| {
            let _write = owner.write().unwrap();
            panic!("qualification unwind");
        });
        assert!(failed.is_err());
        assert!(owner.read().is_err());
        assert!(owner.write().is_err());
        assert!(matches!(owner.try_write(), Err(TryLockError::Poisoned(_))));
        let metrics = owner.lock_metrics();
        assert_eq!(metrics.read_hold.buckets.iter().sum::<u64>(), 0);
        assert_eq!(metrics.write_hold.buckets.iter().sum::<u64>(), 1);
        assert_eq!(metrics.busy_try_writes, 0);
    }

    fn owner() -> Arc<DatabasePublicationOwner<State>> {
        let mut graph = Database::new();
        graph
            .query("CREATE (:Binding {incarnation: 'current'})")
            .unwrap();
        Arc::new(DatabasePublicationOwner::new(State {
            graph,
            projection: 0,
        }))
    }

    fn validate(snapshot: &mut DatabaseReadTransaction) -> Result<()> {
        let rows = snapshot
            .query("MATCH (b:Binding) RETURN b.incarnation AS incarnation LIMIT 2")?
            .rows;
        if rows.len() == 1 && rows[0].get("incarnation") == Some(&Value::String("current".into())) {
            Ok(())
        } else {
            Err(HawDBError::Execution("binding changed".into()))
        }
    }

    #[test]
    fn validation_rejection_cannot_enter_publication() {
        let owner = owner();
        owner
            .with_write(|state| {
                state
                    .graph
                    .query("MATCH (b:Binding) SET b.incarnation = 'stale'")?;
                Ok(())
            })
            .unwrap();
        let mut published = false;
        let error = owner
            .with_validated_publication(validate, |_| {
                published = true;
                Ok(())
            })
            .unwrap_err();
        assert!(error.to_string().contains("binding changed"));
        assert!(!published);
        assert_eq!(owner.with_read(|state| Ok(state.projection)).unwrap(), 0);
    }

    #[test]
    fn validation_and_publication_exclude_other_mutation_owners() {
        let owner = owner();
        owner
            .with_validated_publication(
                |snapshot| {
                    validate(snapshot)?;
                    let other = Arc::clone(&owner);
                    std::thread::spawn(move || assert!(other.try_write().is_err()))
                        .join()
                        .unwrap();
                    Ok(())
                },
                |state| {
                    let other = Arc::clone(&owner);
                    std::thread::spawn(move || assert!(other.try_write().is_err()))
                        .join()
                        .unwrap();
                    state.projection += 1;
                    Ok(())
                },
            )
            .unwrap();
        owner
            .with_write(|state| {
                state
                    .graph
                    .query("MATCH (b:Binding) SET b.incarnation = 'next'")?;
                Ok(())
            })
            .unwrap();
        assert_eq!(owner.with_read(|state| Ok(state.projection)).unwrap(), 1);
        assert!(owner
            .with_validated_publication(validate, |_| Ok(()))
            .is_err());
    }

    #[test]
    fn publication_error_releases_ownership_for_retry() {
        let owner = owner();
        let error = owner
            .with_validated_publication(validate, |_| {
                Err::<(), _>(HawDBError::Execution("publication refused".into()))
            })
            .unwrap_err();
        assert!(error.to_string().contains("publication refused"));
        owner
            .with_validated_publication(validate, |state| {
                state.projection += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(owner.with_read(|state| Ok(state.projection)).unwrap(), 1);
    }

    struct GateReleaseGuard<'a, S>(&'a DatabasePublicationOwner<S>);

    impl<S> Drop for GateReleaseGuard<'_, S> {
        fn drop(&mut self) {
            let mut gate = self
                .0
                .gate
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if gate.active_writer {
                gate.active_writer = false;
                drop(gate);
                self.0.available.notify_all();
            }
        }
    }

    fn wait_for_waiters<S>(
        owner: &DatabasePublicationOwner<S>,
        expected: usize,
        timeout: Duration,
        aborted: &std::sync::atomic::AtomicBool,
    ) -> bool {
        let limit = Instant::now() + timeout;
        loop {
            if owner.gate.lock().unwrap().waiters.len() >= expected {
                return true;
            }
            if aborted.load(std::sync::atomic::Ordering::Acquire) || Instant::now() >= limit {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn queued_writer_checks_cancellation_before_grant_and_wakes_successor() {
        let owner = Arc::new(DatabasePublicationOwner::new(0usize));
        // Hold the admission gate as an active writer so queued writers park
        // on `self.available` before we deterministically race cancellation
        // with lock release under the gate mutex.
        owner.gate.lock().unwrap().active_writer = true;

        let cancel = hawdb_core::RuntimeCancellationToken::new();
        let cancelled_task = hawdb_core::RuntimeTaskContext::without_deadline(cancel.clone());
        let (done_tx, done_rx) = mpsc::channel();
        let first_done = std::sync::atomic::AtomicBool::new(false);

        std::thread::scope(|scope| {
            // Unconditionally release `active_writer` on unwind before `scope`
            // joins workers so a test failure can never hang.
            let _release = GateReleaseGuard(&owner);
            let first = scope.spawn(|| {
                let result = owner.write_with_task(&cancelled_task).map(|_| ());
                first_done.store(true, std::sync::atomic::Ordering::Release);
                result
            });
            assert!(
                wait_for_waiters(&owner, 1, Duration::from_secs(5), &first_done),
                "first queued writer did not enqueue within timeout"
            );

            let second = scope.spawn(|| {
                let mut guard = owner.write().unwrap();
                *guard += 1;
                done_tx.send(*guard).unwrap();
            });
            assert!(
                wait_for_waiters(&owner, 2, Duration::from_secs(5), &first_done),
                "second queued writer did not enqueue within timeout"
            );

            // While holding the gate mutex, mark the head waiter's task
            // cancelled and release the lock atomically so the head waiter
            // wakes seeing both an available lock and a stopped task.
            {
                let mut gate = owner.gate.lock().unwrap();
                assert_eq!(gate.waiters.len(), 2);
                cancel.cancel();
                gate.active_writer = false;
            }
            owner.available.notify_all();

            assert!(matches!(
                first.join().unwrap(),
                Err(HawDBError::RuntimeTaskStopped(
                    hawdb_core::RuntimeCancellationReason::Cancelled
                ))
            ));
            assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
            second.join().unwrap();
        });

        assert_eq!(owner.with_read(|value| Ok(*value)).unwrap(), 1);
        assert!(owner.gate.lock().unwrap().waiters.is_empty());
    }

    #[test]
    fn queued_writer_checks_deadline_before_grant_and_wakes_successor() {
        // Compute the deadline inside the first worker after it is scheduled so
        // thread startup latency does not consume the window. Every wait is
        // bounded and `GateReleaseGuard` unconditionally unblocks workers on
        // unwind or retry so slow runners can never hang.
        for window_ms in [150u64, 1_000u64] {
            let owner = Arc::new(DatabasePublicationOwner::new(0usize));
            owner.gate.lock().unwrap().active_writer = true;

            let (deadline_tx, deadline_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();
            let first_done = std::sync::atomic::AtomicBool::new(false);

            let established_race = std::thread::scope(|scope| {
                let _release = GateReleaseGuard(&owner);

                let first = scope.spawn(|| {
                    let deadline = Instant::now() + Duration::from_millis(window_ms);
                    let expiring_task = hawdb_core::RuntimeTaskContext::new(
                        hawdb_core::RuntimeCancellationToken::new(),
                        Some(deadline),
                    );
                    let _ = deadline_tx.send(deadline);
                    let result = owner.write_with_task(&expiring_task).map(|_| ());
                    first_done.store(true, std::sync::atomic::Ordering::Release);
                    result
                });

                let deadline = deadline_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("first worker failed to publish deadline");
                if !wait_for_waiters(&owner, 1, Duration::from_secs(5), &first_done) {
                    drop(_release);
                    let _ = first.join();
                    return false;
                }

                let second = scope.spawn(|| {
                    let mut guard = owner.write().unwrap();
                    *guard += 1;
                    let _ = done_tx.send(*guard);
                });
                if !wait_for_waiters(&owner, 2, Duration::from_secs(5), &first_done) {
                    drop(_release);
                    let _ = first.join();
                    let _ = second.join();
                    return false;
                }

                // Hold the gate mutex while both waiters are still queued until
                // past the deadline, then clear `active_writer` so the head
                // waiter cannot exit `wait_timeout` until both the deadline has
                // elapsed and the lock is free.
                let both_queued = {
                    let mut gate = owner.gate.lock().unwrap();
                    if gate.waiters.len() == 2 {
                        while Instant::now() <= deadline {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        gate.active_writer = false;
                        true
                    } else {
                        gate.active_writer = false;
                        false
                    }
                };
                owner.available.notify_all();

                let first_result = first.join().unwrap();
                assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
                second.join().unwrap();
                if !both_queued {
                    return false;
                }
                assert!(matches!(
                    first_result,
                    Err(HawDBError::RuntimeTaskStopped(
                        hawdb_core::RuntimeCancellationReason::DeadlineExceeded
                    ))
                ));
                true
            });

            if established_race {
                assert_eq!(owner.with_read(|value| Ok(*value)).unwrap(), 1);
                assert!(owner.gate.lock().unwrap().waiters.is_empty());
                return;
            }
        }
        panic!("could not establish queued deadline race within retry windows");
    }
}
