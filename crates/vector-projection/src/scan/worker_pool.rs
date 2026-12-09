// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Bounded, lazy-initialized scoped worker pool for parallel RaBitQ segment scans.
//!
//! Avoids spawning and joining fresh OS threads on every multi-worker query
//! while guaranteeing strict scoped lifetimes (every worker exits the borrowed
//! work closure before `run_scoped` returns, including on panic) and deadlock
//! freedom (the calling thread executes one worker share itself and drains any
//! unclaimed tickets before waiting).

use std::any::Any;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;

pub(super) const WORKER_STACK_BYTES: usize = 512 * 1024;
const MAX_POOL_WORKERS: usize = 64;

struct ScopeSync {
    state: Mutex<ScopeSyncState>,
    done: Condvar,
}

struct ScopeSyncState {
    in_flight: usize,
    panic_payload: Option<Box<dyn Any + Send>>,
}

struct JobTicket {
    /// Type-erased pointer to a `&(dyn Fn() + Sync)` living on the caller's stack.
    ///
    /// SAFETY invariant: valid until `sync.state.in_flight` drops to 0 AND this
    /// ticket has been removed from `PoolQueue::jobs`.
    work_ptr: *const (),
    invoke: unsafe fn(*const ()),
    claims_left: usize,
    sync: Arc<ScopeSync>,
}

// SAFETY: `work_ptr` points to a `Sync` closure `&F` whose lifetime is pinned
// by `ScopeGuard::drop` waiting until all `in_flight` workers finish and all
// unclaimed tickets are removed from the queue.
unsafe impl Send for JobTicket {}

struct PoolQueue {
    jobs: VecDeque<JobTicket>,
    spawned_workers: usize,
}

struct ScanWorkerPool {
    max_workers: usize,
    queue: Mutex<PoolQueue>,
    available: Condvar,
}

static POOL: OnceLock<ScanWorkerPool> = OnceLock::new();

fn global_pool() -> &'static ScanWorkerPool {
    POOL.get_or_init(|| {
        let max_workers = thread::available_parallelism()
            .map_or(4, NonZeroUsize::get)
            .clamp(1, MAX_POOL_WORKERS);
        ScanWorkerPool {
            max_workers,
            queue: Mutex::new(PoolQueue {
                jobs: VecDeque::new(),
                spawned_workers: 0,
            }),
            available: Condvar::new(),
        }
    })
}

impl ScanWorkerPool {
    fn ensure_workers(&self, needed: usize) {
        let target = needed.min(self.max_workers);
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while queue.spawned_workers < target {
            let worker_index = queue.spawned_workers;
            match thread::Builder::new()
                .name(format!("hawdb-rabitq-pool-{worker_index}"))
                .stack_size(WORKER_STACK_BYTES)
                .spawn(move || worker_loop(global_pool()))
            {
                Ok(_) => {
                    queue.spawned_workers += 1;
                }
                Err(_) => {
                    // Best-effort growth: existing workers plus the caller thread
                    // still complete all work without failing the query.
                    break;
                }
            }
        }
    }
}

fn worker_loop(pool: &'static ScanWorkerPool) {
    loop {
        let claimed = {
            let mut queue = pool
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            loop {
                if let Some(front) = queue.jobs.front_mut() {
                    let work_ptr = front.work_ptr;
                    let invoke = front.invoke;
                    let sync = Arc::clone(&front.sync);
                    front.claims_left -= 1;
                    if front.claims_left == 0 {
                        queue.jobs.pop_front();
                    }
                    // Register in-flight worker BEFORE releasing the queue lock
                    // so the caller cannot observe in_flight == 0 while this
                    // worker still holds `work_ptr`.
                    let mut sync_state = sync
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    sync_state.in_flight += 1;
                    drop(sync_state);
                    break (work_ptr, invoke, sync);
                }
                queue = pool
                    .available
                    .wait(queue)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
        };

        let (work_ptr, invoke, sync) = claimed;
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: `work_ptr` remains valid while `sync.state.in_flight > 0`.
            unsafe { invoke(work_ptr) };
        }));

        // After this block, `work_ptr` is never touched again. `sync` is owned
        // by an `Arc`, so notifying and unlocking stays valid even if the caller
        // returns and destroys its stack frame immediately after observing 0.
        let mut sync_state = sync
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Err(payload) = outcome {
            sync_state.panic_payload.get_or_insert(payload);
        }
        sync_state.in_flight -= 1;
        if sync_state.in_flight == 0 {
            sync.done.notify_one();
        }
        drop(sync_state);
        drop(sync);
    }
}

unsafe fn invoke_closure<F: Fn() + Sync>(ptr: *const ()) {
    // SAFETY: `ptr` was created from `&F` and remains live for this call.
    let func = unsafe { &*ptr.cast::<F>() };
    func();
}

struct ScopeGuard<'a> {
    pool: &'static ScanWorkerPool,
    sync: Arc<ScopeSync>,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl Drop for ScopeGuard<'_> {
    fn drop(&mut self) {
        // First remove any unclaimed tickets for this scope so no new worker
        // can start referencing the caller's stack after we exit.
        {
            let mut queue = self
                .pool
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            queue
                .jobs
                .retain(|ticket| !Arc::ptr_eq(&ticket.sync, &self.sync));
        }
        // Then wait until every worker that already claimed a ticket finishes.
        let mut state = self
            .sync
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while state.in_flight > 0 {
            state = self
                .sync
                .done
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

/// Runs `work` across up to `worker_count` concurrent threads (including the
/// calling thread) using the shared worker pool, waiting for every participant
/// before returning and propagating any worker panic.
pub(super) fn run_scoped<F: Fn() + Sync>(worker_count: usize, work: F) {
    if worker_count <= 1 {
        work();
        return;
    }

    let helper_count = worker_count - 1;
    let pool = global_pool();
    pool.ensure_workers(helper_count);

    let sync = Arc::new(ScopeSync {
        state: Mutex::new(ScopeSyncState {
            in_flight: 0,
            panic_payload: None,
        }),
        done: Condvar::new(),
    });
    let work_ptr = (&raw const work).cast::<()>();
    let guard = ScopeGuard {
        pool,
        sync: Arc::clone(&sync),
        _marker: std::marker::PhantomData,
    };

    {
        let mut queue = pool
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if queue.spawned_workers > 0 {
            queue.jobs.push_back(JobTicket {
                work_ptr,
                invoke: invoke_closure::<F>,
                claims_left: helper_count,
                sync: Arc::clone(&sync),
            });
            if helper_count == 1 {
                pool.available.notify_one();
            } else {
                pool.available.notify_all();
            }
        }
    }

    // Calling thread executes its own share immediately, guaranteeing forward
    // progress even if every pool worker is busy serving other queries.
    let caller_outcome = catch_unwind(AssertUnwindSafe(&work));

    // Drop guard before checking panics so every helper worker has exited `work`
    // and no unclaimed tickets remain.
    drop(guard);

    if let Err(payload) = caller_outcome {
        resume_unwind(payload);
    }
    let worker_panic = sync
        .state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .panic_payload
        .take();
    if let Some(payload) = worker_panic {
        resume_unwind(payload);
    }
}

#[cfg(test)]
mod tests {
    use super::run_scoped;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn scoped_pool_executes_parallel_work_and_propagates_panics() {
        let total = AtomicUsize::new(0);
        let next = AtomicUsize::new(0);
        run_scoped(4, || loop {
            let item = next.fetch_add(1, Ordering::Relaxed);
            if item >= 64 {
                break;
            }
            total.fetch_add(item + 1, Ordering::Relaxed);
        });
        assert_eq!(total.load(Ordering::Acquire), 64 * 65 / 2);

        // Verify caller-side panic propagation while helpers may be active.
        let caller_panicked = std::panic::catch_unwind(|| {
            let caller_id = std::thread::current().id();
            run_scoped(4, || {
                if std::thread::current().id() == caller_id {
                    panic!("scoped caller sentinel");
                }
            });
        });
        assert!(caller_panicked.is_err());

        // Verify worker-side panic propagation deterministically using a barrier.
        let barrier = std::sync::Barrier::new(2);
        let caller_id = std::thread::current().id();
        let worker_panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_scoped(2, || {
                barrier.wait();
                if std::thread::current().id() != caller_id {
                    panic!("scoped worker sentinel");
                }
            });
        }));
        assert!(worker_panicked.is_err());
    }
}
