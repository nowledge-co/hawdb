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

use hawdb_core::error::FileDescriptorError;
use hawdb_core::temporal::{pinned_statement_clock, with_optional_statement_clock};
use hawdb_core::{
    HawDBError, Result as HawDBResult, RuntimeCancellationReason, RuntimeTaskContext,
};
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

const ORDERED_STREAM_CHECK_INTERVAL: Duration = Duration::from_millis(10);
const SHARED_EXECUTOR_WORKER_LIMIT: usize = 16;
const OCCUPANCY_CALLER_MASK: usize = 0xffff;
const OCCUPANCY_HELPER_SHIFT: u32 = 16;

struct PoolOccupancy {
    // Low 16 bits: active callers; upper bits: active spawned Rayon helpers.
    state: CachePadded<AtomicUsize>,
    pool_threads: usize,
}

impl PoolOccupancy {
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    fn new(pool_threads: usize) -> Self {
        Self {
            state: CachePadded(AtomicUsize::new(0)),
            pool_threads: pool_threads.max(1),
        }
    }

    fn acquire(self: &Arc<Self>, max_workers: usize) -> PoolOccupancyGuard {
        let max_helpers = max_workers.saturating_sub(1);
        loop {
            let current = self.state.0.load(Ordering::Acquire);
            let callers = current & OCCUPANCY_CALLER_MASK;
            let active_helpers = current >> OCCUPANCY_HELPER_SHIFT;
            if callers == OCCUPANCY_CALLER_MASK {
                return PoolOccupancyGuard {
                    occupancy: Arc::clone(self),
                    counted_caller: false,
                    helpers: 0,
                };
            }
            let next_callers = callers + 1;
            let fair_total = (self.pool_threads / next_callers).max(1).min(max_workers);
            let fair_helpers = fair_total.saturating_sub(1).min(max_helpers);
            let free_slots = self
                .pool_threads
                .saturating_sub(next_callers.saturating_add(active_helpers));
            let helpers = fair_helpers.min(free_slots);
            let next = next_callers | ((active_helpers + helpers) << OCCUPANCY_HELPER_SHIFT);
            if self
                .state
                .0
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return PoolOccupancyGuard {
                    occupancy: Arc::clone(self),
                    counted_caller: true,
                    helpers,
                };
            }
        }
    }
}

struct PoolOccupancyGuard {
    occupancy: Arc<PoolOccupancy>,
    counted_caller: bool,
    helpers: usize,
}

impl Drop for PoolOccupancyGuard {
    fn drop(&mut self) {
        let caller_delta = usize::from(self.counted_caller);
        let delta = caller_delta | (self.helpers << OCCUPANCY_HELPER_SHIFT);
        if delta > 0 {
            self.occupancy.state.0.fetch_sub(delta, Ordering::AcqRel);
        }
    }
}

#[derive(Clone)]
pub struct SharedExecutorPool {
    inner: Arc<rayon::ThreadPool>,
    occupancy: Arc<PoolOccupancy>,
    worker_count: NonZeroUsize,
}

impl fmt::Debug for SharedExecutorPool {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SharedExecutorPool")
            .field("worker_count", &self.worker_count)
            .finish_non_exhaustive()
    }
}

impl SharedExecutorPool {
    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    pub fn new(_worker_count: NonZeroUsize) -> Result<Self, SharedExecutorPoolError> {
        // Select the existing bounded sequential paths without attempting a spawn.
        Err(SharedExecutorPoolError(
            "browser WASM uses serial execution".into(),
        ))
    }

    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn new(worker_count: NonZeroUsize) -> Result<Self, SharedExecutorPoolError> {
        let inner = rayon::ThreadPoolBuilder::new()
            .num_threads(worker_count.get())
            .thread_name(|index| format!("hawdb-executor-{index}"))
            .build()
            .map_err(|error| SharedExecutorPoolError(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(inner),
            occupancy: Arc::new(PoolOccupancy::new(worker_count.get())),
            worker_count,
        })
    }

    pub fn shared_default() -> Result<Self, SharedExecutorPoolError> {
        Self::shared_bounded(default_shared_worker_count())
    }

    pub fn shared_bounded(worker_limit: NonZeroUsize) -> Result<Self, SharedExecutorPoolError> {
        static SHARED: OnceLock<Result<SharedExecutorPool, SharedExecutorPoolError>> =
            OnceLock::new();
        let base = SHARED
            .get_or_init(|| Self::new(default_shared_worker_count()))
            .as_ref()
            .map_err(Clone::clone)?;
        Ok(Self {
            inner: Arc::clone(&base.inner),
            occupancy: Arc::clone(&base.occupancy),
            worker_count: base.worker_count.min(worker_limit),
        })
    }

    pub fn worker_count(&self) -> usize {
        self.worker_count.get()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedExecutorPoolError(String);

impl Display for SharedExecutorPoolError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "failed to build shared executor pool: {}",
            self.0
        )
    }
}

impl Error for SharedExecutorPoolError {}

fn default_shared_worker_count() -> NonZeroUsize {
    std::thread::available_parallelism()
        .unwrap_or(NonZeroUsize::MIN)
        .min(
            NonZeroUsize::new(SHARED_EXECUTOR_WORKER_LIMIT)
                .expect("shared worker limit is non-zero"),
        )
}

#[derive(Debug, Clone)]
pub struct BoundedExecutor {
    max_parallelism: NonZeroUsize,
    pool: Result<SharedExecutorPool, SharedExecutorPoolError>,
}

impl BoundedExecutor {
    pub fn new(max_parallelism: NonZeroUsize) -> Self {
        Self {
            max_parallelism,
            pool: SharedExecutorPool::shared_bounded(max_parallelism),
        }
    }

    pub fn with_pool(max_parallelism: NonZeroUsize, pool: SharedExecutorPool) -> Self {
        Self {
            max_parallelism,
            pool: Ok(pool),
        }
    }

    pub fn max_parallelism(&self) -> usize {
        self.max_parallelism.get()
    }

    pub fn is_degraded(&self) -> bool {
        self.pool.is_err()
    }

    pub fn pool_error(&self) -> Option<&SharedExecutorPoolError> {
        self.pool.as_ref().err()
    }

    /// Materializes one output per input in input order, regardless of completion
    /// order. An output that is itself a `Result` does not short-circuit workers.
    /// This bounds worker concurrency, not the collected vector's memory.
    pub fn map_ordered<T, R, F>(self, inputs: &[T], operation: F) -> Vec<R>
    where
        T: Sync,
        R: Send,
        F: Fn(&T) -> R + Sync,
    {
        if inputs.is_empty() {
            return Vec::new();
        }
        let Ok(pool) = &self.pool else {
            return inputs.iter().map(operation).collect();
        };

        let worker_count = self
            .max_parallelism()
            .min(pool.worker_count())
            .min(inputs.len());
        if worker_count <= 1 {
            return inputs.iter().map(operation).collect();
        }
        let occupancy = pool.occupancy.acquire(worker_count);
        if occupancy.helpers == 0 {
            return inputs.iter().map(operation).collect();
        }
        let effective_workers = occupancy.helpers + 1;
        let next = AtomicUsize::new(0);
        let worker_outputs = Mutex::new(Vec::<Vec<(usize, R)>>::with_capacity(occupancy.helpers));
        let per_worker_hint = inputs.len().div_ceil(effective_workers);

        // Workers observe the caller's statement clock.
        let statement_clock = pinned_statement_clock();
        let caller_local = pool.inner.in_place_scope(|scope| {
            for _ in 0..occupancy.helpers {
                let next = &next;
                let worker_outputs = &worker_outputs;
                let operation = &operation;
                scope.spawn(move |_| {
                    let mut local = Vec::with_capacity(per_worker_hint);
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(input) = inputs.get(index) else {
                            break;
                        };
                        let output =
                            with_optional_statement_clock(statement_clock, || operation(input));
                        local.push((index, output));
                    }
                    if !local.is_empty() {
                        worker_outputs
                            .lock()
                            .expect("bounded executor output lock should not be poisoned")
                            .push(local);
                    }
                });
            }
            let mut local = Vec::with_capacity(per_worker_hint);
            loop {
                let index = next.fetch_add(1, Ordering::Relaxed);
                let Some(input) = inputs.get(index) else {
                    break;
                };
                local.push((index, operation(input)));
            }
            local
        });
        drop(occupancy);

        let mut ordered: Vec<Option<R>> = (0..inputs.len()).map(|_| None).collect();
        for (index, output) in caller_local {
            ordered[index] = Some(output);
        }
        for batch in worker_outputs
            .into_inner()
            .expect("bounded executor output lock should not be poisoned")
        {
            for (index, output) in batch {
                ordered[index] = Some(output);
            }
        }
        ordered
            .into_iter()
            .map(|output| output.expect("each bounded executor input must produce one output"))
            .collect()
    }

    /// The materializing map with cooperative cancellation checks. In-flight
    /// callbacks may finish after cancellation; no partial vector is returned.
    pub fn map_ordered_with_context<T, R, F>(
        self,
        inputs: &[T],
        context: &RuntimeTaskContext,
        operation: F,
    ) -> Result<Vec<R>, RuntimeCancellationReason>
    where
        T: Sync,
        R: Send,
        F: Fn(&T) -> R + Sync,
    {
        context.checkpoint()?;
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let Ok(pool) = &self.pool else {
            let output = inputs
                .iter()
                .map(|input| {
                    context.checkpoint()?;
                    Ok(operation(input))
                })
                .collect::<Result<Vec<_>, RuntimeCancellationReason>>()?;
            context.checkpoint()?;
            return Ok(output);
        };

        let worker_count = self
            .max_parallelism()
            .min(pool.worker_count())
            .min(inputs.len());
        if worker_count <= 1 {
            let output = inputs
                .iter()
                .map(|input| {
                    context.checkpoint()?;
                    Ok(operation(input))
                })
                .collect::<Result<Vec<_>, RuntimeCancellationReason>>()?;
            context.checkpoint()?;
            return Ok(output);
        }
        let occupancy = pool.occupancy.acquire(worker_count);
        if occupancy.helpers == 0 {
            let output = inputs
                .iter()
                .map(|input| {
                    context.checkpoint()?;
                    Ok(operation(input))
                })
                .collect::<Result<Vec<_>, RuntimeCancellationReason>>()?;
            context.checkpoint()?;
            return Ok(output);
        }
        let effective_workers = occupancy.helpers + 1;
        let next = AtomicUsize::new(0);
        let stopped = Mutex::new(None);
        let worker_outputs = Mutex::new(Vec::<Vec<(usize, R)>>::with_capacity(occupancy.helpers));
        let per_worker_hint = inputs.len().div_ceil(effective_workers);

        // Workers observe the caller's statement clock.
        let statement_clock = pinned_statement_clock();
        let caller_local = pool.inner.in_place_scope(|scope| {
            for _ in 0..occupancy.helpers {
                let next = &next;
                let stopped = &stopped;
                let worker_outputs = &worker_outputs;
                let operation = &operation;
                scope.spawn(move |_| {
                    let mut local = Vec::with_capacity(per_worker_hint);
                    loop {
                        if let Err(reason) = context.checkpoint() {
                            let mut stopped = stopped.lock().expect(
                                "bounded executor cancellation lock should not be poisoned",
                            );
                            stopped.get_or_insert(reason);
                            break;
                        }
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(input) = inputs.get(index) else {
                            break;
                        };
                        let output =
                            with_optional_statement_clock(statement_clock, || operation(input));
                        local.push((index, output));
                    }
                    if !local.is_empty() {
                        worker_outputs
                            .lock()
                            .expect("bounded executor output lock should not be poisoned")
                            .push(local);
                    }
                });
            }
            let mut local = Vec::with_capacity(per_worker_hint);
            loop {
                if let Err(reason) = context.checkpoint() {
                    let mut stopped = stopped
                        .lock()
                        .expect("bounded executor cancellation lock should not be poisoned");
                    stopped.get_or_insert(reason);
                    break;
                }
                let index = next.fetch_add(1, Ordering::Relaxed);
                let Some(input) = inputs.get(index) else {
                    break;
                };
                local.push((index, operation(input)));
            }
            local
        });
        drop(occupancy);

        let stopped_reason = *stopped
            .lock()
            .expect("bounded executor cancellation lock should not be poisoned");
        if let Some(reason) = stopped_reason {
            return Err(reason);
        }
        context.checkpoint()?;
        let mut ordered: Vec<Option<R>> = (0..inputs.len()).map(|_| None).collect();
        for (index, output) in caller_local {
            ordered[index] = Some(output);
        }
        for batch in worker_outputs
            .into_inner()
            .expect("bounded executor output lock should not be poisoned")
        {
            for (index, output) in batch {
                ordered[index] = Some(output);
            }
        }
        Ok(ordered
            .into_iter()
            .map(|output| output.expect("each bounded executor input must produce one output"))
            .collect())
    }

    pub(crate) fn try_for_each_index_ordered<R, F, C>(
        &self,
        input_count: usize,
        context: Option<&RuntimeTaskContext>,
        operation: F,
        mut consume: C,
    ) -> HawDBResult<BoundedOrderedStreamReport>
    where
        R: Send,
        F: Fn(usize) -> HawDBResult<R> + Sync,
        C: FnMut(usize, R) -> HawDBResult<BoundedOrderedStreamControl>,
    {
        runtime_checkpoint(context)?;
        if input_count == 0 {
            return Ok(BoundedOrderedStreamReport::default());
        }

        let Ok(pool) = &self.pool else {
            return run_sequential_index_stream(input_count, context, &operation, &mut consume);
        };
        let worker_count = self
            .max_parallelism()
            .min(pool.worker_count())
            .min(input_count);
        if worker_count <= 1 {
            return run_sequential_index_stream(input_count, context, &operation, &mut consume);
        }

        // Never block a Rayon pool worker waiting on `receiver.recv()` from a
        // nested ordered stream, and shed helper spawns when callers already
        // saturate the consolidated process-wide pool.
        let occupancy = pool.occupancy.acquire(worker_count);
        if occupancy.helpers == 0 || pool.inner.current_thread_index().is_some() {
            return run_sequential_index_stream(input_count, context, &operation, &mut consume);
        }
        let helpers = occupancy.helpers;
        let window_size = helpers + 1;

        // Fast path for single-wave inputs (`input_count <= worker_count`):
        // all `input_count` outputs fit within the caller's admitted window, so
        // no sliding-window retirement, `spawn_lock`, or Dekker handshake is
        // ever needed. Index `0` runs directly on the caller thread while up to
        // `helpers` Rayon tasks process `1..input_count`.
        if input_count <= worker_count {
            let result = run_single_wave_ordered(
                pool,
                input_count,
                helpers,
                context,
                &operation,
                &mut consume,
            );
            drop(occupancy);
            return match result {
                Ok(report) => {
                    runtime_checkpoint(context)?;
                    Ok(report)
                }
                Err(error) => Err(error),
            };
        }

        // Streaming path (`input_count > window_size`): at most `window_size`
        // indices are live in `[consumed_prefix, consumed_prefix + window_size)`.
        // The caller thread participates directly on `next_expected` whenever
        // unclaimed, and at most `helpers` Rayon tasks run concurrently.
        let dispatch = OrderedDispatch {
            next_index: CachePadded(AtomicUsize::new(0)),
            consumed_prefix: CachePadded(AtomicUsize::new(0)),
            active_workers: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
            spawn_lock: Mutex::new(()),
        };
        let resource_failure: Mutex<Option<HawDBError>> = Mutex::new(None);
        let (sender, receiver) = mpsc::channel();
        let mut reorder: Vec<Option<R>> = (0..window_size).map(|_| None).collect();
        let mut reorder_len = 0usize;
        let mut report = BoundedOrderedStreamReport::default();

        // Workers observe the caller's statement clock.
        let statement_clock = pinned_statement_clock();
        let result = pool.inner.in_place_scope(|scope| {
            let spawn_workers = |count: usize| {
                for _ in 0..count {
                    let sender = sender.clone();
                    let dispatch = &dispatch;
                    let resource_failure = &resource_failure;
                    let operation = &operation;
                    scope.spawn(move |_| loop {
                        match try_claim_ordered_index(dispatch, input_count, window_size, context) {
                            OrderedClaim::Index(index) => {
                                let output = catch_unwind(AssertUnwindSafe(|| {
                                    with_optional_statement_clock(statement_clock, || {
                                        operation(index)
                                    })
                                }))
                                .unwrap_or_else(|_| {
                                    Err(HawDBError::Execution(format!(
                                        "bounded executor worker panicked at input index {index}"
                                    )))
                                });
                                if let Err(error) = &output {
                                    record_resource_exhaustion(error, resource_failure, context);
                                }
                                if sender
                                    .send(OrderedWorkerMessage::Output(index, output))
                                    .is_err()
                                {
                                    retire_ordered_worker(dispatch);
                                    break;
                                }
                            }
                            OrderedClaim::Stopped(reason) => {
                                let _ = sender.send(OrderedWorkerMessage::Stopped(reason));
                                break;
                            }
                            OrderedClaim::Idle | OrderedClaim::Finished => break,
                        }
                    });
                }
            };

            let initial = advance_and_reserve_ordered_workers(
                &dispatch,
                0,
                input_count,
                window_size,
                helpers,
            );
            spawn_workers(initial);

            let mut next_expected = 0usize;
            let result = 'receive: loop {
                if let Err(reason) = context_checkpoint(context) {
                    break Err(runtime_stopped_error(reason));
                }

                // Drain any already-delivered worker messages before claiming
                // or blocking.
                let advanced_from = next_expected;
                while let Ok(message) = receiver.try_recv() {
                    match ingest_ordered_message(
                        message,
                        OrderedReorderState {
                            reorder: &mut reorder,
                            reorder_len: &mut reorder_len,
                            next_expected: &mut next_expected,
                            report: &mut report,
                            window_size,
                            input_count,
                        },
                        &dispatch,
                        &mut consume,
                    ) {
                        Ok(true) => break 'receive Ok(report),
                        Ok(false) => {}
                        Err(error) => break 'receive Err(error),
                    }
                }
                if next_expected > advanced_from {
                    let replenish = advance_and_reserve_ordered_workers(
                        &dispatch,
                        next_expected,
                        input_count,
                        window_size,
                        helpers,
                    );
                    if replenish > 0 {
                        spawn_workers(replenish);
                    }
                }

                // Caller participation: if `next_expected` has not yet been
                // claimed by a Rayon helper, execute and consume it directly
                // on the caller thread without channel or wakeup overhead.
                if dispatch.next_index.0.load(Ordering::Acquire) == next_expected
                    && dispatch
                        .next_index
                        .0
                        .compare_exchange(
                            next_expected,
                            next_expected + 1,
                            Ordering::AcqRel,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                {
                    let output = catch_unwind(AssertUnwindSafe(|| operation(next_expected)))
                        .unwrap_or_else(|_| {
                            Err(HawDBError::Execution(format!(
                                "bounded executor worker panicked at input index {next_expected}"
                            )))
                        });
                    let output = match output {
                        Ok(output) => output,
                        Err(error) => break 'receive Err(error),
                    };
                    report.peak_reorder_entries = report.peak_reorder_entries.max(reorder_len.max(1));
                    let control = match catch_unwind(AssertUnwindSafe(|| {
                        consume(next_expected, output)
                    }))
                    .unwrap_or_else(|_| {
                        Err(HawDBError::Execution(format!(
                            "bounded executor consumer panicked at input index {next_expected}"
                        )))
                    }) {
                        Ok(control) => control,
                        Err(error) => break 'receive Err(error),
                    };
                    next_expected = next_expected.saturating_add(1);
                    if control == BoundedOrderedStreamControl::Stop {
                        report.stopped_early = true;
                        break 'receive Ok(report);
                    }
                    if next_expected == input_count {
                        break 'receive Ok(report);
                    }
                    // Also drain any contiguous outputs helpers already buffered.
                    match drain_ready_prefix(
                        &mut reorder,
                        &mut reorder_len,
                        &mut next_expected,
                        &mut report,
                        window_size,
                        input_count,
                        &mut consume,
                    ) {
                        Ok(true) => break 'receive Ok(report),
                        Ok(false) => {}
                        Err(error) => break 'receive Err(error),
                    }
                    let replenish = advance_and_reserve_ordered_workers(
                        &dispatch,
                        next_expected,
                        input_count,
                        window_size,
                        helpers,
                    );
                    if replenish > 0 {
                        spawn_workers(replenish);
                    }
                    continue;
                }

                // A Rayon helper already claimed `next_expected`; block cleanly
                // without busy-spinning so helpers keep full CPU access.
                let first = if context.is_some() {
                    receiver.recv_timeout(ORDERED_STREAM_CHECK_INTERVAL)
                } else {
                    receiver.recv().map_err(|_| RecvTimeoutError::Disconnected)
                };
                let mut current = match first {
                    Ok(message) => message,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => {
                        break Err(HawDBError::Execution(format!(
                            "bounded executor stopped after {next_expected} of {input_count} ordered outputs"
                        )));
                    }
                };
                let advanced_from = next_expected;
                loop {
                    match ingest_ordered_message(
                        current,
                        OrderedReorderState {
                            reorder: &mut reorder,
                            reorder_len: &mut reorder_len,
                            next_expected: &mut next_expected,
                            report: &mut report,
                            window_size,
                            input_count,
                        },
                        &dispatch,
                        &mut consume,
                    ) {
                        Ok(true) => break 'receive Ok(report),
                        Ok(false) => {}
                        Err(error) => break 'receive Err(error),
                    }
                    match receiver.try_recv() {
                        Ok(next_message) => current = next_message,
                        Err(_) => break,
                    }
                }
                if next_expected > advanced_from {
                    let replenish = advance_and_reserve_ordered_workers(
                        &dispatch,
                        next_expected,
                        input_count,
                        window_size,
                        helpers,
                    );
                    if replenish > 0 {
                        spawn_workers(replenish);
                    }
                }
            };

            stop_ordered_dispatch(&dispatch);
            if let Err(error) = &result {
                cancel_resource_exhaustion(error, context);
            }
            drop(receiver);
            drop(sender);
            result
        });
        drop(occupancy);
        let result = prefer_recorded_resource_error(result, resource_failure);
        match result {
            Ok(report) => {
                runtime_checkpoint(context)?;
                Ok(report)
            }
            Err(error) => Err(error),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BoundedOrderedStreamControl {
    Continue,
    Stop,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BoundedOrderedStreamReport {
    pub(crate) peak_reorder_entries: usize,
    pub(crate) stopped_early: bool,
}

const ORDERED_WINDOW_YIELD_LIMIT: u32 = 4;

#[repr(align(128))]
struct CachePadded<T>(T);

struct OrderedDispatch {
    next_index: CachePadded<AtomicUsize>,
    consumed_prefix: CachePadded<AtomicUsize>,
    active_workers: AtomicUsize,
    stopped: AtomicBool,
    spawn_lock: Mutex<()>,
}

enum OrderedClaim {
    Index(usize),
    Stopped(RuntimeCancellationReason),
    Idle,
    Finished,
}

enum OrderedWorkerMessage<R> {
    Output(usize, HawDBResult<R>),
    Stopped(RuntimeCancellationReason),
}

fn run_single_wave_ordered<R, F, C>(
    pool: &SharedExecutorPool,
    input_count: usize,
    helpers: usize,
    context: Option<&RuntimeTaskContext>,
    operation: &F,
    consume: &mut C,
) -> HawDBResult<BoundedOrderedStreamReport>
where
    R: Send,
    F: Fn(usize) -> HawDBResult<R> + Sync,
    C: FnMut(usize, R) -> HawDBResult<BoundedOrderedStreamControl>,
{
    let statement_clock = pinned_statement_clock();
    let stopped = AtomicBool::new(false);
    let resource_failure: Mutex<Option<HawDBError>> = Mutex::new(None);
    let next_index = AtomicUsize::new(1);
    let helper_tasks = helpers.min(input_count - 1);
    let direct_assignment = helper_tasks == input_count - 1;
    let (sender, receiver) = mpsc::channel();
    let mut reorder: Vec<Option<R>> = (0..input_count).map(|_| None).collect();
    let mut reorder_len = 0usize;
    let mut report = BoundedOrderedStreamReport::default();

    let result = pool.inner.in_place_scope(|scope| {
        if direct_assignment {
            for index in 1..input_count {
                let sender = sender.clone();
                let stopped = &stopped;
                let resource_failure = &resource_failure;
                scope.spawn(move |_| {
                    if stopped.load(Ordering::Acquire) {
                        return;
                    }
                    if let Err(reason) = context_checkpoint(context) {
                        stopped.store(true, Ordering::Release);
                        let _ = sender.send(OrderedWorkerMessage::Stopped(reason));
                        return;
                    }
                    let output = catch_unwind(AssertUnwindSafe(|| {
                        with_optional_statement_clock(statement_clock, || operation(index))
                    }))
                    .unwrap_or_else(|_| {
                        Err(HawDBError::Execution(format!(
                            "bounded executor worker panicked at input index {index}"
                        )))
                    });
                    if let Err(error) = &output {
                        record_resource_exhaustion(error, resource_failure, context);
                    }
                    let _ = sender.send(OrderedWorkerMessage::Output(index, output));
                });
            }
        } else {
            for _ in 0..helper_tasks {
                let sender = sender.clone();
                let stopped = &stopped;
                let resource_failure = &resource_failure;
                let next_index = &next_index;
                scope.spawn(move |_| loop {
                    if stopped.load(Ordering::Acquire) {
                        break;
                    }
                    if let Err(reason) = context_checkpoint(context) {
                        stopped.store(true, Ordering::Release);
                        let _ = sender.send(OrderedWorkerMessage::Stopped(reason));
                        break;
                    }
                    let index = next_index.fetch_add(1, Ordering::AcqRel);
                    if index >= input_count {
                        break;
                    }
                    let output = catch_unwind(AssertUnwindSafe(|| {
                        with_optional_statement_clock(statement_clock, || operation(index))
                    }))
                    .unwrap_or_else(|_| {
                        Err(HawDBError::Execution(format!(
                            "bounded executor worker panicked at input index {index}"
                        )))
                    });
                    if let Err(error) = &output {
                        record_resource_exhaustion(error, resource_failure, context);
                    }
                    if sender
                        .send(OrderedWorkerMessage::Output(index, output))
                        .is_err()
                    {
                        break;
                    }
                });
            }
        }
        drop(sender);

        let result = 'receive: {
            if let Err(reason) = context_checkpoint(context) {
                break 'receive Err(runtime_stopped_error(reason));
            }
            let first_output =
                match catch_unwind(AssertUnwindSafe(|| operation(0))).unwrap_or_else(|_| {
                    Err(HawDBError::Execution(
                        "bounded executor worker panicked at input index 0".to_string(),
                    ))
                }) {
                    Ok(output) => output,
                    Err(error) => break 'receive Err(error),
                };
            report.peak_reorder_entries = 1;
            let control = match catch_unwind(AssertUnwindSafe(|| consume(0, first_output)))
                .unwrap_or_else(|_| {
                    Err(HawDBError::Execution(
                        "bounded executor consumer panicked at input index 0".to_string(),
                    ))
                }) {
                Ok(control) => control,
                Err(error) => break 'receive Err(error),
            };
            if control == BoundedOrderedStreamControl::Stop {
                report.stopped_early = true;
                break 'receive Ok(report);
            }

            let mut next_expected = 1usize;
            while next_expected < input_count {
                if let Err(reason) = context_checkpoint(context) {
                    break 'receive Err(runtime_stopped_error(reason));
                }
                while let Ok(message) = receiver.try_recv() {
                    match ingest_single_wave_message(
                        message,
                        &mut reorder,
                        &mut reorder_len,
                        &mut next_expected,
                        &mut report,
                        input_count,
                        consume,
                    ) {
                        Ok(true) => break 'receive Ok(report),
                        Ok(false) => {}
                        Err(error) => break 'receive Err(error),
                    }
                }
                if !direct_assignment
                    && next_index.load(Ordering::Acquire) == next_expected
                    && next_index
                        .compare_exchange(
                            next_expected,
                            next_expected + 1,
                            Ordering::AcqRel,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                {
                    let output = match catch_unwind(AssertUnwindSafe(|| operation(next_expected)))
                        .unwrap_or_else(|_| {
                            Err(HawDBError::Execution(format!(
                                "bounded executor worker panicked at input index {next_expected}"
                            )))
                        }) {
                        Ok(output) => output,
                        Err(error) => break 'receive Err(error),
                    };
                    report.peak_reorder_entries =
                        report.peak_reorder_entries.max(reorder_len.max(1));
                    let control = match catch_unwind(AssertUnwindSafe(|| {
                        consume(next_expected, output)
                    }))
                    .unwrap_or_else(|_| {
                        Err(HawDBError::Execution(format!(
                            "bounded executor consumer panicked at input index {next_expected}"
                        )))
                    }) {
                        Ok(control) => control,
                        Err(error) => break 'receive Err(error),
                    };
                    next_expected = next_expected.saturating_add(1);
                    if control == BoundedOrderedStreamControl::Stop {
                        report.stopped_early = true;
                        break 'receive Ok(report);
                    }
                    while next_expected < input_count {
                        let Some(output) = reorder[next_expected].take() else {
                            break;
                        };
                        reorder_len = reorder_len.saturating_sub(1);
                        let control = match catch_unwind(AssertUnwindSafe(|| {
                            consume(next_expected, output)
                        }))
                        .unwrap_or_else(|_| {
                            Err(HawDBError::Execution(format!(
                                "bounded executor consumer panicked at input index {next_expected}"
                            )))
                        }) {
                            Ok(control) => control,
                            Err(error) => break 'receive Err(error),
                        };
                        next_expected = next_expected.saturating_add(1);
                        if control == BoundedOrderedStreamControl::Stop {
                            report.stopped_early = true;
                            break 'receive Ok(report);
                        }
                    }
                    continue;
                }

                let first = if context.is_some() {
                    receiver.recv_timeout(ORDERED_STREAM_CHECK_INTERVAL)
                } else {
                    receiver.recv().map_err(|_| RecvTimeoutError::Disconnected)
                };
                let mut current = match first {
                    Ok(message) => message,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => {
                        break 'receive Err(HawDBError::Execution(format!(
                            "bounded executor stopped after {next_expected} of {input_count} ordered outputs"
                        )));
                    }
                };
                loop {
                    match ingest_single_wave_message(
                        current,
                        &mut reorder,
                        &mut reorder_len,
                        &mut next_expected,
                        &mut report,
                        input_count,
                        consume,
                    ) {
                        Ok(true) => break 'receive Ok(report),
                        Ok(false) => {}
                        Err(error) => break 'receive Err(error),
                    }
                    match receiver.try_recv() {
                        Ok(next_message) => current = next_message,
                        Err(_) => break,
                    }
                }
            }
            Ok(report)
        };

        stopped.store(true, Ordering::Release);
        if let Err(error) = &result {
            cancel_resource_exhaustion(error, context);
        }
        drop(receiver);
        result
    });
    prefer_recorded_resource_error(result, resource_failure)
}

fn ingest_single_wave_message<R, C>(
    message: OrderedWorkerMessage<R>,
    reorder: &mut [Option<R>],
    reorder_len: &mut usize,
    next_expected: &mut usize,
    report: &mut BoundedOrderedStreamReport,
    input_count: usize,
    consume: &mut C,
) -> HawDBResult<bool>
where
    C: FnMut(usize, R) -> HawDBResult<BoundedOrderedStreamControl>,
{
    match message {
        OrderedWorkerMessage::Output(index, output) => {
            let output = output?;
            if index < *next_expected || index >= input_count {
                return Err(HawDBError::Execution(format!(
                    "bounded executor produced out-of-window output index {index}"
                )));
            }
            if reorder[index].replace(output).is_some() {
                return Err(HawDBError::Execution(format!(
                    "bounded executor produced duplicate output index {index}"
                )));
            }
            *reorder_len = reorder_len.saturating_add(1);
            report.peak_reorder_entries = report.peak_reorder_entries.max(*reorder_len);

            while *next_expected < input_count {
                let Some(output) = reorder[*next_expected].take() else {
                    break;
                };
                *reorder_len = reorder_len.saturating_sub(1);
                let index = *next_expected;
                let control = catch_unwind(AssertUnwindSafe(|| consume(index, output)))
                    .unwrap_or_else(|_| {
                        Err(HawDBError::Execution(format!(
                            "bounded executor consumer panicked at input index {index}"
                        )))
                    })?;
                *next_expected = next_expected.saturating_add(1);
                if control == BoundedOrderedStreamControl::Stop {
                    report.stopped_early = true;
                    return Ok(true);
                }
            }
            Ok(*next_expected == input_count)
        }
        OrderedWorkerMessage::Stopped(reason) => Err(runtime_stopped_error(reason)),
    }
}

fn record_resource_exhaustion(
    error: &HawDBError,
    resource_failure: &Mutex<Option<HawDBError>>,
    context: Option<&RuntimeTaskContext>,
) {
    if is_resource_exhaustion(error) {
        resource_failure
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get_or_insert_with(|| error.clone());
        cancel_resource_exhaustion(error, context);
    }
}

fn prefer_recorded_resource_error(
    result: HawDBResult<BoundedOrderedStreamReport>,
    resource_failure: Mutex<Option<HawDBError>>,
) -> HawDBResult<BoundedOrderedStreamReport> {
    if let Err(error) = &result
        && !is_resource_exhaustion(error)
        && let Some(original) = resource_failure
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    {
        return Err(original);
    }
    result
}

fn drain_ready_prefix<R, C>(
    reorder: &mut [Option<R>],
    reorder_len: &mut usize,
    next_expected: &mut usize,
    report: &mut BoundedOrderedStreamReport,
    window_size: usize,
    input_count: usize,
    consume: &mut C,
) -> HawDBResult<bool>
where
    C: FnMut(usize, R) -> HawDBResult<BoundedOrderedStreamControl>,
{
    while let Some(output) = reorder[*next_expected % window_size].take() {
        *reorder_len = reorder_len.saturating_sub(1);
        let index = *next_expected;
        let control =
            catch_unwind(AssertUnwindSafe(|| consume(index, output))).unwrap_or_else(|_| {
                Err(HawDBError::Execution(format!(
                    "bounded executor consumer panicked at input index {index}"
                )))
            })?;
        *next_expected = next_expected.saturating_add(1);
        if control == BoundedOrderedStreamControl::Stop {
            report.stopped_early = true;
            return Ok(true);
        }
    }
    Ok(*next_expected == input_count)
}

struct OrderedReorderState<'a, R> {
    reorder: &'a mut [Option<R>],
    reorder_len: &'a mut usize,
    next_expected: &'a mut usize,
    report: &'a mut BoundedOrderedStreamReport,
    window_size: usize,
    input_count: usize,
}

fn ingest_ordered_message<R, C>(
    message: OrderedWorkerMessage<R>,
    state: OrderedReorderState<'_, R>,
    dispatch: &OrderedDispatch,
    consume: &mut C,
) -> HawDBResult<bool>
where
    C: FnMut(usize, R) -> HawDBResult<BoundedOrderedStreamControl>,
{
    let OrderedReorderState {
        reorder,
        reorder_len,
        next_expected,
        report,
        window_size,
        input_count,
    } = state;
    match message {
        OrderedWorkerMessage::Output(index, output) => {
            let output = output?;
            if index < *next_expected || index >= next_expected.saturating_add(window_size) {
                return Err(HawDBError::Execution(format!(
                    "bounded executor produced out-of-window output index {index}"
                )));
            }
            let slot = index % window_size;
            if reorder[slot].replace(output).is_some() {
                return Err(HawDBError::Execution(format!(
                    "bounded executor produced duplicate output index {index}"
                )));
            }
            *reorder_len = reorder_len.saturating_add(1);
            report.peak_reorder_entries = report.peak_reorder_entries.max(*reorder_len);

            let drained_from = *next_expected;
            let done = drain_ready_prefix(
                reorder,
                reorder_len,
                next_expected,
                report,
                window_size,
                input_count,
                consume,
            )?;
            if done {
                return Ok(true);
            }
            if *next_expected > drained_from {
                dispatch
                    .consumed_prefix
                    .0
                    .store(*next_expected, Ordering::Release);
            }
            Ok(false)
        }
        OrderedWorkerMessage::Stopped(reason) => Err(runtime_stopped_error(reason)),
    }
}

fn try_claim_ordered_index(
    dispatch: &OrderedDispatch,
    input_count: usize,
    window_size: usize,
    context: Option<&RuntimeTaskContext>,
) -> OrderedClaim {
    loop {
        if dispatch.stopped.load(Ordering::Acquire) {
            retire_ordered_worker(dispatch);
            return OrderedClaim::Idle;
        }
        if let Err(reason) = context_checkpoint(context) {
            dispatch.stopped.store(true, Ordering::Release);
            retire_ordered_worker(dispatch);
            return OrderedClaim::Stopped(reason);
        }

        let mut yields = 0u32;
        loop {
            if dispatch.stopped.load(Ordering::Acquire) {
                break;
            }
            let next = dispatch.next_index.0.load(Ordering::Acquire);
            if next >= input_count {
                // All inputs have been claimed; no future replenishment can
                // ever be needed, so exit without acquiring `spawn_lock`.
                return OrderedClaim::Finished;
            }
            let window_end = dispatch
                .consumed_prefix
                .0
                .load(Ordering::Acquire)
                .saturating_add(window_size)
                .min(input_count);
            if next < window_end {
                if dispatch
                    .next_index
                    .0
                    .compare_exchange_weak(next, next + 1, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    return OrderedClaim::Index(next);
                }
                continue;
            }
            if yields < ORDERED_WINDOW_YIELD_LIMIT {
                yields += 1;
                // Cooperatively run other Rayon pool work; if the pool is
                // idle, retire immediately rather than burning CPU cycles.
                if rayon::yield_now() != Some(rayon::Yield::Executed) {
                    break;
                }
                continue;
            }
            break;
        }

        // Dekker handshake with `advance_and_reserve_ordered_workers`: decrement
        // `active_workers` with SeqCst before re-checking `consumed_prefix` with
        // SeqCst so a concurrent prefix advance can never miss a retiring worker.
        let _guard = dispatch
            .spawn_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if dispatch.stopped.load(Ordering::Acquire) {
            dispatch.active_workers.fetch_sub(1, Ordering::SeqCst);
            return OrderedClaim::Idle;
        }
        if let Err(reason) = context_checkpoint(context) {
            dispatch.stopped.store(true, Ordering::Release);
            dispatch.active_workers.fetch_sub(1, Ordering::SeqCst);
            return OrderedClaim::Stopped(reason);
        }
        dispatch.active_workers.fetch_sub(1, Ordering::SeqCst);
        let next = dispatch.next_index.0.load(Ordering::SeqCst);
        if next >= input_count {
            return OrderedClaim::Finished;
        }
        let window_end = dispatch
            .consumed_prefix
            .0
            .load(Ordering::SeqCst)
            .saturating_add(window_size)
            .min(input_count);
        if next < window_end {
            dispatch.active_workers.fetch_add(1, Ordering::SeqCst);
            continue;
        }
        return OrderedClaim::Idle;
    }
}

fn advance_and_reserve_ordered_workers(
    dispatch: &OrderedDispatch,
    consumed_prefix: usize,
    input_count: usize,
    window_size: usize,
    max_helpers: usize,
) -> usize {
    dispatch
        .consumed_prefix
        .0
        .store(consumed_prefix, Ordering::SeqCst);
    if dispatch.next_index.0.load(Ordering::Acquire) >= input_count {
        return 0;
    }
    if dispatch.active_workers.load(Ordering::SeqCst) >= max_helpers {
        return 0;
    }
    let _guard = dispatch
        .spawn_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if dispatch.stopped.load(Ordering::Acquire) {
        return 0;
    }
    let next = dispatch.next_index.0.load(Ordering::SeqCst);
    let window_end = consumed_prefix.saturating_add(window_size).min(input_count);
    let available = window_end.saturating_sub(next);
    let active = dispatch.active_workers.load(Ordering::SeqCst);
    let needed = available.min(max_helpers.saturating_sub(active));
    if needed > 0 {
        dispatch.active_workers.fetch_add(needed, Ordering::SeqCst);
    }
    needed
}

fn retire_ordered_worker(dispatch: &OrderedDispatch) {
    let _guard = dispatch
        .spawn_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    dispatch.active_workers.fetch_sub(1, Ordering::SeqCst);
}

fn stop_ordered_dispatch(dispatch: &OrderedDispatch) {
    dispatch.stopped.store(true, Ordering::Release);
}

fn run_sequential_index_stream<R, F, C>(
    input_count: usize,
    context: Option<&RuntimeTaskContext>,
    operation: &F,
    consume: &mut C,
) -> HawDBResult<BoundedOrderedStreamReport>
where
    F: Fn(usize) -> HawDBResult<R> + Sync,
    C: FnMut(usize, R) -> HawDBResult<BoundedOrderedStreamControl>,
{
    let mut report = BoundedOrderedStreamReport::default();
    for index in 0..input_count {
        runtime_checkpoint(context)?;
        let output = operation(index).inspect_err(|error| {
            cancel_resource_exhaustion(error, context);
        })?;
        report.peak_reorder_entries = 1;
        if consume(index, output).inspect_err(|error| {
            cancel_resource_exhaustion(error, context);
        })? == BoundedOrderedStreamControl::Stop
        {
            report.stopped_early = true;
            break;
        }
    }
    runtime_checkpoint(context)?;
    Ok(report)
}

pub(crate) fn is_resource_exhaustion(error: &HawDBError) -> bool {
    match error {
        HawDBError::ResourceBudgetExceeded(_)
        | HawDBError::ReadBudgetExceeded(_)
        | HawDBError::GraphExpansionCandidateLimitExceeded { .. }
        | HawDBError::GraphExpansionPayloadLimitExceeded { .. }
        | HawDBError::FileDescriptors(
            FileDescriptorError::BudgetExceeded { .. } | FileDescriptorError::OsLimit { .. },
        ) => true,
        HawDBError::BranchReclamationBlocked { cause, .. } => is_resource_exhaustion(cause),
        _ => false,
    }
}

fn cancel_resource_exhaustion(error: &HawDBError, context: Option<&RuntimeTaskContext>) {
    if is_resource_exhaustion(error)
        && let Some(context) = context
    {
        context.cancellation().cancel_for_resource_exhaustion();
    }
}

fn context_checkpoint(
    context: Option<&RuntimeTaskContext>,
) -> Result<(), RuntimeCancellationReason> {
    context.map_or(Ok(()), RuntimeTaskContext::checkpoint)
}

fn runtime_checkpoint(context: Option<&RuntimeTaskContext>) -> HawDBResult<()> {
    context_checkpoint(context).map_err(runtime_stopped_error)
}

fn runtime_stopped_error(reason: RuntimeCancellationReason) -> HawDBError {
    HawDBError::RuntimeTaskStopped(reason)
}

impl Default for BoundedExecutor {
    fn default() -> Self {
        Self::new(NonZeroUsize::MIN)
    }
}

#[cfg(test)]
mod tests {
    use super::{BoundedExecutor, SharedExecutorPool, SharedExecutorPoolError};
    use hawdb_core::{RuntimeCancellationReason, RuntimeCancellationToken, RuntimeTaskContext};
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn parallel_map_preserves_input_order() {
        let executor = BoundedExecutor::new(NonZeroUsize::new(4).unwrap());
        let output = executor.map_ordered(&[3, 1, 4, 2], |value| value * value);
        assert_eq!(output, vec![9, 1, 16, 4]);
    }

    #[test]
    fn shared_pool_respects_the_requested_worker_limit() {
        let default_workers = SharedExecutorPool::shared_default().unwrap().worker_count();
        let bounded_workers = SharedExecutorPool::shared_bounded(NonZeroUsize::new(2).unwrap())
            .unwrap()
            .worker_count();

        assert_eq!(bounded_workers, default_workers.min(2));
    }

    #[test]
    fn bounded_executor_exposes_pool_degradation() {
        let executor = BoundedExecutor {
            max_parallelism: NonZeroUsize::new(2).unwrap(),
            pool: Err(SharedExecutorPoolError("injected failure".to_string())),
        };

        assert!(executor.is_degraded());
        assert!(executor.pool_error().is_some());
        assert_eq!(executor.map_ordered(&[1, 2], |value| value * 2), [2, 4]);
    }

    #[test]
    fn parallel_map_respects_the_worker_bound() {
        let executor = BoundedExecutor::new(NonZeroUsize::new(2).unwrap());
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);

        let output = executor.map_ordered(&[1, 2, 3, 4], |value| {
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(current, Ordering::SeqCst);
            std::thread::yield_now();
            active.fetch_sub(1, Ordering::SeqCst);
            value * 2
        });

        assert_eq!(output, vec![2, 4, 6, 8]);
        assert!(peak.load(Ordering::SeqCst) <= 2);
    }

    #[test]
    fn controlled_parallel_map_stops_between_inputs() {
        let executor = BoundedExecutor::new(NonZeroUsize::MIN);
        let token = RuntimeCancellationToken::new();
        let context = RuntimeTaskContext::without_deadline(token.clone());
        let visited = AtomicUsize::new(0);

        let result = executor.map_ordered_with_context(&[1, 2, 3], &context, |value| {
            visited.fetch_add(1, Ordering::SeqCst);
            if *value == 1 {
                token.cancel();
            }
            value * 2
        });

        assert_eq!(result, Err(RuntimeCancellationReason::Cancelled));
        assert_eq!(visited.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn map_ordered_matches_the_sequential_fallback_under_reversed_durations() {
        let inputs = [0_usize, 1, 2, 3, 4, 5];
        let operation = |value: &usize| {
            std::thread::sleep(std::time::Duration::from_millis(
                (inputs.len() - 1 - value) as u64 * 4,
            ));
            value * value
        };
        let sequential = BoundedExecutor {
            max_parallelism: NonZeroUsize::new(2).unwrap(),
            pool: Err(SharedExecutorPoolError("injected failure".to_string())),
        };
        let expected = sequential.map_ordered(&inputs, operation);

        let completed = AtomicUsize::new(0);
        let output = BoundedExecutor::new(NonZeroUsize::MIN).map_ordered(&inputs, |value| {
            completed.fetch_add(1, Ordering::SeqCst);
            operation(value)
        });

        assert_eq!(output, expected);
        assert_eq!(output, inputs.map(|value| value * value));
        assert_eq!(completed.load(Ordering::SeqCst), inputs.len());
    }

    #[test]
    fn controlled_map_ordered_matches_the_uncontrolled_output() {
        let inputs = [4_usize, 3, 2, 1];
        let operation = |value: &usize| {
            std::thread::sleep(std::time::Duration::from_millis(*value as u64 * 3));
            value + 10
        };
        let uncontrolled = BoundedExecutor::new(NonZeroUsize::MIN).map_ordered(&inputs, operation);
        let context = RuntimeTaskContext::without_deadline(RuntimeCancellationToken::new());

        let controlled = BoundedExecutor::new(NonZeroUsize::MIN)
            .map_ordered_with_context(&inputs, &context, operation);

        assert_eq!(controlled, Ok(uncontrolled));
    }

    #[test]
    fn controlled_map_ordered_rejects_a_cancelled_context_before_running_work() {
        let token = RuntimeCancellationToken::new();
        token.cancel();
        let context = RuntimeTaskContext::without_deadline(token);
        let visited = AtomicUsize::new(0);

        let result = BoundedExecutor::new(NonZeroUsize::MIN).map_ordered_with_context(
            &[1, 2, 3],
            &context,
            |value| {
                visited.fetch_add(1, Ordering::SeqCst);
                value * 2
            },
        );

        assert_eq!(result, Err(RuntimeCancellationReason::Cancelled));
        assert_eq!(visited.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn shared_bounded_reuses_single_process_wide_rayon_pool() {
        let default_pool = SharedExecutorPool::shared_default().unwrap();
        let one = SharedExecutorPool::shared_bounded(NonZeroUsize::MIN).unwrap();
        let two = SharedExecutorPool::shared_bounded(NonZeroUsize::new(2).unwrap()).unwrap();
        let four = SharedExecutorPool::shared_bounded(NonZeroUsize::new(4).unwrap()).unwrap();

        assert!(std::sync::Arc::ptr_eq(&default_pool.inner, &one.inner));
        assert!(std::sync::Arc::ptr_eq(&default_pool.inner, &two.inner));
        assert!(std::sync::Arc::ptr_eq(&default_pool.inner, &four.inner));
        assert!(std::sync::Arc::ptr_eq(
            &default_pool.occupancy,
            &one.occupancy
        ));
        assert!(std::sync::Arc::ptr_eq(
            &default_pool.occupancy,
            &two.occupancy
        ));
        assert!(std::sync::Arc::ptr_eq(
            &default_pool.occupancy,
            &four.occupancy
        ));
        assert_eq!(one.worker_count(), 1);
        assert_eq!(two.worker_count(), default_pool.worker_count().min(2));
        assert_eq!(four.worker_count(), default_pool.worker_count().min(4));
    }

    #[test]
    fn pool_occupancy_scales_helpers_fairly_and_releases_on_drop() {
        let occupancy = std::sync::Arc::new(super::PoolOccupancy::new(16));
        {
            let first = occupancy.acquire(4);
            assert_eq!(first.helpers, 3);
            let second = occupancy.acquire(4);
            assert_eq!(second.helpers, 3);
            let third = occupancy.acquire(4);
            assert_eq!(third.helpers, 3);
            let fourth = occupancy.acquire(4);
            assert_eq!(fourth.helpers, 3);
            // Four callers + 12 helpers saturate the 16-thread budget.
            let fifth = occupancy.acquire(4);
            assert_eq!(fifth.helpers, 0);
        }
        assert_eq!(occupancy.state.0.load(Ordering::SeqCst), 0);

        // Burst entry: the first 4 callers claim 3 helpers each (16 total),
        // so additional arriving callers receive 0 helpers rather than
        // oversubscribing the pool further.
        let mut guards = Vec::new();
        for _ in 0..8 {
            guards.push(occupancy.acquire(4));
        }
        for guard in &guards[4..] {
            assert_eq!(guard.helpers, 0);
        }
        // Once the initial 4 burst callers cycle one by one alongside the
        // remaining 4 callers, steady-state 8-caller occupancy converges to
        // fair share (`<= 1` helper per caller, total `callers + helpers <= 16`).
        for _ in 0..4 {
            drop(guards.remove(0));
            let guard = occupancy.acquire(4);
            assert!(guard.helpers <= 1);
            guards.push(guard);
        }
        let state = occupancy.state.0.load(Ordering::SeqCst);
        let callers = state & super::OCCUPANCY_CALLER_MASK;
        let helpers = state >> super::OCCUPANCY_HELPER_SHIFT;
        assert_eq!(callers, 8);
        assert!(callers + helpers <= 16);
        drop(guards);
        assert_eq!(occupancy.state.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn ordered_stream_single_wave_partial_helpers_preserves_order_and_early_stop() {
        let pool = SharedExecutorPool::new(NonZeroUsize::new(4).unwrap()).unwrap();
        // Hold 1 caller + 1 helper externally so the next caller on this 4-thread
        // pool receives only 1 helper for a 4-item single wave (`direct_assignment = false`).
        let _busy = pool.occupancy.acquire(2);
        let executor = BoundedExecutor::with_pool(NonZeroUsize::new(4).unwrap(), pool);

        let mut seen = Vec::new();
        let report = executor
            .try_for_each_index_ordered(
                4,
                None,
                |index| {
                    if index == 1 {
                        std::thread::sleep(std::time::Duration::from_millis(2));
                    }
                    Ok(index * 11 + 5)
                },
                |index, value| {
                    assert_eq!(value, index * 11 + 5);
                    seen.push(index);
                    Ok(super::BoundedOrderedStreamControl::Continue)
                },
            )
            .unwrap();
        assert_eq!(seen, vec![0, 1, 2, 3]);
        assert!(!report.stopped_early);
        assert!(report.peak_reorder_entries <= 4);

        let mut early = Vec::new();
        let report = executor
            .try_for_each_index_ordered(
                4,
                None,
                |index| Ok(index + 7),
                |index, value| {
                    assert_eq!(value, index + 7);
                    early.push(index);
                    if index == 2 {
                        Ok(super::BoundedOrderedStreamControl::Stop)
                    } else {
                        Ok(super::BoundedOrderedStreamControl::Continue)
                    }
                },
            )
            .unwrap();
        assert_eq!(early, vec![0, 1, 2]);
        assert!(report.stopped_early);
        assert!(report.peak_reorder_entries <= 4);
    }

    #[test]
    fn ordered_stream_nested_inside_pool_worker_does_not_deadlock() {
        let pool = SharedExecutorPool::new(NonZeroUsize::new(2).unwrap()).unwrap();
        let nested_pool = pool.clone();
        let outputs = pool.inner.install(|| {
            let executor = BoundedExecutor::with_pool(NonZeroUsize::new(2).unwrap(), nested_pool);
            let mut seen = Vec::new();
            let report = executor
                .try_for_each_index_ordered(
                    8,
                    None,
                    |index| Ok(index * 5),
                    |index, value| {
                        assert_eq!(value, index * 5);
                        seen.push(index);
                        Ok(super::BoundedOrderedStreamControl::Continue)
                    },
                )
                .unwrap();
            assert!(!report.stopped_early);
            seen
        });
        assert_eq!(outputs, (0..8).collect::<Vec<_>>());
    }

    #[test]
    fn ordered_stream_eight_concurrent_callers_bounded_and_exact() {
        let pool = SharedExecutorPool::new(NonZeroUsize::new(8).unwrap()).unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for caller in 0..8usize {
            let pool = pool.clone();
            let barrier = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let executor = BoundedExecutor::with_pool(NonZeroUsize::new(4).unwrap(), pool);
                barrier.wait();
                for input_count in [4usize, 12usize] {
                    let mut seen = Vec::new();
                    let report = executor
                        .try_for_each_index_ordered(
                            input_count,
                            None,
                            |index| Ok((caller, index * 13 + 1)),
                            |index, value| {
                                assert_eq!(value, (caller, index * 13 + 1));
                                seen.push(index);
                                Ok(super::BoundedOrderedStreamControl::Continue)
                            },
                        )
                        .unwrap();
                    assert_eq!(seen, (0..input_count).collect::<Vec<_>>());
                    assert!(report.peak_reorder_entries <= 4);
                    assert!(!report.stopped_early);
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(pool.occupancy.state.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn ordered_stream_event_driven_avoids_pool_starvation_under_concurrent_callers() {
        let pool = SharedExecutorPool::new(NonZeroUsize::new(2).unwrap()).unwrap();
        let mut handles = Vec::new();
        for caller in 0..4usize {
            let pool = pool.clone();
            handles.push(std::thread::spawn(move || {
                let executor = BoundedExecutor::with_pool(NonZeroUsize::new(2).unwrap(), pool);
                let mut seen = Vec::new();
                let report = executor
                    .try_for_each_index_ordered(
                        16,
                        None,
                        |index| {
                            if index % 4 == 0 {
                                std::thread::sleep(std::time::Duration::from_millis(2));
                            }
                            Ok((caller, index * 3))
                        },
                        |index, value| {
                            assert_eq!(value, (caller, index * 3));
                            seen.push(index);
                            Ok(super::BoundedOrderedStreamControl::Continue)
                        },
                    )
                    .unwrap();
                assert_eq!(seen, (0..16).collect::<Vec<_>>());
                assert!(report.peak_reorder_entries <= 2);
                assert!(!report.stopped_early);
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
    }

    #[test]
    fn ordered_stream_ring_buffer_handles_wraparound_and_early_stop() {
        let pool = SharedExecutorPool::new(NonZeroUsize::new(4).unwrap()).unwrap();
        let executor = BoundedExecutor::with_pool(NonZeroUsize::new(4).unwrap(), pool);
        let mut seen = Vec::new();
        let report = executor
            .try_for_each_index_ordered(
                32,
                None,
                |index| {
                    if index % 4 == 0 {
                        std::thread::sleep(std::time::Duration::from_millis(2));
                    }
                    Ok(index + 100)
                },
                |index, value| {
                    assert_eq!(value, index + 100);
                    seen.push(index);
                    if index == 19 {
                        Ok(super::BoundedOrderedStreamControl::Stop)
                    } else {
                        Ok(super::BoundedOrderedStreamControl::Continue)
                    }
                },
            )
            .unwrap();
        assert_eq!(seen, (0..20).collect::<Vec<_>>());
        assert!(report.stopped_early);
        assert!(report.peak_reorder_entries <= 4);
    }
}
