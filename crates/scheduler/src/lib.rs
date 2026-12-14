// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Bounded multi-level feedback scheduling for background and prioritized work.
//!
//! The scheduler owns two independent worker pools, one for business work and
//! one for background work. Each pool has three feedback levels. A task starts
//! at its [`Priority`] level; a dispatch that exceeds the execution quantum, or
//! a task that returns [`TaskProgress::Yield`], is demoted before its next
//! dispatch. A task that waits longer than the aging interval is promoted one
//! level. This is a cooperative scheduler: it cannot preempt a closure. Long
//! operations must yield at their own checkpoints.
//!
//! Business work never runs on the background pool, so a background task
//! cannot occupy a worker that business work needs. The cost is a permanently
//! reserved background worker; a later phase may let idle background workers
//! help the business pool.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

use std::collections::{HashMap, VecDeque};
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::panic::{catch_unwind, AssertUnwindSafe};
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const LEVELS: usize = 3;

/// Initial scheduling level of a task.
///
/// Priority is the starting level, not a hard guarantee. Feedback can demote a
/// task that runs too long, and aging can promote a task that waits too long;
/// this is what keeps one expensive key from monopolizing a level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    High,
    Normal,
    Low,
}

impl Priority {
    pub const fn level(self) -> usize {
        match self {
            Self::High => 0,
            Self::Normal => 1,
            Self::Low => 2,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::High => "high",
            Self::Normal => "normal",
            Self::Low => "low",
        }
    }
}

/// Stable identity used to carry feedback between repeated dispatches of one
/// logical workload (a session, tenant, background class, or operation).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskKey(u64);

impl TaskKey {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Pool a task belongs to. Background work is isolated from business work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskClass {
    Business,
    Background,
}

impl TaskClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Business => "business",
            Self::Background => "background",
        }
    }
}

/// The context of one dispatch.
#[derive(Debug, Clone)]
pub struct TaskContext {
    key: TaskKey,
    class: TaskClass,
    priority: Priority,
    level: usize,
    cancelled: Arc<AtomicBool>,
    shutting_down: Arc<AtomicBool>,
    dispatch_started: Instant,
    quantum: Duration,
}

impl TaskContext {
    pub const fn key(&self) -> TaskKey {
        self.key
    }

    pub const fn class(&self) -> TaskClass {
        self.class
    }

    pub const fn priority(&self) -> Priority {
        self.priority
    }

    /// The feedback level of this dispatch. The first dispatch uses the
    /// priority level; later dispatches can differ after feedback and aging.
    pub const fn level(&self) -> usize {
        self.level
    }

    /// Whether this dispatch has used its cooperative scheduling quantum.
    /// This is a yield request, not a total task work/byte/memory quota. A
    /// task retains its state and key when returning TaskProgress::Yield.
    pub fn should_yield(&self) -> bool {
        self.dispatch_started.elapsed() >= self.quantum
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// True once the owning pool has started shutting down. A task that
    /// returns a result after this point is reported as
    /// [`TaskError::Shutdown`] by the scheduler.
    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    /// Cooperatively stop at the next boundary. A handle cancellation wins
    /// over a pool shutdown when both are set.
    pub fn checkpoint(&self) -> Result<(), TaskError> {
        if self.is_cancelled() {
            Err(TaskError::Cancelled)
        } else if self.is_shutting_down() {
            Err(TaskError::Shutdown)
        } else {
            Ok(())
        }
    }
}

/// Result of one task dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskProgress<T> {
    /// The task completed and produced its result.
    Done(T),
    /// The task reached a cooperative boundary and must be dispatched again.
    Yield,
}

/// A cooperative task that can be dispatched more than once.
pub trait Task: Send + 'static {
    type Output: Send + 'static;

    fn run(&mut self, context: &TaskContext) -> TaskProgress<Self::Output>;
}

/// Completion status of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskError {
    Cancelled,
    Panicked,
    Shutdown,
    QueueFull,
}

impl TaskError {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::Panicked => "panicked",
            Self::Shutdown => "shutdown",
            Self::QueueFull => "queue_full",
        }
    }
}

impl Display for TaskError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl Error for TaskError {}

/// A refused scheduler operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulerError {
    InvalidConfiguration(&'static str),
    QueueFull,
    Shutdown,
    WorkerSpawn(String),
}

impl Display for SchedulerError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration(reason) => {
                write!(formatter, "invalid scheduler configuration: {reason}")
            }
            Self::QueueFull => formatter.write_str("scheduler queue is full"),
            Self::Shutdown => formatter.write_str("scheduler is shut down"),
            Self::WorkerSpawn(reason) => {
                write!(formatter, "failed to spawn a scheduler worker: {reason}")
            }
        }
    }
}

impl Error for SchedulerError {}

/// A submitted task. Dropping the handle does not cancel the task.
pub struct TaskHandle<T> {
    receiver: Receiver<Result<T, TaskError>>,
    cancelled: Arc<AtomicBool>,
}

impl<T> TaskHandle<T> {
    /// Request cooperative cancellation. A queued task is refused before it
    /// runs; a running task observes it through [`TaskContext::is_cancelled`]
    /// or [`TaskContext::checkpoint`].
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Wait for the task to finish. A dropped scheduler or drained queue
    /// reports [`TaskError::Shutdown`].
    ///
    /// This blocks until the task reaches a terminal state. A task that never
    /// observes shutdown or cancellation can block this call indefinitely;
    /// hosts that need a deadline must apply one around the library call.
    pub fn join(self) -> Result<T, TaskError> {
        self.receiver.recv().unwrap_or(Err(TaskError::Shutdown))
    }
}

/// Scheduler sizing and feedback policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerConfig {
    pub business_workers: usize,
    pub background_workers: usize,
    /// Bound on newly submitted queued tasks per pool. A running task's
    /// cooperative continuation may use one additional slot per worker.
    pub queue_capacity: usize,
    pub quantum: Duration,
    pub aging_interval: Duration,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        let available = thread::available_parallelism()
            .map(|parallelism| parallelism.get())
            .unwrap_or(1);
        Self {
            business_workers: available.saturating_sub(1).max(1),
            background_workers: 1,
            queue_capacity: 4096,
            quantum: Duration::from_millis(5),
            aging_interval: Duration::from_millis(50),
        }
    }
}

/// Two isolated worker pools with multi-level feedback scheduling.
pub struct Scheduler {
    business: Arc<Pool>,
    background: Arc<Pool>,
    shutdown: Mutex<SchedulerShutdown>,
    shutdown_complete: Condvar,
    worker_threads: Vec<thread::ThreadId>,
}

struct SchedulerShutdown {
    workers: Option<Vec<JoinHandle<()>>>,
    joining: bool,
    owner: Option<thread::ThreadId>,
    stopped: bool,
}

impl Scheduler {
    /// Current business feedback level for a workload at its requested priority.
    /// The snapshot is suitable for coordinating a separate admission queue.
    pub fn business_feedback_level(&self, key: TaskKey, priority: Priority) -> usize {
        let base = priority.level();
        lock(&self.business.state)
            .feedback
            .get(&key)
            .copied()
            .unwrap_or(base)
            .max(base)
            .min(LEVELS - 1)
    }

    pub fn new(config: SchedulerConfig) -> Result<Self, SchedulerError> {
        if config.business_workers == 0 {
            return Err(SchedulerError::InvalidConfiguration(
                "business_workers must be positive",
            ));
        }
        if config.background_workers == 0 {
            return Err(SchedulerError::InvalidConfiguration(
                "background_workers must be positive",
            ));
        }
        if config.queue_capacity == 0 {
            return Err(SchedulerError::InvalidConfiguration(
                "queue_capacity must be positive",
            ));
        }
        if config.quantum.is_zero() {
            return Err(SchedulerError::InvalidConfiguration(
                "quantum must be positive",
            ));
        }
        if config.aging_interval.is_zero() {
            return Err(SchedulerError::InvalidConfiguration(
                "aging_interval must be positive",
            ));
        }
        let business = Arc::new(Pool::new(
            TaskClass::Business,
            config.queue_capacity,
            config.business_workers,
            config.quantum,
            config.aging_interval,
        ));
        let background = Arc::new(Pool::new(
            TaskClass::Background,
            config.queue_capacity,
            config.background_workers,
            config.quantum,
            config.aging_interval,
        ));
        let mut workers = Vec::with_capacity(config.business_workers + config.background_workers);
        if let Err(error) =
            spawn_workers(&business, config.business_workers, "business", &mut workers)
        {
            business.request_stop();
            fail_queued(business.drain());
            for worker in workers {
                let _ = worker.join();
            }
            return Err(error);
        }
        if let Err(error) = spawn_workers(
            &background,
            config.background_workers,
            "background",
            &mut workers,
        ) {
            business.request_stop();
            background.request_stop();
            let mut queued = business.drain();
            queued.extend(background.drain());
            fail_queued(queued);
            for worker in workers {
                let _ = worker.join();
            }
            return Err(error);
        }
        let worker_threads = workers.iter().map(|worker| worker.thread().id()).collect();
        Ok(Self {
            business,
            background,
            shutdown: Mutex::new(SchedulerShutdown {
                workers: Some(workers),
                joining: false,
                owner: None,
                stopped: false,
            }),
            shutdown_complete: Condvar::new(),
            worker_threads,
        })
    }

    /// Submit one business task from a closure.
    pub fn spawn<T, F>(
        &self,
        key: TaskKey,
        priority: Priority,
        operation: F,
    ) -> Result<TaskHandle<T>, SchedulerError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.business.spawn_once(key, priority, operation)
    }

    /// Submit one business closure without allocating a completion handle or channel.
    ///
    /// The closure's return value is retained until feedback is recorded and
    /// then dropped outside the scheduler lock, matching [`Self::spawn`].
    pub fn spawn_detached<T, F>(
        &self,
        key: TaskKey,
        priority: Priority,
        operation: F,
    ) -> Result<(), SchedulerError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.business.spawn_detached(key, priority, operation)
    }

    /// Submit one business task with explicit cooperative progress.
    pub fn spawn_task<T: Task>(
        &self,
        key: TaskKey,
        priority: Priority,
        task: T,
    ) -> Result<TaskHandle<T::Output>, SchedulerError> {
        self.business.spawn(key, priority, task)
    }

    /// Submit one background task from a closure.
    pub fn spawn_background<T, F>(
        &self,
        key: TaskKey,
        priority: Priority,
        operation: F,
    ) -> Result<TaskHandle<T>, SchedulerError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.background.spawn_once(key, priority, operation)
    }

    /// Submit one background closure without allocating a completion handle or channel.
    pub fn spawn_background_detached<T, F>(
        &self,
        key: TaskKey,
        priority: Priority,
        operation: F,
    ) -> Result<(), SchedulerError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.background.spawn_detached(key, priority, operation)
    }

    /// Submit one background task with explicit cooperative progress.
    pub fn spawn_background_task<T: Task>(
        &self,
        key: TaskKey,
        priority: Priority,
        task: T,
    ) -> Result<TaskHandle<T::Output>, SchedulerError> {
        self.background.spawn(key, priority, task)
    }

    /// Number of queued business tasks, including tasks that yielded.
    pub fn business_queued(&self) -> usize {
        self.business.queued()
    }

    /// Number of queued background tasks, including tasks that yielded.
    pub fn background_queued(&self) -> usize {
        self.background.queued()
    }

    /// Stop both pools and wait for their workers. Queued tasks complete with
    /// [`TaskError::Shutdown`]; a running task must cooperate to return.
    ///
    /// A call made on one of this scheduler's worker threads requests the stop
    /// and returns without joining itself. External callers still wait for the
    /// shared worker set, and concurrent callers wait for the same completion.
    /// A reentrant call from the thread already completing shutdown, including
    /// a queued task destructor, returns without waiting for itself.
    pub fn shutdown(&self) {
        let current = thread::current().id();
        if self.worker_threads.contains(&current) {
            self.stop_pools();
            return;
        }
        let mut state = lock(&self.shutdown);
        loop {
            if state.stopped {
                return;
            }
            if state.joining {
                if state.owner == Some(current) {
                    // A queued task destructor may call shutdown() on the
                    // thread already draining the queue. Waiting here would
                    // deadlock the owner before it can publish completion.
                    return;
                }
                state = self
                    .shutdown_complete
                    .wait(state)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                continue;
            }
            let workers = state.workers.take();
            state.joining = true;
            state.owner = Some(current);
            drop(state);
            // Queue drain and task teardown belong to the same completion as
            // the worker joins. A waiting caller must not return while the
            // joining caller is still running task destructors.
            self.stop_pools();
            if let Some(workers) = workers {
                for worker in workers {
                    let _ = worker.join();
                }
            }
            let mut state = lock(&self.shutdown);
            state.joining = false;
            state.owner = None;
            state.stopped = true;
            self.shutdown_complete.notify_all();
            return;
        }
    }

    fn stop_pools(&self) {
        self.business.request_stop();
        self.background.request_stop();
        let mut queued = self.business.drain();
        queued.extend(self.background.drain());
        fail_queued(queued);
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        self.shutdown();
    }
}

trait ErasedTask: Send {
    fn run(&mut self, context: &TaskContext) -> ErasedProgress;
    fn run_without_context(&mut self) -> Option<ErasedProgress> {
        None
    }
    fn fail(&mut self, error: TaskError);
    fn publish(&mut self);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErasedProgress {
    Done,
    Yield,
}

struct TypedTask<T: Task> {
    task: T,
    sender: Sender<Result<T::Output, TaskError>>,
    completion: Option<Result<T::Output, TaskError>>,
}

impl<T: Task> ErasedTask for TypedTask<T> {
    fn run(&mut self, context: &TaskContext) -> ErasedProgress {
        let result = catch_unwind(AssertUnwindSafe(|| self.task.run(context)));
        match result {
            Ok(TaskProgress::Done(output)) => {
                self.completion = Some(Ok(output));
                ErasedProgress::Done
            }
            Ok(TaskProgress::Yield) => ErasedProgress::Yield,
            Err(_) => {
                self.completion = Some(Err(TaskError::Panicked));
                ErasedProgress::Done
            }
        }
    }

    fn fail(&mut self, error: TaskError) {
        let _ = self.sender.send(Err(error));
    }

    fn publish(&mut self) {
        if let Some(result) = self.completion.take() {
            // A closed receiver drops the output here. Its destructor is
            // task-owned cleanup too and must not retire the worker.
            let _ = catch_unwind(AssertUnwindSafe(|| {
                let _ = self.sender.send(result);
            }));
        }
    }
}

struct OnceTypedTask<F, T> {
    operation: Option<F>,
    sender: Sender<Result<T, TaskError>>,
    completion: Option<Result<T, TaskError>>,
}

impl<F, T> ErasedTask for OnceTypedTask<F, T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    fn run(&mut self, _: &TaskContext) -> ErasedProgress {
        self.run_once()
    }

    fn run_without_context(&mut self) -> Option<ErasedProgress> {
        Some(self.run_once())
    }

    fn fail(&mut self, error: TaskError) {
        let _ = self.sender.send(Err(error));
    }

    fn publish(&mut self) {
        if let Some(result) = self.completion.take() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                let _ = self.sender.send(result);
            }));
        }
    }
}

impl<F, T> OnceTypedTask<F, T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    fn run_once(&mut self) -> ErasedProgress {
        let result = catch_unwind(AssertUnwindSafe(|| {
            let operation = self
                .operation
                .take()
                .expect("a one-shot task is dispatched once");
            operation()
        }));
        self.completion = Some(result.map_err(|_| TaskError::Panicked));
        ErasedProgress::Done
    }
}

struct DetachedTask<F, T> {
    operation: Option<F>,
    completion: Option<T>,
}

impl<F, T> ErasedTask for DetachedTask<F, T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    fn run(&mut self, _: &TaskContext) -> ErasedProgress {
        self.run_once()
    }

    fn run_without_context(&mut self) -> Option<ErasedProgress> {
        Some(self.run_once())
    }

    fn fail(&mut self, _: TaskError) {}

    fn publish(&mut self) {
        if let Some(output) = self.completion.take() {
            // Drop detached task output after feedback publication, matching
            // `TypedTask::publish` teardown ordering and panic isolation.
            let _ = catch_unwind(AssertUnwindSafe(|| drop(output)));
        }
    }
}

impl<F, T> DetachedTask<F, T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    fn run_once(&mut self) -> ErasedProgress {
        let result = catch_unwind(AssertUnwindSafe(|| {
            let operation = self
                .operation
                .take()
                .expect("a detached task is dispatched once");
            operation()
        }));
        if let Ok(output) = result {
            self.completion = Some(output);
        }
        ErasedProgress::Done
    }
}

struct QueuedTask {
    key: TaskKey,
    class: TaskClass,
    priority: Priority,
    level: usize,
    enqueued_at: Instant,
    cancelled: Option<Arc<AtomicBool>>,
    task: Box<dyn ErasedTask>,
}

impl QueuedTask {
    fn is_cancelled(&self) -> bool {
        self.cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
    }
}

struct PoolState {
    levels: [VecDeque<QueuedTask>; LEVELS],
    feedback: HashMap<TaskKey, usize>,
    queued: usize,
}

impl PoolState {
    fn new() -> Self {
        Self {
            levels: std::array::from_fn(|_| VecDeque::new()),
            feedback: HashMap::new(),
            queued: 0,
        }
    }
}

struct Pool {
    class: TaskClass,
    queue_capacity: usize,
    worker_count: usize,
    quantum: Duration,
    aging_interval: Duration,
    state: Mutex<PoolState>,
    available: Condvar,
    stop: Arc<AtomicBool>,
    #[cfg(test)]
    wait_probe: Mutex<Option<Arc<WorkerWaitProbe>>>,
    #[cfg(test)]
    stop_probe: Mutex<Option<Sender<()>>>,
    #[cfg(test)]
    idle_wakeups: AtomicU64,
}

#[cfg(test)]
pub(crate) struct WorkerWaitProbe {
    entered: Sender<()>,
    resume: Mutex<bool>,
    wake: Condvar,
}

#[cfg(test)]
impl WorkerWaitProbe {
    pub(crate) fn new() -> (Self, Receiver<()>) {
        let (entered, receiver) = mpsc::channel();
        (
            Self {
                entered,
                resume: Mutex::new(false),
                wake: Condvar::new(),
            },
            receiver,
        )
    }

    pub(crate) fn release(&self) {
        *lock(&self.resume) = true;
        self.wake.notify_all();
    }

    fn pause(&self) {
        let _ = self.entered.send(());
        let mut resume = lock(&self.resume);
        while !*resume {
            resume = self
                .wake
                .wait(resume)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

impl Pool {
    fn new(
        class: TaskClass,
        queue_capacity: usize,
        worker_count: usize,
        quantum: Duration,
        aging_interval: Duration,
    ) -> Self {
        Self {
            class,
            queue_capacity,
            worker_count,
            quantum,
            aging_interval,
            state: Mutex::new(PoolState::new()),
            available: Condvar::new(),
            stop: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            wait_probe: Mutex::new(None),
            #[cfg(test)]
            stop_probe: Mutex::new(None),
            #[cfg(test)]
            idle_wakeups: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    fn idle_wakeups(&self) -> u64 {
        self.idle_wakeups.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn set_wait_probe(&self, probe: Option<Arc<WorkerWaitProbe>>) {
        *lock(&self.wait_probe) = probe;
    }

    #[cfg(test)]
    fn set_stop_probe(&self, probe: Option<Sender<()>>) {
        *lock(&self.stop_probe) = probe;
    }

    fn spawn<T: Task>(
        &self,
        key: TaskKey,
        priority: Priority,
        task: T,
    ) -> Result<TaskHandle<T::Output>, SchedulerError> {
        let (sender, receiver) = mpsc::channel();
        let cancelled = Arc::new(AtomicBool::new(false));
        let queued = QueuedTask {
            key,
            class: self.class,
            priority,
            level: priority.level(),
            enqueued_at: Instant::now(),
            cancelled: Some(Arc::clone(&cancelled)),
            task: Box::new(TypedTask {
                task,
                sender,
                completion: None,
            }),
        };
        self.push(queued)?;
        Ok(TaskHandle {
            receiver,
            cancelled,
        })
    }

    fn spawn_once<T, F>(
        &self,
        key: TaskKey,
        priority: Priority,
        operation: F,
    ) -> Result<TaskHandle<T>, SchedulerError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let (sender, receiver) = mpsc::channel();
        let cancelled = Arc::new(AtomicBool::new(false));
        let queued = QueuedTask {
            key,
            class: self.class,
            priority,
            level: priority.level(),
            enqueued_at: Instant::now(),
            cancelled: Some(Arc::clone(&cancelled)),
            task: Box::new(OnceTypedTask {
                operation: Some(operation),
                sender,
                completion: None,
            }),
        };
        self.push(queued)?;
        Ok(TaskHandle {
            receiver,
            cancelled,
        })
    }

    fn spawn_detached<T, F>(
        &self,
        key: TaskKey,
        priority: Priority,
        operation: F,
    ) -> Result<(), SchedulerError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let queued = QueuedTask {
            key,
            class: self.class,
            priority,
            level: priority.level(),
            enqueued_at: Instant::now(),
            cancelled: None,
            task: Box::new(DetachedTask {
                operation: Some(operation),
                completion: None,
            }),
        };
        self.push(queued)
    }

    fn push(&self, mut task: QueuedTask) -> Result<(), SchedulerError> {
        let mut state = lock(&self.state);
        if self.stop.load(Ordering::Acquire) {
            drop(state);
            drop_task(task);
            return Err(SchedulerError::Shutdown);
        }
        if state.queued >= self.queue_capacity {
            drop(state);
            drop_task(task);
            return Err(SchedulerError::QueueFull);
        }
        let base = task.priority.level();
        let level = state
            .feedback
            .get(&task.key)
            .copied()
            .unwrap_or(base)
            .max(base)
            .min(LEVELS - 1);
        task.level = level;
        // Stamp under the queue mutex so every level stays monotonic in
        // `enqueued_at`, allowing O(k) front-only aging promotion.
        task.enqueued_at = Instant::now();
        state.levels[level].push_back(task);
        state.queued += 1;
        self.available.notify_one();
        Ok(())
    }

    fn queued(&self) -> usize {
        lock(&self.state).queued
    }

    fn request_stop(&self) {
        #[cfg(test)]
        {
            let probe = lock(&self.stop_probe).take();
            if let Some(probe) = probe {
                let _ = probe.send(());
            }
        }
        {
            // Set the stop predicate under the same mutex used by the worker's
            // wait predicate. The notification below cannot race an idle
            // worker between its flag check and `wait_timeout`.
            let _state = lock(&self.state);
            self.stop.store(true, Ordering::Release);
        }
        self.available.notify_all();
    }

    fn drain(&self) -> Vec<QueuedTask> {
        {
            let mut state = lock(&self.state);
            let mut tasks = Vec::new();
            for level in 0..LEVELS {
                tasks.extend(state.levels[level].drain(..));
            }
            state.queued = 0;
            tasks
        }
    }

    fn worker_loop(self: Arc<Self>) {
        loop {
            let task = {
                let mut state = lock(&self.state);
                loop {
                    if self.stop.load(Ordering::Acquire) {
                        return;
                    }
                    if state.queued > 0 {
                        promote_aged(&mut state, Instant::now(), self.aging_interval);
                        if let Some(task) = pop_locked(&mut state) {
                            break Some(task);
                        }
                    }
                    #[cfg(test)]
                    {
                        let probe = lock(&self.wait_probe).take();
                        if let Some(probe) = probe {
                            probe.pause();
                        }
                    }
                    state = if state.queued == 0 {
                        // When no tasks are queued, park indefinitely until a
                        // submission or shutdown notifies `available`.
                        self.available
                            .wait(state)
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                    } else {
                        let wait_duration =
                            next_aging_wait(&state, Instant::now(), self.aging_interval)
                                .unwrap_or(self.aging_interval);
                        let (next, _) = self
                            .available
                            .wait_timeout(state, wait_duration)
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        next
                    };
                    #[cfg(test)]
                    self.idle_wakeups.fetch_add(1, Ordering::Release);
                }
            };
            let Some(mut task) = task else {
                continue;
            };
            if self.stop.load(Ordering::Acquire) {
                task.task.fail(TaskError::Shutdown);
                drop_task(task);
                continue;
            }
            if task.is_cancelled() {
                task.task.fail(TaskError::Cancelled);
                drop_task(task);
                continue;
            }
            let started = Instant::now();
            let outcome = match task.task.run_without_context() {
                Some(outcome) => outcome,
                None => {
                    let context = TaskContext {
                        key: task.key,
                        class: task.class,
                        priority: task.priority,
                        level: task.level,
                        cancelled: task
                            .cancelled
                            .as_ref()
                            .map(Arc::clone)
                            .unwrap_or_else(|| Arc::new(AtomicBool::new(false))),
                        shutting_down: Arc::clone(&self.stop),
                        dispatch_started: started,
                        quantum: self.quantum,
                    };
                    task.task.run(&context)
                }
            };
            let elapsed = started.elapsed();
            if self.stop.load(Ordering::Acquire) {
                task.task.fail(TaskError::Shutdown);
                drop_task(task);
                continue;
            }
            if task.is_cancelled() {
                task.task.fail(TaskError::Cancelled);
                drop_task(task);
                continue;
            }
            let mut state = lock(&self.state);
            match outcome {
                ErasedProgress::Done => {
                    record_feedback(
                        &mut state,
                        task.key,
                        task.priority,
                        task.level,
                        elapsed,
                        false,
                        self.quantum,
                        self.queue_capacity,
                    );
                    drop(state);
                    task.task.publish();
                    drop_task(task);
                }
                ErasedProgress::Yield => {
                    if self.stop.load(Ordering::Acquire) {
                        drop(state);
                        task.task.fail(TaskError::Shutdown);
                        drop_task(task);
                        continue;
                    }
                    if task.is_cancelled() {
                        drop(state);
                        task.task.fail(TaskError::Cancelled);
                        drop_task(task);
                        continue;
                    }
                    record_feedback(
                        &mut state,
                        task.key,
                        task.priority,
                        task.level,
                        elapsed,
                        true,
                        self.quantum,
                        self.queue_capacity,
                    );
                    let next = (task.level + 1).min(LEVELS - 1);
                    task.level = next;
                    task.enqueued_at = Instant::now();
                    if state.queued >= self.queue_capacity.saturating_add(self.worker_count) {
                        drop(state);
                        task.task.fail(TaskError::QueueFull);
                        drop_task(task);
                        continue;
                    }
                    state.levels[next].push_back(task);
                    state.queued += 1;
                    self.available.notify_one();
                }
            }
        }
    }
}

fn fail_queued(mut tasks: Vec<QueuedTask>) {
    // Publish every cancellation before running any user destructor. A queued
    // task may wait for another queued task in either pool during teardown.
    for task in &mut tasks {
        task.task.fail(TaskError::Shutdown);
    }
    for task in tasks {
        drop_task(task);
    }
}

fn drop_task(task: QueuedTask) {
    // A task-owned destructor must not retire the worker. The handle may
    // already hold a completion, but later submissions still need a live pool.
    let _ = catch_unwind(AssertUnwindSafe(|| drop(task)));
}

fn spawn_workers(
    pool: &Arc<Pool>,
    count: usize,
    kind: &'static str,
    workers: &mut Vec<JoinHandle<()>>,
) -> Result<(), SchedulerError> {
    for index in 0..count {
        let pool = Arc::clone(pool);
        let worker = thread::Builder::new()
            .name(format!("hawdb-scheduler-{kind}-{index}"))
            .spawn(move || pool.worker_loop())
            .map_err(|error| SchedulerError::WorkerSpawn(error.to_string()))?;
        workers.push(worker);
    }
    Ok(())
}

fn promote_aged(state: &mut PoolState, now: Instant, aging: Duration) {
    for level in 1..LEVELS {
        while state.levels[level]
            .front()
            .is_some_and(|task| now.saturating_duration_since(task.enqueued_at) >= aging)
        {
            let mut task = state.levels[level]
                .pop_front()
                .expect("checked front task exists");
            task.level -= 1;
            task.enqueued_at = now;
            state.levels[level - 1].push_back(task);
        }
    }
}

fn next_aging_wait(state: &PoolState, now: Instant, aging: Duration) -> Option<Duration> {
    (1..LEVELS)
        .filter_map(|level| state.levels[level].front())
        .map(|task| aging.saturating_sub(now.saturating_duration_since(task.enqueued_at)))
        .min()
}

fn pop_locked(state: &mut PoolState) -> Option<QueuedTask> {
    for level in 0..LEVELS {
        if let Some(task) = state.levels[level].pop_front() {
            state.queued -= 1;
            return Some(task);
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
fn record_feedback(
    state: &mut PoolState,
    key: TaskKey,
    priority: Priority,
    level: usize,
    elapsed: Duration,
    yielded: bool,
    quantum: Duration,
    queue_capacity: usize,
) {
    if state.feedback.len() >= queue_capacity && !state.feedback.contains_key(&key) {
        state.feedback.clear();
    }
    let base = priority.level();
    let next = if yielded || elapsed > quantum {
        (level + 1).min(LEVELS - 1)
    } else if elapsed <= quantum / 2 {
        level.saturating_sub(1).max(base)
    } else {
        level
    };
    state.feedback.insert(key, next.max(base).min(LEVELS - 1));
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests;
