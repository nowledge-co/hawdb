// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::{ResourceBudgetKind, ResourceBudgetScope, RuntimeCancellationReason};
use hawdb_qos::unstable::{ElasticMemoryObservation, ElasticMemoryOwnershipReport};
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ElasticQueryPhase {
    #[default]
    NotStarted,
    Preparing,
    Queued,
    Running,
    Finished,
}

/// Terminal execution outcome, never inferred from recoverable allocation events.
/// The returned query error retains its complete message and source chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElasticQueryOutcome {
    Succeeded,
    Memory(ElasticMemoryError),
    Admission(RuntimeAdmissionWaitError),
    Stopped(RuntimeCancellationReason),
    ResourceBudget {
        resource: ResourceBudgetKind,
        scope: ResourceBudgetScope,
        requested: u64,
        used: u64,
        budget: u64,
        retryable: bool,
    },
    UnsupportedStatement,
    QueryFailed,
    Panicked,
    Abandoned,
}

impl ElasticQueryOutcome {
    pub(crate) fn from_result<T>(result: &Result<T, ElasticQueryError>) -> Self {
        match result {
            Ok(_) => Self::Succeeded,
            Err(error) => Self::from_error(error),
        }
    }

    pub(crate) fn from_error(error: &ElasticQueryError) -> Self {
        match error {
            ElasticQueryError::Memory(ElasticMemoryError::Stopped(reason)) => {
                Self::Stopped(*reason)
            }
            ElasticQueryError::Memory(error) => Self::Memory(*error),
            ElasticQueryError::Admission(RuntimeAdmissionWaitError::Stopped(reason)) => {
                Self::Stopped(*reason)
            }
            ElasticQueryError::Admission(error) => Self::Admission(*error),
            ElasticQueryError::UnsupportedStatement => Self::UnsupportedStatement,
            ElasticQueryError::Query(error) => Self::from_query_error(error),
        }
    }

    pub(crate) fn from_query_error(error: &HawDBError) -> Self {
        match error {
            HawDBError::RuntimeTaskStopped(reason) => Self::Stopped(*reason),
            HawDBError::ResourceBudgetExceeded(error) => Self::ResourceBudget {
                resource: error.resource,
                scope: error.scope,
                requested: error.requested,
                used: error.used,
                budget: error.budget,
                retryable: error.retryable,
            },
            _ => Self::QueryFailed,
        }
    }

    #[cfg(feature = "tokio-runtime")]
    pub(crate) fn from_task_error<E>(
        error: &hawdb_runtime_tokio::TokioTaskError<E>,
        operation: impl FnOnce(&E) -> Self,
    ) -> Self {
        use hawdb_runtime_tokio::TokioTaskError;
        match error {
            TokioTaskError::Admission(error) => {
                Self::Admission(RuntimeAdmissionWaitError::Refused {
                    error: *error,
                    waited: None,
                })
            }
            TokioTaskError::Stopped(reason) => Self::Stopped(*reason),
            TokioTaskError::Join(error) if error.is_panic() => Self::Panicked,
            TokioTaskError::Join(_) => Self::Abandoned,
            TokioTaskError::Operation(error) => operation(error),
        }
    }
}

/// Execution state and independently sampled ownership. Finished execution can
/// still have retained result charges; the report never equates those states.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElasticQueryReport {
    pub phase: ElasticQueryPhase,
    pub outcome: Option<ElasticQueryOutcome>,
    pub elapsed: Duration,
    pub memory: Option<ElasticMemoryOwnershipReport>,
    pub caller_abandoned: bool,
    /// Completed execution's memory profile, if supplied by the execution path.
    /// Absence is not evidence that the query used no memory or spill files.
    pub execution: Option<Arc<ElasticQueryExecutionReport>>,
}

/// Existing operator reports transferred without copying their vectors/strings.
/// Logical spill bytes/runs are not physical IO or merge-pass measurements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElasticQueryExecutionReport {
    /// Planned blocking kinds, separately from the reports actually emitted.
    pub blocking_operator_kinds: Vec<String>,
    pub operators: Vec<hawdb_executor::BlockingOperatorMemoryReport>,
    pub pipeline: hawdb_executor::PipelineMemoryReport,
}

#[derive(Debug, Default)]
struct State {
    phase: ElasticQueryPhase,
    outcome: Option<ElasticQueryOutcome>,
    started: Option<Instant>,
    elapsed: Duration,
    memory: Option<ElasticMemoryObservation>,
    caller_abandoned: bool,
    worker_panicked: bool,
    completion_dropped: bool,
    execution: Option<Arc<ElasticQueryExecutionReport>>,
}

/// One-shot, host-owned observation. Clones observe the same invocation. It
/// retains bounded diagnostic metadata, not result allocations or execution slots.
#[derive(Debug, Clone, Default)]
pub struct ElasticQueryObservation {
    state: Arc<Mutex<State>>,
}

impl ElasticQueryObservation {
    pub fn report(&self) -> ElasticQueryReport {
        let state = lock(&self.state);
        let mut report = ElasticQueryReport {
            phase: state.phase,
            outcome: state.outcome,
            elapsed: if state.phase == ElasticQueryPhase::Finished {
                state.elapsed
            } else {
                state
                    .started
                    .map_or(Duration::ZERO, |started| started.elapsed())
            },
            memory: None,
            caller_abandoned: state.caller_abandoned,
            execution: state.execution.clone(),
        };
        let memory = state.memory.clone();
        drop(state);
        // Avoid nesting observation and query-ledger locks.
        report.memory = memory.map(|memory| memory.report());
        report
    }
}

pub(crate) struct ObservationGuard {
    observation: Option<ElasticQueryObservation>,
    finished: bool,
    dispatched: bool,
}

impl ObservationGuard {
    pub(crate) fn begin(
        observation: Option<&ElasticQueryObservation>,
    ) -> Result<Self, ElasticQueryError> {
        if let Some(observation) = observation {
            let mut state = lock(&observation.state);
            if state.phase != ElasticQueryPhase::NotStarted {
                return Err(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy));
            }
            state.phase = ElasticQueryPhase::Preparing;
            state.started = Some(Instant::now());
        }
        Ok(Self {
            observation: observation.cloned(),
            finished: false,
            dispatched: false,
        })
    }

    #[cfg(feature = "tokio-runtime")]
    pub(crate) fn is_active(&self) -> bool {
        self.observation.is_some()
    }

    pub(crate) fn phase(&self, phase: ElasticQueryPhase) {
        if let Some(observation) = &self.observation {
            lock(&observation.state).phase = phase;
        }
    }

    pub(crate) fn attach(&self, memory: Option<ElasticMemoryObservation>) {
        if let Some(observation) = &self.observation {
            lock(&observation.state).memory = memory;
        }
    }

    pub(crate) fn finish(&mut self, outcome: ElasticQueryOutcome) {
        if let Some(observation) = &self.observation {
            finish(observation, outcome);
        }
        self.finished = true;
    }

    pub(crate) fn execution(&self, profile: crate::executor::ReadExecutionProfile) {
        record_execution(self.observation.as_ref(), profile);
    }

    #[cfg(feature = "tokio-runtime")]
    pub(crate) fn dispatch(&mut self, context: &RuntimeTaskContext) -> ExecutionObservation {
        self.dispatched = true;
        ExecutionObservation {
            observation: self.observation.clone(),
            context: self.observation.as_ref().map(|_| context.clone()),
            finished: false,
        }
    }
}

fn record_execution(
    observation: Option<&ElasticQueryObservation>,
    profile: crate::executor::ReadExecutionProfile,
) {
    if let Some(observation) = observation {
        let report = Arc::new(ElasticQueryExecutionReport {
            blocking_operator_kinds: profile.blocking_operator_kinds,
            operators: profile.blocking_operator_memory_reports,
            pipeline: profile.pipeline_memory_report,
        });
        lock(&observation.state).execution = Some(report);
    }
}

impl Drop for ObservationGuard {
    fn drop(&mut self) {
        if !self.finished
            && let Some(observation) = &self.observation
        {
            let mut state = lock(&observation.state);
            state.caller_abandoned = true;
            if !self.dispatched {
                let outcome = if std::thread::panicking() {
                    ElasticQueryOutcome::Panicked
                } else {
                    ElasticQueryOutcome::Abandoned
                };
                finish_locked(&mut state, outcome);
            } else if state.completion_dropped {
                if std::thread::panicking() {
                    finish_locked(&mut state, ElasticQueryOutcome::Panicked);
                } else if state.phase != ElasticQueryPhase::Finished {
                    finish_locked(&mut state, ElasticQueryOutcome::Abandoned);
                }
            }
        }
    }
}

fn finish(observation: &ElasticQueryObservation, outcome: ElasticQueryOutcome) {
    let mut state = lock(&observation.state);
    finish_locked(&mut state, outcome);
}

fn finish_locked(state: &mut State, outcome: ElasticQueryOutcome) {
    state.outcome = Some(
        if state.worker_panicked || state.outcome == Some(ElasticQueryOutcome::Panicked) {
            ElasticQueryOutcome::Panicked
        } else {
            outcome
        },
    );
    if state.phase != ElasticQueryPhase::Finished {
        state.elapsed = state
            .started
            .map_or(Duration::ZERO, |started| started.elapsed());
    }
    state.phase = ElasticQueryPhase::Finished;
}

#[cfg(feature = "tokio-runtime")]
pub(crate) struct ExecutionObservation {
    observation: Option<ElasticQueryObservation>,
    context: Option<RuntimeTaskContext>,
    finished: bool,
}

#[cfg(feature = "tokio-runtime")]
impl ExecutionObservation {
    pub(crate) fn activity(&self) -> ExecutionActivity {
        ExecutionActivity(self.observation.clone())
    }

    pub(crate) fn complete<T>(
        mut self,
        result: &Result<T, hawdb_runtime_tokio::TokioTaskError<ElasticQueryError>>,
    ) {
        if let Some(observation) = &self.observation {
            let outcome = match result {
                Ok(_) => ElasticQueryOutcome::Succeeded,
                Err(error) => {
                    ElasticQueryOutcome::from_task_error(error, ElasticQueryOutcome::from_error)
                }
            };
            finish(observation, outcome);
        }
        self.finished = true;
    }
}

#[cfg(feature = "tokio-runtime")]
impl Drop for ExecutionObservation {
    fn drop(&mut self) {
        if !self.finished
            && let Some(observation) = &self.observation
        {
            let outcome = self
                .context
                .as_ref()
                .and_then(|context| context.checkpoint().err())
                .map_or_else(
                    || {
                        if std::thread::panicking() {
                            ElasticQueryOutcome::Panicked
                        } else {
                            ElasticQueryOutcome::Abandoned
                        }
                    },
                    ElasticQueryOutcome::Stopped,
                );
            let mut state = lock(&observation.state);
            state.completion_dropped = true;
            finish_locked(&mut state, outcome);
        }
    }
}

#[cfg(feature = "tokio-runtime")]
pub(crate) struct ExecutionActivity(Option<ElasticQueryObservation>);

#[cfg(feature = "tokio-runtime")]
impl ExecutionActivity {
    pub(crate) fn start(&self) {
        if let Some(observation) = &self.0 {
            lock(&observation.state).phase = ElasticQueryPhase::Running;
        }
    }

    pub(crate) fn execution(&self, profile: crate::executor::ReadExecutionProfile) {
        record_execution(self.0.as_ref(), profile);
    }
}

#[cfg(feature = "tokio-runtime")]
impl Drop for ExecutionActivity {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(observation) = &self.0
        {
            lock(&observation.state).worker_panicked = true;
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "tokio-runtime")]
    #[test]
    fn abandoned_caller_waits_for_actual_worker_completion() {
        let observation = ElasticQueryObservation::default();
        let mut caller = ObservationGuard::begin(Some(&observation)).unwrap();
        let completion = caller.dispatch(&RuntimeTaskContext::default());
        let activity = completion.activity();
        activity.start();
        drop(caller);
        let running = observation.report();
        assert!(running.caller_abandoned);
        assert_eq!(running.phase, ElasticQueryPhase::Running);
        assert_eq!(running.outcome, None);
        drop(activity);
        completion.complete(&Ok::<
            _,
            hawdb_runtime_tokio::TokioTaskError<ElasticQueryError>,
        >(()));
        let finished = observation.report();
        assert!(finished.caller_abandoned);
        assert_eq!(finished.phase, ElasticQueryPhase::Finished);
        assert_eq!(finished.outcome, Some(ElasticQueryOutcome::Succeeded));
        assert_eq!(observation.report().elapsed, finished.elapsed);
    }

    #[cfg(feature = "tokio-runtime")]
    #[test]
    fn worker_unwind_preserves_panic_until_completion_and_caller_return() {
        let observation = ElasticQueryObservation::default();
        let mut caller = ObservationGuard::begin(Some(&observation)).unwrap();
        let completion = caller.dispatch(&RuntimeTaskContext::default());
        let activity = completion.activity();
        let panic = std::panic::catch_unwind(move || {
            let activity = activity;
            activity.start();
            panic!("worker panic");
        });
        assert!(panic.is_err());
        assert_eq!(observation.report().phase, ElasticQueryPhase::Running);
        assert_eq!(observation.report().outcome, None);
        completion.complete(&Err::<(), _>(
            hawdb_runtime_tokio::TokioTaskError::Operation(ElasticQueryError::Query(
                HawDBError::Execution("worker panic".into()),
            )),
        ));
        let completed = observation.report();
        assert_eq!(completed.outcome, Some(ElasticQueryOutcome::Panicked));
        caller.finish(ElasticQueryOutcome::QueryFailed);
        assert_eq!(observation.report(), completed);
    }

    #[cfg(feature = "tokio-runtime")]
    #[test]
    fn undispatched_completion_records_cancellation_and_allows_typed_refinement() {
        let observation = ElasticQueryObservation::default();
        let context = RuntimeTaskContext::default();
        let mut caller = ObservationGuard::begin(Some(&observation)).unwrap();
        let completion = caller.dispatch(&context);
        context.cancellation().cancel();
        let reason = context.checkpoint().unwrap_err();
        drop(completion);
        let completed = observation.report();
        assert_eq!(completed.phase, ElasticQueryPhase::Finished);
        assert_eq!(
            completed.outcome,
            Some(ElasticQueryOutcome::Stopped(reason))
        );
        caller.finish(ElasticQueryOutcome::Stopped(reason));
        assert_eq!(observation.report(), completed);

        let observation = ElasticQueryObservation::default();
        let mut caller = ObservationGuard::begin(Some(&observation)).unwrap();
        drop(caller.dispatch(&RuntimeTaskContext::default()));
        assert_eq!(
            observation.report().outcome,
            Some(ElasticQueryOutcome::Abandoned)
        );
        caller.finish(ElasticQueryOutcome::Memory(ElasticMemoryError::HardLimit));
        assert_eq!(
            observation.report().outcome,
            Some(ElasticQueryOutcome::Memory(ElasticMemoryError::HardLimit))
        );
        assert!(!observation.report().caller_abandoned);
    }

    #[cfg(feature = "tokio-runtime")]
    #[test]
    fn undispatched_completion_and_caller_drop_finish_in_both_orders() {
        // Order 1: completion drops while caller is alive, then caller drops without finish().
        let observation = ElasticQueryObservation::default();
        let mut caller = ObservationGuard::begin(Some(&observation)).unwrap();
        let completion = caller.dispatch(&RuntimeTaskContext::default());
        drop(completion);
        let after_completion = observation.report();
        assert_eq!(after_completion.phase, ElasticQueryPhase::Finished);
        assert_eq!(
            after_completion.outcome,
            Some(ElasticQueryOutcome::Abandoned)
        );
        assert!(!after_completion.caller_abandoned);
        drop(caller);
        let after_caller = observation.report();
        assert_eq!(after_caller.phase, ElasticQueryPhase::Finished);
        assert_eq!(after_caller.outcome, Some(ElasticQueryOutcome::Abandoned));
        assert!(after_caller.caller_abandoned);

        // Order 2: caller drops first, then undispatched completion drops.
        let observation = ElasticQueryObservation::default();
        let mut caller = ObservationGuard::begin(Some(&observation)).unwrap();
        let completion = caller.dispatch(&RuntimeTaskContext::default());
        drop(caller);
        let after_caller = observation.report();
        assert_eq!(after_caller.phase, ElasticQueryPhase::Preparing);
        assert_eq!(after_caller.outcome, None);
        assert!(after_caller.caller_abandoned);
        drop(completion);
        let after_completion = observation.report();
        assert_eq!(after_completion.phase, ElasticQueryPhase::Finished);
        assert_eq!(
            after_completion.outcome,
            Some(ElasticQueryOutcome::Abandoned)
        );
        assert!(after_completion.caller_abandoned);
    }

    #[test]
    fn unwinding_records_panic_without_reclassifying_it_as_memory_exhaustion() {
        let observation = ElasticQueryObservation::default();
        let result = std::panic::catch_unwind(|| {
            let _guard = ObservationGuard::begin(Some(&observation)).unwrap();
            panic!("execution panic");
        });
        assert!(result.is_err());
        let report = observation.report();
        assert_eq!(report.phase, ElasticQueryPhase::Finished);
        assert_eq!(report.outcome, Some(ElasticQueryOutcome::Panicked));
        assert!(report.memory.is_none());
        assert!(ObservationGuard::begin(Some(&observation)).is_err());
        assert_eq!(observation.report(), report);
    }
}
