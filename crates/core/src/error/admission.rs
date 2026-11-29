// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A runtime governor admission refusal carried through `HawDBError`.

use std::fmt::{Display, Formatter};

/// The runtime governor refused to admit work or to fund retained memory.
///
/// It mirrors the governor's `RuntimeAdmissionError`: `code` is its stable
/// code (`memory_saturated`, `io_saturated`, `memory_pressure`, ...), and
/// `requested`/`available` are in the code's units. Nothing was executed or
/// written. This is not a storage failure and never poisons a handle. When
/// `retryable` is true the refusal reflects transient load (other work holds
/// the capacity, or the host's free memory is low): drop the refused request
/// and retry it later unchanged. When false the request can never fit the
/// configured limits and must be made smaller.
///
/// `waited` is `None` for an immediate refusal. It is the time spent queued
/// when the caller chose to wait for admission (see
/// `RuntimeTaskContext::with_admission_wait`) and the refusal came from the
/// queue: a retryable refusal with `waited` set means the wait deadline
/// expired while queued, and `code` is the last resource still short.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeAdmissionRefusal {
    pub code: &'static str,
    pub requested: u64,
    pub available: u64,
    pub retryable: bool,
    pub waited: Option<crate::time::Duration>,
}

impl Display for RuntimeAdmissionRefusal {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "runtime admission {}: requested {}, available {}",
            self.code, self.requested, self.available
        )?;
        match self.waited {
            Some(waited) => write!(formatter, ", after {} ms queued", waited.as_millis()),
            None => Ok(()),
        }
    }
}

impl std::error::Error for RuntimeAdmissionRefusal {}

/// The runtime governor's stable reason for refusing an admission.
///
/// Defined here, beside [`RuntimeAdmissionRefusal`], so that
/// `HawDBError::from_execution_error` can recognise a governor refusal in any
/// error's cause chain; `hawdb_qos` re-exports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeAdmissionCode {
    QueuedAhead,
    ForegroundTaskSaturated,
    BackgroundTaskSaturated,
    BlockingTaskSaturated,
    CpuSaturated,
    MemorySaturated,
    IoSaturated,
    ResultBudgetExceeded,
    MemoryPressure,
}

impl RuntimeAdmissionCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QueuedAhead => "queued_ahead",
            Self::ForegroundTaskSaturated => "foreground_task_saturated",
            Self::BackgroundTaskSaturated => "background_task_saturated",
            Self::BlockingTaskSaturated => "blocking_task_saturated",
            Self::CpuSaturated => "cpu_saturated",
            Self::MemorySaturated => "memory_saturated",
            Self::IoSaturated => "io_saturated",
            Self::ResultBudgetExceeded => "result_budget_exceeded",
            Self::MemoryPressure => "memory_pressure",
        }
    }
}

/// A refusal from the runtime governor (`hawdb_qos::RuntimeGovernor`),
/// re-exported by `hawdb_qos`. It converts to the typed
/// `HawDBError::RuntimeAdmissionRefused`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeAdmissionError {
    pub code: RuntimeAdmissionCode,
    pub requested: u64,
    pub available: u64,
    pub retryable: bool,
}

impl RuntimeAdmissionError {
    pub const fn is_retryable(self) -> bool {
        self.retryable
    }

    /// The caller-facing refusal, with no admission queue time.
    pub const fn refusal(self) -> RuntimeAdmissionRefusal {
        RuntimeAdmissionRefusal {
            code: self.code.as_str(),
            requested: self.requested,
            available: self.available,
            retryable: self.retryable,
            waited: None,
        }
    }
}

impl Display for RuntimeAdmissionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "runtime admission {}: requested {}, available {}",
            self.code.as_str(),
            self.requested,
            self.available
        )
    }
}

impl std::error::Error for RuntimeAdmissionError {}

/// Admission refusals reach `HawDBError` callers typed, never as a string.
impl From<RuntimeAdmissionError> for super::HawDBError {
    fn from(error: RuntimeAdmissionError) -> Self {
        Self::RuntimeAdmissionRefused(error.refusal())
    }
}
