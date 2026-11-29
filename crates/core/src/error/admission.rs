// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A runtime governor admission refusal carried through `HawDBError`.

use std::fmt::{Display, Formatter};
use std::sync::Arc;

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
///
/// `context` names the operation that was refused when the refusal reached
/// the caller wrapped in another error (see
/// `HawDBError::from_execution_error`). It is diagnostic text only: it
/// appears in the `Display` text and nowhere else, and never changes the
/// error code, `code`, retryability or any field a binding reports.
///
/// The struct is `#[non_exhaustive]` and not `Copy` (since 0.42.0): build one
/// with [`Self::new`] and the `with_*` methods, and `.clone()` it to copy it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RuntimeAdmissionRefusal {
    /// The governor's stable reason code (`memory_saturated`, ...).
    pub code: &'static str,
    /// The amount requested, in the code's units.
    pub requested: u64,
    /// The amount that was available, in the code's units.
    pub available: u64,
    /// Whether the unchanged request may be admitted later.
    pub retryable: bool,
    /// The time spent queued before the refusal, if the caller waited.
    pub waited: Option<crate::time::Duration>,
    /// The outer error context the refusal was wrapped in, outermost first,
    /// joined with `": "` (for example `consumer publication permit`). It
    /// is shown in `Display` as a trailing ` (in <context>)` and is `None`
    /// for a refusal returned directly.
    pub context: Option<Arc<str>>,
}

impl RuntimeAdmissionRefusal {
    /// An immediate refusal with no queue time and no outer context.
    pub const fn new(code: &'static str, requested: u64, available: u64, retryable: bool) -> Self {
        Self {
            code,
            requested,
            available,
            retryable,
            waited: None,
            context: None,
        }
    }

    /// This refusal with its admission queue time set to `waited` (`None`
    /// for an immediate refusal).
    #[must_use]
    pub fn with_waited(mut self, waited: Option<crate::time::Duration>) -> Self {
        self.waited = waited;
        self
    }

    /// The longest outer context kept, in bytes. Outer error text is not
    /// bounded, so a longer context is cut at a character boundary and ends
    /// with `…`, keeping the whole context within this many bytes.
    pub const MAX_CONTEXT_BYTES: usize = 512;

    /// This refusal with its outer error context replaced by `context`. An
    /// empty context is stored as `None`; a context longer than
    /// [`Self::MAX_CONTEXT_BYTES`] is truncated.
    #[must_use]
    pub fn with_context(mut self, context: impl Into<Arc<str>>) -> Self {
        let context = context.into();
        self.context = (!context.is_empty()).then(|| bounded_context(context));
        self
    }

    /// This refusal with `outer` prepended to its existing context, as
    /// `"<outer>: <existing>"`; an empty `outer` leaves it unchanged.
    #[must_use]
    pub(crate) fn within(self, outer: &str) -> Self {
        if outer.is_empty() {
            return self;
        }
        let context = match &self.context {
            Some(existing) => format!("{outer}: {existing}"),
            None => outer.to_string(),
        };
        self.with_context(context)
    }
}

fn bounded_context(context: Arc<str>) -> Arc<str> {
    const ELLIPSIS: &str = "…";
    let max = RuntimeAdmissionRefusal::MAX_CONTEXT_BYTES;
    if context.len() <= max {
        return context;
    }
    let mut end = max - ELLIPSIS.len();
    while !context.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{ELLIPSIS}", &context[..end]).into()
}

impl Display for RuntimeAdmissionRefusal {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "runtime admission {}: requested {}, available {}",
            self.code, self.requested, self.available
        )?;
        if let Some(waited) = self.waited {
            write!(formatter, ", after {} ms queued", waited.as_millis())?;
        }
        match &self.context {
            Some(context) => write!(formatter, " (in {context})"),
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
        RuntimeAdmissionRefusal::new(
            self.code.as_str(),
            self.requested,
            self.available,
            self.retryable,
        )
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
