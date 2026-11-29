// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A checkpoint whose relational row change capture its bounded envelope
//! refused (#2065).

use std::fmt::{Display, Formatter};

/// The bound that refused a relational row checkpoint capture.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CheckpointCaptureLimit {
    /// The capture changes more distinct keys than its entry limit.
    Entries,
    /// The capture's transient key set, change vector or encoded rows
    /// exceed its byte limit.
    Bytes,
    /// Any other admission refusal: a size accounting overflow, or a bounded
    /// read of the recovery delta the capture covers.
    Other,
}

impl CheckpointCaptureLimit {
    /// A stable `snake_case` name, as reported by the bindings.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Entries => "entries",
            Self::Bytes => "bytes",
            Self::Other => "other",
        }
    }
}

/// A relational row checkpoint capture refused by its bounded envelope,
/// carried by [`crate::HawDBError::CheckpointCaptureLimitExceeded`] (#2065).
///
/// The capture covers every row key changed since the checkpoint's base: the
/// recovery delta a previous drain left under that base and the live
/// overlay. Live admission keeps both within one envelope, so a store this
/// release wrote is not refused for its size; the refusal remains for debt
/// that an earlier release admitted, or that an accounting overflow cannot
/// measure.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CheckpointCaptureLimitError {
    /// The bound that refused the capture.
    pub limit: CheckpointCaptureLimit,
    /// What the capture needed when it was refused, in the unit of `limit`
    /// (distinct keys or bytes); `None` for [`CheckpointCaptureLimit::Other`].
    /// A lower bound: the capture stops at the first value past the limit.
    pub requested: Option<usize>,
    /// The limit, in the same unit; `None` for
    /// [`CheckpointCaptureLimit::Other`].
    pub maximum: Option<usize>,
    /// The refusal's diagnostic, without the
    /// `relational row checkpoint admission failed: ` prefix.
    pub message: String,
}

impl CheckpointCaptureLimitError {
    /// A capture that needs `requested` of `limit` but may hold `maximum`.
    pub fn exceeded(
        limit: CheckpointCaptureLimit,
        requested: usize,
        maximum: usize,
        message: impl Into<String>,
    ) -> Self {
        Self {
            limit,
            requested: Some(requested),
            maximum: Some(maximum),
            message: message.into(),
        }
    }

    /// Any other admission refusal of the capture.
    pub fn other(message: impl Into<String>) -> Self {
        Self {
            limit: CheckpointCaptureLimit::Other,
            requested: None,
            maximum: None,
            message: message.into(),
        }
    }
}

/// Renders exactly the text these refusals had as untyped storage errors.
/// As an error source anywhere in a cause chain it makes
/// [`crate::HawDBError::from_storage_error`] report
/// [`crate::HawDBError::CheckpointCaptureLimitExceeded`].
impl Display for CheckpointCaptureLimitError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "relational row checkpoint admission failed: {}",
            self.message
        )
    }
}

impl std::error::Error for CheckpointCaptureLimitError {}

pub(super) fn find_checkpoint_capture_limit(
    error: &(dyn std::error::Error + 'static),
) -> Option<CheckpointCaptureLimitError> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(limit) = error.downcast_ref::<CheckpointCaptureLimitError>() {
            return Some(limit.clone());
        }
        current = error.source();
    }
    None
}
