// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A WAL append refused because the WAL reached `max_wal_bytes` (#2093).

use std::fmt::{Display, Formatter};

/// Why WAL admission refused an append.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WalLimitCause {
    /// The WAL after the append would reach `max_wal_bytes`.
    OverLimit,
    /// The WAL after the append would be within `max_wal_bytes` but past the
    /// storage-pressure deferral threshold, so the append was deferred.
    StoragePressure,
}

impl WalLimitCause {
    /// A stable `snake_case` name, as reported by the bindings.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OverLimit => "over_limit",
            Self::StoragePressure => "storage_pressure",
        }
    }
}

/// A WAL append refused because the WAL since the last checkpoint reached
/// its byte limit, carried by [`crate::HawDBError::WalLimitExceeded`]
/// (#2093). Sizes are in bytes. Nothing was appended.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WalLimitError {
    /// Why the append was refused.
    pub cause: WalLimitCause,
    /// WAL bytes written since the last checkpoint, before the append.
    pub current_bytes: u64,
    /// The bytes this append would add (its framed record, plus the file
    /// header for the first record of a WAL).
    pub append_bytes: u64,
    /// `current_bytes + append_bytes` (saturating).
    pub projected_bytes: u64,
    /// The configured `max_wal_bytes` (`max_wal_replay_bytes`).
    pub limit_bytes: u64,
    /// Whether the same append is admitted on the fresh WAL a checkpoint
    /// starts, computed by the storage engine: the append's record plus the
    /// WAL file header must stay below the storage-pressure deferral
    /// threshold (90% of `limit_bytes`).
    pub fits_after_checkpoint: bool,
}

impl WalLimitError {
    /// A refusal for `cause` of an append of `append_bytes` onto a WAL of
    /// `current_bytes` under `limit_bytes`; `fits_after_checkpoint` says
    /// whether the append would be admitted on a fresh WAL.
    pub const fn new(
        cause: WalLimitCause,
        current_bytes: u64,
        append_bytes: u64,
        limit_bytes: u64,
        fits_after_checkpoint: bool,
    ) -> Self {
        Self {
            cause,
            current_bytes,
            append_bytes,
            projected_bytes: current_bytes.saturating_add(append_bytes),
            limit_bytes,
            fits_after_checkpoint,
        }
    }

    /// Whether a checkpoint, which starts a new WAL, lets the same append
    /// succeed ([`Self::fits_after_checkpoint`]). When it does not, split
    /// the write or raise `max_wal_bytes`.
    pub const fn is_retryable(&self) -> bool {
        self.fits_after_checkpoint
    }
}

/// A summary of the refusal. [`crate::HawDBError::WalLimitExceeded`]
/// displays its own `message`, the exact text the untyped refusal had.
impl Display for WalLimitError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "WAL append of {} bytes onto {} bytes refused under the {} byte limit ({})",
            self.append_bytes,
            self.current_bytes,
            self.limit_bytes,
            self.cause.as_str()
        )
    }
}

impl std::error::Error for WalLimitError {}
