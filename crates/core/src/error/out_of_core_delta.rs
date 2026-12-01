// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! An out-of-core mutation the graph delta admission refused (#2093).

use std::fmt::{Display, Formatter};

/// Why out-of-core delta admission refused a mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum OutOfCoreDeltaLimitCause {
    /// The projected delta exceeds `max_out_of_core_delta_bytes`.
    OverLimit,
    /// The projected delta is within the limit but past the storage-pressure
    /// deferral threshold, so the live mutation was deferred.
    StoragePressure,
}

impl OutOfCoreDeltaLimitCause {
    /// A stable `snake_case` name, as reported by the bindings.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OverLimit => "over_limit",
            Self::StoragePressure => "storage_pressure",
        }
    }
}

/// An out-of-core graph mutation refused by delta admission, carried by
/// [`crate::HawDBError::OutOfCoreDeltaLimitExceeded`] (#2093).
///
/// An out-of-core store keeps the graph changes not yet folded into its
/// canonical base in a bounded resident delta. Admission estimates what the
/// mutation adds (`mutation_bytes`) to the current delta (`current_bytes`)
/// and refuses it before anything is written when the projected total
/// (`projected_bytes`) exceeds `limit_bytes`, or when it comes so close that
/// storage pressure defers the mutation. All sizes are the engine's
/// estimates, in bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OutOfCoreDeltaLimitError {
    /// Why the mutation was refused.
    pub cause: OutOfCoreDeltaLimitCause,
    /// The estimated resident delta before the mutation.
    pub current_bytes: u64,
    /// What the mutation alone would add to the delta.
    pub mutation_bytes: u64,
    /// `current_bytes + mutation_bytes` (saturating).
    pub projected_bytes: u64,
    /// The configured `max_out_of_core_delta_bytes`.
    pub limit_bytes: u64,
    /// Whether the same mutation is admitted once a checkpoint has emptied
    /// the delta, computed by the storage engine from the threshold that
    /// applies to it. On a live commit that is the storage-pressure deferral
    /// threshold (90% of `limit_bytes`): `mutation_bytes` must stay below it.
    /// Always `false` for a WAL replay refusal (at open or inside a
    /// checkpoint): the WAL's recovered delta exceeds the limit, and the
    /// remedy is to reopen with a larger `max_out_of_core_delta_bytes`, not
    /// to retry.
    pub fits_after_checkpoint: bool,
}

impl OutOfCoreDeltaLimitError {
    /// A refusal for `cause` of a mutation adding `mutation_bytes` to a delta
    /// of `current_bytes` under `limit_bytes`; `fits_after_checkpoint` says
    /// whether the mutation alone would be admitted on an empty delta.
    pub const fn new(
        cause: OutOfCoreDeltaLimitCause,
        current_bytes: u64,
        mutation_bytes: u64,
        limit_bytes: u64,
        fits_after_checkpoint: bool,
    ) -> Self {
        Self {
            cause,
            current_bytes,
            mutation_bytes,
            projected_bytes: current_bytes.saturating_add(mutation_bytes),
            limit_bytes,
            fits_after_checkpoint,
        }
    }

    /// Whether a checkpoint, which folds the delta into the canonical base
    /// and empties it, lets the same mutation succeed
    /// ([`Self::fits_after_checkpoint`]). When it does not, split the batch
    /// or raise `max_out_of_core_delta_bytes`.
    pub const fn is_retryable(&self) -> bool {
        self.fits_after_checkpoint
    }
}

/// Renders exactly the text these refusals had as untyped storage errors.
impl Display for OutOfCoreDeltaLimitError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let Self {
            projected_bytes: projected,
            limit_bytes: limit,
            ..
        } = self;
        match self.cause {
            OutOfCoreDeltaLimitCause::OverLimit => write!(
                formatter,
                "out-of-core mutation delta admission rejected {projected} estimated bytes under \
                 the {limit} byte limit; checkpoint the database or raise \
                 max_out_of_core_delta_bytes"
            ),
            OutOfCoreDeltaLimitCause::StoragePressure => write!(
                formatter,
                "out-of-core mutation deferred by storage pressure at {projected} estimated bytes \
                 under the {limit} byte limit; checkpoint the database before retrying"
            ),
        }
    }
}

impl std::error::Error for OutOfCoreDeltaLimitError {}

pub(super) fn find_out_of_core_delta_limit(
    error: &(dyn std::error::Error + 'static),
) -> Option<OutOfCoreDeltaLimitError> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(limit) = error.downcast_ref::<OutOfCoreDeltaLimitError>() {
            return Some(limit.clone());
        }
        current = error.source();
    }
    None
}
