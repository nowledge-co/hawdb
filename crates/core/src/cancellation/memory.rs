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

use super::*;

/// Cooperative target for revocable operator state in an already admitted task.
/// This is a hint to spill at safe points, never a replacement for hard budgets
/// or permission to revoke an allocation, result, or runtime reservation.
pub trait RuntimeMemoryTarget: std::fmt::Debug + Send + Sync {
    fn target_bytes(&self, hard_limit: u64) -> u64;
}

/// Ownership of memory admitted before an allocation is attempted.
/// Keep this lease until the allocation is destroyed, including retained state.
pub trait RuntimeMemoryPermit: std::fmt::Debug + Send + Sync {
    fn bytes(&self) -> u64;

    /// Combine compatible allocation ownership without admitting new backing.
    /// On failure both charges stay unchanged and the incoming lease returns.
    /// On success retain this lease until both backing allocations are destroyed.
    fn merge(
        &mut self,
        incoming: Box<dyn RuntimeMemoryPermit>,
    ) -> Result<(), Box<dyn RuntimeMemoryPermit>> {
        Err(incoming)
    }

    /// Returns the part of this lease's charge above `bytes` to its ledger,
    /// for a lease whose backing was never allocated beyond `bytes` (a pool
    /// of admitted memory handing out draws). `bytes` must not exceed
    /// [`Self::bytes`]. Returns whether the lease shrank; on `false` the
    /// charge is unchanged. Leases without this support never shrink.
    #[doc(hidden)]
    fn shrink_to(&mut self, bytes: u64) -> bool {
        let _ = bytes;
        false
    }

    /// Optional backend identity for merging compatible concrete leases.
    #[doc(hidden)]
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        None
    }
}

/// A shared allocation ledger belonging to an already admitted task.
/// Controller ownership does not keep execution slots alive after task closure.
pub trait RuntimeMemoryController: std::fmt::Debug + Send + Sync {
    fn reserve(
        &self,
        bytes: u64,
        ceiling: u64,
    ) -> Result<Box<dyn RuntimeMemoryPermit>, RuntimeMemoryError>;

    /// Admits, before any of them is allocated, the next `bytes` of this
    /// owner's allocations, so they cannot be refused part way (#2081).
    /// Returns the bytes newly admitted beyond what the owner already held
    /// in advance. Later `reserve` calls draw on the admitted bytes; nothing
    /// is charged twice. Controllers without advance admission admit nothing
    /// and charge each allocation as it comes.
    fn reserve_ahead(&self, bytes: u64) -> Result<u64, RuntimeMemoryError> {
        let _ = bytes;
        Ok(0)
    }

    /// Lock-free admission signal for an owner that pools memory admitted
    /// by [`Self::reserve`] and hands it out without another call (#2163).
    ///
    /// `None` while a new reservation may be refused whatever its size: the
    /// ledger is closed, or memory pressure sheds this owner's new charges.
    /// The pool then returns its unused part and reserves each allocation
    /// exactly, so the ledger decides as it would without the pool.
    /// `Some(epoch)` otherwise; the epoch changes whenever the ledger refuses
    /// memory to anyone or its pressure changes, and the pool returns its
    /// unused part before drawing under a new epoch. Ledgers without either
    /// state return `Some(0)`.
    #[doc(hidden)]
    fn pooled_admission(&self) -> Option<u64> {
        Some(0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeMemoryError {
    Stopped(RuntimeCancellationReason),
    ReservationExceeded {
        requested_bytes: u64,
        available_bytes: u64,
    },
    /// A concrete allocation was denied by its resource ledger. A retryable
    /// denial may recover after pressure or retained allocations change.
    AdmissionDenied {
        requested_bytes: u64,
        available_bytes: u64,
        retryable: bool,
    },
    Closed,
    Pressure,
}

impl Display for RuntimeMemoryError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped(reason) => Display::fmt(reason, formatter),
            Self::ReservationExceeded { requested_bytes, available_bytes } => write!(formatter,
                "runtime memory allocation requested {requested_bytes} bytes, exceeding the {available_bytes}-byte remaining reservation"),
            Self::AdmissionDenied { requested_bytes, available_bytes, retryable } => write!(formatter,
                "runtime memory allocation admission denied: requested {requested_bytes} bytes, available {available_bytes} bytes, retryable {retryable}"),
            Self::Closed => formatter.write_str("runtime memory reservation is closed"),
            Self::Pressure => formatter.write_str("background memory pressure defers allocation"),
        }
    }
}

impl Error for RuntimeMemoryError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Stopped(reason) => Some(reason),
            _ => None,
        }
    }
}
