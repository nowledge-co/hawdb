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

/// Scoped, advisory spill savings derived from a concrete operator phase.
/// Saved I/O is capped at one read/write pass over the remaining input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeMemoryBenefit {
    additional_bytes: u64,
    avoided_spill_bytes: u64,
    remaining_input_bytes: u64,
}

impl RuntimeMemoryBenefit {
    pub fn new(
        additional_bytes: u64,
        avoided_spill_bytes: u64,
        remaining_input_bytes: u64,
    ) -> Option<Self> {
        (additional_bytes > 0
            && avoided_spill_bytes > 0
            && remaining_input_bytes > 0
            && avoided_spill_bytes <= remaining_input_bytes.saturating_mul(2))
        .then_some(Self {
            additional_bytes,
            avoided_spill_bytes,
            remaining_input_bytes,
        })
    }

    pub fn additional_bytes(self) -> u64 {
        self.additional_bytes
    }
    pub fn avoided_spill_bytes(self) -> u64 {
        self.avoided_spill_bytes
    }
    pub fn remaining_input_bytes(self) -> u64 {
        self.remaining_input_bytes
    }
}

/// Ends the observation when its phase finishes; grants remain lease-owned.
#[doc(hidden)]
pub trait RuntimeMemoryBenefitGuard: std::fmt::Debug + Send + Sync {}

/// Cooperative target for revocable operator state in an already admitted task.
/// This is a hint to spill at safe points, never a replacement for hard budgets
/// or permission to revoke an allocation, result, or runtime reservation.
pub trait RuntimeMemoryTarget: std::fmt::Debug + Send + Sync {
    /// Independent opt-in for supported exact external graph state.
    #[doc(hidden)]
    fn external_graph_spill_enabled(&self) -> bool {
        false
    }

    fn target_bytes(&self, hard_limit: u64) -> u64;

    /// Estimate the attainable target before applying a new benefit weight.
    #[doc(hidden)]
    fn benefit_target_bytes(&self, hard_limit: u64) -> u64 {
        self.target_bytes(hard_limit)
    }

    #[doc(hidden)]
    fn memory_benefit_enabled(&self) -> bool {
        false
    }

    #[doc(hidden)]
    fn observe_memory_benefit(
        &self,
        benefit: RuntimeMemoryBenefit,
    ) -> Option<Box<dyn RuntimeMemoryBenefitGuard>> {
        let _ = benefit;
        None
    }

    /// Cooperative safe point outside allocation-ledger locks. Implementations
    /// may return unused admitted capacity, but never revoke live ownership.
    /// Existing fixed targets have no capacity to return.
    #[doc(hidden)]
    fn reclaim_unused(&self) -> u64 {
        0
    }

    /// Optional experimental query admission; ordinary soft targets return None.
    /// Keeping the binding here preserves the size of every task context.
    #[doc(hidden)]
    fn query_memory_controller(&self) -> Option<(&Arc<dyn RuntimeMemoryController>, NonZeroUsize)> {
        None
    }

    /// Returns a cumulative working-memory controller backed by this target's
    /// runtime governor for work running inside an already-reserved caller
    /// permit (such as Cypher `CHECKPOINT`, #2078). It makes no second
    /// admission and does not double-charge `ceiling_bytes` in the governor's
    /// `admitted_memory_bytes`.
    #[doc(hidden)]
    fn reserved_memory_controller(
        &self,
        _ceiling_bytes: u64,
    ) -> Option<Arc<dyn RuntimeMemoryController>> {
        None
    }
}

/// Ownership of memory admitted before an allocation is attempted.
/// Keep this lease until the allocation is destroyed, including retained state.
pub trait RuntimeMemoryPermit: std::fmt::Debug + Send + Sync {
    fn bytes(&self) -> u64;

    /// Optionally admit `bytes` more into this same lease without allocating a
    /// second permit. `None` means unsupported; `Err` means refused. Both leave
    /// ownership unchanged. Success owns the additional bytes until shrink/drop.
    #[doc(hidden)]
    fn try_grow(&mut self, bytes: u64, ceiling: u64) -> Option<Result<(), RuntimeMemoryError>> {
        let _ = (bytes, ceiling);
        None
    }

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

/// Scoped capacity protection, separate from ownership of live allocations.
/// Dropping it may return unused capacity but cannot revoke allocation leases.
#[doc(hidden)]
pub trait RuntimeMemoryPhase: std::fmt::Debug + Send + Sync {}

/// A shared allocation ledger belonging to an already admitted task.
/// Controller ownership does not keep execution slots alive after task closure.
pub trait RuntimeMemoryController: std::fmt::Debug + Send + Sync {
    /// Aggregate one settled spill tracker, including failed execution. Bytes
    /// were accepted by the spill writer; they need not have reached storage.
    /// Called outside allocation locks, once after all merge children settle.
    #[doc(hidden)]
    fn record_query_spill(&self, _logical_bytes: u64, _runs: u64) {}

    /// One intermediate compaction level settled. An incomplete level may have
    /// flushed sibling outputs, but did not publish its complete replacement.
    /// Excludes final output replay and graph-index maintenance merges.
    #[doc(hidden)]
    fn record_query_spill_pass(&self, _completed: bool) {}

    /// Attribute a settled tracker without requiring existing controllers to
    /// implement per-operator diagnostics. Labels must be static, not query text.
    #[doc(hidden)]
    fn record_query_operator_spill(&self, _operator: &'static str, logical_bytes: u64, runs: u64) {
        self.record_query_spill(logical_bytes, runs);
    }

    #[doc(hidden)]
    fn record_query_operator_spill_pass(&self, _operator: &'static str, completed: bool) {
        self.record_query_spill_pass(completed);
    }

    /// Protect an additional simultaneous workspace minimum. Fixed controllers
    /// return None; elastic controllers must admit it before returning a guard.
    /// Call outside allocation-ledger locks, before allocating the workspace.
    #[doc(hidden)]
    fn enter_query_phase(
        &self,
        bytes: NonZeroUsize,
    ) -> Option<Result<Box<dyn RuntimeMemoryPhase>, RuntimeMemoryError>> {
        let _ = bytes;
        None
    }

    /// Optional monotonic close signal for experimental query credit caches.
    /// A provided signal must become true before closing new backend draws.
    /// This avoids a virtual admission call for each already-admitted row.
    #[doc(hidden)]
    fn query_memory_closed_signal(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
        None
    }

    /// Optional hard ceiling for the experimental query-ledger binding.
    /// Ordinary storage controllers leave this unset.
    #[doc(hidden)]
    fn query_memory_hard_limit(&self) -> Option<u64> {
        None
    }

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
