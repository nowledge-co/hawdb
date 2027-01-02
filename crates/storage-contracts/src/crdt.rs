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

//! Pure Layer-1 CRDT clock and deterministic merge primitives (Stage 2b of #2262).
//!
//! This module performs zero I/O, uses zero `unsafe`, and carries no external
//! runtime dependencies. All merge implementations satisfy join-semilattice
//! laws (commutativity, associativity, idempotence), and all drift/counter/size
//! limits fail closed without mutating receiver state.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};

#[cfg(test)]
mod tests;

/// Maximum number of distinct replicas tracked by a [`VersionVector`].
pub const MAX_REPLICAS: usize = 64;

/// Result type returned by fallible CRDT clock and merge operations.
pub type CrdtResult<T> = Result<T, CrdtError>;

/// Errors returned when a clock or merge invariant would be violated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CrdtError {
    /// Physical clock diverged past the configured `max_drift_ms` bound.
    ClockDriftExceeded {
        now_ms: u64,
        remote_ms: u64,
        max_drift_ms: u64,
    },
    /// The HLC logical counter reached `u32::MAX` at `physical_ms`.
    LogicalCounterOverflow { physical_ms: u64 },
    /// A replica counter in [`VersionVector`] reached `u64::MAX`.
    VersionCounterOverflow { replica_id: ReplicaId },
    /// A [`VersionVector`] operation would exceed [`MAX_REPLICAS`].
    ReplicaLimitExceeded {
        attempted: usize,
        max_replicas: usize,
    },
}

impl fmt::Display for CrdtError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ClockDriftExceeded {
                now_ms,
                remote_ms,
                max_drift_ms,
            } => write!(
                f,
                "HLC clock drift exceeded: now_ms={now_ms}, remote_ms={remote_ms}, max_drift_ms={max_drift_ms}"
            ),
            Self::LogicalCounterOverflow { physical_ms } => {
                write!(f, "HLC logical counter overflow at physical_ms={physical_ms}")
            }
            Self::VersionCounterOverflow { replica_id } => {
                write!(
                    f,
                    "version vector counter overflow for replica {replica_id}"
                )
            }
            Self::ReplicaLimitExceeded {
                attempted,
                max_replicas,
            } => write!(
                f,
                "version vector replica limit exceeded: attempted={attempted}, max_replicas={max_replicas}"
            ),
        }
    }
}

impl std::error::Error for CrdtError {}

/// Deterministic join-semilattice merge contract.
///
/// Implementations must satisfy:
/// - Commutativity: `a.merge(&b) == b.merge(&a)`
/// - Associativity: `a.merge(&b).merge(&c) == a.merge(&b.merge(&c))`
/// - Idempotence: `a.merge(&a) == a`
pub trait CrdtMerge: Sized {
    /// Returns the deterministic least upper bound of `self` and `other`.
    fn merge(&self, other: &Self) -> CrdtResult<Self>;

    /// Replaces `self` with `self.merge(other)?`, leaving `self` unchanged on error.
    fn merge_in_place(&mut self, other: &Self) -> CrdtResult<()> {
        *self = self.merge(other)?;
        Ok(())
    }
}

/// Stable replica identifier participating in HLC ordering and version vectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReplicaId(pub u64);

impl ReplicaId {
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ReplicaId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Bounded Hybrid Logical Clock with strict total order
/// `(physical_ms, logical, replica_id)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct HybridLogicalClock {
    pub physical_ms: u64,
    pub logical: u32,
    pub replica_id: ReplicaId,
}

impl HybridLogicalClock {
    pub const fn new(replica_id: ReplicaId, physical_ms: u64, logical: u32) -> Self {
        Self {
            physical_ms,
            logical,
            replica_id,
        }
    }

    pub const fn origin(replica_id: ReplicaId) -> Self {
        Self::new(replica_id, 0, 0)
    }

    /// Advances the local clock strictly forward given local wall time `now_ms`.
    ///
    /// Fails closed without mutating `self` if `self.physical_ms` is ahead of
    /// `now_ms` by more than `max_drift_ms`, or if `logical` would overflow.
    pub fn tick(&mut self, now_ms: u64, max_drift_ms: u64) -> CrdtResult<Self> {
        if self.physical_ms.saturating_sub(now_ms) > max_drift_ms {
            return Err(CrdtError::ClockDriftExceeded {
                now_ms,
                remote_ms: self.physical_ms,
                max_drift_ms,
            });
        }
        let (next_physical, next_logical) = if now_ms > self.physical_ms {
            (now_ms, 0)
        } else {
            let logical = self
                .logical
                .checked_add(1)
                .ok_or(CrdtError::LogicalCounterOverflow {
                    physical_ms: self.physical_ms,
                })?;
            (self.physical_ms, logical)
        };
        self.physical_ms = next_physical;
        self.logical = next_logical;
        Ok(*self)
    }

    /// Merges a received remote timestamp into this local clock so the result
    /// strictly dominates both `self` and `remote` in `(physical_ms, logical)`.
    ///
    /// Fails closed without mutating `self` if `remote.physical_ms` exceeds
    /// `now_ms` by more than `max_drift_ms`, if `self.physical_ms` exceeds
    /// `now_ms` by more than `max_drift_ms`, or if `logical` would overflow.
    pub fn receive(&mut self, now_ms: u64, remote: Self, max_drift_ms: u64) -> CrdtResult<Self> {
        if self.physical_ms.saturating_sub(now_ms) > max_drift_ms {
            return Err(CrdtError::ClockDriftExceeded {
                now_ms,
                remote_ms: self.physical_ms,
                max_drift_ms,
            });
        }
        if remote.physical_ms.saturating_sub(now_ms) > max_drift_ms {
            return Err(CrdtError::ClockDriftExceeded {
                now_ms,
                remote_ms: remote.physical_ms,
                max_drift_ms,
            });
        }
        let next_physical = self.physical_ms.max(remote.physical_ms).max(now_ms);
        let next_logical =
            if next_physical == self.physical_ms && next_physical == remote.physical_ms {
                self.logical.max(remote.logical).checked_add(1)
            } else if next_physical == self.physical_ms {
                self.logical.checked_add(1)
            } else if next_physical == remote.physical_ms {
                remote.logical.checked_add(1)
            } else {
                Some(0)
            }
            .ok_or(CrdtError::LogicalCounterOverflow {
                physical_ms: next_physical,
            })?;
        self.physical_ms = next_physical;
        self.logical = next_logical;
        Ok(*self)
    }
}

impl CrdtMerge for HybridLogicalClock {
    fn merge(&self, other: &Self) -> CrdtResult<Self> {
        Ok((*self).max(*other))
    }
}

/// Last-writer-wins register ordered by [`HybridLogicalClock`].
///
/// If two replicas ever produce identical HLC tuples `(physical_ms, logical,
/// replica_id)` with different values, `CrdtMerge` breaks the tie
/// deterministically by selecting the greater `T` so semilattice laws hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LwwRegister<T> {
    pub value: T,
    pub timestamp: HybridLogicalClock,
}

impl<T> LwwRegister<T> {
    pub const fn new(value: T, timestamp: HybridLogicalClock) -> Self {
        Self { value, timestamp }
    }

    pub const fn get(&self) -> &T {
        &self.value
    }

    pub const fn timestamp(&self) -> HybridLogicalClock {
        self.timestamp
    }

    /// Replaces the stored value when `timestamp` strictly exceeds the current timestamp.
    pub fn set(&mut self, value: T, timestamp: HybridLogicalClock) -> bool {
        if timestamp > self.timestamp {
            self.value = value;
            self.timestamp = timestamp;
            true
        } else {
            false
        }
    }
}

impl<T: Clone + Ord> CrdtMerge for LwwRegister<T> {
    fn merge(&self, other: &Self) -> CrdtResult<Self> {
        let winner = match self.timestamp.cmp(&other.timestamp) {
            Ordering::Greater => self,
            Ordering::Less => other,
            Ordering::Equal => {
                if self.value >= other.value {
                    self
                } else {
                    other
                }
            }
        };
        Ok(winner.clone())
    }
}

/// Last-writer-wins register supporting tombstones (`value: None`).
///
/// A strictly newer HLC always wins (allowing re-creation after deletion).
/// On an exact HLC tie, deletion (`None`) deterministically wins over a live
/// value (`Some`), and two live values break ties by `Ord`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LwwTombstone<T> {
    pub value: Option<T>,
    pub timestamp: HybridLogicalClock,
}

impl<T> LwwTombstone<T> {
    pub const fn live(value: T, timestamp: HybridLogicalClock) -> Self {
        Self {
            value: Some(value),
            timestamp,
        }
    }

    pub const fn tombstone(timestamp: HybridLogicalClock) -> Self {
        Self {
            value: None,
            timestamp,
        }
    }

    pub const fn is_deleted(&self) -> bool {
        self.value.is_none()
    }

    pub const fn value(&self) -> Option<&T> {
        self.value.as_ref()
    }

    pub const fn timestamp(&self) -> HybridLogicalClock {
        self.timestamp
    }
}

impl<T: Clone + Ord> CrdtMerge for LwwTombstone<T> {
    fn merge(&self, other: &Self) -> CrdtResult<Self> {
        let winner = match self.timestamp.cmp(&other.timestamp) {
            Ordering::Greater => self,
            Ordering::Less => other,
            Ordering::Equal => match (&self.value, &other.value) {
                (None, _) => self,
                (Some(_), None) => other,
                (Some(a), Some(b)) => {
                    if a >= b {
                        self
                    } else {
                        other
                    }
                }
            },
        };
        Ok(winner.clone())
    }
}

/// Causal relationship between two [`VersionVector`] states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CausalOrder {
    Equal,
    Before,
    After,
    Concurrent,
}

fn deserialize_bounded_entries<'de, D>(
    deserializer: D,
) -> Result<BTreeMap<ReplicaId, u64>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = BTreeMap::<ReplicaId, u64>::deserialize(deserializer)?;
    let entries: BTreeMap<ReplicaId, u64> = raw.into_iter().filter(|(_, v)| *v > 0).collect();
    if entries.len() > MAX_REPLICAS {
        return Err(serde::de::Error::custom(format!(
            "version vector replica limit exceeded: {} > {MAX_REPLICAS}",
            entries.len()
        )));
    }
    Ok(entries)
}

/// Bounded per-replica causal watermark map.
///
/// Tracks only non-zero counters so canonical equality and serialization ignore
/// absent replicas. Operations that would exceed [`MAX_REPLICAS`] fail closed
/// without mutating or truncating state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionVector {
    #[serde(deserialize_with = "deserialize_bounded_entries")]
    entries: BTreeMap<ReplicaId, u64>,
}

impl VersionVector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn get(&self, replica: ReplicaId) -> u64 {
        self.entries.get(&replica).copied().unwrap_or(0)
    }

    pub fn entries(&self) -> &BTreeMap<ReplicaId, u64> {
        &self.entries
    }

    /// Increments `replica`'s counter by 1, failing closed on counter overflow
    /// or if inserting a new replica would exceed [`MAX_REPLICAS`].
    pub fn increment(&mut self, replica: ReplicaId) -> CrdtResult<u64> {
        if let Some(current) = self.entries.get_mut(&replica) {
            let next = current
                .checked_add(1)
                .ok_or(CrdtError::VersionCounterOverflow {
                    replica_id: replica,
                })?;
            *current = next;
            Ok(next)
        } else {
            if self.entries.len() >= MAX_REPLICAS {
                return Err(CrdtError::ReplicaLimitExceeded {
                    attempted: self.entries.len() + 1,
                    max_replicas: MAX_REPLICAS,
                });
            }
            self.entries.insert(replica, 1);
            Ok(1)
        }
    }

    /// Records that `replica` has reached at least `counter`.
    ///
    /// A `counter` of `0` is a no-op and never consumes a replica slot.
    pub fn observe(&mut self, replica: ReplicaId, counter: u64) -> CrdtResult<()> {
        if counter == 0 {
            return Ok(());
        }
        if let Some(current) = self.entries.get_mut(&replica) {
            if counter > *current {
                *current = counter;
            }
            return Ok(());
        }
        if self.entries.len() >= MAX_REPLICAS {
            return Err(CrdtError::ReplicaLimitExceeded {
                attempted: self.entries.len() + 1,
                max_replicas: MAX_REPLICAS,
            });
        }
        self.entries.insert(replica, counter);
        Ok(())
    }

    /// Returns `true` when `self` has observed every event in `other`.
    pub fn dominates(&self, other: &Self) -> bool {
        other
            .entries
            .iter()
            .all(|(replica, &count)| self.get(*replica) >= count)
    }

    /// Returns the causal partial-order relation between `self` and `other`.
    pub fn compare_causal(&self, other: &Self) -> CausalOrder {
        let self_dom = self.dominates(other);
        let other_dom = other.dominates(self);
        match (self_dom, other_dom) {
            (true, true) => CausalOrder::Equal,
            (false, true) => CausalOrder::Before,
            (true, false) => CausalOrder::After,
            (false, false) => CausalOrder::Concurrent,
        }
    }

    /// Returns `true` when neither version vector dominates the other.
    pub fn is_concurrent_with(&self, other: &Self) -> bool {
        self.compare_causal(other) == CausalOrder::Concurrent
    }

    /// Returns the bounded point-wise maximum of `self` and `other`.
    pub fn join(&self, other: &Self) -> CrdtResult<Self> {
        let mut merged = self.entries.clone();
        for (&replica, &count) in &other.entries {
            if count == 0 {
                continue;
            }
            if let Some(existing) = merged.get_mut(&replica) {
                if count > *existing {
                    *existing = count;
                }
            } else {
                if merged.len() >= MAX_REPLICAS {
                    return Err(CrdtError::ReplicaLimitExceeded {
                        attempted: merged.len() + 1,
                        max_replicas: MAX_REPLICAS,
                    });
                }
                merged.insert(replica, count);
            }
        }
        Ok(Self { entries: merged })
    }
}

impl CrdtMerge for VersionVector {
    fn merge(&self, other: &Self) -> CrdtResult<Self> {
        self.join(other)
    }
}
