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

//! Unit-test-only process heap counter (#2081 follow-up), fed by the lib test
//! binary's global allocator. The library itself installs no allocator.
//!
//! While enabled it counts live requested bytes across all threads and, for
//! each checkpoint charge source marked on the allocating thread, the highest
//! process live total seen by an allocation in that source. Disabled, each
//! allocation costs one relaxed load. Results are meaningful only when the
//! measuring test runs alone.

use hawdb_storage::background::CheckpointChargeSource;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

const SOURCES: usize = CheckpointChargeSource::ALL.len();

static ENABLED: AtomicBool = AtomicBool::new(false);
static LIVE: AtomicI64 = AtomicI64::new(0);
static PEAK: AtomicI64 = AtomicI64::new(0);
static PEAK_BY_SOURCE: [AtomicI64; SOURCES] = [const { AtomicI64::new(0) }; SOURCES];
static GAP: AtomicI64 = AtomicI64::new(0);
static GAP_BY_SOURCE: [AtomicI64; SOURCES] = [const { AtomicI64::new(0) }; SOURCES];

/// Called by the lib test binary's single global allocator
/// (`api::plan_cache::retention_allocation`) for every allocation.
pub(crate) fn allocated(size: usize) {
    if ENABLED.load(Ordering::Relaxed) {
        let live = LIVE.fetch_add(size as i64, Ordering::Relaxed) + size as i64;
        PEAK.fetch_max(live, Ordering::Relaxed);
        let source = CheckpointChargeSource::current().ordinal();
        PEAK_BY_SOURCE[source].fetch_max(live, Ordering::Relaxed);
        // Heap above what the attributed governor charges cover right now.
        let gap = live - hawdb_storage::background::attributed_live_bytes();
        GAP.fetch_max(gap, Ordering::Relaxed);
        GAP_BY_SOURCE[source].fetch_max(gap, Ordering::Relaxed);
    }
}

pub(crate) fn freed(size: usize) {
    if ENABLED.load(Ordering::Relaxed) {
        LIVE.fetch_sub(size as i64, Ordering::Relaxed);
    }
}

/// Process heap above the moment counting started.
#[cfg(feature = "background-maintenance")]
#[derive(Debug, Clone, Copy)]
pub(crate) struct HeapPeaks {
    pub peak: i64,
    pub by_source: [i64; SOURCES],
    /// Highest heap minus live attributed charges, overall and per source
    /// marked on the allocating thread: the uncharged bytes.
    pub gap: i64,
    pub gap_by_source: [i64; SOURCES],
}

/// Live bytes counted since [`start`]: allocations minus frees, so frees of
/// older allocations count too and the value can go negative.
#[cfg(feature = "background-maintenance")]
pub(crate) fn live() -> i64 {
    LIVE.load(Ordering::SeqCst)
}

/// Starts counting from zero live bytes.
#[cfg(feature = "background-maintenance")]
pub(crate) fn start() {
    LIVE.store(0, Ordering::Relaxed);
    PEAK.store(0, Ordering::Relaxed);
    GAP.store(i64::MIN, Ordering::Relaxed);
    for peak in PEAK_BY_SOURCE.iter().chain(&GAP_BY_SOURCE) {
        peak.store(0, Ordering::Relaxed);
    }
    ENABLED.store(true, Ordering::SeqCst);
}

#[cfg(feature = "background-maintenance")]
pub(crate) fn finish() -> HeapPeaks {
    ENABLED.store(false, Ordering::SeqCst);
    HeapPeaks {
        peak: PEAK.load(Ordering::Relaxed),
        by_source: std::array::from_fn(|index| PEAK_BY_SOURCE[index].load(Ordering::Relaxed)),
        gap: GAP.load(Ordering::Relaxed),
        gap_by_source: std::array::from_fn(|index| GAP_BY_SOURCE[index].load(Ordering::Relaxed)),
    }
}
