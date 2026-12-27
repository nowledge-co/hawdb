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

//! Storage-owned telemetry records for durable protocol outcomes.

use std::fmt::Debug;
use std::sync::atomic::{AtomicU64, Ordering};

pub use hawdb_telemetry::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalAppendTelemetry {
    pub success: bool,
    pub elapsed_micros: u64,
    pub operation_count: usize,
    pub byte_count: u64,
    pub fsync_micros: u64,
    pub generation: u64,
}

/// Identifies which WAL durability barrier produced a [`WalSyncTelemetry`] event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub enum WalSyncKind {
    Append = 0,
    SyncGroup = 1,
    SourcePrefix = 2,
}

impl WalSyncKind {
    pub const ALL: [Self; 3] = [Self::Append, Self::SyncGroup, Self::SourcePrefix];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::SyncGroup => "sync_group",
            Self::SourcePrefix => "source_prefix",
        }
    }
}

/// Low-overhead wall-clock breakdown for one WAL `sync_data` / directory sync
/// barrier (#2163), distinguishing file data sync from parent-directory sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalSyncTelemetry {
    pub kind: WalSyncKind,
    pub success: bool,
    pub sync_data_micros: u64,
    pub namespace_sync_micros: u64,
    pub total_micros: u64,
    pub wal_bytes: u64,
    pub generation: u64,
}

/// Cumulative and peak WAL sync timings for one [`WalSyncKind`] bucket (#2163).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalSyncPhaseSnapshot {
    pub count: u64,
    pub failed_count: u64,
    pub sync_data_micros_total: u64,
    pub sync_data_micros_max: u64,
    pub namespace_sync_micros_total: u64,
    pub namespace_sync_micros_max: u64,
    pub total_micros_total: u64,
    pub total_micros_max: u64,
    pub wal_bytes_total: u64,
}

/// Host-visible snapshot of aggregated [`WalSyncTelemetry`] across all barrier
/// kinds (#2163).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalSyncMetricsSnapshot {
    pub enabled: bool,
    phases: [WalSyncPhaseSnapshot; WalSyncKind::ALL.len()],
}

impl WalSyncMetricsSnapshot {
    pub const fn phase(self, kind: WalSyncKind) -> WalSyncPhaseSnapshot {
        self.phases[kind as usize]
    }

    pub const fn total_count(self) -> u64 {
        self.phases[0].count + self.phases[1].count + self.phases[2].count
    }
}

#[derive(Debug, Default)]
struct WalSyncPhaseCounters {
    count: AtomicU64,
    failed_count: AtomicU64,
    sync_data_micros_total: AtomicU64,
    sync_data_micros_max: AtomicU64,
    namespace_sync_micros_total: AtomicU64,
    namespace_sync_micros_max: AtomicU64,
    total_micros_total: AtomicU64,
    total_micros_max: AtomicU64,
    wal_bytes_total: AtomicU64,
}

impl WalSyncPhaseCounters {
    fn record(&self, event: WalSyncTelemetry) {
        self.count.fetch_add(1, Ordering::Relaxed);
        if !event.success {
            self.failed_count.fetch_add(1, Ordering::Relaxed);
        }
        self.sync_data_micros_total
            .fetch_add(event.sync_data_micros, Ordering::Relaxed);
        self.sync_data_micros_max
            .fetch_max(event.sync_data_micros, Ordering::Relaxed);
        self.namespace_sync_micros_total
            .fetch_add(event.namespace_sync_micros, Ordering::Relaxed);
        self.namespace_sync_micros_max
            .fetch_max(event.namespace_sync_micros, Ordering::Relaxed);
        self.total_micros_total
            .fetch_add(event.total_micros, Ordering::Relaxed);
        self.total_micros_max
            .fetch_max(event.total_micros, Ordering::Relaxed);
        self.wal_bytes_total
            .fetch_add(event.wal_bytes, Ordering::Relaxed);
    }

    fn snapshot(&self) -> WalSyncPhaseSnapshot {
        WalSyncPhaseSnapshot {
            count: self.count.load(Ordering::Relaxed),
            failed_count: self.failed_count.load(Ordering::Relaxed),
            sync_data_micros_total: self.sync_data_micros_total.load(Ordering::Relaxed),
            sync_data_micros_max: self.sync_data_micros_max.load(Ordering::Relaxed),
            namespace_sync_micros_total: self.namespace_sync_micros_total.load(Ordering::Relaxed),
            namespace_sync_micros_max: self.namespace_sync_micros_max.load(Ordering::Relaxed),
            total_micros_total: self.total_micros_total.load(Ordering::Relaxed),
            total_micros_max: self.total_micros_max.load(Ordering::Relaxed),
            wal_bytes_total: self.wal_bytes_total.load(Ordering::Relaxed),
        }
    }
}

/// Lock-free per-[`WalSyncKind`] aggregator populated only when WAL sync
/// telemetry or a root `TelemetrySink` is enabled (#2163).
#[derive(Debug, Default)]
pub struct WalSyncMetrics {
    phases: [WalSyncPhaseCounters; WalSyncKind::ALL.len()],
}

impl WalSyncMetrics {
    pub fn record(&self, event: WalSyncTelemetry) {
        self.phases[event.kind as usize].record(event);
    }

    pub fn snapshot(&self, enabled: bool) -> WalSyncMetricsSnapshot {
        WalSyncMetricsSnapshot {
            enabled,
            phases: [
                self.phases[0].snapshot(),
                self.phases[1].snapshot(),
                self.phases[2].snapshot(),
            ],
        }
    }
}

pub trait StorageTelemetrySink: Debug + Send + Sync {
    fn record_wal_append(&self, event: WalAppendTelemetry);

    /// Records per-phase wall-clock latency for each WAL durability barrier.
    /// Default no-op keeps existing sinks source-compatible.
    fn record_wal_sync(&self, _event: WalSyncTelemetry) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wal_sync_metrics_aggregates_by_kind_failures_and_peaks() {
        let metrics = WalSyncMetrics::default();
        metrics.record(WalSyncTelemetry {
            kind: WalSyncKind::Append,
            success: true,
            sync_data_micros: 120,
            namespace_sync_micros: 30,
            total_micros: 160,
            wal_bytes: 512,
            generation: 1,
        });
        metrics.record(WalSyncTelemetry {
            kind: WalSyncKind::Append,
            success: false,
            sync_data_micros: 80,
            namespace_sync_micros: 90,
            total_micros: 200,
            wal_bytes: 1024,
            generation: 1,
        });
        metrics.record(WalSyncTelemetry {
            kind: WalSyncKind::SyncGroup,
            success: true,
            sync_data_micros: 400,
            namespace_sync_micros: 0,
            total_micros: 410,
            wal_bytes: 4096,
            generation: 2,
        });
        metrics.record(WalSyncTelemetry {
            kind: WalSyncKind::SourcePrefix,
            success: true,
            sync_data_micros: 50,
            namespace_sync_micros: 25,
            total_micros: 80,
            wal_bytes: 256,
            generation: 2,
        });

        let snap = metrics.snapshot(true);
        assert!(snap.enabled);
        assert_eq!(snap.total_count(), 4);
        assert_eq!(
            snap.phase(WalSyncKind::Append),
            WalSyncPhaseSnapshot {
                count: 2,
                failed_count: 1,
                sync_data_micros_total: 200,
                sync_data_micros_max: 120,
                namespace_sync_micros_total: 120,
                namespace_sync_micros_max: 90,
                total_micros_total: 360,
                total_micros_max: 200,
                wal_bytes_total: 1536,
            }
        );
        assert_eq!(
            snap.phase(WalSyncKind::SyncGroup),
            WalSyncPhaseSnapshot {
                count: 1,
                failed_count: 0,
                sync_data_micros_total: 400,
                sync_data_micros_max: 400,
                namespace_sync_micros_total: 0,
                namespace_sync_micros_max: 0,
                total_micros_total: 410,
                total_micros_max: 410,
                wal_bytes_total: 4096,
            }
        );
        assert_eq!(
            snap.phase(WalSyncKind::SourcePrefix),
            WalSyncPhaseSnapshot {
                count: 1,
                failed_count: 0,
                sync_data_micros_total: 50,
                sync_data_micros_max: 50,
                namespace_sync_micros_total: 25,
                namespace_sync_micros_max: 25,
                total_micros_total: 80,
                total_micros_max: 80,
                wal_bytes_total: 256,
            }
        );
        assert!(!metrics.snapshot(false).enabled);
    }
}
