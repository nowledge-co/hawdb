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
use std::sync::atomic::{fence, AtomicBool, AtomicU64, Ordering};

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
        self.phases[0]
            .count
            .saturating_add(self.phases[1].count)
            .saturating_add(self.phases[2].count)
    }
}

/// Cache-line-aligned per-phase seqlock counters.
///
/// Writers serialize briefly on the odd parity bit of `seq` (~10 ns, negligible
/// relative to WAL `sync_data` / directory sync barriers) while readers perform
/// lock-free optimistic snapshots without blocking writers or each other. All
/// payload fields are `AtomicU64` so concurrent reads remain data-race free
/// under the Rust/C++20 memory model and ThreadSanitizer.
#[repr(align(64))]
#[derive(Debug, Default)]
struct WalSyncPhaseCounters {
    seq: AtomicU64,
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
        let mut spins = 0u32;
        let seq = loop {
            let current = self.seq.load(Ordering::Acquire);
            if current & 1 != 0 {
                spins = spins.wrapping_add(1);
                if spins.is_multiple_of(64) {
                    std::thread::yield_now();
                } else {
                    std::hint::spin_loop();
                }
                continue;
            }
            if self
                .seq
                .compare_exchange_weak(
                    current,
                    current.wrapping_add(1),
                    Ordering::Acquire,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                break current;
            }
            std::hint::spin_loop();
        };
        // Release fence before payload stores pairs with the reader's acquire
        // fence before re-checking `seq` (Boehm 2012): any reader observing a
        // store below cannot subsequently observe the prior even `seq`.
        fence(Ordering::Release);

        let count = self.count.load(Ordering::Relaxed).saturating_add(1);
        self.count.store(count, Ordering::Relaxed);
        if !event.success {
            let failed = self.failed_count.load(Ordering::Relaxed).saturating_add(1);
            self.failed_count.store(failed, Ordering::Relaxed);
        }
        let sync_data_total = self
            .sync_data_micros_total
            .load(Ordering::Relaxed)
            .saturating_add(event.sync_data_micros);
        self.sync_data_micros_total
            .store(sync_data_total, Ordering::Relaxed);
        let sync_data_max = self
            .sync_data_micros_max
            .load(Ordering::Relaxed)
            .max(event.sync_data_micros);
        self.sync_data_micros_max
            .store(sync_data_max, Ordering::Relaxed);
        let namespace_total = self
            .namespace_sync_micros_total
            .load(Ordering::Relaxed)
            .saturating_add(event.namespace_sync_micros);
        self.namespace_sync_micros_total
            .store(namespace_total, Ordering::Relaxed);
        let namespace_max = self
            .namespace_sync_micros_max
            .load(Ordering::Relaxed)
            .max(event.namespace_sync_micros);
        self.namespace_sync_micros_max
            .store(namespace_max, Ordering::Relaxed);
        let total = self
            .total_micros_total
            .load(Ordering::Relaxed)
            .saturating_add(event.total_micros);
        self.total_micros_total.store(total, Ordering::Relaxed);
        let total_max = self
            .total_micros_max
            .load(Ordering::Relaxed)
            .max(event.total_micros);
        self.total_micros_max.store(total_max, Ordering::Relaxed);
        let wal_bytes = self
            .wal_bytes_total
            .load(Ordering::Relaxed)
            .saturating_add(event.wal_bytes);
        self.wal_bytes_total.store(wal_bytes, Ordering::Relaxed);

        self.seq.store(seq.wrapping_add(2), Ordering::Release);
    }

    fn snapshot(&self) -> WalSyncPhaseSnapshot {
        let mut spins = 0u32;
        loop {
            let s1 = self.seq.load(Ordering::Acquire);
            if s1 & 1 != 0 {
                spins = spins.wrapping_add(1);
                if spins.is_multiple_of(64) {
                    std::thread::yield_now();
                } else {
                    std::hint::spin_loop();
                }
                continue;
            }
            let snap = WalSyncPhaseSnapshot {
                count: self.count.load(Ordering::Relaxed),
                failed_count: self.failed_count.load(Ordering::Relaxed),
                sync_data_micros_total: self.sync_data_micros_total.load(Ordering::Relaxed),
                sync_data_micros_max: self.sync_data_micros_max.load(Ordering::Relaxed),
                namespace_sync_micros_total: self
                    .namespace_sync_micros_total
                    .load(Ordering::Relaxed),
                namespace_sync_micros_max: self.namespace_sync_micros_max.load(Ordering::Relaxed),
                total_micros_total: self.total_micros_total.load(Ordering::Relaxed),
                total_micros_max: self.total_micros_max.load(Ordering::Relaxed),
                wal_bytes_total: self.wal_bytes_total.load(Ordering::Relaxed),
            };
            fence(Ordering::Acquire);
            let s2 = self.seq.load(Ordering::Relaxed);
            if s1 == s2 {
                return snap;
            }
            spins = spins.wrapping_add(1);
            if spins.is_multiple_of(64) {
                std::thread::yield_now();
            } else {
                std::hint::spin_loop();
            }
        }
    }
}

/// Seqlock-protected per-[`WalSyncKind`] aggregator populated only when WAL
/// sync telemetry or a root `TelemetrySink` is enabled (#2163).
#[derive(Debug, Default)]
pub struct WalSyncMetrics {
    enabled: AtomicBool,
    phases: [WalSyncPhaseCounters; WalSyncKind::ALL.len()],
}

impl WalSyncMetrics {
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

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

    #[test]
    fn wal_sync_metrics_saturates_totals_and_total_count() {
        let metrics = WalSyncMetrics::default();
        for kind in WalSyncKind::ALL {
            metrics.record(WalSyncTelemetry {
                kind,
                success: false,
                sync_data_micros: u64::MAX - 5,
                namespace_sync_micros: u64::MAX - 5,
                total_micros: u64::MAX - 5,
                wal_bytes: u64::MAX - 5,
                generation: 1,
            });
            metrics.record(WalSyncTelemetry {
                kind,
                success: false,
                sync_data_micros: 100,
                namespace_sync_micros: 100,
                total_micros: 100,
                wal_bytes: 100,
                generation: 1,
            });
        }
        let snap = metrics.snapshot(true);
        assert_eq!(snap.total_count(), 6);
        assert_eq!(snap.phase(WalSyncKind::Append).wal_bytes_total, u64::MAX);
        assert_eq!(snap.phase(WalSyncKind::Append).total_micros_total, u64::MAX);

        let maxed = WalSyncMetricsSnapshot {
            enabled: true,
            phases: [
                WalSyncPhaseSnapshot {
                    count: u64::MAX,
                    ..WalSyncPhaseSnapshot::default()
                },
                WalSyncPhaseSnapshot {
                    count: 10,
                    ..WalSyncPhaseSnapshot::default()
                },
                WalSyncPhaseSnapshot::default(),
            ],
        };
        assert_eq!(maxed.total_count(), u64::MAX);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn wal_sync_metrics_concurrent_snapshots_never_tear() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;

        let metrics = Arc::new(WalSyncMetrics::default());
        let done = Arc::new(AtomicBool::new(false));
        let writers: Vec<_> = (0..2u64)
            .map(|worker| {
                let metrics = Arc::clone(&metrics);
                std::thread::spawn(move || {
                    for i in 1..=20_000u64 {
                        let sync_data = 10 + (i % 97);
                        let ns = if i % 5 == 0 { 5 + (i % 31) } else { 0 };
                        let total = sync_data + ns + 3;
                        metrics.record(WalSyncTelemetry {
                            kind: WalSyncKind::Append,
                            success: (i + worker) % 3 != 0,
                            sync_data_micros: sync_data,
                            namespace_sync_micros: ns,
                            total_micros: total,
                            wal_bytes: 128,
                            generation: 1,
                        });
                    }
                })
            })
            .collect();

        let readers: Vec<_> = (0..2)
            .map(|_| {
                let metrics = Arc::clone(&metrics);
                let done = Arc::clone(&done);
                std::thread::spawn(move || {
                    let mut observations = 0usize;
                    while !done.load(Ordering::Relaxed) || observations < 200 {
                        let phase = metrics.snapshot(true).phase(WalSyncKind::Append);
                        assert!(phase.failed_count <= phase.count);
                        assert!(phase.sync_data_micros_max <= phase.sync_data_micros_total);
                        assert!(
                            phase.namespace_sync_micros_max <= phase.namespace_sync_micros_total
                        );
                        assert!(phase.total_micros_max <= phase.total_micros_total);
                        assert!(
                            phase
                                .sync_data_micros_total
                                .saturating_add(phase.namespace_sync_micros_total)
                                <= phase.total_micros_total
                        );
                        assert!(phase.total_micros_max >= phase.sync_data_micros_max);
                        assert!(phase.total_micros_max >= phase.namespace_sync_micros_max);
                        assert_eq!(phase.wal_bytes_total, phase.count * 128);
                        observations += 1;
                    }
                })
            })
            .collect();

        for w in writers {
            w.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
        for r in readers {
            r.join().unwrap();
        }
        let final_phase = metrics.snapshot(true).phase(WalSyncKind::Append);
        assert_eq!(final_phase.count, 40_000);
        assert_eq!(final_phase.wal_bytes_total, 40_000 * 128);
    }
}
