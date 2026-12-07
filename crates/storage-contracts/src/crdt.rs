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

//! Pure Layer-1 CRDT clocking and merge primitives shared identically by
//! embedded HawDB and HawDB Cloud (`SkeinCloudCrdtSync.tla`).
//!
//! All merge operators are commutative, associative, and idempotent (ACI) and
//! enforce the `O(1)` anti-resurrection `tombstone_gc_hlc` floor plus the
//! Delete-Wins endpoint visibility invariant for property graphs.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::{self, Display, Formatter};

/// Globally unique replica/device identifier used as the deterministic HLC tie-breaker.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct SiteId(pub u128);

/// Hybrid Logical Clock providing causal tracking and a strict total order.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Hlc {
    pub wall_ms: u64,
    pub logical: u32,
    pub site_id: SiteId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HlcClockError {
    ExcessiveFutureDrift {
        remote_wall_ms: u64,
        physical_now_ms: u64,
        max_skew_ms: u64,
    },
    LogicalCounterOverflow,
}

impl Display for HlcClockError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExcessiveFutureDrift {
                remote_wall_ms,
                physical_now_ms,
                max_skew_ms,
            } => write!(
                formatter,
                "remote HLC wall_ms {remote_wall_ms} exceeds physical clock {physical_now_ms} + max_skew {max_skew_ms}"
            ),
            Self::LogicalCounterOverflow => {
                formatter.write_str("HLC logical counter overflowed u32::MAX")
            }
        }
    }
}

impl std::error::Error for HlcClockError {}

impl Hlc {
    pub const ZERO: Self = Self {
        wall_ms: 0,
        logical: 0,
        site_id: SiteId(0),
    };

    pub const fn new(wall_ms: u64, logical: u32, site_id: SiteId) -> Self {
        Self {
            wall_ms,
            logical,
            site_id,
        }
    }

    /// Generate the next strictly monotonic timestamp for a local event.
    pub fn tick_local(
        &mut self,
        physical_now_ms: u64,
        local_site: SiteId,
    ) -> Result<Self, HlcClockError> {
        if physical_now_ms > self.wall_ms {
            self.wall_ms = physical_now_ms;
            self.logical = 0;
        } else {
            self.logical = self
                .logical
                .checked_add(1)
                .ok_or(HlcClockError::LogicalCounterOverflow)?;
        }
        self.site_id = local_site;
        Ok(*self)
    }

    /// Observe a remote timestamp, rejecting clocks skewed beyond `max_skew_ms`.
    pub fn observe_remote(
        &mut self,
        remote: Self,
        physical_now_ms: u64,
        local_site: SiteId,
        max_skew_ms: u64,
    ) -> Result<Self, HlcClockError> {
        if remote.wall_ms > physical_now_ms.saturating_add(max_skew_ms) {
            return Err(HlcClockError::ExcessiveFutureDrift {
                remote_wall_ms: remote.wall_ms,
                physical_now_ms,
                max_skew_ms,
            });
        }
        let max_wall = self.wall_ms.max(remote.wall_ms).max(physical_now_ms);
        let next_logical = if max_wall == self.wall_ms && max_wall == remote.wall_ms {
            self.logical
                .max(remote.logical)
                .checked_add(1)
                .ok_or(HlcClockError::LogicalCounterOverflow)?
        } else if max_wall == self.wall_ms {
            self.logical
                .checked_add(1)
                .ok_or(HlcClockError::LogicalCounterOverflow)?
        } else if max_wall == remote.wall_ms {
            remote
                .logical
                .checked_add(1)
                .ok_or(HlcClockError::LogicalCounterOverflow)?
        } else {
            0
        };
        self.wall_ms = max_wall;
        self.logical = next_logical;
        self.site_id = local_site;
        Ok(*self)
    }
}

/// Error returned when merging invalid CRDT operations or states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrdtMergeError {
    /// Two distinct values claimed the exact same `(column_id, Hlc)` write identity.
    ///
    /// Valid HLC clocks assign a strictly unique `(wall_ms, logical, site_id)` to
    /// each distinct write; conflicting payloads at an identical HLC violate
    /// operation identity and would break order-independent ACI merging.
    ConflictingValueAtSameHlc { column_id: u32, hlc: Hlc },
}

impl Display for CrdtMergeError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConflictingValueAtSameHlc { column_id, hlc } => write!(
                formatter,
                "conflicting CRDT values for column {column_id} at identical HLC ({}, {}, {})",
                hlc.wall_ms, hlc.logical, hlc.site_id.0
            ),
        }
    }
}

impl std::error::Error for CrdtMergeError {}

/// Outcome of evaluating a row against a database-level `tombstone_gc_hlc`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCompactionDisposition {
    /// Row still holds live columns or a tombstone above `gc_floor` and must be retained.
    Retain,
    /// Row has no live columns and its tombstone is at or below `gc_floor`.
    ///
    /// The enclosing table store may physically reclaim this row entry while
    /// relying on the database-level `tombstone_gc_hlc` (and seeding any future
    /// materialization with [`CausalRowClock::with_anti_resurrection_floor`]) to
    /// reject delayed pre-GC writes, deletes, and stale states.
    Reclaimable,
}

/// Column-level LWW register state keyed by stable logical `column_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnLwwState<V> {
    pub value: V,
    pub hlc: Hlc,
}

/// Causal row clock supporting column-level LWW merge, row tombstones, and
/// anti-resurrection enforcement against a database-level `tombstone_gc_hlc`.
///
/// Materialized live columns remain visible regardless of how high the
/// database-wide `tombstone_gc_hlc` advances due to unrelated row deletions;
/// `gc_floor` gates only incoming stale operations and physical reclamation of
/// already-dead row tombstones.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CausalRowClock<V> {
    columns: BTreeMap<u32, ColumnLwwState<V>>,
    row_delete_hlc: Hlc,
}

impl<V> CausalRowClock<V> {
    pub fn new() -> Self {
        Self {
            columns: BTreeMap::new(),
            row_delete_hlc: Hlc::ZERO,
        }
    }

    /// Construct an empty row seeded with `gc_floor` as its anti-resurrection
    /// tombstone floor.
    ///
    /// Use this when materializing a previously reclaimed (absent) row key in a
    /// database whose `tombstone_gc_hlc` has already advanced to `gc_floor`, so
    /// subsequent state merges with delayed pre-GC replicas cannot resurrect
    /// columns written at or below `gc_floor`.
    pub fn with_anti_resurrection_floor(gc_floor: Hlc) -> Self {
        Self {
            columns: BTreeMap::new(),
            row_delete_hlc: gc_floor,
        }
    }

    pub const fn row_delete_hlc(&self) -> Hlc {
        self.row_delete_hlc
    }

    /// Merge a column write under the database's `tombstone_gc_hlc` floor.
    ///
    /// - Writes shadowed by `self.row_delete_hlc` are ignored (`Ok(false)`).
    /// - Re-delivering the same `(column_id, ts, value)` is idempotent (`Ok(false)`),
    ///   whereas a different value at the exact same live HLC is rejected with
    ///   [`CrdtMergeError::ConflictingValueAtSameHlc`].
    /// - Stale incoming writes with `ts <= gc_floor` are rejected (`Ok(false)`)
    ///   without disturbing already-materialized live columns.
    /// - Returns `Ok(true)` if the incoming write superseded the stored column state.
    pub fn apply_put_column(
        &mut self,
        column_id: u32,
        value: V,
        ts: Hlc,
        gc_floor: Hlc,
    ) -> Result<bool, CrdtMergeError>
    where
        V: PartialEq,
    {
        if ts <= self.row_delete_hlc {
            return Ok(false);
        }
        if let Some(existing) = self.columns.get(&column_id)
            && existing.hlc > self.row_delete_hlc
            && existing.hlc == ts
        {
            if existing.value == value {
                return Ok(false);
            }
            return Err(CrdtMergeError::ConflictingValueAtSameHlc { column_id, hlc: ts });
        }
        if ts <= gc_floor {
            return Ok(false);
        }
        let supersedes = self
            .columns
            .get(&column_id)
            .is_none_or(|existing| existing.hlc <= self.row_delete_hlc || ts > existing.hlc);
        if supersedes {
            self.columns
                .insert(column_id, ColumnLwwState { value, hlc: ts });
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Merge a row deletion tombstone and drop any columns shadowed by it so
    /// the in-memory representation remains canonical under any delivery order.
    ///
    /// Incoming deletes with `ts <= max(self.row_delete_hlc, gc_floor)` are
    /// rejected as stale or already superseded without mutating live columns.
    pub fn apply_delete_row(&mut self, ts: Hlc, gc_floor: Hlc) -> bool {
        let effective = self.row_delete_hlc.max(gc_floor);
        if ts > effective {
            self.row_delete_hlc = ts;
            self.columns.retain(|_, state| state.hlc > ts);
            true
        } else {
            false
        }
    }

    /// Resolve the visible value of `column_id`.
    ///
    /// Live materialized columns remain visible regardless of the database's
    /// `tombstone_gc_hlc`; only a row tombstone `self.row_delete_hlc >= state.hlc`
    /// hides a column.
    pub fn visible_column(&self, column_id: u32) -> Option<&V> {
        self.columns
            .get(&column_id)
            .filter(|state| state.hlc > self.row_delete_hlc)
            .map(|state| &state.value)
    }

    /// Whether this row has at least one live materialized column.
    pub fn is_visible(&self) -> bool {
        self.columns
            .values()
            .any(|state| state.hlc > self.row_delete_hlc)
    }

    /// Prune columns shadowed by `self.row_delete_hlc` while retaining all live
    /// columns regardless of `new_gc_floor`, and classify whether this row entry
    /// is now a dead tombstone eligible for physical reclamation.
    ///
    /// `self.row_delete_hlc` is intentionally preserved on the in-memory struct
    /// so retained rows (including deleted-then-reborn rows) and any still-held
    /// dead row continue to reject stale writes and states across merges.
    pub fn compact_tombstones(&mut self, new_gc_floor: Hlc) -> RowCompactionDisposition {
        self.columns
            .retain(|_, state| state.hlc > self.row_delete_hlc);
        if self.columns.is_empty() && self.row_delete_hlc <= new_gc_floor {
            RowCompactionDisposition::Reclaimable
        } else {
            RowCompactionDisposition::Retain
        }
    }

    /// State-based ACI merge combining `other` into `self`.
    ///
    /// Validates equal-HLC value agreement across surviving columns before
    /// mutating `self`, so invalid HLC identity collisions are rejected
    /// symmetrically in either merge order without partial state corruption.
    pub fn merge(&mut self, other: Self) -> Result<(), CrdtMergeError>
    where
        V: PartialEq,
    {
        let combined_delete = self.row_delete_hlc.max(other.row_delete_hlc);
        for (column_id, incoming) in &other.columns {
            if incoming.hlc <= combined_delete {
                continue;
            }
            if let Some(existing) = self.columns.get(column_id)
                && existing.hlc > combined_delete
                && existing.hlc == incoming.hlc
                && existing.value != incoming.value
            {
                return Err(CrdtMergeError::ConflictingValueAtSameHlc {
                    column_id: *column_id,
                    hlc: incoming.hlc,
                });
            }
        }

        self.row_delete_hlc = combined_delete;
        self.columns.retain(|_, state| state.hlc > combined_delete);
        for (column_id, incoming) in other.columns {
            if incoming.hlc <= combined_delete {
                continue;
            }
            let supersedes = self
                .columns
                .get(&column_id)
                .is_none_or(|existing| incoming.hlc > existing.hlc);
            if supersedes {
                self.columns.insert(column_id, incoming);
            }
        }
        Ok(())
    }
}

impl<V: Clone + PartialEq> CausalRowClock<V> {
    /// Borrowed variant of [`Self::merge`] for callers retaining `other`.
    pub fn merge_from(&mut self, other: &Self) -> Result<(), CrdtMergeError> {
        self.merge(other.clone())
    }
}

/// Delete-Wins endpoint visibility helper for OR-Graph CRDT projections.
///
/// Guarantees bidirectional adjacency parity and zero dangling edges: an edge
/// is visible iff the edge itself is alive AND both endpoints are currently
/// alive, even when `edge_create_hlc > endpoint_delete_hlc`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GraphEndpointVisibility;

impl GraphEndpointVisibility {
    pub fn is_alive(create_hlc: Hlc, delete_hlc: Hlc) -> bool {
        create_hlc != Hlc::ZERO && create_hlc > delete_hlc
    }

    pub fn edge_is_visible(
        src_create_hlc: Hlc,
        src_delete_hlc: Hlc,
        dst_create_hlc: Hlc,
        dst_delete_hlc: Hlc,
        edge_create_hlc: Hlc,
        edge_delete_hlc: Hlc,
    ) -> bool {
        Self::is_alive(src_create_hlc, src_delete_hlc)
            && Self::is_alive(dst_create_hlc, dst_delete_hlc)
            && Self::is_alive(edge_create_hlc, edge_delete_hlc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hlc_advances_monotonically_and_rejects_excessive_drift() {
        let mut clock = Hlc::ZERO;
        let t1 = clock.tick_local(100, SiteId(1)).unwrap();
        let t2 = clock.tick_local(100, SiteId(1)).unwrap();
        assert!(t2 > t1);
        assert_eq!(t2.logical, 1);

        let remote = Hlc::new(150, 4, SiteId(2));
        let t3 = clock.observe_remote(remote, 120, SiteId(1), 60).unwrap();
        assert_eq!(t3.wall_ms, 150);
        assert_eq!(t3.logical, 5);

        let skewed = Hlc::new(500, 0, SiteId(2));
        assert!(matches!(
            clock.observe_remote(skewed, 120, SiteId(1), 60),
            Err(HlcClockError::ExcessiveFutureDrift { .. })
        ));
    }

    #[test]
    fn column_lww_merge_is_commutative_and_enforces_gc_anti_resurrection() {
        let t1 = Hlc::new(10, 0, SiteId(1));
        let t2 = Hlc::new(10, 0, SiteId(2));
        let t_del = Hlc::new(20, 0, SiteId(1));
        let t_stale = Hlc::new(15, 0, SiteId(2));
        let t_new = Hlc::new(25, 0, SiteId(2));

        // Order A: col1@t1, col2@t2 -> both visible (column-level merge).
        let mut a = CausalRowClock::new();
        assert_eq!(a.apply_put_column(1, "title", t1, Hlc::ZERO), Ok(true));
        assert_eq!(a.apply_put_column(2, "active", t2, Hlc::ZERO), Ok(true));

        // Order B: col2@t2, col1@t1 -> identical state.
        let mut b = CausalRowClock::new();
        assert_eq!(b.apply_put_column(2, "active", t2, Hlc::ZERO), Ok(true));
        assert_eq!(b.apply_put_column(1, "title", t1, Hlc::ZERO), Ok(true));
        assert_eq!(a, b);
        assert_eq!(a.visible_column(1), Some(&"title"));
        assert_eq!(a.visible_column(2), Some(&"active"));

        // Delete at t_del, then compact tombstone advancing gc_floor = t_del.
        assert!(a.apply_delete_row(t_del, Hlc::ZERO));
        assert!(!a.is_visible());
        assert_eq!(
            a.compact_tombstones(t_del),
            RowCompactionDisposition::Reclaimable
        );
        // Retained in-memory object keeps its tombstone evidence.
        assert_eq!(a.row_delete_hlc(), t_del);

        // Stale pre-GC offline write (t_stale <= t_del) MUST NOT resurrect the row.
        assert_eq!(a.apply_put_column(1, "zombie", t_stale, t_del), Ok(false));
        assert!(!a.apply_delete_row(t_stale, t_del));
        assert!(!a.is_visible());

        // Even a stale state merge from a replica that never observed t_del cannot resurrect it.
        assert_eq!(a.merge_from(&b), Ok(()));
        assert!(!a.is_visible());

        // Strictly newer write (t_new > t_del) succeeds cleanly.
        assert_eq!(a.apply_put_column(1, "reborn", t_new, t_del), Ok(true));
        assert_eq!(a.visible_column(1), Some(&"reborn"));
        assert_eq!(a.visible_column(2), None);
    }

    #[test]
    fn advancing_gc_floor_and_compaction_retains_unrelated_live_rows() {
        let t_live = Hlc::new(10, 0, SiteId(1));
        let t_stale_put = Hlc::new(15, 0, SiteId(2));
        let t_stale_del = Hlc::new(18, 0, SiteId(2));
        let t_gc_floor = Hlc::new(20, 0, SiteId(3));
        let t_fresh_put = Hlc::new(25, 0, SiteId(2));

        // Put column 1 at HLC 10 with floor 0 and no tombstone.
        let mut live_row = CausalRowClock::new();
        assert_eq!(
            live_row.apply_put_column(1, "still-alive", t_live, Hlc::ZERO),
            Ok(true)
        );
        assert!(live_row.is_visible());
        assert_eq!(live_row.visible_column(1), Some(&"still-alive"));

        // An unrelated tombstone advances the database floor to 20.
        // Compaction MUST retain the live value and keep the row visible.
        assert_eq!(
            live_row.compact_tombstones(t_gc_floor),
            RowCompactionDisposition::Retain
        );
        assert!(live_row.is_visible());
        assert_eq!(live_row.visible_column(1), Some(&"still-alive"));

        // Delayed stale puts/deletes <= gc_floor are rejected without harming live data.
        assert_eq!(
            live_row.apply_put_column(1, "stale-overwrite", t_stale_put, t_gc_floor),
            Ok(false)
        );
        assert_eq!(
            live_row.apply_put_column(2, "stale-col", t_stale_put, t_gc_floor),
            Ok(false)
        );
        assert!(!live_row.apply_delete_row(t_stale_del, t_gc_floor));
        assert_eq!(live_row.visible_column(1), Some(&"still-alive"));
        assert_eq!(live_row.visible_column(2), None);

        // Fresh writes > gc_floor merge alongside the retained pre-GC live column.
        assert_eq!(
            live_row.apply_put_column(2, "post-gc", t_fresh_put, t_gc_floor),
            Ok(true)
        );
        assert_eq!(live_row.visible_column(1), Some(&"still-alive"));
        assert_eq!(live_row.visible_column(2), Some(&"post-gc"));
    }

    #[test]
    fn multi_replica_gc_compaction_reclamation_and_delayed_stale_delivery() {
        #[derive(Clone, Default)]
        struct ReplicaTable {
            rows: BTreeMap<&'static str, CausalRowClock<&'static str>>,
            gc_floor: Hlc,
        }

        impl ReplicaTable {
            fn put(
                &mut self,
                row_key: &'static str,
                col: u32,
                val: &'static str,
                ts: Hlc,
            ) -> Result<bool, CrdtMergeError> {
                if let Some(row) = self.rows.get_mut(row_key) {
                    return row.apply_put_column(col, val, ts, self.gc_floor);
                }
                let mut candidate = CausalRowClock::with_anti_resurrection_floor(self.gc_floor);
                let applied = candidate.apply_put_column(col, val, ts, self.gc_floor)?;
                if applied {
                    self.rows.insert(row_key, candidate);
                }
                Ok(applied)
            }

            fn delete(&mut self, row_key: &'static str, ts: Hlc) -> bool {
                if let Some(row) = self.rows.get_mut(row_key) {
                    return row.apply_delete_row(ts, self.gc_floor);
                }
                let mut candidate = CausalRowClock::with_anti_resurrection_floor(self.gc_floor);
                let applied = candidate.apply_delete_row(ts, self.gc_floor);
                if applied {
                    self.rows.insert(row_key, candidate);
                }
                applied
            }

            fn advance_gc_and_compact(&mut self, new_gc_floor: Hlc) {
                self.gc_floor = self.gc_floor.max(new_gc_floor);
                let floor = self.gc_floor;
                self.rows.retain(|_, row| {
                    row.compact_tombstones(floor) == RowCompactionDisposition::Retain
                });
            }

            fn merge_row_state(
                &mut self,
                row_key: &'static str,
                incoming: &CausalRowClock<&'static str>,
            ) -> Result<(), CrdtMergeError> {
                if let Some(existing) = self.rows.get_mut(row_key) {
                    existing.merge_from(incoming)?;
                } else {
                    let mut seeded = CausalRowClock::with_anti_resurrection_floor(self.gc_floor);
                    seeded.merge_from(incoming)?;
                    if seeded.compact_tombstones(self.gc_floor) == RowCompactionDisposition::Retain
                    {
                        self.rows.insert(row_key, seeded);
                    }
                }
                Ok(())
            }
        }

        let t10 = Hlc::new(10, 0, SiteId(1));
        let t15 = Hlc::new(15, 0, SiteId(3));
        let t17 = Hlc::new(17, 0, SiteId(3));
        let t18 = Hlc::new(18, 0, SiteId(1));
        let t20 = Hlc::new(20, 0, SiteId(1));
        let t22 = Hlc::new(22, 0, SiteId(2));
        let t25 = Hlc::new(25, 0, SiteId(1));
        let t26 = Hlc::new(26, 0, SiteId(2));
        let t27 = Hlc::new(27, 0, SiteId(2));

        // Initial shared state across replicas A, B, and offline replica C:
        // - live_old: unrelated row written at HLC 10, never deleted.
        // - doomed: written at HLC 10, deleted at HLC 18, reclaimed at floor 20.
        // - reborn: written at HLC 10, deleted at HLC 18, reborn at HLC 25.
        // - recent_del: written at HLC 10, deleted at HLC 22 (> floor 20).
        let mut replica_a = ReplicaTable::default();
        for key in ["live_old", "doomed", "reborn", "recent_del"] {
            assert_eq!(replica_a.put(key, 1, "initial", t10), Ok(true));
        }
        let mut replica_b = replica_a.clone();
        let mut offline_c = replica_a.clone();

        // Replicas A & B observe deletions and rebirth before advancing GC floor to 20.
        for replica in [&mut replica_a, &mut replica_b] {
            assert!(replica.delete("doomed", t18));
            assert!(replica.delete("reborn", t18));
            assert_eq!(replica.put("reborn", 2, "reborn-v2", t25), Ok(true));
            assert!(replica.delete("recent_del", t22));
            replica.advance_gc_and_compact(t20);
        }

        // Verify post-compaction state on A & B:
        // - live_old survived compaction untouched.
        // - doomed was physically reclaimed (removed from map).
        // - reborn survived with its tombstone anti-resurrection floor (18) intact.
        // - recent_del was retained because its tombstone (22) > gc_floor (20).
        for replica in [&replica_a, &replica_b] {
            assert_eq!(
                replica
                    .rows
                    .get("live_old")
                    .and_then(|r| r.visible_column(1)),
                Some(&"initial")
            );
            assert!(!replica.rows.contains_key("doomed"));
            assert_eq!(
                replica.rows.get("reborn").and_then(|r| r.visible_column(1)),
                None
            );
            assert_eq!(
                replica.rows.get("reborn").and_then(|r| r.visible_column(2)),
                Some(&"reborn-v2")
            );
            assert_eq!(
                replica
                    .rows
                    .get("reborn")
                    .map(CausalRowClock::row_delete_hlc),
                Some(t18)
            );
            assert!(replica.rows.contains_key("recent_del"));
            assert!(!replica.rows["recent_del"].is_visible());
        }

        // Offline replica C never observed the deletes and generated delayed pre-GC writes/deletes.
        assert_eq!(offline_c.put("doomed", 2, "zombie-col", t15), Ok(true));
        assert_eq!(offline_c.put("reborn", 1, "zombie-old-col", t15), Ok(true));
        assert!(offline_c.delete("live_old", t17));

        // Delayed op-based delivery from offline C MUST be rejected on A & B.
        assert_eq!(replica_a.put("doomed", 2, "zombie-col", t15), Ok(false));
        assert!(!replica_a.rows.contains_key("doomed"));
        assert_eq!(replica_a.put("reborn", 1, "zombie-old-col", t15), Ok(false));
        assert!(!replica_a.delete("live_old", t17));
        assert_eq!(
            replica_a.rows["live_old"].visible_column(1),
            Some(&"initial")
        );

        // Concurrent post-GC writes on A and B plus rebirth of previously reclaimed `doomed`.
        assert_eq!(replica_a.put("live_old", 2, "from-a", t25), Ok(true));
        assert_eq!(replica_b.put("live_old", 3, "from-b", t26), Ok(true));
        assert_eq!(replica_b.put("doomed", 1, "reborn-after-gc", t27), Ok(true));

        // State-based merge of delayed pre-GC states from offline C into compacted A & B
        // MUST NOT resurrect doomed or reborn pre-GC columns.
        assert_eq!(
            replica_a.merge_row_state("doomed", &offline_c.rows["doomed"]),
            Ok(())
        );
        assert!(!replica_a.rows.contains_key("doomed"));
        assert_eq!(
            replica_b.merge_row_state("doomed", &offline_c.rows["doomed"]),
            Ok(())
        );
        assert_eq!(
            replica_b.rows["doomed"].visible_column(1),
            Some(&"reborn-after-gc")
        );
        assert_eq!(replica_b.rows["doomed"].visible_column(2), None);
        assert_eq!(
            replica_a.merge_row_state("reborn", &offline_c.rows["reborn"]),
            Ok(())
        );
        assert_eq!(replica_a.rows["reborn"].visible_column(1), None);
        assert_eq!(
            replica_a.rows["reborn"].visible_column(2),
            Some(&"reborn-v2")
        );

        // Bidirectional state merge between synced replicas A and B converges identically
        // while preserving live_old's pre-GC column 1 alongside post-GC columns 2 and 3.
        let mut merged_ab = replica_a.clone();
        for (key, row) in &replica_b.rows {
            assert_eq!(merged_ab.merge_row_state(key, row), Ok(()));
        }
        let mut merged_ba = replica_b.clone();
        for (key, row) in &replica_a.rows {
            assert_eq!(merged_ba.merge_row_state(key, row), Ok(()));
        }
        assert_eq!(merged_ab.rows, merged_ba.rows);
        assert_eq!(
            merged_ab.rows["live_old"].visible_column(1),
            Some(&"initial")
        );
        assert_eq!(
            merged_ab.rows["live_old"].visible_column(2),
            Some(&"from-a")
        );
        assert_eq!(
            merged_ab.rows["live_old"].visible_column(3),
            Some(&"from-b")
        );
        assert_eq!(
            merged_ab.rows["doomed"].visible_column(1),
            Some(&"reborn-after-gc")
        );
        assert_eq!(merged_ab.rows["doomed"].visible_column(2), None);
    }

    #[test]
    fn graph_endpoint_filter_hides_dangling_edges_even_with_higher_edge_hlc() {
        let node_created = Hlc::new(1, 0, SiteId(1));
        let node_deleted = Hlc::new(10, 0, SiteId(1));
        let dst_created = Hlc::new(1, 0, SiteId(1));
        let edge_created_later = Hlc::new(20, 0, SiteId(2));

        assert!(GraphEndpointVisibility::edge_is_visible(
            node_created,
            Hlc::ZERO,
            dst_created,
            Hlc::ZERO,
            edge_created_later,
            Hlc::ZERO,
        ));

        // Once src node is deleted, edge is hidden even though edge_created_later > node_deleted.
        assert!(!GraphEndpointVisibility::edge_is_visible(
            node_created,
            node_deleted,
            dst_created,
            Hlc::ZERO,
            edge_created_later,
            Hlc::ZERO,
        ));
    }

    #[test]
    fn causal_row_clock_merge_is_aci_and_rejects_equal_hlc_value_collisions() {
        let t_old = Hlc::new(15, 0, SiteId(1));
        let t_del = Hlc::new(20, 0, SiteId(2));
        let t_new = Hlc::new(25, 0, SiteId(3));

        // Put before delete vs delete before put produce identical canonical state.
        let mut put_then_del = CausalRowClock::new();
        assert_eq!(
            put_then_del.apply_put_column(1, "old", t_old, Hlc::ZERO),
            Ok(true)
        );
        assert!(put_then_del.apply_delete_row(t_del, Hlc::ZERO));
        assert_eq!(
            put_then_del.apply_put_column(1, "new", t_new, Hlc::ZERO),
            Ok(true)
        );

        let mut del_then_put = CausalRowClock::new();
        assert!(del_then_put.apply_delete_row(t_del, Hlc::ZERO));
        assert_eq!(
            del_then_put.apply_put_column(1, "old", t_old, Hlc::ZERO),
            Ok(false)
        );
        assert_eq!(
            del_then_put.apply_put_column(1, "new", t_new, Hlc::ZERO),
            Ok(true)
        );
        assert_eq!(put_then_del, del_then_put);

        // State-based merge satisfies commutativity, associativity, and idempotence.
        let mut a = CausalRowClock::new();
        assert_eq!(
            a.apply_put_column(1, "a1", Hlc::new(10, 0, SiteId(1)), Hlc::ZERO),
            Ok(true)
        );
        assert!(a.apply_delete_row(Hlc::new(12, 0, SiteId(1)), Hlc::ZERO));

        let mut b = CausalRowClock::new();
        assert_eq!(
            b.apply_put_column(1, "b1", Hlc::new(14, 0, SiteId(2)), Hlc::ZERO),
            Ok(true)
        );
        assert_eq!(
            b.apply_put_column(2, "b2", Hlc::new(11, 0, SiteId(2)), Hlc::ZERO),
            Ok(true)
        );

        let mut c = CausalRowClock::new();
        assert_eq!(
            c.apply_put_column(2, "c2", Hlc::new(16, 0, SiteId(3)), Hlc::ZERO),
            Ok(true)
        );

        // Commutativity: merge(a, b) == merge(b, a)
        let mut ab = a.clone();
        assert_eq!(ab.merge_from(&b), Ok(()));
        let mut ba = b.clone();
        assert_eq!(ba.merge_from(&a), Ok(()));
        assert_eq!(ab, ba);
        assert_eq!(ab.row_delete_hlc(), Hlc::new(12, 0, SiteId(1)));
        assert_eq!(ab.visible_column(1), Some(&"b1"));
        assert_eq!(ab.visible_column(2), None);

        // Associativity: merge(merge(a, b), c) == merge(a, merge(b, c))
        let mut ab_c = ab.clone();
        assert_eq!(ab_c.merge_from(&c), Ok(()));
        let mut bc = b.clone();
        assert_eq!(bc.merge_from(&c), Ok(()));
        let mut a_bc = a.clone();
        assert_eq!(a_bc.merge_from(&bc), Ok(()));
        assert_eq!(ab_c, a_bc);

        // Idempotence: merge(ab_c, ab_c) == ab_c
        let mut idem = ab_c.clone();
        assert_eq!(idem.merge_from(&ab_c), Ok(()));
        assert_eq!(idem, ab_c);

        // Equal-HLC duplicate with same value is idempotent.
        let dup_hlc = Hlc::new(30, 0, SiteId(9));
        let mut left = CausalRowClock::new();
        assert_eq!(
            left.apply_put_column(1, "same".to_string(), dup_hlc, Hlc::ZERO),
            Ok(true)
        );
        assert_eq!(
            left.apply_put_column(1, "same".to_string(), dup_hlc, Hlc::ZERO),
            Ok(false)
        );

        // Equal-HLC with conflicting value MUST fail both in apply_put_column and
        // symmetrically across deserialized state merges without mutating state.
        assert_eq!(
            left.apply_put_column(1, "conflict".to_string(), dup_hlc, Hlc::ZERO),
            Err(CrdtMergeError::ConflictingValueAtSameHlc {
                column_id: 1,
                hlc: dup_hlc,
            })
        );
        assert_eq!(left.visible_column(1).map(String::as_str), Some("same"));

        let mut right = CausalRowClock::new();
        assert_eq!(
            right.apply_put_column(1, "conflict".to_string(), dup_hlc, Hlc::ZERO),
            Ok(true)
        );
        assert_eq!(
            right.apply_put_column(
                2,
                "extra".to_string(),
                Hlc::new(31, 0, SiteId(9)),
                Hlc::ZERO
            ),
            Ok(true)
        );

        let left_deser: CausalRowClock<String> =
            serde_json::from_str(&serde_json::to_string(&left).unwrap()).unwrap();
        let right_deser: CausalRowClock<String> =
            serde_json::from_str(&serde_json::to_string(&right).unwrap()).unwrap();

        let mut lr = left_deser.clone();
        assert_eq!(
            lr.merge_from(&right_deser),
            Err(CrdtMergeError::ConflictingValueAtSameHlc {
                column_id: 1,
                hlc: dup_hlc,
            })
        );
        // Atomic failure: `lr` must not have partially absorbed column 2.
        assert_eq!(lr, left_deser);

        let mut rl = right_deser.clone();
        assert_eq!(
            rl.merge_from(&left_deser),
            Err(CrdtMergeError::ConflictingValueAtSameHlc {
                column_id: 1,
                hlc: dup_hlc,
            })
        );
        assert_eq!(rl, right_deser);
    }
}
