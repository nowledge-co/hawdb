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

/// Column-level LWW register state keyed by stable logical `column_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnLwwState<V> {
    pub value: V,
    pub hlc: Hlc,
}

/// Causal row clock supporting column-level LWW merge, row tombstones, and
/// anti-resurrection enforcement against a database-level `tombstone_gc_hlc`.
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

    pub const fn row_delete_hlc(&self) -> Hlc {
        self.row_delete_hlc
    }

    /// Merge a column write under the database's `tombstone_gc_hlc` floor.
    ///
    /// Writes shadowed by either `gc_floor` or an existing `row_delete_hlc`
    /// are rejected without mutating stored state. Returns `true` if the
    /// incoming write superseded the stored column state.
    pub fn apply_put_column(&mut self, column_id: u32, value: V, ts: Hlc, gc_floor: Hlc) -> bool {
        let floor = self.row_delete_hlc.max(gc_floor);
        if ts <= floor {
            return false;
        }
        let supersedes = self
            .columns
            .get(&column_id)
            .is_none_or(|existing| ts > existing.hlc);
        if supersedes {
            self.columns
                .insert(column_id, ColumnLwwState { value, hlc: ts });
            true
        } else {
            false
        }
    }

    /// Merge a row deletion tombstone and drop any columns shadowed by it so
    /// the in-memory representation remains canonical under any delivery order.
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

    /// Resolve the visible value of `column_id`, suppressing entries shadowed by
    /// either `row_delete_hlc` or `gc_floor`.
    pub fn visible_column(&self, column_id: u32, gc_floor: Hlc) -> Option<&V> {
        let floor = self.row_delete_hlc.max(gc_floor);
        self.columns
            .get(&column_id)
            .filter(|state| state.hlc > floor)
            .map(|state| &state.value)
    }

    pub fn is_visible(&self, gc_floor: Hlc) -> bool {
        let floor = self.row_delete_hlc.max(gc_floor);
        self.columns.values().any(|state| state.hlc > floor)
    }

    /// Physically compact dead columns and tombstones `<= new_gc_floor`, as well
    /// as columns already shadowed by a surviving `row_delete_hlc`.
    pub fn compact_tombstones(&mut self, new_gc_floor: Hlc) {
        let effective_floor = self.row_delete_hlc.max(new_gc_floor);
        if self.row_delete_hlc <= new_gc_floor {
            self.row_delete_hlc = Hlc::ZERO;
        }
        self.columns.retain(|_, state| state.hlc > effective_floor);
    }

    /// State-based ACI merge combining `other` into `self` under `gc_floor`.
    pub fn merge(&mut self, other: Self, gc_floor: Hlc) {
        let combined_delete = self.row_delete_hlc.max(other.row_delete_hlc);
        let effective_floor = combined_delete.max(gc_floor);
        self.row_delete_hlc = if combined_delete > gc_floor {
            combined_delete
        } else {
            Hlc::ZERO
        };
        self.columns.retain(|_, state| state.hlc > effective_floor);
        for (column_id, state) in other.columns {
            self.apply_put_column(column_id, state.value, state.hlc, gc_floor);
        }
    }
}

impl<V: Clone> CausalRowClock<V> {
    /// Borrowed variant of [`Self::merge`] for callers retaining `other`.
    pub fn merge_from(&mut self, other: &Self, gc_floor: Hlc) {
        self.merge(other.clone(), gc_floor);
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
        a.apply_put_column(1, "title", t1, Hlc::ZERO);
        a.apply_put_column(2, "active", t2, Hlc::ZERO);

        // Order B: col2@t2, col1@t1 -> identical state.
        let mut b = CausalRowClock::new();
        b.apply_put_column(2, "active", t2, Hlc::ZERO);
        b.apply_put_column(1, "title", t1, Hlc::ZERO);
        assert_eq!(a, b);
        assert_eq!(a.visible_column(1, Hlc::ZERO), Some(&"title"));
        assert_eq!(a.visible_column(2, Hlc::ZERO), Some(&"active"));

        // Delete at t_del, then compact tombstone advancing gc_floor = t_del.
        a.apply_delete_row(t_del, Hlc::ZERO);
        assert!(!a.is_visible(Hlc::ZERO));
        a.compact_tombstones(t_del);
        assert_eq!(a.row_delete_hlc(), Hlc::ZERO);

        // Stale pre-GC offline write (t_stale <= t_del) MUST NOT resurrect the row.
        assert!(!a.apply_put_column(1, "zombie", t_stale, t_del));
        assert!(!a.is_visible(t_del));

        // Strictly newer write (t_new > t_del) succeeds cleanly.
        assert!(a.apply_put_column(1, "reborn", t_new, t_del));
        assert_eq!(a.visible_column(1, t_del), Some(&"reborn"));
        assert_eq!(a.visible_column(2, t_del), None);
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
    fn causal_row_clock_merge_is_aci_and_prunes_shadowed_columns_in_all_orders() {
        let t_old = Hlc::new(15, 0, SiteId(1));
        let t_del = Hlc::new(20, 0, SiteId(2));
        let t_new = Hlc::new(25, 0, SiteId(3));

        // Put before delete vs delete before put produce identical canonical state.
        let mut put_then_del = CausalRowClock::new();
        assert!(put_then_del.apply_put_column(1, "old", t_old, Hlc::ZERO));
        assert!(put_then_del.apply_delete_row(t_del, Hlc::ZERO));
        assert!(put_then_del.apply_put_column(1, "new", t_new, Hlc::ZERO));

        let mut del_then_put = CausalRowClock::new();
        assert!(del_then_put.apply_delete_row(t_del, Hlc::ZERO));
        assert!(!del_then_put.apply_put_column(1, "old", t_old, Hlc::ZERO));
        assert!(del_then_put.apply_put_column(1, "new", t_new, Hlc::ZERO));
        assert_eq!(put_then_del, del_then_put);

        // State-based merge satisfies commutativity, associativity, and idempotence.
        let mut a = CausalRowClock::new();
        a.apply_put_column(1, "a1", Hlc::new(10, 0, SiteId(1)), Hlc::ZERO);
        a.apply_delete_row(Hlc::new(12, 0, SiteId(1)), Hlc::ZERO);

        let mut b = CausalRowClock::new();
        b.apply_put_column(1, "b1", Hlc::new(14, 0, SiteId(2)), Hlc::ZERO);
        b.apply_put_column(2, "b2", Hlc::new(11, 0, SiteId(2)), Hlc::ZERO);

        let mut c = CausalRowClock::new();
        c.apply_put_column(2, "c2", Hlc::new(16, 0, SiteId(3)), Hlc::ZERO);

        let gc = Hlc::new(12, 0, SiteId(1));

        // Commutativity: merge(a, b) == merge(b, a)
        let mut ab = a.clone();
        ab.merge_from(&b, gc);
        let mut ba = b.clone();
        ba.merge_from(&a, gc);
        assert_eq!(ab, ba);
        assert_eq!(ab.row_delete_hlc(), Hlc::ZERO);
        assert_eq!(ab.visible_column(1, gc), Some(&"b1"));
        assert_eq!(ab.visible_column(2, gc), None);

        // Associativity: merge(merge(a, b), c) == merge(a, merge(b, c))
        let mut ab_c = ab.clone();
        ab_c.merge_from(&c, gc);
        let mut bc = b.clone();
        bc.merge_from(&c, gc);
        let mut a_bc = a.clone();
        a_bc.merge_from(&bc, gc);
        assert_eq!(ab_c, a_bc);

        // Idempotence: merge(ab_c, ab_c) == ab_c
        let mut idem = ab_c.clone();
        idem.merge_from(&ab_c, gc);
        assert_eq!(idem, ab_c);
    }
}
