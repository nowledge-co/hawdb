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

//! Internal logical-lock metadata for the embedded transaction coordinator.
//!
//! The caller owns synchronization, conflict admission, waiting, and wakeups.
//! This module does not provide a standalone transaction manager.

use crate::relational::RelationalKey;
use hawdb_core::{HawDBError, Result};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::mem::size_of;
use std::ops::Bound;

#[cfg(test)]
mod differential;
mod scheduler;
pub use scheduler::LockScheduler;

pub const DEFAULT_LOCK_ESCALATION_ENTRIES_PER_TABLE: usize = 64;
pub(crate) const DEFAULT_MAX_LOCK_TABLE_ENTRIES: usize = 65_536;
pub(crate) const DEFAULT_MAX_LOCK_TABLE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LockMode {
    Shared,
    Exclusive,
    /// Compatible only with other optimistic commit holders. All writes must
    /// still be validated and published by one serialized commit sequencer.
    /// This is not a shared read lock and grants no permission to mutate data
    /// concurrently. The embedded coordinator uses it on the whole database.
    OptimisticCommit,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum LockNamespace {
    RelationalIndex { table: String, columns: Vec<String> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum GraphAllocationKind {
    Node,
    Relationship,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum GraphAdjacencyDirection {
    Outgoing,
    Incoming,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockTarget {
    Database,
    RelationalTable {
        table: String,
    },
    RelationalRange {
        namespace: LockNamespace,
        /// Lexicographic boundaries over complete keys. Short values delimit a
        /// prefix only with a successor-exclusive upper bound; Included(prefix)
        /// on both sides does not lock any longer key. Derive prefix intervals
        /// with RelationalKeyRange instead of treating bounds as wildcards.
        lower: Bound<RelationalKey>,
        upper: Bound<RelationalKey>,
    },
    GraphAllocation {
        kind: GraphAllocationKind,
    },
    GraphLabel {
        label: String,
    },
    GraphRelationshipType {
        rel_type: String,
    },
    GraphAllNodes,
    GraphNode {
        node_id: u64,
    },
    GraphAllRelationships,
    GraphRelationship {
        relationship_id: u64,
    },
    GraphAllNodeDeleteGuards,
    GraphNodeDeleteGuard {
        node_id: u64,
    },
    GraphAllAdjacency {
        direction: GraphAdjacencyDirection,
    },
    GraphAdjacency {
        node_id: u64,
        rel_type: Option<u32>,
        direction: GraphAdjacencyDirection,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockRequest {
    pub mode: LockMode,
    pub target: LockTarget,
}

impl LockRequest {
    pub fn database(mode: LockMode) -> Self {
        Self {
            mode,
            target: LockTarget::Database,
        }
    }

    pub fn relational_point(
        mode: LockMode,
        table: impl Into<String>,
        columns: Vec<String>,
        key: RelationalKey,
    ) -> Self {
        Self::relational_range(
            mode,
            table,
            columns,
            Bound::Included(key.clone()),
            Bound::Included(key),
        )
    }

    pub fn relational_table(mode: LockMode, table: impl Into<String>) -> Self {
        Self {
            mode,
            target: LockTarget::RelationalTable {
                table: table.into(),
            },
        }
    }

    pub fn relational_range(
        mode: LockMode,
        table: impl Into<String>,
        columns: Vec<String>,
        lower: Bound<RelationalKey>,
        upper: Bound<RelationalKey>,
    ) -> Self {
        Self {
            mode,
            target: LockTarget::RelationalRange {
                namespace: LockNamespace::RelationalIndex {
                    table: table.into(),
                    columns,
                },
                lower,
                upper,
            },
        }
    }

    pub fn graph_allocation(kind: GraphAllocationKind) -> Self {
        Self {
            mode: LockMode::Exclusive,
            target: LockTarget::GraphAllocation { kind },
        }
    }

    pub fn graph_node(mode: LockMode, node_id: u64) -> Self {
        Self {
            mode,
            target: LockTarget::GraphNode { node_id },
        }
    }

    pub fn graph_all_nodes(mode: LockMode) -> Self {
        Self {
            mode,
            target: LockTarget::GraphAllNodes,
        }
    }

    pub fn graph_label(mode: LockMode, label: impl Into<String>) -> Self {
        Self {
            mode,
            target: LockTarget::GraphLabel {
                label: label.into(),
            },
        }
    }

    pub fn graph_relationship_type(mode: LockMode, rel_type: impl Into<String>) -> Self {
        Self {
            mode,
            target: LockTarget::GraphRelationshipType {
                rel_type: rel_type.into(),
            },
        }
    }

    pub fn graph_relationship(mode: LockMode, relationship_id: u64) -> Self {
        Self {
            mode,
            target: LockTarget::GraphRelationship { relationship_id },
        }
    }

    pub fn graph_all_relationships(mode: LockMode) -> Self {
        Self {
            mode,
            target: LockTarget::GraphAllRelationships,
        }
    }

    pub fn graph_node_delete_guard(mode: LockMode, node_id: u64) -> Self {
        Self {
            mode,
            target: LockTarget::GraphNodeDeleteGuard { node_id },
        }
    }

    pub fn graph_all_node_delete_guards(mode: LockMode) -> Self {
        Self {
            mode,
            target: LockTarget::GraphAllNodeDeleteGuards,
        }
    }

    pub fn graph_all_adjacency(mode: LockMode, direction: GraphAdjacencyDirection) -> Self {
        Self {
            mode,
            target: LockTarget::GraphAllAdjacency { direction },
        }
    }

    pub fn graph_adjacency(
        mode: LockMode,
        node_id: u64,
        rel_type: Option<u32>,
        direction: GraphAdjacencyDirection,
    ) -> Self {
        Self {
            mode,
            target: LockTarget::GraphAdjacency {
                node_id,
                rel_type,
                direction,
            },
        }
    }

    pub fn acquisition_cmp(&self, other: &Self) -> Ordering {
        lock_target_cmp(&self.target, &other.target).then(other.mode.cmp(&self.mode))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct HeldLock {
    transaction_id: u64,
    request: LockRequest,
}

#[derive(Debug, Clone, Copy)]
struct LockTableLimits {
    max_entries: usize,
    max_bytes: usize,
    escalation_entries_per_table: usize,
}

impl Default for LockTableLimits {
    fn default() -> Self {
        Self {
            max_entries: DEFAULT_MAX_LOCK_TABLE_ENTRIES,
            max_bytes: DEFAULT_MAX_LOCK_TABLE_BYTES,
            escalation_entries_per_table: DEFAULT_LOCK_ESCALATION_ENTRIES_PER_TABLE,
        }
    }
}

#[derive(Debug, Default)]
pub struct LockTable {
    locks: Vec<HeldLock>,
    estimated_bytes: usize,
    limits: LockTableLimits,
}

impl LockTable {
    pub fn covers_all(&self, transaction_id: u64, requests: &[LockRequest]) -> bool {
        requests.iter().all(|request| {
            self.locks.iter().any(|held| {
                held.transaction_id == transaction_id
                    && mode_covers(held.request.mode, request.mode)
                    && target_covers(&held.request.target, &request.target)
            })
        })
    }

    pub fn blockers(&self, transaction_id: u64, request: &LockRequest) -> BTreeSet<u64> {
        self.locks
            .iter()
            .filter(|held| {
                held.transaction_id != transaction_id && requests_conflict(&held.request, request)
            })
            .map(|held| held.transaction_id)
            .collect()
    }

    pub fn normalized_request(&self, transaction_id: u64, request: LockRequest) -> LockRequest {
        match &request.target {
            LockTarget::RelationalRange { namespace, .. } => {
                let table = relational_namespace_table(namespace);
                let narrow_locks = self
                    .locks
                    .iter()
                    .filter(|held| {
                        held.transaction_id == transaction_id
                            && matches!(
                                &held.request.target,
                                LockTarget::RelationalRange { namespace, .. }
                                    if relational_namespace_table(namespace) == table
                            )
                    })
                    .collect::<Vec<_>>();
                if narrow_locks.len().saturating_add(1) <= self.limits.escalation_entries_per_table
                {
                    return request;
                }
                let mode = covering_mode(request.mode, &narrow_locks);
                LockRequest::relational_table(mode, table.to_string())
            }
            LockTarget::GraphNode { .. } => {
                let narrow_locks = self
                    .locks
                    .iter()
                    .filter(|held| {
                        held.transaction_id == transaction_id
                            && matches!(held.request.target, LockTarget::GraphNode { .. })
                    })
                    .collect::<Vec<_>>();
                if narrow_locks.len().saturating_add(1) <= self.limits.escalation_entries_per_table
                {
                    return request;
                }
                LockRequest::graph_all_nodes(covering_mode(request.mode, &narrow_locks))
            }
            LockTarget::GraphNodeDeleteGuard { .. } => {
                let narrow_locks = self
                    .locks
                    .iter()
                    .filter(|held| {
                        held.transaction_id == transaction_id
                            && matches!(
                                held.request.target,
                                LockTarget::GraphNodeDeleteGuard { .. }
                            )
                    })
                    .collect::<Vec<_>>();
                if narrow_locks.len().saturating_add(1) <= self.limits.escalation_entries_per_table
                {
                    return request;
                }
                LockRequest::graph_all_node_delete_guards(covering_mode(
                    request.mode,
                    &narrow_locks,
                ))
            }
            LockTarget::GraphRelationship { .. } => {
                let narrow_locks = self
                    .locks
                    .iter()
                    .filter(|held| {
                        held.transaction_id == transaction_id
                            && matches!(held.request.target, LockTarget::GraphRelationship { .. })
                    })
                    .collect::<Vec<_>>();
                if narrow_locks.len().saturating_add(1) <= self.limits.escalation_entries_per_table
                {
                    return request;
                }
                LockRequest::graph_all_relationships(covering_mode(request.mode, &narrow_locks))
            }
            LockTarget::GraphAdjacency {
                node_id,
                rel_type,
                direction,
            } => {
                let direction_locks = self
                    .locks
                    .iter()
                    .filter(|held| {
                        held.transaction_id == transaction_id
                            && matches!(
                                held.request.target,
                                LockTarget::GraphAdjacency {
                                    direction: held_direction,
                                    ..
                                } if held_direction == *direction
                            )
                    })
                    .collect::<Vec<_>>();
                let mut distinct_nodes = BTreeSet::from([*node_id]);
                for held in &direction_locks {
                    if let LockTarget::GraphAdjacency {
                        node_id: held_node_id,
                        ..
                    } = held.request.target
                    {
                        distinct_nodes.insert(held_node_id);
                    }
                }
                if distinct_nodes.len() > self.limits.escalation_entries_per_table {
                    return LockRequest::graph_all_adjacency(
                        covering_mode(request.mode, &direction_locks),
                        *direction,
                    );
                }
                if rel_type.is_some() {
                    let narrow_locks = direction_locks
                        .into_iter()
                        .filter(|held| {
                            matches!(
                                held.request.target,
                                LockTarget::GraphAdjacency {
                                    node_id: held_node_id,
                                    rel_type: Some(_),
                                    ..
                                } if held_node_id == *node_id
                            )
                        })
                        .collect::<Vec<_>>();
                    if narrow_locks.len().saturating_add(1)
                        > self.limits.escalation_entries_per_table
                    {
                        return LockRequest::graph_adjacency(
                            covering_mode(request.mode, &narrow_locks),
                            *node_id,
                            None,
                            *direction,
                        );
                    }
                }
                request
            }
            _ => request,
        }
    }

    pub fn grant(&mut self, transaction_id: u64, request: LockRequest) -> Result<()> {
        if self.locks.iter().any(|held| {
            held.transaction_id == transaction_id
                && mode_covers(held.request.mode, request.mode)
                && target_covers(&held.request.target, &request.target)
        }) {
            return Ok(());
        }
        let removed_bytes = self
            .locks
            .iter()
            .filter(|held| {
                held.transaction_id == transaction_id
                    && mode_covers(request.mode, held.request.mode)
                    && target_covers(&request.target, &held.request.target)
            })
            .map(held_lock_estimated_bytes)
            .sum::<usize>();
        let removed_entries = self
            .locks
            .iter()
            .filter(|held| {
                held.transaction_id == transaction_id
                    && mode_covers(request.mode, held.request.mode)
                    && target_covers(&request.target, &held.request.target)
            })
            .count();
        let added_bytes = lock_request_estimated_bytes(&request);
        let next_entries = self
            .locks
            .len()
            .saturating_sub(removed_entries)
            .saturating_add(1);
        let next_bytes = self
            .estimated_bytes
            .saturating_sub(removed_bytes)
            .saturating_add(added_bytes);
        if next_entries > self.limits.max_entries || next_bytes > self.limits.max_bytes {
            return Err(HawDBError::Execution(format!(
                "lock table resource budget exceeded: required_entries={next_entries} max_entries={} required_bytes={next_bytes} max_bytes={}; retry after competing transactions finish",
                self.limits.max_entries, self.limits.max_bytes
            )));
        }
        self.locks.retain(|held| {
            held.transaction_id != transaction_id
                || !mode_covers(request.mode, held.request.mode)
                || !target_covers(&request.target, &held.request.target)
        });
        self.locks.push(HeldLock {
            transaction_id,
            request,
        });
        self.estimated_bytes = next_bytes;
        Ok(())
    }

    pub fn release_transaction(&mut self, transaction_id: u64) {
        self.locks
            .retain(|held| held.transaction_id != transaction_id);
        self.estimated_bytes = self.locks.iter().map(held_lock_estimated_bytes).sum();
    }

    pub fn savepoint(&self, transaction_id: u64) -> Vec<LockRequest> {
        self.locks
            .iter()
            .filter(|held| held.transaction_id == transaction_id)
            .map(|held| held.request.clone())
            .collect()
    }

    pub fn restore_transaction(&mut self, transaction_id: u64, requests: Vec<LockRequest>) {
        self.release_transaction(transaction_id);
        self.locks
            .extend(requests.into_iter().map(|request| HeldLock {
                transaction_id,
                request,
            }));
        self.estimated_bytes = self.locks.iter().map(held_lock_estimated_bytes).sum();
    }

    #[cfg(test)]
    fn lock_count(&self) -> usize {
        self.locks.len()
    }

    #[cfg(test)]
    fn with_limits(limits: LockTableLimits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }
}

fn held_lock_estimated_bytes(held: &HeldLock) -> usize {
    lock_request_estimated_bytes(&held.request)
}

fn covering_mode(requested: LockMode, held: &[&HeldLock]) -> LockMode {
    if held.iter().any(|held| held.request.mode != requested) {
        // Shared and optimistic-commit modes are incomparable: each excludes
        // holders the other admits. Their only common covering mode is X.
        LockMode::Exclusive
    } else {
        requested
    }
}

fn lock_request_estimated_bytes(request: &LockRequest) -> usize {
    size_of::<HeldLock>().saturating_add(match &request.target {
        LockTarget::Database => 0,
        LockTarget::RelationalTable { table } => table.len(),
        LockTarget::RelationalRange {
            namespace,
            lower,
            upper,
        } => lock_namespace_estimated_bytes(namespace)
            .saturating_add(bound_estimated_bytes(lower))
            .saturating_add(bound_estimated_bytes(upper)),
        LockTarget::GraphAllocation { .. }
        | LockTarget::GraphAllNodes
        | LockTarget::GraphNode { .. }
        | LockTarget::GraphAllRelationships
        | LockTarget::GraphRelationship { .. }
        | LockTarget::GraphAllNodeDeleteGuards
        | LockTarget::GraphNodeDeleteGuard { .. }
        | LockTarget::GraphAllAdjacency { .. }
        | LockTarget::GraphAdjacency { .. } => 0,
        LockTarget::GraphLabel { label } => label.len(),
        LockTarget::GraphRelationshipType { rel_type } => rel_type.len(),
    })
}

fn lock_namespace_estimated_bytes(namespace: &LockNamespace) -> usize {
    match namespace {
        LockNamespace::RelationalIndex { table, columns } => table.len().saturating_add(
            columns
                .iter()
                .map(|column| size_of::<String>().saturating_add(column.len()))
                .sum(),
        ),
    }
}

fn bound_estimated_bytes(bound: &Bound<RelationalKey>) -> usize {
    let (Bound::Included(key) | Bound::Excluded(key)) = bound else {
        return 0;
    };
    size_of::<RelationalKey>().saturating_add(
        key.0
            .iter()
            .map(|value| {
                size_of::<crate::relational::RelationalValue>()
                    .saturating_add(value.estimated_payload_bytes())
            })
            .sum(),
    )
}

/// Largest queue for which waiters that only indirectly wait for a requester
/// are passed as well (see `LockWaitQueue::blockers_for_holder`).
pub const MAX_INDIRECT_WAITERS: usize = 64;

/// Bounded FIFO metadata for requests waiting on logical locks. One request
/// per transaction may wait at a time; callers serialize all operations with
/// the granted lock table. Compatible requests may pass older waiters.
#[derive(Debug, Default)]
pub struct LockWaitQueue {
    requests: VecDeque<HeldLock>,
    labels: BTreeMap<u64, String>,
    estimated_bytes: usize,
    limits: LockTableLimits,
}

impl LockWaitQueue {
    /// Associates a diagnostic label with `transaction_id` for deadlock error
    /// formatting (#2157). Cleared when [`Self::clear_label`] is called.
    pub fn set_label(&mut self, transaction_id: u64, label: impl Into<String>) {
        self.labels.insert(transaction_id, label.into());
    }

    pub fn clear_label(&mut self, transaction_id: u64) {
        self.labels.remove(&transaction_id);
    }

    pub(crate) fn wait_edge(
        &self,
        waiter: u64,
        blocker: u64,
    ) -> Option<hawdb_core::DeadlockWaitEdge> {
        let held = self
            .requests
            .iter()
            .find(|entry| entry.transaction_id == waiter)?;
        Some(hawdb_core::DeadlockWaitEdge {
            waiter,
            waiter_label: self.labels.get(&waiter).cloned(),
            blocker,
            blocker_label: self.labels.get(&blocker).cloned(),
            mode: lock_mode_label(held.request.mode).to_string(),
            target: redacted_lock_target(&held.request.target),
        })
    }
    pub fn enqueue(&mut self, transaction_id: u64, request: &LockRequest) -> Result<()> {
        if let Some(existing) = self
            .requests
            .iter()
            .find(|r| r.transaction_id == transaction_id)
        {
            if existing.request == *request {
                return Ok(());
            }
            return Err(HawDBError::Execution(
                "transaction already has a different pending lock request".into(),
            ));
        }
        let next_entries = self.requests.len().saturating_add(1);
        let next_bytes = self
            .estimated_bytes
            .saturating_add(lock_request_estimated_bytes(request));
        if next_entries > self.limits.max_entries || next_bytes > self.limits.max_bytes {
            return Err(HawDBError::Execution(format!(
                "lock wait queue resource budget exceeded: required_entries={next_entries} max_entries={} required_bytes={next_bytes} max_bytes={}; retry after competing transactions finish",
                self.limits.max_entries, self.limits.max_bytes,
            )));
        }
        self.requests.push_back(HeldLock {
            transaction_id,
            request: request.clone(),
        });
        self.estimated_bytes = next_bytes;
        Ok(())
    }

    pub fn remove(&mut self, transaction_id: u64) {
        if let Some(index) = self
            .requests
            .iter()
            .position(|r| r.transaction_id == transaction_id)
        {
            let removed = self
                .requests
                .remove(index)
                .expect("located pending request");
            self.estimated_bytes -= held_lock_estimated_bytes(&removed);
        }
    }

    /// A not-yet-enqueued requester is younger than every current waiter.
    pub fn blockers(&self, transaction_id: u64, request: &LockRequest) -> BTreeSet<u64> {
        self.requests
            .iter()
            .take_while(|r| r.transaction_id != transaction_id)
            .filter(|r| requests_conflict(&r.request, request))
            .map(|r| r.transaction_id)
            .collect()
    }

    /// Queue-order blockers of `request`, except older waiters that wait for
    /// `transaction_id`, directly (a lock it already holds) or indirectly.
    ///
    /// FIFO priority exists so that arrivals cannot starve an older waiter.
    /// A requester that holds what the older waiter is waiting for is not an
    /// arrival that starves it: queueing the requester behind that waiter
    /// would make a certain cycle (requester -> waiter -> requester), for
    /// example a maintenance `Database` exclusive request queued behind a user
    /// transaction's row lock, which then asks for another lock. Letting the
    /// holder proceed cannot starve the waiter: the set of holders it waits for
    /// only shrinks, because new conflicting requests queue behind it.
    pub fn blockers_for_holder(
        &self,
        transaction_id: u64,
        request: &LockRequest,
        locks: &LockTable,
    ) -> BTreeSet<u64> {
        if self.requests.len() > MAX_INDIRECT_WAITERS {
            return self
                .direct_blockers(transaction_id, request, locks)
                .collect();
        }
        let mut reaching = None;
        self.requests
            .iter()
            .take_while(|r| r.transaction_id != transaction_id)
            .filter(|r| requests_conflict(&r.request, request))
            .filter(|r| {
                !reaching
                    .get_or_insert_with(|| {
                        self.plain_edges(locks, transaction_id)
                            .reaching(transaction_id)
                    })
                    .contains(&r.transaction_id)
            })
            .map(|r| r.transaction_id)
            .collect()
    }

    // A large queue only needs the requester's grants. Build this list once,
    // and only if a conflicting older request actually exists.
    fn direct_blockers<'a>(
        &'a self,
        id: u64,
        request: &'a LockRequest,
        locks: &'a LockTable,
    ) -> impl Iterator<Item = u64> + 'a {
        let mut owned = None;
        self.requests
            .iter()
            .take_while(move |r| r.transaction_id != id)
            .filter(move |r| requests_conflict(&r.request, request))
            .filter(move |r| {
                let held = owned.get_or_insert_with(|| {
                    locks
                        .locks
                        .iter()
                        .filter(|h| h.transaction_id == id)
                        .map(|h| &h.request)
                        .collect::<Vec<_>>()
                });
                !held.iter().any(|h| requests_conflict(h, &r.request))
            })
            .map(|r| r.transaction_id)
    }

    /// Only queued owners can extend a path. For a requester outside the
    /// queue, one extra mask records waiters blocked by its grants.
    fn plain_edges(&self, locks: &LockTable, target: u64) -> PlainEdges {
        assert!(self.requests.len() <= MAX_INDIRECT_WAITERS);
        let ids: Vec<_> = self.requests.iter().map(|r| r.transaction_id).collect();
        let mut out = vec![0_u64; ids.len()];
        let mut hard = vec![0_u64; ids.len()];
        let mut external = 0;
        for (index, waiter) in self.requests.iter().enumerate() {
            for (older_index, older) in self.requests.iter().take(index).enumerate() {
                if requests_conflict(&older.request, &waiter.request) {
                    out[index] |= 1 << older_index;
                }
            }
        }
        for held in &locks.locks {
            let owner = ids.iter().position(|&id| id == held.transaction_id);
            if owner.is_none() && held.transaction_id != target {
                continue;
            }
            for (i, waiter) in self.requests.iter().enumerate() {
                if owner != Some(i) && requests_conflict(&held.request, &waiter.request) {
                    if let Some(j) = owner {
                        out[i] |= 1 << j;
                        hard[j] |= 1 << i;
                    } else {
                        external |= 1 << i;
                    }
                }
            }
        }
        PlainEdges {
            ids,
            out,
            hard,
            external,
        }
    }

    /// Reference each grant at most once, irrespective of fan-out. Owners
    /// outside the queue cannot extend a path back to the requester.
    pub fn check_deadlock(&self, root: u64, locks: &LockTable) -> Result<()> {
        let mut waiting: BTreeMap<_, _> = self
            .requests
            .iter()
            .enumerate()
            .map(|(i, r)| (r.transaction_id, (i, Vec::new())))
            .collect();
        for held in &locks.locks {
            if let Some((_, grants)) = waiting.get_mut(&held.transaction_id) {
                grants.push(&held.request);
            }
        }
        // BFS only needs undiscovered vertices and the edge back to root.
        // Removing a discovered blocker also avoids repeatedly allocating
        // the same dense FIFO rows. Keep the usual sorted tie breaking.
        let mut candidates: Vec<_> = waiting.iter().collect();
        let mut edges = None;
        check_cycle(
            root,
            |id| waiting.contains_key(&id),
            |id| {
                let (pos, held) = &waiting[&id];
                let request = &self.requests[*pos].request;
                let mut blockers = BTreeSet::new();
                let mut reaching = None;
                let mut bypass = |other: u64, older: &LockRequest| {
                    if self.requests.len() > MAX_INDIRECT_WAITERS {
                        return held.iter().any(|grant| requests_conflict(grant, older));
                    }
                    reaching
                        .get_or_insert_with(|| {
                            edges
                                .get_or_insert_with(|| self.plain_edges(locks, root))
                                .reaching(id)
                        })
                        .contains(&other)
                };
                candidates.retain(|&(&other, (prior, grants))| {
                    if other == id {
                        return other == root;
                    }
                    let older = &self.requests[*prior].request;
                    if grants.iter().any(|grant| requests_conflict(grant, request))
                        || (prior < pos
                            && requests_conflict(older, request)
                            && !bypass(other, older))
                    {
                        blockers.insert(other);
                        return other == root;
                    }
                    true
                });
                blockers
            },
            |waiter, blocker| self.wait_edge(waiter, blocker),
        )
    }
}

// Both the incremental scheduler and the full-scan fallback must report the
// same deterministic shortest cycle. Each queued vertex is visited once.
fn check_cycle(
    transaction_id: u64,
    waiting: impl Fn(u64) -> bool,
    mut blockers_for: impl FnMut(u64) -> BTreeSet<u64>,
    mut edge_for: impl FnMut(u64, u64) -> Option<hawdb_core::DeadlockWaitEdge>,
) -> Result<()> {
    if !waiting(transaction_id) {
        return Ok(());
    }
    let mut parents = BTreeMap::from([(transaction_id, None)]);
    let mut pending = VecDeque::from([transaction_id]);
    while let Some(waiter) = pending.pop_front() {
        for blocker in blockers_for(waiter) {
            if blocker == transaction_id {
                let mut path = vec![waiter];
                let mut cursor = waiter;
                while let Some(parent) = parents[&cursor] {
                    path.push(parent);
                    cursor = parent;
                }
                path.reverse();
                path.push(transaction_id);
                let edges = path
                    .windows(2)
                    .filter_map(|pair| edge_for(pair[0], pair[1]))
                    .collect();
                return Err(deadlock_error_with_edges(transaction_id, &path, edges));
            }
            if waiting(blocker)
                && let std::collections::btree_map::Entry::Vacant(entry) = parents.entry(blocker)
            {
                entry.insert(Some(waiter));
                pending.push_back(blocker);
            }
        }
    }
    Ok(())
}

/// Plain wait-for edges between queued requests, by index into the queue.
struct PlainEdges {
    ids: Vec<u64>,
    /// Bit j of row i represents a dependency on queued transaction j.
    out: Vec<u64>,
    /// Waiters blocked by each queued owner, excluding FIFO-only edges.
    hard: Vec<u64>,
    external: u64,
}

impl PlainEdges {
    fn reaching(&self, target: u64) -> BTreeSet<u64> {
        let target_index = self.ids.iter().position(|id| *id == target);
        // The last hop must be an ownership conflict. Do not pass through
        // the target itself to justify a bypass with its own FIFO edge.
        let mut reaching = target_index.map_or(self.external, |t| self.hard[t]);
        loop {
            let mut next = reaching;
            for (index, edges) in self.out.iter().enumerate() {
                if Some(index) != target_index && edges & reaching != 0 {
                    next |= 1 << index;
                }
            }
            if next == reaching {
                break;
            }
            reaching = next;
        }
        (0..self.ids.len())
            .filter(|&index| Some(index) != target_index && reaching >> index & 1 == 1)
            .map(|index| self.ids[index])
            .collect()
    }
}

fn requests_conflict(left: &LockRequest, right: &LockRequest) -> bool {
    modes_conflict(left.mode, right.mode) && targets_overlap(&left.target, &right.target)
}

#[derive(Debug, Default)]
pub struct WaitForGraph {
    edges: BTreeMap<u64, BTreeSet<u64>>,
}

impl WaitForGraph {
    pub fn register(&mut self, waiter: u64, owners: &BTreeSet<u64>) -> Result<()> {
        if owners.is_empty() {
            self.clear_waiter(waiter);
            return Ok(());
        }
        self.edges.insert(waiter, owners.clone());
        if let Some(cycle) = self.cycle_from(waiter) {
            self.edges.remove(&waiter);
            return Err(deadlock_error(waiter, &cycle));
        }
        Ok(())
    }

    pub fn clear_waiter(&mut self, transaction_id: u64) {
        self.edges.remove(&transaction_id);
    }

    pub fn remove_transaction(&mut self, transaction_id: u64) {
        self.edges.remove(&transaction_id);
        self.edges.retain(|_, owners| {
            owners.remove(&transaction_id);
            !owners.is_empty()
        });
    }

    fn cycle_from(&self, waiter: u64) -> Option<Vec<u64>> {
        let mut path = vec![waiter];
        let mut visiting = BTreeSet::from([waiter]);
        self.path_to(waiter, waiter, &mut path, &mut visiting)
    }

    fn path_to(
        &self,
        current: u64,
        target: u64,
        path: &mut Vec<u64>,
        visiting: &mut BTreeSet<u64>,
    ) -> Option<Vec<u64>> {
        for owner in self.edges.get(&current).into_iter().flatten().copied() {
            path.push(owner);
            if owner == target {
                return Some(path.clone());
            }
            if visiting.insert(owner) {
                if let Some(cycle) = self.path_to(owner, target, path, visiting) {
                    return Some(cycle);
                }
                visiting.remove(&owner);
            }
            path.pop();
        }
        None
    }
}

fn modes_conflict(left: LockMode, right: LockMode) -> bool {
    !matches!(
        (left, right),
        (LockMode::Shared, LockMode::Shared)
            | (LockMode::OptimisticCommit, LockMode::OptimisticCommit)
    )
}

fn mode_covers(held: LockMode, requested: LockMode) -> bool {
    held == LockMode::Exclusive || held == requested
}

fn target_covers(held: &LockTarget, requested: &LockTarget) -> bool {
    match (held, requested) {
        (LockTarget::Database, _) => true,
        (_, LockTarget::Database) => false,
        (
            LockTarget::RelationalTable { table: held },
            LockTarget::RelationalTable { table: requested },
        ) => held == requested,
        (LockTarget::RelationalTable { table }, LockTarget::RelationalRange { namespace, .. }) => {
            relational_namespace_table(namespace) == table
        }
        (LockTarget::RelationalRange { .. }, LockTarget::RelationalTable { .. }) => false,
        (
            LockTarget::RelationalRange {
                namespace: held_namespace,
                lower: held_lower,
                upper: held_upper,
            },
            LockTarget::RelationalRange {
                namespace: requested_namespace,
                lower: requested_lower,
                upper: requested_upper,
            },
        ) => {
            held_namespace == requested_namespace
                && lower_bound_covers(held_lower, requested_lower)
                && upper_bound_covers(held_upper, requested_upper)
        }
        (
            LockTarget::GraphAllocation { kind: held },
            LockTarget::GraphAllocation { kind: requested },
        ) => held == requested,
        (LockTarget::GraphLabel { label: held }, LockTarget::GraphLabel { label: requested }) => {
            held == requested
        }
        (
            LockTarget::GraphRelationshipType { rel_type: held },
            LockTarget::GraphRelationshipType {
                rel_type: requested,
            },
        ) => held == requested,
        (LockTarget::GraphAllNodes, LockTarget::GraphAllNodes | LockTarget::GraphNode { .. }) => {
            true
        }
        (
            LockTarget::GraphAllNodeDeleteGuards,
            LockTarget::GraphAllNodeDeleteGuards | LockTarget::GraphNodeDeleteGuard { .. },
        ) => true,
        (
            LockTarget::GraphAllRelationships,
            LockTarget::GraphAllRelationships | LockTarget::GraphRelationship { .. },
        ) => true,
        (
            LockTarget::GraphAllAdjacency {
                direction: held_direction,
            },
            LockTarget::GraphAllAdjacency {
                direction: requested_direction,
            }
            | LockTarget::GraphAdjacency {
                direction: requested_direction,
                ..
            },
        ) => held_direction == requested_direction,
        (LockTarget::GraphNode { node_id: held }, LockTarget::GraphNode { node_id: requested })
        | (
            LockTarget::GraphNodeDeleteGuard { node_id: held },
            LockTarget::GraphNodeDeleteGuard { node_id: requested },
        ) => held == requested,
        (
            LockTarget::GraphRelationship {
                relationship_id: held,
            },
            LockTarget::GraphRelationship {
                relationship_id: requested,
            },
        ) => held == requested,
        (
            LockTarget::GraphAdjacency {
                node_id: held_node,
                rel_type: held_type,
                direction: held_direction,
            },
            LockTarget::GraphAdjacency {
                node_id: requested_node,
                rel_type: requested_type,
                direction: requested_direction,
            },
        ) => {
            held_node == requested_node
                && held_direction == requested_direction
                && (held_type.is_none() || held_type == requested_type)
        }
        _ => false,
    }
}

fn lower_bound_covers(held: &Bound<RelationalKey>, requested: &Bound<RelationalKey>) -> bool {
    match (held, requested) {
        (Bound::Unbounded, _) => true,
        (_, Bound::Unbounded) => false,
        (Bound::Included(held), Bound::Included(requested)) => held <= requested,
        (Bound::Included(held), Bound::Excluded(requested)) => held <= requested,
        (Bound::Excluded(held), Bound::Included(requested)) => held < requested,
        (Bound::Excluded(held), Bound::Excluded(requested)) => held <= requested,
    }
}

fn upper_bound_covers(held: &Bound<RelationalKey>, requested: &Bound<RelationalKey>) -> bool {
    match (held, requested) {
        (Bound::Unbounded, _) => true,
        (_, Bound::Unbounded) => false,
        (Bound::Included(held), Bound::Included(requested)) => held >= requested,
        (Bound::Included(held), Bound::Excluded(requested)) => held >= requested,
        (Bound::Excluded(held), Bound::Included(requested)) => held > requested,
        (Bound::Excluded(held), Bound::Excluded(requested)) => held >= requested,
    }
}

fn targets_overlap(left: &LockTarget, right: &LockTarget) -> bool {
    match (left, right) {
        (LockTarget::Database, _) | (_, LockTarget::Database) => true,
        (
            LockTarget::RelationalTable { table: left },
            LockTarget::RelationalTable { table: right },
        ) => left == right,
        (LockTarget::RelationalTable { table }, LockTarget::RelationalRange { namespace, .. })
        | (LockTarget::RelationalRange { namespace, .. }, LockTarget::RelationalTable { table }) => {
            relational_namespace_table(namespace) == table
        }
        (
            LockTarget::RelationalRange {
                namespace: left_namespace,
                lower: left_lower,
                upper: left_upper,
            },
            LockTarget::RelationalRange {
                namespace: right_namespace,
                lower: right_lower,
                upper: right_upper,
            },
        ) => {
            left_namespace == right_namespace
                && !upper_is_before_lower(left_upper, right_lower)
                && !upper_is_before_lower(right_upper, left_lower)
        }
        (
            LockTarget::GraphAllocation { kind: left },
            LockTarget::GraphAllocation { kind: right },
        ) => left == right,
        (LockTarget::GraphLabel { label: left }, LockTarget::GraphLabel { label: right }) => {
            left == right
        }
        (
            LockTarget::GraphRelationshipType { rel_type: left },
            LockTarget::GraphRelationshipType { rel_type: right },
        ) => left == right,
        (LockTarget::GraphAllNodes, LockTarget::GraphAllNodes | LockTarget::GraphNode { .. })
        | (LockTarget::GraphNode { .. }, LockTarget::GraphAllNodes) => true,
        (
            LockTarget::GraphAllNodeDeleteGuards,
            LockTarget::GraphAllNodeDeleteGuards | LockTarget::GraphNodeDeleteGuard { .. },
        )
        | (LockTarget::GraphNodeDeleteGuard { .. }, LockTarget::GraphAllNodeDeleteGuards) => true,
        (
            LockTarget::GraphAllRelationships,
            LockTarget::GraphAllRelationships | LockTarget::GraphRelationship { .. },
        )
        | (LockTarget::GraphRelationship { .. }, LockTarget::GraphAllRelationships) => true,
        (
            LockTarget::GraphAllAdjacency {
                direction: left_direction,
            },
            LockTarget::GraphAllAdjacency {
                direction: right_direction,
            }
            | LockTarget::GraphAdjacency {
                direction: right_direction,
                ..
            },
        )
        | (
            LockTarget::GraphAdjacency {
                direction: left_direction,
                ..
            },
            LockTarget::GraphAllAdjacency {
                direction: right_direction,
            },
        ) => left_direction == right_direction,
        (LockTarget::GraphNode { node_id: left }, LockTarget::GraphNode { node_id: right })
        | (
            LockTarget::GraphNodeDeleteGuard { node_id: left },
            LockTarget::GraphNodeDeleteGuard { node_id: right },
        ) => left == right,
        (
            LockTarget::GraphRelationship {
                relationship_id: left,
            },
            LockTarget::GraphRelationship {
                relationship_id: right,
            },
        ) => left == right,
        (
            LockTarget::GraphAdjacency {
                node_id: left_node,
                rel_type: left_type,
                direction: left_direction,
            },
            LockTarget::GraphAdjacency {
                node_id: right_node,
                rel_type: right_type,
                direction: right_direction,
            },
        ) => {
            left_node == right_node
                && left_direction == right_direction
                && (left_type.is_none() || right_type.is_none() || left_type == right_type)
        }
        _ => false,
    }
}

fn relational_namespace_table(namespace: &LockNamespace) -> &str {
    match namespace {
        LockNamespace::RelationalIndex { table, .. } => table,
    }
}

fn lock_target_cmp(left: &LockTarget, right: &LockTarget) -> Ordering {
    let left_rank = lock_target_rank(left);
    let right_rank = lock_target_rank(right);
    let rank_order = left_rank.cmp(&right_rank);
    if rank_order != Ordering::Equal {
        return rank_order;
    }
    match (left, right) {
        (LockTarget::Database, LockTarget::Database) => Ordering::Equal,
        (LockTarget::Database, _) => Ordering::Less,
        (_, LockTarget::Database) => Ordering::Greater,
        (
            LockTarget::RelationalTable { table: left },
            LockTarget::RelationalTable { table: right },
        ) => left.cmp(right),
        (LockTarget::RelationalTable { .. }, LockTarget::RelationalRange { .. }) => Ordering::Less,
        (LockTarget::RelationalRange { .. }, LockTarget::RelationalTable { .. }) => {
            Ordering::Greater
        }
        (
            LockTarget::RelationalRange {
                namespace: left_namespace,
                lower: left_lower,
                upper: left_upper,
            },
            LockTarget::RelationalRange {
                namespace: right_namespace,
                lower: right_lower,
                upper: right_upper,
            },
        ) => left_namespace
            .cmp(right_namespace)
            .then_with(|| bound_cmp(left_lower, right_lower))
            .then_with(|| bound_cmp(left_upper, right_upper)),
        (
            LockTarget::GraphAllocation { kind: left },
            LockTarget::GraphAllocation { kind: right },
        ) => left.cmp(right),
        (LockTarget::GraphLabel { label: left }, LockTarget::GraphLabel { label: right }) => {
            left.cmp(right)
        }
        (
            LockTarget::GraphRelationshipType { rel_type: left },
            LockTarget::GraphRelationshipType { rel_type: right },
        ) => left.cmp(right),
        (LockTarget::GraphNode { node_id: left }, LockTarget::GraphNode { node_id: right })
        | (
            LockTarget::GraphRelationship {
                relationship_id: left,
            },
            LockTarget::GraphRelationship {
                relationship_id: right,
            },
        )
        | (
            LockTarget::GraphNodeDeleteGuard { node_id: left },
            LockTarget::GraphNodeDeleteGuard { node_id: right },
        ) => left.cmp(right),
        (
            LockTarget::GraphAllAdjacency { direction: left },
            LockTarget::GraphAllAdjacency { direction: right },
        ) => left.cmp(right),
        (
            LockTarget::GraphAdjacency {
                node_id: left_node,
                rel_type: left_type,
                direction: left_direction,
            },
            LockTarget::GraphAdjacency {
                node_id: right_node,
                rel_type: right_type,
                direction: right_direction,
            },
        ) => left_node
            .cmp(right_node)
            .then(left_direction.cmp(right_direction))
            .then(left_type.cmp(right_type)),
        _ => Ordering::Equal,
    }
}

fn lock_target_rank(target: &LockTarget) -> u8 {
    match target {
        LockTarget::Database => 0,
        LockTarget::RelationalTable { .. } => 1,
        LockTarget::RelationalRange { .. } => 2,
        LockTarget::GraphAllocation { .. } => 3,
        LockTarget::GraphLabel { .. } => 4,
        LockTarget::GraphRelationshipType { .. } => 5,
        LockTarget::GraphAllNodes => 6,
        LockTarget::GraphNode { .. } => 7,
        LockTarget::GraphAllNodeDeleteGuards => 8,
        LockTarget::GraphNodeDeleteGuard { .. } => 9,
        LockTarget::GraphAllRelationships => 10,
        LockTarget::GraphRelationship { .. } => 11,
        LockTarget::GraphAllAdjacency { .. } => 12,
        LockTarget::GraphAdjacency { .. } => 13,
    }
}

fn bound_cmp(left: &Bound<RelationalKey>, right: &Bound<RelationalKey>) -> Ordering {
    match (left, right) {
        (Bound::Unbounded, Bound::Unbounded) => Ordering::Equal,
        (Bound::Unbounded, _) => Ordering::Less,
        (_, Bound::Unbounded) => Ordering::Greater,
        (Bound::Included(left), Bound::Included(right))
        | (Bound::Excluded(left), Bound::Excluded(right)) => left.cmp(right),
        (Bound::Included(left), Bound::Excluded(right)) => left.cmp(right).then(Ordering::Less),
        (Bound::Excluded(left), Bound::Included(right)) => left.cmp(right).then(Ordering::Greater),
    }
}

fn upper_is_before_lower(upper: &Bound<RelationalKey>, lower: &Bound<RelationalKey>) -> bool {
    match (upper, lower) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
        (Bound::Included(upper), Bound::Included(lower)) => upper < lower,
        (Bound::Included(upper), Bound::Excluded(lower))
        | (Bound::Excluded(upper), Bound::Included(lower))
        | (Bound::Excluded(upper), Bound::Excluded(lower)) => upper <= lower,
    }
}

fn lock_mode_label(mode: LockMode) -> &'static str {
    match mode {
        LockMode::Shared => "Shared",
        LockMode::Exclusive => "Exclusive",
        LockMode::OptimisticCommit => "OptimisticCommit",
    }
}

fn bound_kind(bound: &Bound<RelationalKey>) -> &'static str {
    match bound {
        Bound::Unbounded => "unbounded",
        Bound::Included(_) => "incl",
        Bound::Excluded(_) => "excl",
    }
}

/// Returns a human-readable, redacted description of `target` suitable for
/// deadlock errors (#2157). Relational key boundary values are never included
/// verbatim so user data cannot leak into logs or error messages.
pub fn redacted_lock_target(target: &LockTarget) -> String {
    match target {
        LockTarget::Database => "database".to_string(),
        LockTarget::RelationalTable { table } => format!("relational_table({table})"),
        LockTarget::RelationalRange {
            namespace: LockNamespace::RelationalIndex { table, columns },
            lower,
            upper,
        } => {
            let shape = if lower == upper && matches!(lower, Bound::Included(_)) {
                "point".to_string()
            } else {
                format!("{}:{}", bound_kind(lower), bound_kind(upper))
            };
            format!("relational_range({table}[{}], {shape})", columns.join(","))
        }
        LockTarget::GraphAllocation { kind } => match kind {
            GraphAllocationKind::Node => "graph_allocation(node)".to_string(),
            GraphAllocationKind::Relationship => "graph_allocation(relationship)".to_string(),
        },
        LockTarget::GraphLabel { label } => format!("graph_label({label})"),
        LockTarget::GraphRelationshipType { rel_type } => {
            format!("graph_relationship_type({rel_type})")
        }
        LockTarget::GraphAllNodes => "graph_all_nodes".to_string(),
        LockTarget::GraphNode { node_id } => format!("graph_node({node_id})"),
        LockTarget::GraphAllRelationships => "graph_all_relationships".to_string(),
        LockTarget::GraphRelationship { relationship_id } => {
            format!("graph_relationship({relationship_id})")
        }
        LockTarget::GraphAllNodeDeleteGuards => "graph_all_node_delete_guards".to_string(),
        LockTarget::GraphNodeDeleteGuard { node_id } => {
            format!("graph_node_delete_guard({node_id})")
        }
        LockTarget::GraphAllAdjacency { direction } => match direction {
            GraphAdjacencyDirection::Outgoing => "graph_all_adjacency(outgoing)".to_string(),
            GraphAdjacencyDirection::Incoming => "graph_all_adjacency(incoming)".to_string(),
        },
        LockTarget::GraphAdjacency {
            node_id,
            rel_type,
            direction,
        } => {
            let dir = match direction {
                GraphAdjacencyDirection::Outgoing => "outgoing",
                GraphAdjacencyDirection::Incoming => "incoming",
            };
            match rel_type {
                Some(rel_type) => {
                    format!("graph_adjacency(node={node_id}, rel_type={rel_type}, dir={dir})")
                }
                None => format!("graph_adjacency(node={node_id}, dir={dir})"),
            }
        }
    }
}

fn deadlock_error(victim: u64, cycle: &[u64]) -> HawDBError {
    deadlock_error_with_edges(victim, cycle, Vec::new())
}

fn deadlock_error_with_edges(
    victim: u64,
    cycle: &[u64],
    wait_edges: Vec<hawdb_core::DeadlockWaitEdge>,
) -> HawDBError {
    HawDBError::TransactionRetryRequired(Box::new(hawdb_core::TransactionRetryError {
        transaction_id: victim,
        reason: hawdb_core::TransactionRetryReason::Deadlock {
            wait_cycle: cycle.to_vec(),
            wait_edges,
        },
        already_aborted: false,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relational::RelationalValue;

    fn key(value: i64) -> RelationalKey {
        RelationalKey(vec![RelationalValue::BigInt(value)])
    }

    fn range(
        mode: LockMode,
        lower: Bound<RelationalKey>,
        upper: Bound<RelationalKey>,
    ) -> LockRequest {
        LockRequest::relational_range(mode, "messages", vec!["id".to_string()], lower, upper)
    }

    #[test]
    fn deadlock_error_names_contended_lock_targets_labels_and_redacts_relational_keys() {
        let mut scheduler = LockScheduler::default();
        scheduler.set_transaction_label(1, "tx-writer-a");
        scheduler.set_transaction_label(2, "tx-writer-b");
        let secret = "SUPER_SECRET_VALUE_DO_NOT_LEAK";
        let secret_key = RelationalKey(vec![RelationalValue::Text(secret.to_string())]);
        let secret_lock = LockRequest::relational_point(
            LockMode::Exclusive,
            "secrets",
            vec!["token".to_string()],
            secret_key,
        );
        let node_lock = LockRequest::graph_node(LockMode::Exclusive, 10);

        assert!(scheduler
            .acquire_or_wait(1, node_lock.clone(), |_| {})
            .unwrap()
            .is_none());
        assert!(scheduler
            .acquire_or_wait(2, secret_lock.clone(), |_| {})
            .unwrap()
            .is_none());
        assert!(scheduler
            .acquire_or_wait(2, node_lock, |_| {})
            .unwrap()
            .is_some());
        let error = scheduler
            .acquire_or_wait(1, secret_lock, |_| {})
            .unwrap_err();
        let display = error.to_string();
        let debug = format!("{error:?}");
        assert!(
            display.starts_with(
                "deadlock detected; transaction 1 selected as victim; wait cycle: 1 -> 2 -> 1; edges: "
            ),
            "{display}"
        );
        assert!(
            !display.contains(secret) && !debug.contains(secret),
            "relational key value leaked into deadlock error: {display}"
        );
        let HawDBError::TransactionRetryRequired(retry) = error else {
            panic!("expected TransactionRetryRequired, got {error:?}");
        };
        let hawdb_core::TransactionRetryReason::Deadlock {
            wait_cycle,
            wait_edges,
        } = retry.reason
        else {
            panic!("expected Deadlock reason");
        };
        assert_eq!(wait_cycle, vec![1, 2, 1]);
        assert_eq!(
            wait_edges,
            vec![
                hawdb_core::DeadlockWaitEdge {
                    waiter: 1,
                    waiter_label: Some("tx-writer-a".to_string()),
                    blocker: 2,
                    blocker_label: Some("tx-writer-b".to_string()),
                    mode: "Exclusive".to_string(),
                    target: "relational_range(secrets[token], point)".to_string(),
                },
                hawdb_core::DeadlockWaitEdge {
                    waiter: 2,
                    waiter_label: Some("tx-writer-b".to_string()),
                    blocker: 1,
                    blocker_label: Some("tx-writer-a".to_string()),
                    mode: "Exclusive".to_string(),
                    target: "graph_node(10)".to_string(),
                },
            ]
        );
        assert!(display.contains("1(tx-writer-a) waits for 2(tx-writer-b) on Exclusive relational_range(secrets[token], point)"));
        assert!(
            display.contains("2(tx-writer-b) waits for 1(tx-writer-a) on Exclusive graph_node(10)")
        );

        // Release clears labels so reused transaction IDs never inherit stale labels.
        scheduler.release(1, |_| {});
        scheduler.release(2, |_| {});
        assert!(!scheduler.has_transaction_label(1) && !scheduler.has_transaction_label(2));
    }

    #[test]
    fn wait_queue_preserves_priority_and_allows_compatible_progress() {
        let mut queue = LockWaitQueue::default();
        let older = LockRequest::graph_node(LockMode::Exclusive, 1);
        queue.enqueue(2, &older).unwrap();
        let compatible = LockRequest::graph_node(LockMode::Exclusive, 2);
        assert!(queue.blockers(3, &compatible).is_empty());
        assert_eq!(queue.blockers(3, &older), BTreeSet::from([2]));
        queue.enqueue(3, &older).unwrap();
        queue.enqueue(2, &older).unwrap(); // Wakeups must not move the old ticket.
        assert!(queue.blockers(2, &older).is_empty());
        assert_eq!(queue.blockers(3, &older), BTreeSet::from([2]));
        queue.remove(2);
        assert!(queue.blockers(3, &older).is_empty());
    }

    #[test]
    fn wait_queue_admission_is_bounded_atomic_and_refundable() {
        let request = LockRequest::relational_table(LockMode::Exclusive, "messages");
        let bytes = lock_request_estimated_bytes(&request);
        let mut queue = LockWaitQueue {
            limits: LockTableLimits {
                max_entries: 1,
                max_bytes: bytes,
                ..LockTableLimits::default()
            },
            ..LockWaitQueue::default()
        };
        queue.enqueue(1, &request).unwrap();
        queue.enqueue(1, &request).unwrap();
        assert_eq!(queue.estimated_bytes, bytes);
        assert!(queue
            .enqueue(2, &request)
            .unwrap_err()
            .to_string()
            .contains("resource budget exceeded"));
        assert!(queue
            .enqueue(1, &LockRequest::database(LockMode::Shared))
            .is_err());
        assert_eq!(queue.requests.len(), 1);
        queue.remove(1);
        assert_eq!(queue.estimated_bytes, 0);
        queue.limits.max_bytes = bytes - 1;
        assert!(queue.enqueue(2, &request).is_err());
        assert!(queue.requests.is_empty());
        assert_eq!(queue.estimated_bytes, 0);
    }

    #[test]
    fn wait_queue_lets_a_holder_pass_a_waiter_that_waits_for_it() {
        let mut locks = LockTable::default();
        locks
            .grant(1, LockRequest::graph_node(LockMode::Exclusive, 1))
            .unwrap();
        let mut queue = LockWaitQueue::default();
        // A maintenance Database X waits behind transaction 1's row lock.
        queue
            .enqueue(2, &LockRequest::database(LockMode::Exclusive))
            .unwrap();
        queue.check_deadlock(2, &locks).unwrap();
        // Transaction 1 asks for another lock: queueing it behind the X that
        // waits for it would be a certain deadlock, so it passes.
        let wanted = LockRequest::graph_node(LockMode::Exclusive, 2);
        assert_eq!(queue.blockers(1, &wanted), BTreeSet::from([2]));
        assert!(queue.blockers_for_holder(1, &wanted, &locks).is_empty());
        queue.enqueue(1, &wanted).unwrap();
        queue.check_deadlock(1, &locks).unwrap();
        queue.remove(1);
        // A transaction that holds nothing the waiter needs still queues
        // behind it (no starvation of the waiter by new arrivals).
        assert_eq!(
            queue.blockers_for_holder(3, &wanted, &locks),
            BTreeSet::from([2])
        );
    }

    #[test]
    fn wait_queue_lets_a_holder_pass_indirect_waiters_but_not_past_the_cap() {
        // A holds R1; W (Database X) waits for A; V holds nothing A needs and
        // queues behind W for R2. A asks for R2: V indirectly waits for A (via
        // W), so passing both is safe and queueing A behind V is a certain cycle.
        let mut locks = LockTable::default();
        locks
            .grant(1, LockRequest::graph_node(LockMode::Exclusive, 1))
            .unwrap();
        let mut queue = LockWaitQueue::default();
        queue
            .enqueue(2, &LockRequest::database(LockMode::Exclusive))
            .unwrap();
        queue
            .enqueue(3, &LockRequest::graph_node(LockMode::Exclusive, 2))
            .unwrap();
        let wanted = LockRequest::graph_node(LockMode::Exclusive, 2);
        assert_eq!(queue.blockers(1, &wanted), BTreeSet::from([2, 3]));
        assert!(queue.blockers_for_holder(1, &wanted, &locks).is_empty());
        queue.enqueue(1, &wanted).unwrap();
        queue.check_deadlock(1, &locks).unwrap();
        queue.remove(1);
        // A fourth transaction that holds nothing the waiters need still queues
        // behind both.
        assert_eq!(
            queue.blockers_for_holder(4, &wanted, &locks),
            BTreeSet::from([2, 3])
        );
        // Past the cap only direct waiters are passed: V (indirect) is not.
        for id in 10..(10 + MAX_INDIRECT_WAITERS as u64) {
            queue
                .enqueue(id, &LockRequest::graph_node(LockMode::Exclusive, id))
                .unwrap();
        }
        assert_eq!(
            queue.blockers_for_holder(1, &wanted, &locks),
            BTreeSet::from([3])
        );
    }

    #[test]
    fn wait_queue_detects_real_lock_cycles_and_forgets_stale_dependencies() {
        let mut locks = LockTable::default();
        locks
            .grant(1, LockRequest::graph_node(LockMode::Exclusive, 1))
            .unwrap();
        locks
            .grant(2, LockRequest::graph_node(LockMode::Exclusive, 2))
            .unwrap();
        let mut queue = LockWaitQueue::default();
        queue
            .enqueue(2, &LockRequest::graph_node(LockMode::Exclusive, 1))
            .unwrap();
        queue.check_deadlock(2, &locks).unwrap();
        queue
            .enqueue(1, &LockRequest::graph_node(LockMode::Exclusive, 2))
            .unwrap();
        let error = queue.check_deadlock(1, &locks).unwrap_err();
        assert!(error
            .to_string()
            .contains("transaction 1 selected as victim"));
        assert!(error.to_string().contains("1 -> 2 -> 1"));
        queue.remove(2);
        queue.check_deadlock(1, &locks).unwrap();
    }

    #[test]
    #[ignore = "manual measurement; run with --ignored --nocapture"]
    fn measure_check_deadlock_with_a_full_queue() {
        // 64 queued waiters: waiter i holds node i and wants node i-1 (a chain),
        // plus a Database X at the head; the last one closes no cycle.
        let mut locks = LockTable::default();
        let mut queue = LockWaitQueue::default();
        for id in 1..=64u64 {
            locks
                .grant(id, LockRequest::graph_node(LockMode::Exclusive, id))
                .unwrap();
        }
        for id in 1..=64u64 {
            let wanted = if id == 1 {
                LockRequest::database(LockMode::Exclusive)
            } else {
                LockRequest::graph_node(LockMode::Exclusive, id - 1)
            };
            queue.enqueue(id, &wanted).unwrap();
        }
        let started = std::time::Instant::now();
        let rounds = 200;
        for _ in 0..rounds {
            let _ = queue.check_deadlock(64, &locks);
        }
        let per = started.elapsed().as_secs_f64() * 1e6 / rounds as f64;
        let started = std::time::Instant::now();
        for _ in 0..rounds {
            let _ = queue.blockers_for_holder(
                64,
                &LockRequest::graph_node(LockMode::Exclusive, 63),
                &locks,
            );
        }
        let gate = started.elapsed().as_secs_f64() * 1e6 / rounds as f64;
        eprintln!("MEASURE check_deadlock(64 waiters)={per:.1}us grant_gate={gate:.1}us");
    }

    #[test]
    fn wait_queue_matches_independent_dependency_graph() {
        // Literal compatibility matrix and two-bit target sets form an oracle
        // independent of the production overlap helpers and BFS traversal.
        let conflict = [[false, true, true], [true, true, true], [true, true, false]];
        let modes = [
            LockMode::Shared,
            LockMode::Exclusive,
            LockMode::OptimisticCommit,
        ];
        let request = |mode: usize, mask: usize| match mask {
            1 => LockRequest::graph_node(modes[mode], 1),
            2 => LockRequest::graph_node(modes[mode], 2),
            _ => LockRequest::database(modes[mode]),
        };
        let mut seed = 0x6241_c03a_f723_1875_u64;
        let mut pick = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as usize % n
        };
        for _ in 0..4096 {
            let held = std::array::from_fn::<_, 3, _>(|_| (pick(3), pick(4)));
            let wanted = std::array::from_fn::<_, 3, _>(|_| (pick(3), pick(3) + 1));
            let mut order = [0, 1, 2];
            order.swap(0, pick(3));
            order.swap(1, pick(3));
            let mut locks = LockTable::default();
            let mut queue = LockWaitQueue::default();
            for (id, &(mode, mask)) in held.iter().enumerate() {
                if mask != 0 {
                    locks.grant(id as u64, request(mode, mask)).unwrap();
                }
            }
            for id in order {
                queue
                    .enqueue(id as u64, &request(wanted[id].0, wanted[id].1))
                    .unwrap();
            }
            // Plain wait-for edges: granted conflicting owners and older
            // conflicting queue entries, without the holder exception.
            let mut plain = [[false; 3]; 3];
            let mut hard = [[false; 3]; 3];
            for id in 0..3 {
                let (mode, mask) = wanted[id];
                for other in order.into_iter().take_while(|&other| other != id) {
                    if conflict[mode][wanted[other].0] && mask & wanted[other].1 != 0 {
                        plain[id][other] = true;
                    }
                }
                for other in 0..3 {
                    hard[id][other] =
                        other != id && conflict[mode][held[other].0] && mask & held[other].1 != 0;
                    plain[id][other] |= hard[id][other];
                }
            }
            let closure = |edges: [[bool; 3]; 3]| {
                let mut reach = edges;
                for middle in 0..3 {
                    for from in 0..3 {
                        for to in 0..3 {
                            reach[from][to] |= reach[from][middle] && reach[middle][to];
                        }
                    }
                }
                reach
            };
            // Only a hard edge may enter the target. Compute a separate
            // forward closure for each possible requester.
            let mut edges = plain;
            for id in 0..3 {
                let mut paths = plain;
                for from in 0..3 {
                    paths[from][id] = hard[from][id];
                }
                let plain_reach = closure(paths);
                let (mode, mask) = wanted[id];
                let mut older = BTreeSet::new();
                for other in order.into_iter().take_while(|&other| other != id) {
                    if conflict[mode][wanted[other].0] && mask & wanted[other].1 != 0 {
                        if plain_reach[other][id] {
                            // Only the queue edge is dropped; a granted lock
                            // `other` holds against `id` still blocks it.
                            edges[id][other] = other != id
                                && conflict[mode][held[other].0]
                                && mask & held[other].1 != 0;
                        } else {
                            older.insert(other as u64);
                        }
                    }
                }
                assert_eq!(
                    queue.blockers_for_holder(id as u64, &request(mode, mask), &locks),
                    older
                );
            }
            let reach = closure(edges);
            for (id, reachable) in reach.iter().enumerate() {
                assert_eq!(
                    queue.check_deadlock(id as u64, &locks).is_err(),
                    reachable[id]
                );
            }
        }
    }

    #[test]
    fn optimistic_commit_escalation_covers_incomparable_modes() {
        let mut table = LockTable::with_limits(LockTableLimits {
            escalation_entries_per_table: 1,
            ..LockTableLimits::default()
        });
        table
            .grant(
                1,
                LockRequest::graph_adjacency(
                    LockMode::OptimisticCommit,
                    7,
                    Some(1),
                    GraphAdjacencyDirection::Outgoing,
                ),
            )
            .unwrap();
        let saved = table.savepoint(1);
        let request = table.normalized_request(
            1,
            LockRequest::graph_adjacency(
                LockMode::Shared,
                7,
                Some(2),
                GraphAdjacencyDirection::Outgoing,
            ),
        );
        assert_eq!(
            request,
            LockRequest::graph_adjacency(
                LockMode::Exclusive,
                7,
                None,
                GraphAdjacencyDirection::Outgoing,
            )
        );
        table.grant(1, request).unwrap();
        assert_eq!(table.lock_count(), 1);
        table.restore_transaction(1, saved);
        assert!(!table.covers_all(
            1,
            &[LockRequest::graph_adjacency(
                LockMode::Shared,
                7,
                Some(1),
                GraphAdjacencyDirection::Outgoing,
            )]
        ));
        assert!(table.covers_all(
            1,
            &[LockRequest::graph_adjacency(
                LockMode::OptimisticCommit,
                7,
                Some(1),
                GraphAdjacencyDirection::Outgoing,
            )]
        ));
    }

    #[test]
    fn optimistic_commit_modes_preserve_regular_exclusion_and_coverage() {
        let modes = [
            LockMode::Shared,
            LockMode::Exclusive,
            LockMode::OptimisticCommit,
        ];
        let conflicts = [[false, true, true], [true, true, true], [true, true, false]];
        let covers = [
            [true, false, false],
            [true, true, true],
            [false, false, true],
        ];
        for (i, held) in modes.into_iter().enumerate() {
            for (j, requested) in modes.into_iter().enumerate() {
                let mut table = LockTable::default();
                table.grant(1, LockRequest::database(held)).unwrap();
                assert_eq!(
                    !table
                        .blockers(2, &LockRequest::database(requested))
                        .is_empty(),
                    conflicts[i][j],
                );
                assert_eq!(
                    table.covers_all(1, &[LockRequest::database(requested)]),
                    covers[i][j]
                );
                // Database admission must also exclude narrow regular locks.
                assert_eq!(
                    !table
                        .blockers(2, &LockRequest::graph_node(requested, 9))
                        .is_empty(),
                    conflicts[i][j],
                );
            }
        }
        let mut table = LockTable::default();
        table
            .grant(1, LockRequest::database(LockMode::OptimisticCommit))
            .unwrap();
        table
            .grant(2, LockRequest::database(LockMode::OptimisticCommit))
            .unwrap();
        table.release_transaction(1);
        assert_eq!(
            table.blockers(3, &LockRequest::database(LockMode::Shared)),
            BTreeSet::from([2])
        );
        table.release_transaction(2);
        assert!(table
            .blockers(3, &LockRequest::database(LockMode::Exclusive))
            .is_empty());
    }

    #[test]
    fn point_locks_conflict_only_on_the_same_key() {
        let mut table = LockTable::default();
        table
            .grant(
                1,
                LockRequest::relational_point(
                    LockMode::Exclusive,
                    "messages",
                    vec!["id".to_string()],
                    key(7),
                ),
            )
            .unwrap();

        assert_eq!(
            table.blockers(
                2,
                &LockRequest::relational_point(
                    LockMode::Shared,
                    "messages",
                    vec!["id".to_string()],
                    key(7),
                )
            ),
            BTreeSet::from([1])
        );
        assert!(table
            .blockers(
                2,
                &LockRequest::relational_point(
                    LockMode::Exclusive,
                    "messages",
                    vec!["id".to_string()],
                    key(8),
                )
            )
            .is_empty());
    }

    #[test]
    fn graph_entity_and_adjacency_locks_conflict_only_on_logical_identity() {
        let mut table = LockTable::default();
        table
            .grant(1, LockRequest::graph_node(LockMode::Exclusive, 7))
            .unwrap();
        table
            .grant(
                1,
                LockRequest::graph_adjacency(
                    LockMode::Exclusive,
                    7,
                    None,
                    GraphAdjacencyDirection::Outgoing,
                ),
            )
            .unwrap();

        assert_eq!(
            table.blockers(2, &LockRequest::graph_node(LockMode::Exclusive, 7)),
            BTreeSet::from([1])
        );
        assert!(table
            .blockers(2, &LockRequest::graph_node(LockMode::Exclusive, 8))
            .is_empty());
        assert_eq!(
            table.blockers(
                2,
                &LockRequest::graph_adjacency(
                    LockMode::Exclusive,
                    7,
                    Some(3),
                    GraphAdjacencyDirection::Outgoing,
                )
            ),
            BTreeSet::from([1])
        );
        assert!(table
            .blockers(
                2,
                &LockRequest::graph_adjacency(
                    LockMode::Exclusive,
                    7,
                    Some(3),
                    GraphAdjacencyDirection::Incoming,
                )
            )
            .is_empty());
    }

    #[test]
    fn statement_savepoint_restores_replaced_lock_and_budget() {
        let mut table = LockTable::default();
        let original = LockRequest::graph_node(LockMode::Shared, 7);
        table.grant(1, original.clone()).unwrap();
        let savepoint = table.savepoint(1);
        let original_bytes = table.estimated_bytes;

        table
            .grant(1, LockRequest::graph_node(LockMode::Exclusive, 7))
            .unwrap();
        table
            .grant(1, LockRequest::graph_node(LockMode::Exclusive, 8))
            .unwrap();
        table.restore_transaction(1, savepoint);

        assert_eq!(table.lock_count(), 1);
        assert_eq!(table.estimated_bytes, original_bytes);
        assert!(table.covers_all(1, &[original]));
        assert!(!table.covers_all(1, &[LockRequest::graph_node(LockMode::Exclusive, 7)]));
        assert!(!table.covers_all(1, &[LockRequest::graph_node(LockMode::Shared, 8)]));
    }

    #[test]
    fn half_open_ranges_have_no_boundary_conflict() {
        let mut table = LockTable::default();
        table
            .grant(
                1,
                range(
                    LockMode::Exclusive,
                    Bound::Included(key(10)),
                    Bound::Excluded(key(20)),
                ),
            )
            .unwrap();

        assert!(table
            .blockers(
                2,
                &range(
                    LockMode::Exclusive,
                    Bound::Included(key(20)),
                    Bound::Included(key(30)),
                )
            )
            .is_empty());
        assert_eq!(
            table.blockers(
                2,
                &LockRequest::relational_point(
                    LockMode::Shared,
                    "messages",
                    vec!["id".to_string()],
                    key(19),
                )
            ),
            BTreeSet::from([1])
        );
    }

    #[test]
    fn shared_ranges_are_compatible_and_database_exclusive_is_universal() {
        let mut table = LockTable::default();
        table
            .grant(
                1,
                range(LockMode::Shared, Bound::Unbounded, Bound::Unbounded),
            )
            .unwrap();
        assert!(table
            .blockers(
                2,
                &range(
                    LockMode::Shared,
                    Bound::Included(key(1)),
                    Bound::Included(key(1)),
                )
            )
            .is_empty());
        assert_eq!(
            table.blockers(2, &LockRequest::database(LockMode::Exclusive)),
            BTreeSet::from([1])
        );
        table.release_transaction(1);
        assert_eq!(table.lock_count(), 0);
    }

    #[test]
    fn relational_table_lock_conflicts_with_every_index_namespace_on_that_table() {
        let mut table = LockTable::default();
        table
            .grant(
                1,
                LockRequest::relational_table(LockMode::Exclusive, "messages"),
            )
            .unwrap();

        assert_eq!(
            table.blockers(
                2,
                &LockRequest::relational_point(
                    LockMode::Shared,
                    "messages",
                    vec!["owner_id".to_string()],
                    key(7),
                )
            ),
            BTreeSet::from([1])
        );
        assert!(table
            .blockers(
                2,
                &LockRequest::relational_point(
                    LockMode::Exclusive,
                    "threads",
                    vec!["id".to_string()],
                    key(7),
                )
            )
            .is_empty());
    }

    #[test]
    fn relational_table_lock_covers_narrower_index_requests() {
        let mut table = LockTable::default();
        table
            .grant(
                1,
                LockRequest::relational_table(LockMode::Exclusive, "messages"),
            )
            .unwrap();

        assert!(table.covers_all(
            1,
            &[LockRequest::relational_point(
                LockMode::Exclusive,
                "messages",
                vec!["id".to_string()],
                key(7),
            )]
        ));
        assert!(!table.covers_all(
            1,
            &[LockRequest::relational_point(
                LockMode::Exclusive,
                "threads",
                vec!["id".to_string()],
                key(7),
            )]
        ));
    }

    #[test]
    fn a_held_range_covers_narrower_repeated_requests() {
        let mut table = LockTable::default();
        table
            .grant(
                1,
                range(
                    LockMode::Shared,
                    Bound::Included(key(10)),
                    Bound::Excluded(key(20)),
                ),
            )
            .unwrap();

        assert!(table.covers_all(
            1,
            &[LockRequest::relational_point(
                LockMode::Shared,
                "messages",
                vec!["id".to_string()],
                key(15),
            )]
        ));
        assert!(!table.covers_all(
            1,
            &[LockRequest::relational_point(
                LockMode::Shared,
                "messages",
                vec!["id".to_string()],
                key(20),
            )]
        ));
        assert!(!table.covers_all(
            1,
            &[LockRequest::relational_point(
                LockMode::Exclusive,
                "messages",
                vec!["id".to_string()],
                key(15),
            )]
        ));
    }

    #[test]
    fn narrow_locks_escalate_before_the_next_entry_is_granted() {
        let mut table = LockTable::with_limits(LockTableLimits {
            escalation_entries_per_table: 1,
            ..LockTableLimits::default()
        });
        table
            .grant(
                1,
                LockRequest::relational_point(
                    LockMode::Shared,
                    "messages",
                    vec!["id".to_string()],
                    key(1),
                ),
            )
            .unwrap();
        let normalized = table.normalized_request(
            1,
            LockRequest::relational_point(
                LockMode::Exclusive,
                "messages",
                vec!["id".to_string()],
                key(2),
            ),
        );
        assert_eq!(
            normalized,
            LockRequest::relational_table(LockMode::Exclusive, "messages")
        );
        table.grant(1, normalized).unwrap();

        assert_eq!(table.lock_count(), 1);
        assert_eq!(
            table.blockers(
                2,
                &LockRequest::relational_point(
                    LockMode::Shared,
                    "messages",
                    vec!["owner_id".to_string()],
                    key(9),
                )
            ),
            BTreeSet::from([1])
        );
    }

    #[test]
    fn lock_table_hard_cap_rejects_without_growing_residency() {
        let probe = LockRequest::relational_point(
            LockMode::Exclusive,
            "messages",
            vec!["id".to_string()],
            key(1),
        );
        let mut table = LockTable::with_limits(LockTableLimits {
            max_entries: 1,
            max_bytes: lock_request_estimated_bytes(&probe),
            escalation_entries_per_table: usize::MAX,
        });
        table.grant(1, probe).unwrap();

        let error = table
            .grant(
                2,
                LockRequest::relational_point(
                    LockMode::Exclusive,
                    "threads",
                    vec!["id".to_string()],
                    key(2),
                ),
            )
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("lock table resource budget exceeded"));
        assert_eq!(table.lock_count(), 1);
    }

    #[test]
    fn wait_for_graph_detects_a_cycle_with_multiple_blockers() {
        let mut graph = WaitForGraph::default();
        graph.register(1, &BTreeSet::from([2, 4])).unwrap();
        graph.register(2, &BTreeSet::from([3])).unwrap();

        let error = graph.register(3, &BTreeSet::from([1, 5])).unwrap_err();

        assert!(error.to_string().contains("deadlock detected"));
        assert!(error.to_string().contains("3 -> 1 -> 2 -> 3"));
    }

    #[test]
    fn removing_an_owner_cleans_all_wait_dependencies() {
        let mut graph = WaitForGraph::default();
        graph.register(1, &BTreeSet::from([2, 3])).unwrap();
        graph.remove_transaction(2);
        assert_eq!(graph.edges, BTreeMap::from([(1, BTreeSet::from([3]))]));
        graph.remove_transaction(3);
        assert!(graph.edges.is_empty());
    }

    #[test]
    fn graph_entity_locks_escalate_to_domain_locks_and_stay_bounded() {
        let mut table = LockTable::default();
        // Exceed the 65,536 lock-table hard cap in node count: domain escalation
        // collapses narrow GraphNode locks into one GraphAllNodes lock at entry 65.
        for node_id in 1u64..=70_000 {
            let req = LockRequest::graph_node(LockMode::Exclusive, node_id);
            if !table.covers_all(1, std::slice::from_ref(&req)) {
                let normalized = table.normalized_request(1, req);
                table.grant(1, normalized).unwrap();
            }
        }
        assert_eq!(table.lock_count(), 1);
        assert!(table.covers_all(1, &[LockRequest::graph_node(LockMode::Exclusive, 999_999)]));
        assert_eq!(
            table.blockers(2, &LockRequest::graph_node(LockMode::Shared, 42)),
            BTreeSet::from([1])
        );
        // GraphAllNodes must remain orthogonal to relational and relationship locks.
        assert!(table
            .blockers(
                2,
                &LockRequest::relational_table(LockMode::Exclusive, "messages")
            )
            .is_empty());
        assert!(table
            .blockers(2, &LockRequest::graph_relationship(LockMode::Exclusive, 1))
            .is_empty());

        // Relationship, delete-guard, and cross-node adjacency locks escalate
        // independently while keeping directions orthogonal.
        for id in 1u64..=(DEFAULT_LOCK_ESCALATION_ENTRIES_PER_TABLE as u64 + 1) {
            let rel = table
                .normalized_request(2, LockRequest::graph_relationship(LockMode::Exclusive, id));
            table.grant(2, rel).unwrap();
            let guard = table.normalized_request(
                2,
                LockRequest::graph_node_delete_guard(LockMode::Shared, id),
            );
            table.grant(2, guard).unwrap();
            let adj = table.normalized_request(
                2,
                LockRequest::graph_adjacency(
                    LockMode::Exclusive,
                    id,
                    Some(1),
                    GraphAdjacencyDirection::Outgoing,
                ),
            );
            table.grant(2, adj).unwrap();
        }
        assert_eq!(table.lock_count(), 4);
        assert!(table.covers_all(
            2,
            &[LockRequest::graph_relationship(LockMode::Exclusive, 9999)]
        ));
        assert!(table.covers_all(
            2,
            &[LockRequest::graph_node_delete_guard(LockMode::Shared, 9999)]
        ));
        assert!(table.covers_all(
            2,
            &[LockRequest::graph_adjacency(
                LockMode::Exclusive,
                9999,
                Some(7),
                GraphAdjacencyDirection::Outgoing,
            )]
        ));
        assert!(table
            .blockers(
                3,
                &LockRequest::graph_adjacency(
                    LockMode::Exclusive,
                    9999,
                    Some(7),
                    GraphAdjacencyDirection::Incoming,
                )
            )
            .is_empty());
    }
}
