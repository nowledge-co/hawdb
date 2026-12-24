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

//! Derived wait dependencies. The table and FIFO remain authoritative and
//! can only change together with this index under the coordinator mutex.
use super::{
    check_cycle, requests_conflict, LockRequest, LockTable, LockWaitQueue, Result,
    MAX_INDIRECT_WAITERS,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Default)]
struct Dependencies {
    hard: BTreeSet<u64>,
    fifo: BTreeSet<u64>,
}

#[derive(Debug, Default)]
struct WaitIndex {
    outgoing: BTreeMap<u64, Dependencies>,
    // A pair may have both kinds of edge. Retain it until both are gone.
    incoming: BTreeMap<u64, BTreeSet<u64>>,
    edges: usize,
}

impl WaitIndex {
    fn insert(&mut self, id: u64, deps: Dependencies) {
        self.edges += deps.hard.len() + deps.fifo.len();
        for &owner in deps.hard.union(&deps.fifo) {
            self.incoming.entry(owner).or_default().insert(id);
        }
        self.outgoing.insert(id, deps);
    }

    fn remove(&mut self, id: u64) {
        let Some(deps) = self.outgoing.remove(&id) else {
            return;
        };
        self.edges -= deps.hard.len() + deps.fifo.len();
        for owner in deps.hard.union(&deps.fifo) {
            let waiters = self.incoming.get_mut(owner).expect("indexed owner");
            waiters.remove(&id);
            if waiters.is_empty() {
                self.incoming.remove(owner);
            }
        }
        if let Some(waiters) = self.incoming.get_mut(&id) {
            waiters.retain(|w| {
                let deps = self.outgoing.get_mut(w).expect("indexed waiter");
                self.edges -= usize::from(deps.fifo.remove(&id));
                deps.hard.contains(&id)
            });
            if waiters.is_empty() {
                self.incoming.remove(&id);
            }
        }
    }

    // Notifications need every predecessor. Bypass starts only from
    // waiters blocked by a grant, then follows all earlier dependencies.
    fn predecessors(&self, id: u64, first_hop: impl Fn(u64) -> bool) -> BTreeSet<u64> {
        let mut seen = BTreeSet::new();
        let mut pending = vec![id];
        while let Some(owner) = pending.pop() {
            if let Some(waiters) = self.incoming.get(&owner) {
                for &waiter in waiters {
                    if waiter != id && (owner != id || first_hop(waiter)) && seen.insert(waiter) {
                        pending.push(waiter);
                    }
                }
            }
        }
        seen
    }

    fn blockers(&self, id: u64, deps: &Dependencies) -> BTreeSet<u64> {
        let mut result = deps.hard.clone();
        if !deps.fifo.is_empty() {
            if self.outgoing.len() <= MAX_INDIRECT_WAITERS {
                let pass = self.predecessors(id, |w| self.outgoing[&w].hard.contains(&id));
                result.extend(deps.fifo.difference(&pass).copied());
            } else {
                result.extend(
                    deps.fifo
                        .iter()
                        .copied()
                        .filter(|older| !self.outgoing[older].hard.contains(&id)),
                );
            }
        }
        result
    }

    fn check(&self, id: u64, queue: &LockWaitQueue) -> Result<()> {
        // A BFS can query many FIFO exceptions in one immutable snapshot.
        // Build reverse masks once, lazily, only for small mixed queues.
        let mut reach = None;
        check_cycle(
            id,
            |w| self.outgoing.contains_key(&w),
            |w| {
                let deps = &self.outgoing[&w];
                if deps.fifo.is_empty() || self.outgoing.len() > MAX_INDIRECT_WAITERS {
                    return self.blockers(w, deps);
                }
                let paths = reach.get_or_insert_with(|| ReverseEdges::new(self));
                let pass = paths.reaching(w);
                let mut result = deps.hard.clone();
                result.extend(
                    deps.fifo
                        .iter()
                        .copied()
                        .filter(|&older| !paths.contains(pass, older)),
                );
                result
            },
            |waiter, blocker| queue.wait_edge(waiter, blocker),
        )
    }
}

// Each row lists the queued predecessors of one owner. Only hard
// predecessors seed a bypass. Earlier hops may also use FIFO dependencies.
struct ReverseEdges {
    ids: Vec<u64>,
    hard: [u64; MAX_INDIRECT_WAITERS],
    all: [u64; MAX_INDIRECT_WAITERS],
}

impl ReverseEdges {
    fn new(index: &WaitIndex) -> Self {
        let ids: Vec<_> = index.outgoing.keys().copied().collect();
        let mut hard = [0_u64; MAX_INDIRECT_WAITERS];
        let mut all = [0_u64; MAX_INDIRECT_WAITERS];
        for (i, deps) in index.outgoing.values().enumerate() {
            for owner in &deps.hard {
                if let Ok(j) = ids.binary_search(owner) {
                    hard[j] |= 1 << i;
                    all[j] |= 1 << i;
                }
            }
            for owner in &deps.fifo {
                let j = ids.binary_search(owner).expect("queued predecessor");
                all[j] |= 1 << i;
            }
        }
        Self { ids, hard, all }
    }

    fn reaching(&self, id: u64) -> u64 {
        let target = self.ids.binary_search(&id).expect("queued requester");
        let mut pending = self.hard[target];
        let mut seen = 1_u64 << target;
        while pending != 0 {
            let i = pending.trailing_zeros() as usize;
            seen |= 1 << i;
            pending = (pending | self.all[i]) & !seen;
        }
        seen & !(1 << target)
    }

    fn contains(&self, mask: u64, id: u64) -> bool {
        let bit = self.ids.binary_search(&id).expect("queued predecessor");
        mask & (1 << bit) != 0
    }
}

/// Serial lock scheduling for the embedded coordinator. The index is a
/// bounded optimization: dense queues use the original scan until drained.
#[derive(Debug)]
pub struct LockScheduler {
    locks: LockTable,
    queue: LockWaitQueue,
    index: Option<WaitIndex>,
}

impl Default for LockScheduler {
    fn default() -> Self {
        Self {
            locks: LockTable::default(),
            queue: LockWaitQueue::default(),
            index: Some(WaitIndex::default()),
        }
    }
}

impl LockScheduler {
    pub fn set_transaction_label(&mut self, id: u64, label: impl Into<String>) {
        self.queue.set_label(id, label);
    }

    #[cfg(test)]
    pub(super) fn has_transaction_label(&self, id: u64) -> bool {
        self.queue.labels.contains_key(&id)
    }

    pub fn table(&self) -> &LockTable {
        &self.locks
    }

    pub fn waiting(&self, id: u64) -> bool {
        self.index.as_ref().map_or_else(
            || self.queue.requests.iter().any(|r| r.transaction_id == id),
            |g| g.outgoing.contains_key(&id),
        )
    }

    // Restrict the temporary row as well as the published graph. A single
    // broad request may conflict with every owner and every older waiter.
    fn dependencies(
        &self,
        id: u64,
        request: &LockRequest,
        mut remaining: usize,
    ) -> Option<Dependencies> {
        let mut deps = Dependencies::default();
        for held in &self.locks.locks {
            if held.transaction_id != id
                && requests_conflict(&held.request, request)
                && !deps.hard.contains(&held.transaction_id)
            {
                remaining = remaining.checked_sub(1)?;
                deps.hard.insert(held.transaction_id);
            }
        }
        for older in &self.queue.requests {
            if requests_conflict(&older.request, request) {
                remaining = remaining.checked_sub(1)?;
                deps.fifo.insert(older.transaction_id);
            }
        }
        Some(deps)
    }

    fn blocked_by_scan(&self, id: u64, request: &LockRequest) -> bool {
        if self
            .locks
            .locks
            .iter()
            .any(|h| h.transaction_id != id && requests_conflict(&h.request, request))
        {
            return true;
        }
        if self.queue.requests.len() > MAX_INDIRECT_WAITERS {
            self.queue
                .direct_blockers(id, request, &self.locks)
                .next()
                .is_some()
        } else {
            !self
                .queue
                .blockers_for_holder(id, request, &self.locks)
                .is_empty()
        }
    }

    // A new or removed outgoing edge can change the indirect exception for
    // a predecessor. Crossing the indirect limit changes the rule globally.
    fn notify_change(&self, id: u64, crossing: bool, wake: &mut impl FnMut(u64)) {
        let Some(g) = self.index.as_ref().filter(|_| !crossing) else {
            for r in &self.queue.requests {
                wake(r.transaction_id);
            }
            return;
        };
        if g.outgoing.len() <= MAX_INDIRECT_WAITERS {
            for w in g.predecessors(id, |_| true) {
                if !g.outgoing[&w].fifo.is_empty() {
                    wake(w);
                }
            }
        } else if let Some(waiters) = g.incoming.get(&id) {
            for &w in waiters {
                wake(w);
            }
        }
    }

    pub fn cancel(&mut self, id: u64, mut wake: impl FnMut(u64)) {
        if !self.waiting(id) {
            return;
        }
        self.notify_change(
            id,
            self.queue.requests.len() == MAX_INDIRECT_WAITERS + 1,
            &mut wake,
        );
        self.queue.remove(id);
        if let Some(g) = &mut self.index {
            g.remove(id);
        } else if self.queue.requests.is_empty() {
            self.index = Some(WaitIndex::default());
        }
    }

    // A grant may cover multiple narrower locks. Since coverage is monotone,
    // a previously conflicting owner stays a blocker until restore or release.
    fn granted(&mut self, id: u64, request: &LockRequest) {
        if let Some(g) = &mut self.index {
            for r in &self.queue.requests {
                if !requests_conflict(&r.request, request) {
                    continue;
                }
                let deps = g
                    .outgoing
                    .get_mut(&r.transaction_id)
                    .expect("indexed waiter");
                if deps.hard.contains(&id) {
                    continue;
                }
                if g.edges == self.queue.limits.max_entries {
                    self.index = None;
                    return;
                }
                deps.hard.insert(id);
                g.incoming.entry(id).or_default().insert(r.transaction_id);
                g.edges += 1;
            }
        }
    }

    /// Consume a normalized request on grant. Return it for the caller to
    /// retry after notification while queued. Cancellation keeps held locks.
    pub fn acquire_or_wait(
        &mut self,
        id: u64,
        request: LockRequest,
        wake: impl FnMut(u64),
    ) -> Result<Option<LockRequest>> {
        // With no waiters we can transfer the request (including any owned
        // table name and key) directly into the table without indexing it.
        if self.queue.requests.is_empty()
            && !self
                .locks
                .locks
                .iter()
                .any(|held| held.transaction_id != id && requests_conflict(&held.request, &request))
        {
            self.locks.grant(id, request)?;
            return Ok(None);
        }
        if self.try_acquire(id, &request, wake)? {
            Ok(None)
        } else {
            Ok(Some(request))
        }
    }

    fn try_acquire(
        &mut self,
        id: u64,
        request: &LockRequest,
        mut wake: impl FnMut(u64),
    ) -> Result<bool> {
        let waiting = self.waiting(id);
        if waiting {
            // Enforce the single immutable request per waiter even in fallback.
            self.queue.enqueue(id, request)?;
        }
        let mut fresh = None;
        let blocked = if let Some(g) = &self.index {
            if !waiting {
                fresh = self.dependencies(id, request, self.queue.limits.max_entries - g.edges);
            }
            match g.outgoing.get(&id).or(fresh.as_ref()) {
                Some(deps) => !deps.hard.is_empty() || !g.blockers(id, deps).is_empty(),
                None => self.blocked_by_scan(id, request),
            }
        } else {
            self.blocked_by_scan(id, request)
        };
        if !blocked {
            if waiting {
                self.cancel(id, &mut wake);
            }
            self.locks.grant(id, request.clone())?;
            self.granted(id, request);
            return Ok(true);
        }
        if !waiting {
            self.queue.enqueue(id, request)?;
            if let Some(deps) = fresh {
                self.index
                    .as_mut()
                    .expect("active wait index")
                    .insert(id, deps);
            } else {
                // Publish fallback only after successful queue admission.
                self.index = None;
            }
        }
        let check = self.index.as_ref().map_or_else(
            || self.queue.check_deadlock(id, &self.locks),
            |g| g.check(id, &self.queue),
        );
        if let Err(error) = check {
            self.cancel(id, &mut wake);
            return Err(error);
        }
        if !waiting && self.queue.requests.len() <= MAX_INDIRECT_WAITERS + 1 {
            self.notify_change(
                id,
                self.queue.requests.len() == MAX_INDIRECT_WAITERS + 1,
                &mut wake,
            );
        }
        Ok(false)
    }

    pub fn restore(&mut self, id: u64, requests: Vec<LockRequest>, mut wake: impl FnMut(u64)) {
        self.cancel(id, &mut wake);
        self.remove_owner_edges(id, &mut wake);
        if !self.queue.requests.is_empty() {
            for request in &requests {
                self.granted(id, request);
            }
        }
        self.locks.restore_transaction(id, requests);
    }

    pub fn release(&mut self, id: u64, mut wake: impl FnMut(u64)) {
        self.queue.clear_label(id);
        self.locks.release_transaction(id);
        if !self.queue.requests.is_empty() {
            self.cancel(id, &mut wake);
            self.remove_owner_edges(id, &mut wake);
        }
    }

    fn remove_owner_edges(&mut self, id: u64, wake: &mut impl FnMut(u64)) {
        if let Some(g) = &mut self.index {
            if let Some(waiters) = g.incoming.remove(&id) {
                for w in waiters {
                    wake(w);
                    let deps = g.outgoing.get_mut(&w).expect("indexed waiter");
                    g.edges -= usize::from(deps.hard.remove(&id));
                }
            }
        } else {
            for r in &self.queue.requests {
                wake(r.transaction_id);
            }
        }
    }
}

#[cfg(test)]
mod tests;
