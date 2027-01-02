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

//! Level-synchronous discovery and ordered, output-bounded path enumeration.

use super::*;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::mem::size_of;
use std::ops::Range;

#[derive(Default)]
struct SearchKeyHasher(u64);

impl Hasher for SearchKeyHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self
                .0
                .wrapping_mul(0x517cc1b727220a95)
                .wrapping_add(u64::from(byte));
        }
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.0 = self
            .0
            .rotate_left(5)
            .wrapping_add(value)
            .wrapping_mul(0x517cc1b727220a95);
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.0 ^ (self.0 >> 32)
    }
}

type FastSearchDagMap = HashMap<(NodeId, usize), usize, BuildHasherDefault<SearchKeyHasher>>;

pub(super) struct ShortestPathSearchResult {
    pub(super) paths: Vec<Vec<NodeId>>,
    pub(super) tracker: OperatorMemoryTracker,
    pub(super) visited_paths: usize,
}

struct SearchNode {
    id: NodeId,
    depth: usize,
    successors: Range<usize>,
    reaches_target: bool,
}

#[derive(Default)]
struct SearchDag {
    nodes: Vec<SearchNode>,
    edges: Vec<usize>,
    index: FastSearchDagMap,
    index_bytes: usize,
}

impl SearchDag {
    fn node(
        &mut self,
        id: NodeId,
        depth: usize,
        lower_bounded: bool,
        tracker: &mut OperatorMemoryTracker,
    ) -> Result<usize> {
        let key = (id, if lower_bounded { depth } else { 0 });
        if let Some(&index) = self.index.get(&key) {
            return Ok(index);
        }
        if self.index.len() == self.index.capacity() {
            let capacity = self.index.capacity().saturating_mul(2).max(8);
            // Conservative allowance for bucket slack, control bytes and
            // alignment. Keep the old table charged throughout rehashing.
            let bytes = capacity
                .saturating_mul(4)
                .saturating_mul(size_of::<((NodeId, usize), usize)>() + size_of::<usize>())
                .saturating_add(128);
            charge(tracker, bytes)?;
            let mut index =
                FastSearchDagMap::with_capacity_and_hasher(capacity, BuildHasherDefault::default());
            index.extend(self.index.drain());
            self.index = index;
            tracker.release(self.index_bytes);
            self.index_bytes = bytes;
        }
        grow_vec(&mut self.nodes, tracker)?;
        let index = self.nodes.len();
        self.nodes.push(SearchNode {
            id,
            depth,
            successors: 0..0,
            reaches_target: false,
        });
        self.index.insert(key, index);
        Ok(index)
    }

    fn memory_bytes(&self) -> usize {
        vector_bytes(&self.nodes)
            .saturating_add(vector_bytes(&self.edges))
            .saturating_add(self.index_bytes)
    }

    fn mark_target(
        &mut self,
        target: NodeId,
        depth: usize,
        checkpoint: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        // Nodes are appended in BFS level order, so every edge points forward.
        for index in (0..self.nodes.len()).rev() {
            checkpoint()?;
            let node = &self.nodes[index];
            let mut reaches = node.id == target && node.depth == depth;
            for &next in &self.edges[node.successors.clone()] {
                checkpoint()?;
                reaches |= self.nodes[next].reaches_target;
            }
            self.nodes[index].reaches_target = reaches;
        }
        Ok(())
    }

    fn visit_paths(
        &mut self,
        search: &ShortestPathSearch<'_>,
        depth: usize,
        limit: usize,
        tracker: &mut OperatorMemoryTracker,
        mut checkpoint: impl FnMut() -> Result<()>,
        on_path: &mut dyn FnMut(&[NodeId], &mut OperatorMemoryTracker) -> Result<ScanControl>,
    ) -> Result<(usize, ScanControl)> {
        self.mark_target(search.target, depth, &mut checkpoint)?;
        if !self.nodes[0].reaches_target || limit == 0 {
            return Ok((0, ScanControl::Continue));
        }
        let length = depth.saturating_add(1);
        let scratch_bytes = length.saturating_mul(size_of::<NodeId>() + size_of::<Range<usize>>());
        charge(tracker, scratch_bytes)?;
        let mut path = Vec::with_capacity(length);
        let mut frames = Vec::with_capacity(length);
        let mut emitted = 0usize;
        let mut control = ScanControl::Continue;
        path.push(search.source);
        frames.push(self.nodes[0].successors.clone());
        while let Some(frame) = frames.last_mut() {
            checkpoint()?;
            let Some(edge) = frame.next() else {
                frames.pop();
                path.pop();
                continue;
            };
            let next = &self.nodes[self.edges[edge]];
            if !next.reaches_target || (search.min_hops > 1 && path.contains(&next.id)) {
                continue;
            }
            path.push(next.id);
            if next.id == search.target {
                let step_control = on_path(&path, tracker)?;
                path.pop();
                emitted = emitted.saturating_add(1);
                if step_control == ScanControl::Stop {
                    control = ScanControl::Stop;
                    break;
                }
                if emitted == limit {
                    break;
                }
            } else {
                frames.push(next.successors.clone());
            }
        }
        drop(frames);
        drop(path);
        tracker.release(scratch_bytes);
        Ok((emitted, control))
    }

    fn materialize(
        &mut self,
        search: &ShortestPathSearch<'_>,
        depth: usize,
        limit: usize,
        tracker: &mut OperatorMemoryTracker,
        checkpoint: impl FnMut() -> Result<()>,
    ) -> Result<Vec<Vec<NodeId>>> {
        let mut paths = Vec::new();
        self.visit_paths(
            search,
            depth,
            limit,
            tracker,
            checkpoint,
            &mut |path, tracker| {
                grow_vec(&mut paths, tracker)?;
                charge(tracker, path.len().saturating_mul(size_of::<NodeId>()))?;
                paths.push(path.to_vec());
                Ok(ScanControl::Continue)
            },
        )?;
        Ok(paths)
    }
}

pub(super) struct ShortestPathVisitSummary {
    pub(super) tracker: OperatorMemoryTracker,
    pub(super) visited_paths: usize,
    pub(super) control: ScanControl,
}

pub(super) fn visit_shortest_paths(
    store: &dyn GraphExecutionRead,
    search: ShortestPathSearch<'_>,
    memory_budget: NonZeroUsize,
    result_limit: usize,
    memory_account: QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
    on_path: &mut dyn FnMut(&[NodeId]) -> Result<ScanControl>,
) -> Result<ShortestPathVisitSummary> {
    runtime_checkpoint(task_context)?;
    let mut tracker = OperatorMemoryTracker::with_account(memory_budget, memory_account.clone());
    let source_account = memory_account
        .sibling(
            QueryMemoryClass::ExternalRead,
            "ShortestPathExec adjacency",
            memory_account.query_budget_bytes(),
        )
        .with_retained_state(memory_account);
    let mut visited_paths = 0usize;
    let mut control = ScanControl::Continue;
    let max_hops = search
        .max_hops
        .min(store.node_count_for_label(None).saturating_sub(1));
    if result_limit == 0
        || search.source == search.target
        || max_hops < search.min_hops
        || max_hops == 0
    {
        return Ok(ShortestPathVisitSummary {
            tracker,
            visited_paths,
            control,
        });
    }
    let visibility_props = search
        .path_node_visibility_filter
        .map(property_filter_required_properties);
    let lower_bounded = search.min_hops > 1;
    let mut dag = SearchDag::default();
    dag.node(search.source, 0, lower_bounded, &mut tracker)?;
    let mut level = 0..1;
    for depth in 0..max_hops {
        runtime_checkpoint(task_context)?;
        let next_depth = depth + 1;
        let mut found_target = false;
        for current in level.clone() {
            runtime_checkpoint(task_context)?;
            if dag.nodes[current].id == search.target {
                continue;
            }
            visited_paths = visited_paths.saturating_add(1);
            let edge_start = dag.edges.len();
            let memory = AdjacencyReadMemory {
                budget_bytes: source_account.budget_bytes().get(),
                account: Some(&source_account),
            };
            visit_one_hop_adjacency_entries(
                store,
                dag.nodes[current].id,
                search.rel_type_id,
                search.direction,
                memory,
                task_context,
                &mut |_rel_id, next_id| {
                    runtime_checkpoint(task_context)?;
                    if next_id == search.source {
                        return Ok(ScanControl::Continue);
                    }
                    let is_target = next_id == search.target;
                    if (is_target && next_depth < search.min_hops)
                        || (!is_target
                            && (next_depth == max_hops || (found_target && !lower_bounded)))
                    {
                        return Ok(ScanControl::Continue);
                    }
                    if let (Some(filter), Some(props)) = (
                        search.path_node_visibility_filter,
                        visibility_props.as_ref(),
                    ) {
                        let Some((node, _lease)) = projected_node_with_lease(
                            store,
                            next_id,
                            None,
                            props,
                            &mut |bytes| memory.admit_node_lease(bytes, 0, task_context),
                            task_context,
                        )?
                        else {
                            return Ok(ScanControl::Continue);
                        };
                        if !node_matches_property_filter(&node, filter) {
                            return Ok(ScanControl::Continue);
                        }
                    }
                    let next = dag.node(next_id, next_depth, lower_bounded, &mut tracker)?;
                    if dag.nodes[next].depth == next_depth {
                        grow_vec(&mut dag.edges, &mut tracker)?;
                        dag.edges.push(next);
                        found_target |= is_target;
                    }
                    Ok(ScanControl::Continue)
                },
            )?;
            dag.nodes[current].successors = edge_start..dag.edges.len();
        }
        if found_target {
            let (emitted, visit_control) = dag.visit_paths(
                &search,
                next_depth,
                result_limit,
                &mut tracker,
                || {
                    if let Some(task) = task_context {
                        task.charge_work(1)?;
                    }
                    runtime_checkpoint(task_context)
                },
                &mut |path, _| on_path(path),
            )?;
            control = visit_control;
            if emitted > 0 || control == ScanControl::Stop {
                break;
            }
        }
        level = level.end..dag.nodes.len();
        if level.is_empty() {
            break;
        }
    }
    runtime_checkpoint(task_context)?;
    let dag_bytes = dag.memory_bytes();
    drop(dag);
    tracker.release(dag_bytes);
    debug_assert_eq!(tracker.used_bytes, 0);
    Ok(ShortestPathVisitSummary {
        tracker,
        visited_paths,
        control,
    })
}

pub(super) fn search_shortest_paths(
    store: &dyn GraphExecutionRead,
    search: ShortestPathSearch<'_>,
    memory_budget: NonZeroUsize,
    result_limit: usize,
    memory_account: QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
    observer: &dyn ExecutionObserver,
) -> Result<ShortestPathSearchResult> {
    runtime_checkpoint(task_context)?;
    let mut tracker = OperatorMemoryTracker::with_account(memory_budget, memory_account.clone());
    let source_account = memory_account
        .sibling(
            QueryMemoryClass::ExternalRead,
            "ShortestPathExec adjacency",
            memory_account.query_budget_bytes(),
        )
        .with_retained_state(memory_account);
    let mut paths = Vec::new();
    let mut visited_paths = 0usize;
    let max_hops = search
        .max_hops
        .min(store.node_count_for_label(None).saturating_sub(1));
    if result_limit == 0
        || search.source == search.target
        || max_hops < search.min_hops
        || max_hops == 0
    {
        return Ok(ShortestPathSearchResult {
            paths,
            tracker,
            visited_paths,
        });
    }
    let visibility_props = search
        .path_node_visibility_filter
        .map(property_filter_required_properties);
    let lower_bounded = search.min_hops > 1;
    let mut dag = SearchDag::default();
    dag.node(search.source, 0, lower_bounded, &mut tracker)?;
    let mut level = 0..1;
    let _ = observer;
    for depth in 0..max_hops {
        runtime_checkpoint(task_context)?;
        let next_depth = depth + 1;
        let mut found_target = false;
        for current in level.clone() {
            runtime_checkpoint(task_context)?;
            if dag.nodes[current].id == search.target {
                continue;
            }
            visited_paths = visited_paths.saturating_add(1);
            let edge_start = dag.edges.len();
            let memory = AdjacencyReadMemory {
                budget_bytes: source_account.budget_bytes().get(),
                account: Some(&source_account),
            };
            visit_one_hop_adjacency_entries(
                store,
                dag.nodes[current].id,
                search.rel_type_id,
                search.direction,
                memory,
                task_context,
                &mut |_rel_id, next_id| {
                    runtime_checkpoint(task_context)?;
                    if next_id == search.source {
                        return Ok(ScanControl::Continue);
                    }
                    let is_target = next_id == search.target;
                    if (is_target && next_depth < search.min_hops)
                        || (!is_target
                            && (next_depth == max_hops || (found_target && !lower_bounded)))
                    {
                        return Ok(ScanControl::Continue);
                    }
                    if let (Some(filter), Some(props)) = (
                        search.path_node_visibility_filter,
                        visibility_props.as_ref(),
                    ) {
                        let Some((node, _lease)) = projected_node_with_lease(
                            store,
                            next_id,
                            None,
                            props,
                            &mut |bytes| memory.admit_node_lease(bytes, 0, task_context),
                            task_context,
                        )?
                        else {
                            return Ok(ScanControl::Continue);
                        };
                        if !node_matches_property_filter(&node, filter) {
                            return Ok(ScanControl::Continue);
                        }
                    }
                    let next = dag.node(next_id, next_depth, lower_bounded, &mut tracker)?;
                    if dag.nodes[next].depth == next_depth {
                        grow_vec(&mut dag.edges, &mut tracker)?;
                        dag.edges.push(next);
                        found_target |= is_target;
                    }
                    Ok(ScanControl::Continue)
                },
            )?;
            dag.nodes[current].successors = edge_start..dag.edges.len();
        }
        if found_target {
            paths = dag.materialize(&search, next_depth, result_limit, &mut tracker, || {
                if let Some(task) = task_context {
                    task.charge_work(1)?;
                }
                runtime_checkpoint(task_context)
            })?;
            if !paths.is_empty() {
                break;
            }
        }
        level = level.end..dag.nodes.len();
        if level.is_empty() {
            break;
        }
    }
    runtime_checkpoint(task_context)?;
    let dag_bytes = dag.memory_bytes();
    drop(dag);
    tracker.release(dag_bytes);
    debug_assert_eq!(
        tracker.used_bytes,
        vector_bytes(&paths) + paths.iter().map(vector_bytes).sum::<usize>()
    );
    Ok(ShortestPathSearchResult {
        paths,
        tracker,
        visited_paths,
    })
}

fn charge(tracker: &mut OperatorMemoryTracker, bytes: usize) -> Result<()> {
    if tracker.would_exceed(bytes) {
        return Err(HawDBError::Execution(format!(
            "ShortestPathExec state exceeds blocking_operator_bytes {}",
            tracker.budget_bytes
        )));
    }
    tracker.try_charge(bytes)
}

fn vector_bytes<T>(values: &Vec<T>) -> usize {
    values.capacity().saturating_mul(size_of::<T>())
}

fn grow_vec<T>(values: &mut Vec<T>, tracker: &mut OperatorMemoryTracker) -> Result<()> {
    if values.len() < values.capacity() {
        return Ok(());
    }
    let capacity = values.capacity().saturating_mul(2).max(4);
    charge(tracker, capacity.saturating_mul(size_of::<T>()))?;
    let old_bytes = vector_bytes(values);
    let mut replacement = Vec::with_capacity(capacity);
    replacement.append(values);
    *values = replacement;
    tracker.release(old_bytes);
    Ok(())
}

#[cfg(test)]
mod tests;
