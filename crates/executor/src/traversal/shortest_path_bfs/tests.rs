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
use std::num::NonZeroUsize;

/// `(relationship, source, target)` in relationship-id adjacency order.
struct Graph(Vec<(u64, u64, u64)>);

impl Graph {
    fn adjacency(
        &self,
        node: NodeId,
        direction: AdjacencyDirection,
        visit: &mut dyn FnMut(RelId, NodeId) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        for &(relationship, source, target) in &self.0 {
            let neighbor = match direction {
                AdjacencyDirection::Outgoing if source == node.0 => target,
                AdjacencyDirection::Incoming if target == node.0 => source,
                _ => continue,
            };
            if visit(RelId(relationship), NodeId(neighbor))? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
        }
        Ok(ScanControl::Continue)
    }
}

struct Search {
    direction: RelationshipDirection,
    min_hops: usize,
    max_hops: usize,
    bounded: bool,
    all: bool,
    excluded: BTreeSet<RelId>,
    budget: usize,
}

impl Default for Search {
    fn default() -> Self {
        Self {
            direction: RelationshipDirection::Outgoing,
            min_hops: 1,
            max_hops: 16,
            bounded: true,
            all: false,
            excluded: BTreeSet::new(),
            budget: 1 << 20,
        }
    }
}

type Paths = Vec<(Vec<u64>, Vec<u64>)>;

#[test]
fn blocking_limit_preserves_fixed_error_and_types_elastic_refusal() {
    use hawdb_core::{ResourceBudgetKind, ResourceBudgetScope, RuntimeTaskContext};
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    use std::num::NonZeroU64;

    let n = |value| NonZeroU64::new(value).unwrap();
    let bound = NonZeroUsize::new(64).unwrap();
    let mut fixed = OperatorMemoryTracker::new(bound);
    charge(&mut fixed, 48).unwrap();
    assert!(matches!(
        charge(&mut fixed, 32),
        Err(HawDBError::Execution(_))
    ));
    assert_eq!(fixed.used_bytes, 48);

    let pool = ElasticMemoryPool::new(n(1024), n(16), NonZeroUsize::MIN).unwrap();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(16), n(16), n(1024)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let task = owner
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    let ledger =
        crate::QueryMemoryLedger::for_query(&crate::ExecutionMemoryConfig::default(), Some(&task))
            .unwrap();
    let account = ledger.account(
        crate::QueryMemoryClass::BlockingState,
        "shortestPath",
        bound,
    );
    let mut elastic = OperatorMemoryTracker::with_account(bound, account);
    charge(&mut elastic, 48).unwrap();
    let Err(HawDBError::ResourceBudgetExceeded(error)) = charge(&mut elastic, 32) else {
        panic!("expected typed shortest-path refusal");
    };
    assert_eq!(error.scope, ResourceBudgetScope::Operator);
    assert_eq!(error.resource, ResourceBudgetKind::MemoryBytes);
    assert_eq!(
        error.budget_option,
        "ExecutionMemoryConfig.blocking_operator_bytes"
    );
    assert_eq!((error.requested, error.used, error.budget), (32, 48, 64));
    assert!(!error.retryable);
    assert_eq!(ledger.snapshot().used_bytes, 48);
    drop((elastic, owner));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn external_visited_preserves_first_path_cycles_and_duplicate_relationships() {
    let fixture = external_index::tests::Fixture::new(1 << 24);
    let mut edges = Vec::new();
    for node in 1..=1024 {
        edges.push((node, 0, node));
        edges.push((2048 + node, node, 2048));
        edges.push((4096 + node, node, 0));
        edges.push((6144 + node, 0, node));
        edges.push((8192 + node, node, node));
    }
    edges.sort_unstable();
    let graph = Graph(edges);
    for direction in [
        RelationshipDirection::Outgoing,
        RelationshipDirection::Undirected,
    ] {
        let search = Search {
            direction,
            ..Search::default()
        };
        let expected = search.run(&graph, 0, 2048).unwrap();
        let bounded = Search {
            direction,
            budget: 64 * 1024,
            ..Search::default()
        };
        assert!(bounded
            .run(&graph, 0, 2048)
            .unwrap_err()
            .to_string()
            .contains("shortestPath search state exceeds blocking_operator_bytes"));
        let actual = bounded
            .run_limited_with_spill(&graph, 0, 2048, 1, Some(fixture.spill.clone()))
            .unwrap();
        assert_eq!(actual, expected);
        assert!(fixture.spill.run_count() > 0);
        fixture.assert_empty();
    }
}

impl Search {
    fn run(&self, graph: &Graph, source: u64, target: u64) -> Result<Option<Paths>> {
        self.run_limited(graph, source, target, usize::MAX)
    }

    fn run_limited(
        &self,
        graph: &Graph,
        source: u64,
        target: u64,
        limit: usize,
    ) -> Result<Option<Paths>> {
        self.run_limited_with_spill(graph, source, target, limit, None)
    }

    fn run_limited_with_spill(
        &self,
        graph: &Graph,
        source: u64,
        target: u64,
        limit: usize,
        spill: Option<std::sync::Arc<crate::kernel::SpillBudgetTracker>>,
    ) -> Result<Option<Paths>> {
        let spec = ShortestPathBfsSpec {
            source: NodeId(source),
            target: NodeId(target),
            direction: self.direction,
            min_hops: self.min_hops,
            max_hops: self.max_hops,
            bounded: self.bounded,
            all: self.all,
            excluded: &self.excluded,
        };
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(self.budget).unwrap());
        let mut checkpoint = || Ok(());
        let mut adjacency =
            |node: NodeId,
             direction: AdjacencyDirection,
             visit: &mut dyn FnMut(RelId, NodeId) -> Result<ScanControl>| {
                graph.adjacency(node, direction, visit)
            };
        let paths = match ShortestPathBfs::search(
            &spec,
            &mut adjacency,
            &mut tracker,
            &mut checkpoint,
            spill,
        )? {
            ShortestPathBfsOutcome::NotFound => None,
            ShortestPathBfsOutcome::ZeroLength => Some(vec![(vec![source], Vec::new())]),
            ShortestPathBfsOutcome::Found(search) => {
                let mut paths = Vec::new();
                search.visit_paths(
                    &mut tracker,
                    &mut checkpoint,
                    &mut |nodes, relationships| {
                        paths.push((
                            nodes.iter().map(|node| node.0).collect(),
                            relationships
                                .iter()
                                .map(|relationship| relationship.0)
                                .collect(),
                        ));
                        Ok(if paths.len() == limit {
                            ScanControl::Stop
                        } else {
                            ScanControl::Continue
                        })
                    },
                )?;
                (*search).release(&mut tracker);
                Some(paths)
            }
        };
        assert_eq!(tracker.used_bytes, 0, "search state must be released");
        Ok(paths)
    }
}

#[test]
fn external_parent_chains_and_unsupported_all_paths_preserve_results() {
    let fixture = external_index::tests::Fixture::new(1 << 24);
    let graph = Graph((0..700).map(|node| (node, node, node + 1)).collect());
    let search = Search {
        max_hops: 701,
        ..Search::default()
    };
    assert_eq!(
        search
            .run_limited_with_spill(&graph, 0, 700, 1, Some(fixture.spill.clone()))
            .unwrap(),
        search.run(&graph, 0, 700).unwrap(),
    );
    fixture.assert_empty();
    let previous_runs = fixture.spill.run_count();
    let all = Search {
        all: true,
        max_hops: 701,
        ..Search::default()
    };
    assert_eq!(
        all.run_limited_with_spill(&graph, 0, 700, 1, Some(fixture.spill.clone()))
            .unwrap(),
        all.run(&graph, 0, 700).unwrap(),
    );
    assert_eq!(fixture.spill.run_count(), previous_runs);
    fixture.assert_empty();
}

fn chain(length: u64) -> Graph {
    Graph((0..length).map(|index| (index, index, index + 1)).collect())
}

/// 1 -> {2, 3} -> 4, plus a longer detour 1 -> 5 -> 6 -> 4.
fn diamond() -> Graph {
    Graph(vec![
        (10, 1, 2),
        (11, 1, 3),
        (12, 2, 4),
        (13, 3, 4),
        (14, 1, 5),
        (15, 5, 6),
        (16, 6, 4),
    ])
}

#[test]
fn finds_directed_paths_in_both_orientations() {
    let graph = chain(4);
    let outgoing = Search::default().run(&graph, 0, 4).unwrap().unwrap();
    assert_eq!(outgoing, vec![(vec![0, 1, 2, 3, 4], vec![0, 1, 2, 3])]);
    assert_eq!(Search::default().run(&graph, 4, 0).unwrap(), None);
    let incoming = Search {
        direction: RelationshipDirection::Incoming,
        ..Search::default()
    }
    .run(&graph, 4, 0)
    .unwrap()
    .unwrap();
    assert_eq!(incoming, vec![(vec![4, 3, 2, 1, 0], vec![3, 2, 1, 0])]);
    let undirected = Search {
        direction: RelationshipDirection::Undirected,
        ..Search::default()
    }
    .run(&graph, 4, 1)
    .unwrap()
    .unwrap();
    assert_eq!(undirected, vec![(vec![4, 3, 2, 1], vec![3, 2, 1])]);
}

#[test]
fn shortest_path_selects_one_deterministic_path_and_all_selects_every_path() {
    let graph = diamond();
    let any = Search::default().run(&graph, 1, 4).unwrap().unwrap();
    assert_eq!(any, vec![(vec![1, 2, 4], vec![10, 12])]);
    let all = Search {
        all: true,
        ..Search::default()
    }
    .run(&graph, 1, 4)
    .unwrap()
    .unwrap();
    assert_eq!(
        all,
        vec![(vec![1, 2, 4], vec![10, 12]), (vec![1, 3, 4], vec![11, 13])]
    );
    let limited = Search {
        all: true,
        ..Search::default()
    }
    .run_limited(&graph, 1, 4, 1)
    .unwrap()
    .unwrap();
    assert_eq!(limited, vec![(vec![1, 2, 4], vec![10, 12])]);
}

#[test]
fn all_shortest_paths_keep_parallel_relationships_and_wide_layers() {
    // Two parallel first hops and a 2x2 layered middle: 2 * 2 * 2 paths.
    let graph = Graph(vec![
        (1, 0, 1),
        (2, 0, 1),
        (3, 1, 2),
        (4, 1, 3),
        (5, 2, 4),
        (6, 3, 4),
        (7, 4, 5),
        (8, 4, 5),
    ]);
    let all = Search {
        all: true,
        ..Search::default()
    }
    .run(&graph, 0, 5)
    .unwrap()
    .unwrap();
    assert_eq!(all.len(), 8);
    let unique = all.iter().cloned().collect::<BTreeSet<_>>();
    assert_eq!(unique.len(), 8);
    assert!(all.iter().all(|(nodes, relationships)| {
        nodes.len() == 5 && relationships.len() == 4 && nodes[0] == 0 && nodes[4] == 5
    }));
}

#[test]
fn equal_endpoints_depend_on_the_minimum_hop_count() {
    let graph = Graph(vec![(1, 0, 0), (2, 0, 1), (3, 1, 0)]);
    assert_eq!(
        Search {
            min_hops: 0,
            ..Search::default()
        }
        .run(&graph, 0, 0)
        .unwrap(),
        Some(vec![(vec![0], vec![])])
    );
    assert_eq!(Search::default().run(&graph, 0, 0).unwrap(), None);
    // A zero minimum does not change paths between distinct endpoints.
    assert_eq!(
        Search {
            min_hops: 0,
            ..Search::default()
        }
        .run(&graph, 0, 1)
        .unwrap(),
        Some(vec![(vec![0, 1], vec![2])])
    );
}

#[test]
fn bounds_and_unbounded_hop_cap_fail_closed() {
    let graph = chain(6);
    let bounded = Search {
        max_hops: 3,
        ..Search::default()
    };
    assert_eq!(bounded.run(&graph, 0, 6).unwrap(), None);
    assert!(bounded.run(&graph, 0, 3).unwrap().is_some());
    let capped = Search {
        max_hops: 3,
        bounded: false,
        ..Search::default()
    };
    let error = capped.run(&graph, 0, 6).unwrap_err().to_string();
    assert!(error.contains("3-hop limit"), "{error}");
    // An exhausted component proves absence even for an unbounded pattern.
    let disconnected = Graph(vec![(1, 0, 1), (2, 1, 2), (3, 7, 8)]);
    assert_eq!(capped.run(&disconnected, 0, 8).unwrap(), None);
}

#[test]
fn excluded_relationships_are_not_traversed() {
    let search = Search {
        all: true,
        excluded: BTreeSet::from([RelId(10)]),
        ..Search::default()
    };
    assert_eq!(
        search.run(&diamond(), 1, 4).unwrap().unwrap(),
        vec![(vec![1, 3, 4], vec![11, 13])]
    );
}

#[test]
fn search_state_is_charged_to_the_operator_budget() {
    let graph = Graph((0..512).map(|index| (index, 0, index + 1)).collect());
    let error = Search {
        budget: 4096,
        ..Search::default()
    }
    .run(&graph, 0, 10_000)
    .unwrap_err()
    .to_string();
    assert!(error.contains("blocking_operator_bytes"), "{error}");
}

#[test]
fn checkpoints_interrupt_discovery_and_enumeration() {
    let graph = diamond();
    let spec = ShortestPathBfsSpec {
        source: NodeId(1),
        target: NodeId(4),
        direction: RelationshipDirection::Outgoing,
        min_hops: 1,
        max_hops: 8,
        bounded: true,
        all: true,
        excluded: &BTreeSet::new(),
    };
    let mut adjacency =
        |node: NodeId,
         direction: AdjacencyDirection,
         visit: &mut dyn FnMut(RelId, NodeId) -> Result<ScanControl>| {
            graph.adjacency(node, direction, visit)
        };
    for allowed in 0..4 {
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
        let mut calls = 0;
        let mut checkpoint = || {
            calls += 1;
            if calls > allowed {
                Err(HawDBError::Execution("cancelled".into()))
            } else {
                Ok(())
            }
        };
        let error = match ShortestPathBfs::search(
            &spec,
            &mut adjacency,
            &mut tracker,
            &mut checkpoint,
            None,
        ) {
            Err(error) => error,
            Ok(ShortestPathBfsOutcome::Found(search)) => {
                let result = search.visit_paths(&mut tracker, &mut checkpoint, &mut |_, _| {
                    Ok(ScanControl::Continue)
                });
                (*search).release(&mut tracker);
                result.unwrap_err()
            }
            Ok(_) => panic!("diamond endpoints are connected"),
        };
        assert!(error.to_string().contains("cancelled"));
    }
}

#[test]
fn resident_hint_requires_headroom_and_rejects_unknown_or_overflowing_counts() {
    assert!(ShortestPathBfs::prefer_resident(257, 8 << 20));
    assert!(!ShortestPathBfs::prefer_resident(257, 64 << 10));
    assert!(!ShortestPathBfs::prefer_resident(8192, 128 << 10));
    assert!(!ShortestPathBfs::prefer_resident(0, usize::MAX));
    assert!(!ShortestPathBfs::prefer_resident(usize::MAX, usize::MAX));
    assert!(!ShortestPathBfs::prefer_resident(
        usize::MAX / 2,
        usize::MAX
    ));
}

#[test]
fn external_bfs_preserves_both_sides_startup_floor_under_large_budget() {
    use hawdb_core::RuntimeTaskContext;
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    use std::num::NonZeroU64;

    let graph = chain(3);
    let startup = ShortestPathBfs::external_startup_bytes();
    let large_budget = NonZeroUsize::new(256 * 1024).unwrap();
    let excluded = std::collections::BTreeSet::new();
    let spec = ShortestPathBfsSpec {
        source: NodeId(0),
        target: NodeId(3),
        min_hops: 1,
        max_hops: 8,
        bounded: true,
        all: false,
        direction: RelationshipDirection::Outgoing,
        excluded: &excluded,
    };

    // Allow only small scratch for meeting/path enumeration (`1024` bytes,
    // strictly below the `3072`-byte cost of even a single 256->512 SoA index
    // widening): `forward` must not steal `backward`'s startup floor.
    let scratch_headroom = 1024usize;
    assert!(scratch_headroom < 256 * (size_of::<NodeId>() + size_of::<u32>()));
    let available = startup + scratch_headroom;

    // Fixed budget with prior usage leaving `startup + scratch_headroom`:
    // `forward` must not steal `backward`'s startup floor by scaling its
    // resident SoA index above `MIN_BUFFER_ENTRIES`.
    let fixed_fixture = external_index::tests::Fixture::new(1 << 20);
    let mut fixed_tracker = OperatorMemoryTracker::new(large_budget);
    let prior = large_budget.get() - available;
    charge(&mut fixed_tracker, prior).unwrap();
    let mut fixed_adj =
        |node: NodeId,
         direction: AdjacencyDirection,
         visit: &mut dyn FnMut(RelId, NodeId) -> Result<ScanControl>| {
            graph.adjacency(node, direction, visit)
        };
    let mut checkpoint = || Ok(());
    let outcome = ShortestPathBfs::search(
        &spec,
        &mut fixed_adj,
        &mut fixed_tracker,
        &mut checkpoint,
        Some(fixed_fixture.spill.clone()),
    )
    .unwrap();
    let ShortestPathBfsOutcome::Found(search) = outcome else {
        panic!("expected path under exact fixed external_startup_bytes() headroom");
    };
    let mut paths = Vec::new();
    search
        .visit_paths(&mut fixed_tracker, &mut checkpoint, &mut |nodes, rels| {
            paths.push((
                nodes.iter().map(|n| n.0).collect::<Vec<_>>(),
                rels.iter().map(|r| r.0).collect::<Vec<_>>(),
            ));
            Ok(ScanControl::Continue)
        })
        .unwrap();
    assert_eq!(paths, vec![(vec![0, 1, 2, 3], vec![0, 1, 2])]);
    (*search).release(&mut fixed_tracker);
    fixed_tracker.release(prior);
    assert_eq!(fixed_tracker.used_bytes, 0);
    fixed_fixture.assert_empty();

    // Elastic pool paused at `startup + scratch_headroom` under a 256 KiB
    // operator budget: both sides must start cleanly without `forward`
    // consuming `backward`'s protected floor.
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let pool = ElasticMemoryPool::new(n(256 * 1024), n(1), NonZeroUsize::new(2).unwrap()).unwrap();
    let policy =
        ElasticMemoryPolicy::new(n(available as u64), n(available as u64), n(256 * 1024)).unwrap();
    let owner = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
    let task = owner
        .bind_task_context(RuntimeTaskContext::default())
        .unwrap();
    let ledger =
        crate::QueryMemoryLedger::for_query(&crate::ExecutionMemoryConfig::default(), Some(&task))
            .unwrap();
    let account = ledger.account(
        crate::QueryMemoryClass::BlockingState,
        "shortestPath",
        large_budget,
    );
    let _phase = account
        .enter_phase(NonZeroUsize::new(startup).unwrap())
        .unwrap();
    pool.set_growth_paused(true);
    let mut elastic_tracker = OperatorMemoryTracker::with_account(large_budget, account);
    let elastic_fixture = external_index::tests::Fixture::new(1 << 20);
    let mut elastic_adj =
        |node: NodeId,
         direction: AdjacencyDirection,
         visit: &mut dyn FnMut(RelId, NodeId) -> Result<ScanControl>| {
            graph.adjacency(node, direction, visit)
        };
    let outcome = ShortestPathBfs::search(
        &spec,
        &mut elastic_adj,
        &mut elastic_tracker,
        &mut checkpoint,
        Some(elastic_fixture.spill.clone()),
    )
    .unwrap();
    let ShortestPathBfsOutcome::Found(search) = outcome else {
        panic!("expected path under exact elastic protected phase floor");
    };
    (*search).release(&mut elastic_tracker);
    assert_eq!(elastic_tracker.used_bytes, 0);
    drop((_phase, elastic_tracker, owner));
    assert_eq!(pool.snapshot().granted_bytes, 0);
    elastic_fixture.assert_empty();
}
