// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::{RuntimeCancellationToken, RuntimeTaskContext};
use std::cell::RefCell;

struct FeedbackGraph {
    count: usize,
    eligible: usize,
    sparse_ids: bool,
    useful_links: bool,
    scored: RefCell<Vec<u32>>,
    cancel: Option<(usize, RuntimeCancellationToken)>,
}

impl DiskAnnRead for FeedbackGraph {
    fn len(&self) -> usize {
        self.count
    }
    fn dimension(&self) -> usize {
        2
    }
    fn metric(&self) -> VectorDistance {
        VectorDistance::Euclidean
    }
    fn max_degree(&self) -> usize {
        16
    }
    fn entry_point(&self) -> Option<u32> {
        Some(0)
    }
    fn ids_are_sorted(&self) -> bool {
        true
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        Ok(if self.sparse_ids {
            u64::from(ordinal) * 3 + 7
        } else {
            u64::from(ordinal)
        })
    }
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
        Ok((0..16).map(move |offset| {
            (if self.useful_links {
                (ordinal as usize + offset + 1) % self.eligible
            } else {
                self.eligible + (ordinal as usize * 17 + offset) % (self.count - self.eligible)
            }) as u32
        }))
    }
    fn distance(&self, _: &[f32], ordinal: u32, _: Option<&RuntimeTaskContext>) -> Result<f64> {
        assert!(
            (ordinal as usize) < self.eligible,
            "excluded payload must never be read"
        );
        let mut scored = self.scored.borrow_mut();
        assert!(
            !scored.contains(&ordinal),
            "a path switch must not rescore visited candidates"
        );
        scored.push(ordinal);
        if let Some((count, token)) = &self.cancel
            && scored.len() == *count
        {
            token.cancel();
        }
        Ok((self.eligible - ordinal as usize) as f64)
    }
}

#[test]
fn diskann_feedback_switches_once_and_matches_the_complete_filtered_domain() {
    for sparse_ids in [false, true] {
        for ratio in [10, 100, 1000] {
            for eligible in [65, 96, 129] {
                let graph = FeedbackGraph {
                    count: eligible * ratio,
                    eligible,
                    sparse_ids,
                    useful_links: false,
                    scored: RefCell::default(),
                    cancel: None,
                };
                let ids: Vec<_> = (0..eligible as u32)
                    .map(|id| graph.id(id).unwrap())
                    .collect();
                let result = search_diskann(
                    &graph,
                    &[0.0, 0.0],
                    5,
                    Some(CandidateSet::exact(&ids)),
                    DiskAnnSearchOptions {
                        beam_width: 8,
                        max_visited: 8192,
                        ..Default::default()
                    },
                )
                .unwrap();
                assert!(
                    result.report.adaptive_exact_scan,
                    "ratio={ratio}, eligible={eligible}, sparse={sparse_ids}"
                );
                assert_eq!(result.report.distance_comparisons, eligible);
                assert_eq!(
                    result.hits,
                    (eligible - 5..eligible)
                        .rev()
                        .map(|ordinal| DiskAnnHit {
                            id: graph.id(ordinal as u32).unwrap(),
                            distance: (eligible - ordinal) as f64,
                        })
                        .collect::<Vec<_>>()
                );
                assert!(
                    result.report.visited_nodes
                        + result.report.id_lookup_steps
                        + result.report.seed_steps
                        <= 8192
                );
            }
        }
    }
}

#[test]
fn diskann_feedback_keeps_productive_navigation_and_preserves_refusal() {
    for (useful_links, work) in [(true, 8192), (false, 80)] {
        let graph = FeedbackGraph {
            count: 6400,
            eligible: 65,
            sparse_ids: false,
            useful_links,
            scored: RefCell::default(),
            cancel: None,
        };
        let ids: Vec<_> = (0..65).collect();
        let result = search_diskann(
            &graph,
            &[0.0, 0.0],
            5,
            Some(CandidateSet::exact(&ids)),
            DiskAnnSearchOptions {
                beam_width: 8,
                max_visited: work,
                ..Default::default()
            },
        );
        if useful_links {
            assert!(!result.unwrap().report.adaptive_exact_scan);
        } else {
            assert!(matches!(result, Err(ProjectionError::Admission(_))));
            assert!(graph.scored.borrow().len() < graph.eligible);
        }
    }
}

#[test]
fn diskann_feedback_cancellation_during_exact_completion_returns_no_output() {
    let token = RuntimeCancellationToken::new();
    let task = RuntimeTaskContext::without_deadline(token.clone());
    let graph = FeedbackGraph {
        count: 6400,
        eligible: 65,
        sparse_ids: false,
        useful_links: false,
        scored: RefCell::default(),
        cancel: Some((12, token)),
    };
    let ids: Vec<_> = (0..65).collect();
    assert!(matches!(
        search_diskann(
            &graph,
            &[0.0, 0.0],
            5,
            Some(CandidateSet::exact(&ids)),
            DiskAnnSearchOptions {
                beam_width: 8,
                task: Some(&task),
                ..Default::default()
            },
        ),
        Err(ProjectionError::Cancelled(_))
    ));
    assert_eq!(graph.scored.borrow().len(), 12);
}

#[test]
#[ignore = "local filtered DiskANN feedback differential campaign"]
fn diskann_feedback_differential_campaign() {
    diskann_feedback_switches_once_and_matches_the_complete_filtered_domain();
    diskann_feedback_keeps_productive_navigation_and_preserves_refusal();
    diskann_feedback_cancellation_during_exact_completion_returns_no_output();
    diskann_small_beam_recall_is_compared_with_exhaustive_filtered_groundtruth();
}

fn options(count: usize) -> DiskAnnSearchOptions<'static> {
    DiskAnnSearchOptions {
        beam_width: count.max(1),
        ..Default::default()
    }
}

fn graph(entries: Vec<(u64, Vec<f32>)>, metric: VectorDistance, lsg: bool) -> DiskAnnIndex {
    DiskAnnIndex::build(
        2,
        metric,
        entries,
        DiskAnnBuildConfig {
            max_degree: 4,
            build_beam: 16,
            lsg: lsg.then_some(LsgBuildConfig::default()),
            ..Default::default()
        },
        None,
    )
    .unwrap()
}

#[test]
fn diskann_build_preflight_refuses_unrepresentable_count_without_allocating() {
    if let Some(count) = (u32::MAX as usize).checked_add(1) {
        assert!(matches!(
            DiskAnnIndex::build_memory_bound(count, 2, Default::default()),
            Err(ProjectionError::InvalidConfiguration(_))
        ));
    }
}

#[test]
fn diskann_full_beam_matches_exhaustive_distances_with_and_without_lsg() {
    let entries: Vec<_> = (0..61)
        .map(|index| {
            (
                index * 3 + 7,
                vec![((index * 17) % 41) as f32 - 20.0, index as f32 - 30.5],
            )
        })
        .collect();
    for metric in [VectorDistance::Cosine, VectorDistance::Euclidean] {
        for lsg in [false, true] {
            let graph = graph(entries.clone(), metric, lsg);
            let mut expected: Vec<_> = entries
                .iter()
                .map(|(id, vector)| DiskAnnHit {
                    id: *id,
                    distance: distance(metric, &[2.0, -1.0], vector, None).unwrap(),
                })
                .collect();
            expected.sort_by(|left, right| {
                left.distance
                    .total_cmp(&right.distance)
                    .then_with(|| left.id.cmp(&right.id))
            });
            let output =
                search_diskann(&graph, &[2.0, -1.0], 17, None, options(graph.len())).unwrap();
            assert_eq!(output.hits, expected[..17], "{metric:?}, LSG={lsg}");
            assert_eq!(output.report.visited_nodes, entries.len());
            assert_eq!(output.report.distance_comparisons, entries.len());
            assert!(graph.retained_bytes() <= graph.config().max_working_bytes);
            for ordinal in 0..graph.len() as u32 {
                let neighbors: Vec<_> = graph.neighbors(ordinal).unwrap().collect();
                assert!(neighbors.len() <= graph.config().max_degree);
                assert!(!neighbors.is_empty());
            }
        }
    }
}

/// The matching vertex is reachable only through excluded vertices. Reading
/// any excluded vector fails, so post-filtering an ordinary ANN cannot pass.
struct BridgeGraph {
    scored: RefCell<Vec<u64>>,
}
impl DiskAnnRead for BridgeGraph {
    fn len(&self) -> usize {
        5
    }
    fn dimension(&self) -> usize {
        2
    }
    fn metric(&self) -> VectorDistance {
        VectorDistance::Euclidean
    }
    fn max_degree(&self) -> usize {
        1
    }
    fn entry_point(&self) -> Option<u32> {
        Some(0)
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        Ok(u64::from(ordinal) * 10 + 3)
    }
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
        Ok((ordinal + 1 < 5).then_some(ordinal + 1).into_iter())
    }
    fn distance(&self, _: &[f32], ordinal: u32, _: Option<&RuntimeTaskContext>) -> Result<f64> {
        assert_eq!(ordinal, 4, "excluded vector reached the scorer");
        self.scored.borrow_mut().push(self.id(ordinal)?);
        Ok(0.25)
    }
}

#[test]
fn diskann_filtered_navigation_crosses_rejected_vertices_before_scoring() {
    let graph = BridgeGraph {
        scored: RefCell::default(),
    };
    let output = search_diskann(
        &graph,
        &[0.0, 0.0],
        1,
        Some(CandidateSet::exact(&[43])),
        options(1),
    )
    .unwrap();
    assert_eq!(
        output.hits,
        vec![DiskAnnHit {
            id: 43,
            distance: 0.25
        }]
    );
    assert_eq!(*graph.scored.borrow(), vec![43]);
    assert_eq!(output.report.bridge_nodes, 4);
    assert_eq!(output.report.distance_comparisons, 1);
    assert_eq!(output.report.visited_nodes, 5);
}

#[test]
fn diskann_work_refusal_never_returns_partial_filtered_results() {
    let graph = BridgeGraph {
        scored: RefCell::default(),
    };
    let result = search_diskann(
        &graph,
        &[0.0, 0.0],
        1,
        Some(CandidateSet::exact(&[43])),
        DiskAnnSearchOptions {
            max_visited: 4,
            ..options(1)
        },
    );
    assert!(matches!(
        result,
        Err(ProjectionError::Admission(
            hawdb_core::HawDBError::ResourceBudgetExceeded(ref error)
        )) if error.resource == hawdb_core::ResourceBudgetKind::WorkUnits
    ));
    assert!(graph.scored.borrow().is_empty());
}

#[test]
fn diskann_parent_work_limit_counts_navigation_before_scoring() {
    let graph = BridgeGraph {
        scored: RefCell::default(),
    };
    let task = RuntimeTaskContext::default().with_work_limit(4);
    let result = search_diskann(
        &graph,
        &[0.0, 0.0],
        1,
        Some(CandidateSet::exact(&[43])),
        DiskAnnSearchOptions {
            task: Some(&task),
            ..options(1)
        },
    );
    assert!(matches!(
        result,
        Err(ProjectionError::Admission(
            hawdb_core::HawDBError::ResourceBudgetExceeded(ref error)
        )) if error.resource == hawdb_core::ResourceBudgetKind::WorkUnits
    ));
    assert_eq!(task.work_units(), 4);
    assert!(graph.scored.borrow().is_empty());
    let task = RuntimeTaskContext::default().with_work_limit(5);
    let output = search_diskann(
        &graph,
        &[0.0, 0.0],
        1,
        Some(CandidateSet::exact(&[43])),
        DiskAnnSearchOptions {
            task: Some(&task),
            ..options(1)
        },
    )
    .unwrap();
    assert_eq!(task.work_units(), output.report.visited_nodes);
    assert_eq!(output.hits[0].id, 43);
}

#[test]
fn diskann_query_preflight_matches_the_kernel_workspace_boundary() {
    let graph = BridgeGraph {
        scored: RefCell::default(),
    };
    let bound = options(1).working_memory_bound(5, 1).unwrap();
    assert_eq!(options(1).working_memory_bound(0, 1).unwrap(), 0);
    assert!(matches!(
        search_diskann(
            &graph,
            &[0.0, 0.0],
            1,
            Some(CandidateSet::exact(&[43])),
            DiskAnnSearchOptions {
                max_working_bytes: bound - 1,
                ..options(1)
            },
        ),
        Err(ProjectionError::ResourceBudgetExceeded { required, available })
            if required == bound && available == bound - 1
    ));
    assert!(graph.scored.borrow().is_empty());
    assert_eq!(
        search_diskann(
            &graph,
            &[0.0, 0.0],
            1,
            Some(CandidateSet::exact(&[43])),
            DiskAnnSearchOptions {
                max_working_bytes: bound,
                ..options(1)
            },
        )
        .unwrap()
        .hits[0]
            .id,
        43
    );
}

#[test]
fn diskann_filtered_topk_does_not_let_excluded_near_points_consume_the_window() {
    let entries = (0..80).map(|id| (id, vec![id as f32, 1.0])).collect();
    let graph = graph(entries, VectorDistance::Euclidean, true);
    let output = search_diskann(
        &graph,
        &[0.0, 1.0],
        3,
        Some(CandidateSet::exact(&[70, 75, 79])),
        options(3),
    )
    .unwrap();
    assert_eq!(
        output.hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
        vec![70, 75, 79]
    );
    assert_eq!(output.report.distance_comparisons, 3);
    assert_eq!(output.report.bridge_nodes, 0);
    assert_eq!(output.report.neighbor_reads, 0);
}

#[test]
fn diskann_small_eligible_domain_uses_id_lookups_without_scanning_rejected_links() {
    let graph = graph(
        (0..512)
            .map(|ordinal| (ordinal * 3 + 7, vec![ordinal as f32, 1.0]))
            .collect(),
        VectorDistance::Euclidean,
        false,
    );
    let ids = [7, 391, 775, 1540];
    let output = search_diskann(
        &graph,
        &[0.0, 1.0],
        4,
        Some(CandidateSet::exact(&ids)),
        DiskAnnSearchOptions {
            max_visited: 96,
            ..options(4)
        },
    )
    .unwrap();
    assert_eq!(
        output.hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
        ids
    );
    assert_eq!(output.report.distance_comparisons, 4);
    assert_eq!(output.report.visited_nodes, 4);
    assert_eq!(output.report.neighbor_reads, 0);
    assert_eq!(output.report.bridge_nodes, 0);
}

struct SortedBridgeGraph {
    sparse_ids: bool,
    scored: RefCell<Vec<u32>>,
}

impl DiskAnnRead for SortedBridgeGraph {
    fn len(&self) -> usize {
        1024
    }
    fn dimension(&self) -> usize {
        2
    }
    fn max_degree(&self) -> usize {
        1
    }
    fn metric(&self) -> VectorDistance {
        VectorDistance::Euclidean
    }
    fn entry_point(&self) -> Option<u32> {
        Some(0)
    }
    fn ids_are_sorted(&self) -> bool {
        true
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        Ok(if self.sparse_ids {
            u64::from(ordinal) * 3 + 7
        } else {
            u64::from(ordinal)
        })
    }
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
        let next = if ordinal < 10 {
            Some(10)
        } else {
            (ordinal < 1023).then_some(ordinal + 1)
        };
        Ok(next.into_iter())
    }
    fn distance(&self, _: &[f32], ordinal: u32, _: Option<&RuntimeTaskContext>) -> Result<f64> {
        assert!(ordinal < 10, "excluded vector reached the scorer");
        self.scored.borrow_mut().push(ordinal);
        Ok(f64::from(10 - ordinal))
    }
}

#[test]
fn diskann_sorted_filter_bounds_rejected_hops_without_reading_rejected_vectors() {
    let graph = SortedBridgeGraph {
        sparse_ids: false,
        scored: RefCell::default(),
    };
    let ids: Vec<_> = (0..10).collect();
    let output = search_diskann(
        &graph,
        &[0.0, 0.0],
        2,
        Some(CandidateSet::exact(&ids)),
        DiskAnnSearchOptions {
            max_visited: 64,
            ..options(4)
        },
    )
    .unwrap();
    assert_eq!(output.hits.len(), 2);
    assert!(output.hits.iter().all(|hit| hit.id < 10));
    assert_eq!(output.report.bridge_nodes, 2);
    assert!(output.report.expanded_nodes <= 5);
    assert!(output.report.neighbor_reads <= 5);
    assert_eq!(output.report.seed_steps, 4);
    assert_eq!(output.report.id_lookup_steps, 2);
}

#[test]
fn diskann_rejected_second_hop_can_be_promoted_once_to_a_first_hop() {
    let graph = SortedBridgeGraph {
        sparse_ids: false,
        scored: RefCell::default(),
    };
    for max_visited in [4, 1024] {
        let mut scratch = Scratch::new(graph.len(), 1, max_visited).unwrap();
        let mut report = DiskAnnSearchReport::default();
        let mut policy = VisitPolicy {
            allowed: |_| Ok(false),
            excluded: None,
            score: |_| panic!("excluded vector reached the scorer"),
            expand_rejected: false,
        };
        let options = DiskAnnSearchOptions {
            max_visited,
            ..options(1)
        };
        discover(&graph, 11, &mut scratch, options, &mut report, &mut policy).unwrap();
        assert!(scratch.bridges.is_empty());
        policy.expand_rejected = true;
        discover(&graph, 11, &mut scratch, options, &mut report, &mut policy).unwrap();
        discover(&graph, 11, &mut scratch, options, &mut report, &mut policy).unwrap();
        assert_eq!(scratch.bridges, [11]);
        assert_eq!(report.visited_nodes, 1);
        assert_eq!(report.bridge_nodes, 1);
        assert_eq!(report.predicate_checks, 1);
        assert_eq!(report.distance_comparisons, 0);
        scratch.reset(None).unwrap();
        assert_eq!(scratch.seen.state(11), 0);
    }
}

#[test]
fn diskann_unknown_eligible_ids_charge_lookup_work_and_refuse_without_partial_results() {
    let graph = SortedBridgeGraph {
        sparse_ids: true,
        scored: RefCell::default(),
    };
    let task = RuntimeTaskContext::default().with_work_limit(5);
    for task in [None, Some(&task)] {
        let result = search_diskann(
            &graph,
            &[0.0, 0.0],
            1,
            Some(CandidateSet::exact(&[1, 2, 3, 4])),
            DiskAnnSearchOptions {
                max_visited: if task.is_some() { 64 } else { 5 },
                task,
                ..options(4)
            },
        );
        assert!(matches!(result, Err(ProjectionError::Admission(
            hawdb_core::HawDBError::ResourceBudgetExceeded(ref error)
        )) if error.resource == hawdb_core::ResourceBudgetKind::WorkUnits && error.used == 5));
        assert!(graph.scored.borrow().is_empty());
    }
    assert_eq!(task.work_units(), 5);
    let task = RuntimeTaskContext::default().with_work_limit(1024);
    let output = search_diskann(
        &graph,
        &[0.0, 0.0],
        2,
        Some(CandidateSet::exact(&[1, 2, 3, 4, 7, 10, 100_000])),
        DiskAnnSearchOptions {
            task: Some(&task),
            ..options(8)
        },
    )
    .unwrap();
    assert_eq!(
        output.hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
        [10, 7]
    );
    assert_eq!(output.report.seed_steps, 7);
    assert!(output.report.id_lookup_steps > 7);
    assert_eq!(
        task.work_units(),
        output.report.visited_nodes + output.report.seed_steps + output.report.id_lookup_steps
    );
    assert_eq!(output.report.neighbor_reads, 0);
}

#[test]
fn diskann_eligible_entries_are_unique_bounded_and_deterministic() {
    for count in [1, 2, 7, 128, 1000, u32::MAX as usize, usize::MAX] {
        for samples in [1, 2, 7, 128].map(|samples| samples.min(count)) {
            let positions: Vec<_> = (0..samples)
                .map(|index| seed_position(index, samples, count))
                .collect();
            assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
            assert!(positions.iter().all(|position| *position < count));
            assert_eq!(
                positions,
                (0..samples)
                    .map(|index| seed_position(index, samples, count))
                    .collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn diskann_duplicate_vectors_have_finite_lsg_radii_and_stable_distance_ties() {
    let entries = (0..40).rev().map(|id| (id * 2, vec![1.0, 1.0])).collect();
    let graph = graph(entries, VectorDistance::Cosine, true);
    assert!((0..graph.len() as u32)
        .map(|ordinal| graph.local_radius(ordinal).unwrap())
        .all(|radius| radius.is_finite() && radius > 0.0));
    let output = search_diskann(&graph, &[1.0, 1.0], 7, None, options(40)).unwrap();
    assert_eq!(
        output.hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
        vec![0, 2, 4, 6, 8, 10, 12]
    );
    assert!(output.hits.iter().all(|hit| hit.distance.abs() < 1e-14));
}

#[test]
fn diskann_lsg_radii_are_mean_sample_distances_excluding_the_source_point() {
    let graph = DiskAnnIndex::build(
        2,
        VectorDistance::Euclidean,
        vec![
            (7, vec![0.0, 0.0]),
            (11, vec![2.0, 0.0]),
            (19, vec![8.0, 0.0]),
        ],
        DiskAnnBuildConfig {
            lsg: Some(LsgBuildConfig {
                sample_size: 3,
                neighbors: 2,
                exponent: 1.0,
            }),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    assert_eq!(graph.local_radius(0), Some(5.0));
    assert_eq!(graph.local_radius(1), Some(4.0));
    assert_eq!(graph.local_radius(2), Some(7.0));
}

#[test]
fn diskann_input_order_does_not_change_the_published_graph() {
    let entries: Vec<_> = (0..40).map(|id| (id, vec![id as f32, 1.0])).collect();
    let mut reversed = entries.clone();
    reversed.reverse();
    let first = graph(entries, VectorDistance::Euclidean, true);
    let second = graph(reversed, VectorDistance::Euclidean, true);
    assert_eq!(first.entry_point(), second.entry_point());
    for ordinal in 0..first.len() as u32 {
        assert_eq!(first.local_radius(ordinal), second.local_radius(ordinal));
        assert_eq!(first.id(ordinal).unwrap(), second.id(ordinal).unwrap());
        assert_eq!(
            first.neighbors(ordinal).unwrap().collect::<Vec<_>>(),
            second.neighbors(ordinal).unwrap().collect::<Vec<_>>()
        );
    }
}

#[test]
fn diskann_empty_and_singleton_sources_keep_validation_and_filter_semantics() {
    let empty = graph(Vec::new(), VectorDistance::Euclidean, true);
    assert!(search_diskann(&empty, &[0.0, 0.0], 1, None, options(1))
        .unwrap()
        .hits
        .is_empty());
    let singleton = graph(vec![(17, vec![-1.0, 0.0])], VectorDistance::Cosine, true);
    let output = search_diskann(&singleton, &[1.0, 0.0], 1, None, options(1)).unwrap();
    assert_eq!(output.hits[0].distance, 2.0);
    let output = search_diskann(
        &singleton,
        &[1.0, 0.0],
        1,
        Some(CandidateSet::exact(&[])),
        options(1),
    )
    .unwrap();
    assert!(output.hits.is_empty());
    assert_eq!(output.report.visited_nodes, 0);
    assert!(search_diskann(&empty, &[f32::NAN, 0.0], 1, None, options(1)).is_err());
}

#[test]
fn diskann_invalid_sources_and_settings_are_refused() {
    for entries in [
        vec![(1, vec![1.0, 0.0]), (1, vec![0.0, 1.0])],
        vec![(1, vec![0.0, 0.0])],
        vec![(1, vec![f32::INFINITY, 0.0])],
        vec![(1, vec![1.0])],
    ] {
        assert!(DiskAnnIndex::build(
            2,
            VectorDistance::Cosine,
            entries,
            DiskAnnBuildConfig::default(),
            None
        )
        .is_err());
    }
    for config in [
        DiskAnnBuildConfig {
            max_degree: 1,
            ..Default::default()
        },
        DiskAnnBuildConfig {
            alpha: f64::NAN,
            ..Default::default()
        },
        DiskAnnBuildConfig {
            build_beam: 2,
            ..Default::default()
        },
        DiskAnnBuildConfig {
            lsg: Some(LsgBuildConfig {
                exponent: 0.0,
                ..Default::default()
            }),
            ..Default::default()
        },
        DiskAnnBuildConfig {
            lsg: Some(LsgBuildConfig {
                neighbors: 257,
                ..Default::default()
            }),
            ..Default::default()
        },
    ] {
        assert!(DiskAnnIndex::build(2, VectorDistance::Cosine, Vec::new(), config, None).is_err());
    }
}

#[test]
fn diskann_allowlist_validation_crosses_chunk_boundaries_without_allocation() {
    let graph = graph(vec![(17, vec![1.0, 0.0])], VectorDistance::Cosine, false);
    let mut ids: Vec<_> = (0..8192).collect();
    ids[4096] = ids[4095];
    for set in [
        CandidateSet::exact(&ids),
        CandidateSet {
            ids: &[17],
            exact: false,
        },
    ] {
        assert!(matches!(
            search_diskann(&graph, &[1.0, 0.0], 1, Some(set), options(1)),
            Err(ProjectionError::InvalidConfiguration(_))
        ));
    }
}

#[test]
fn diskann_build_and_query_refuse_memory_before_constructing_workspace() {
    let entries: Vec<_> = (0..20).map(|id| (id, vec![id as f32, 1.0])).collect();
    let result = DiskAnnIndex::build(
        2,
        VectorDistance::Euclidean,
        entries.clone(),
        DiskAnnBuildConfig {
            max_working_bytes: 1,
            ..Default::default()
        },
        None,
    );
    assert!(matches!(
        result,
        Err(ProjectionError::ResourceBudgetExceeded { .. })
    ));
    let graph = graph(entries, VectorDistance::Euclidean, false);
    let result = search_diskann(
        &graph,
        &[0.0, 1.0],
        1,
        None,
        DiskAnnSearchOptions {
            max_working_bytes: 1,
            ..options(8)
        },
    );
    assert!(matches!(
        result,
        Err(ProjectionError::ResourceBudgetExceeded { .. })
    ));
}

#[test]
fn diskann_cancelled_tasks_cannot_build_or_query_even_empty_sources() {
    let token = RuntimeCancellationToken::new();
    let task = RuntimeTaskContext::without_deadline(token.clone());
    token.cancel();
    let result = DiskAnnIndex::build(
        2,
        VectorDistance::Euclidean,
        Vec::new(),
        DiskAnnBuildConfig::default(),
        Some(&task),
    );
    assert!(matches!(result, Err(ProjectionError::Cancelled(_))));
    let graph = graph(Vec::new(), VectorDistance::Euclidean, false);
    let result = search_diskann(
        &graph,
        &[0.0, 0.0],
        1,
        None,
        DiskAnnSearchOptions {
            task: Some(&task),
            ..options(1)
        },
    );
    assert!(matches!(result, Err(ProjectionError::Cancelled(_))));
}

struct VirtualGraph {
    count: usize,
    link: Option<u32>,
}
impl DiskAnnRead for VirtualGraph {
    fn len(&self) -> usize {
        self.count
    }
    fn dimension(&self) -> usize {
        2
    }
    fn metric(&self) -> VectorDistance {
        VectorDistance::Euclidean
    }
    fn max_degree(&self) -> usize {
        1
    }
    fn entry_point(&self) -> Option<u32> {
        Some(0)
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        Ok(u64::from(ordinal))
    }
    fn neighbors(&self, _: u32) -> Result<impl Iterator<Item = u32>> {
        Ok(self.link.into_iter())
    }
    fn distance(&self, _: &[f32], _: u32, _: Option<&RuntimeTaskContext>) -> Result<f64> {
        Ok(1.0)
    }
}

#[test]
fn diskann_query_workspace_is_bounded_by_work_rather_than_disk_graph_size() {
    let graph = VirtualGraph {
        count: u32::MAX as usize,
        link: None,
    };
    let output = search_diskann(
        &graph,
        &[0.0, 0.0],
        1,
        None,
        DiskAnnSearchOptions {
            beam_width: 4,
            max_visited: 4,
            max_working_bytes: 1024,
            task: None,
            result_bound: None,
        },
    )
    .unwrap();
    assert_eq!(
        output.hits,
        vec![DiskAnnHit {
            id: 0,
            distance: 1.0
        }]
    );
    assert_eq!(output.report.visited_nodes, 1);
}

#[test]
fn diskann_invalid_provider_links_are_refused_before_indexing_workspace() {
    let graph = VirtualGraph {
        count: 3,
        link: Some(3),
    };
    assert!(matches!(
        search_diskann(&graph, &[0.0, 0.0], 1, None, options(1)),
        Err(ProjectionError::CorruptArtifact(_))
    ));
}

#[test]
fn diskann_small_beam_recall_is_compared_with_exhaustive_filtered_groundtruth() {
    let dimension = 12;
    // Both domains exceed what the small-domain scan covers at this beam.
    let count = 768;
    let mut random = 0x1234_5678_9abc_def0u64;
    let mut entries = Vec::new();
    for id in 0..count {
        let mut vector = Vec::new();
        for _ in 0..dimension {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            vector.push((random % 10_000) as f32 / 5000.0 - 1.0);
        }
        entries.push((id, vector));
    }
    let mut baseline_links = None;
    for lsg in [false, true] {
        let graph = DiskAnnIndex::build(
            dimension,
            VectorDistance::Euclidean,
            entries.clone(),
            DiskAnnBuildConfig {
                max_degree: 24,
                build_beam: 64,
                lsg: lsg.then_some(LsgBuildConfig {
                    sample_size: 64,
                    ..Default::default()
                }),
                ..Default::default()
            },
            None,
        )
        .unwrap();
        let links: Vec<Vec<_>> = (0..graph.len() as u32)
            .map(|ordinal| graph.neighbors(ordinal).unwrap().collect())
            .collect();
        if let Some(baseline) = &baseline_links {
            assert_ne!(
                &links, baseline,
                "LSG must affect construction rather than just metadata"
            );
        } else {
            baseline_links = Some(links);
        }
        let eligible: Vec<_> = (0..count).filter(|id| id % 4 != 0).collect();
        for allowlist in [None, Some(CandidateSet::exact(&eligible))] {
            let mut matched = 0;
            for query_index in 0..16 {
                let mut query = entries[query_index * 17].1.clone();
                query[0] += 0.1;
                let mut expected: Vec<_> = entries
                    .iter()
                    .filter(|(id, _)| allowlist.is_none_or(|set| set.ids.binary_search(id).is_ok()))
                    .map(|(id, vector)| {
                        (
                            *id,
                            distance(VectorDistance::Euclidean, &query, vector, None).unwrap(),
                        )
                    })
                    .collect();
                expected.sort_by(|left, right| {
                    left.1
                        .total_cmp(&right.1)
                        .then_with(|| left.0.cmp(&right.0))
                });
                let output = search_diskann(&graph, &query, 10, allowlist, options(32)).unwrap();
                assert_eq!(output.hits.len(), 10);
                assert!(!output.report.adaptive_exact_scan);
                matched += output
                    .hits
                    .iter()
                    .filter(|hit| expected[..10].iter().any(|(id, _)| *id == hit.id))
                    .count();
                assert!(
                    output.report.distance_comparisons
                        <= allowlist.map_or(count as usize, |set| set.ids.len())
                );
            }
            assert!(
                matched >= 152,
                "recall {matched}/160, LSG={lsg}, filtered={}",
                allowlist.is_some()
            );
        }
    }
}

/// A near-orthogonal outlier that is the nearest neighbor of the query but of
/// no other vertex, so pruning leaves it almost no in-links (#1970).
pub(super) fn hard_to_reach_entries() -> (Vec<(u64, Vec<f32>)>, Vec<f32>) {
    const COUNT: u64 = 900;
    const DIMENSION: usize = 32;
    let mut random = 0x1234_5678_9abc_def0u64;
    let mut noise = || {
        (0..4).fold(0.0f64, |sum, _| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            sum + (random % 10_000) as f64 / 5000.0 - 1.0
        })
    };
    let entries = (0..COUNT)
        .map(|id| {
            let mut vector: Vec<f64> = (0..DIMENSION).map(|_| noise()).collect();
            if id == COUNT - 1 {
                vector[1] += 14.0;
                vector[0] = vector[1..]
                    .iter()
                    .map(|value| value * value)
                    .sum::<f64>()
                    .sqrt();
            } else {
                vector[1] = -3.0;
                vector[0] = if id < 400 { 2.5 } else { -1.0 };
            }
            (id, vector.into_iter().map(|value| value as f32).collect())
        })
        .collect();
    let mut query = vec![0.0f32; DIMENSION];
    query[0] = 1.0;
    (entries, query)
}

fn exhaustive(
    entries: &[(u64, Vec<f32>)],
    metric: VectorDistance,
    query: &[f32],
    allowed: impl Fn(u64) -> bool,
) -> Vec<DiskAnnHit> {
    let mut hits: Vec<_> = entries
        .iter()
        .filter(|(id, _)| allowed(*id))
        .map(|(id, vector)| DiskAnnHit {
            id: *id,
            distance: distance(metric, query, vector, None).unwrap(),
        })
        .collect();
    hits.sort_by(|left, right| {
        left.distance
            .total_cmp(&right.distance)
            .then_with(|| left.id.cmp(&right.id))
    });
    hits
}

fn traversed(graph: &DiskAnnIndex, query: &[f32], beam_width: usize) -> (Vec<u64>, usize) {
    let options = options(beam_width);
    let mut scratch = Scratch::new(graph.len(), beam_width, options.max_visited).unwrap();
    let query = validate_query(graph.dimension(), graph.metric(), query, None).unwrap();
    let report = traverse(
        graph,
        &mut scratch,
        options,
        None,
        None,
        |_| Ok(true),
        |ordinal| graph.distance_prepared(&query, ordinal, None),
    )
    .unwrap();
    (
        scratch.beam.iter().take(10).map(|hit| hit.id).collect(),
        report.distance_comparisons,
    )
}

#[test]
fn diskann_small_domain_scan_finds_a_neighbor_that_traversal_cannot_reach() {
    let (entries, query) = hard_to_reach_entries();
    let target = entries.len() as u64 - 1;
    let mut graph = DiskAnnIndex::build(
        query.len(),
        VectorDistance::Cosine,
        entries.clone(),
        Default::default(),
        None,
    )
    .unwrap();
    // Since #1971's in-degree floor now makes this outlier directly reachable,
    // strip non-backbone incoming links to `target` so this test keeps
    // exercising #1972's adaptive exact-scan fallback on an occluded vertex.
    let target_ordinal = (0..graph.len() as u32)
        .find(|&ordinal| graph.id(ordinal).unwrap() == target)
        .unwrap();
    graph.strip_non_backbone_incoming_for_test(target_ordinal);
    // The fixture must keep showing the defect: traversal scores most of the
    // graph, yet the nearest vector is never discovered.
    let (navigated, scored) = traversed(&graph, &query, 256);
    assert!(!navigated.contains(&target));
    assert!(scored * 5 > entries.len() * 4, "scored {scored}");
    let output = search_diskann(&graph, &query, 10, None, options(256)).unwrap();
    assert!(output.report.adaptive_exact_scan);
    // Vertices scored by the probe are not scored again.
    assert_eq!(output.report.distance_comparisons, entries.len());
    assert_eq!(output.report.expanded_nodes, 256 / 16);
    assert_eq!(
        output.hits,
        exhaustive(&entries, VectorDistance::Cosine, &query, |_| true)[..10]
    );
    // Negative control: a narrow beam keeps the graph traversal and its miss.
    let narrow = search_diskann(&graph, &query, 10, None, options(48)).unwrap();
    assert!(!narrow.report.adaptive_exact_scan);
    assert!(narrow.report.expanded_nodes >= 48);
    assert!(narrow.hits.iter().all(|hit| hit.id != target));
    // A non-selective filter has the same gap. This probe also sees wide
    // spreading here, so the filtered search finishes exactly too.
    let eligible: Vec<_> = (0..=target).filter(|id| id % 10 != 3).collect();
    let filtered = search_diskann(
        &graph,
        &query,
        10,
        Some(CandidateSet::exact(&eligible)),
        options(256),
    )
    .unwrap();
    assert!(filtered.report.adaptive_exact_scan);
    assert_eq!(filtered.report.distance_comparisons, eligible.len());
    assert_eq!(
        filtered.hits,
        exhaustive(&entries, VectorDistance::Cosine, &query, |id| id % 10 != 3)[..10]
    );
}

#[test]
fn diskann_completed_scans_match_exhaustive_results_bit_for_bit() {
    let mut random = 0x0dd0_5eed_1234_5678u64;
    let mut next = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random
    };
    let mut completed = [0; 2];
    for (dimension, coarse) in [(2, true), (8, false)] {
        let entries: Vec<_> = (0..240u64)
            .map(|index| {
                // Coarse coordinates repeat whole vectors and distances, so
                // ties decide both the retained set and its order.
                let vector = (0..dimension)
                    .map(|_| {
                        if coarse {
                            (next() % 5) as f32 - 2.5
                        } else {
                            (next() % 10_000) as f32 / 5000.0 - 1.0
                        }
                    })
                    .collect();
                (index * 3 + 7, vector)
            })
            .collect();
        // Missing IDs are ignored, as in traversal.
        let mut every = entries.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        every.push(100_000);
        let half: Vec<_> = every.iter().copied().step_by(2).collect();
        for metric in [VectorDistance::Cosine, VectorDistance::Euclidean] {
            for lsg in [false, true] {
                let graph = DiskAnnIndex::build(
                    dimension,
                    metric,
                    entries.clone(),
                    DiskAnnBuildConfig {
                        max_degree: 8,
                        build_beam: 32,
                        lsg: lsg.then_some(LsgBuildConfig::default()),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
                for _ in 0..4 {
                    let query: Vec<_> = (0..dimension)
                        .map(|_| (next() % 1000) as f32 / 400.0 - 1.1)
                        .collect();
                    for filter in [None, Some(&every), Some(&half)] {
                        let filter = filter.map(|ids| CandidateSet::exact(ids));
                        let expected = exhaustive(&entries, metric, &query, |id| {
                            filter.is_none_or(|set| set.ids.contains(&id))
                        });
                        for top_k in [1, 9, 60] {
                            let search = || {
                                search_diskann(&graph, &query, top_k, filter, options(96)).unwrap()
                            };
                            let output = search();
                            let again = search();
                            assert_eq!(output.hits, again.hits);
                            assert_eq!(output.report, again.report);
                            if output.report.adaptive_exact_scan {
                                completed[usize::from(filter.is_some())] += 1;
                                assert_eq!(
                                    output.report.distance_comparisons,
                                    expected.len(),
                                    "every eligible vector is scored exactly once"
                                );
                                assert!(output
                                    .hits
                                    .iter()
                                    .zip(&expected)
                                    .all(|(left, right)| left.id == right.id
                                        && left.distance.to_bits() == right.distance.to_bits()));
                                assert_eq!(output.hits.len(), top_k);
                            }
                        }
                    }
                }
            }
        }
    }
    assert!(completed.iter().all(|count| *count >= 20), "{completed:?}");
}

/// Counts scored vertices; links form a ring of `degree` successors.
struct RingGraph {
    count: usize,
    degree: usize,
    scored: RefCell<Vec<u32>>,
    cancel: Option<(usize, RuntimeCancellationToken)>,
}
impl DiskAnnRead for RingGraph {
    fn len(&self) -> usize {
        self.count
    }
    fn dimension(&self) -> usize {
        2
    }
    fn metric(&self) -> VectorDistance {
        VectorDistance::Euclidean
    }
    fn max_degree(&self) -> usize {
        self.degree
    }
    fn entry_point(&self) -> Option<u32> {
        Some(0)
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        Ok(u64::from(ordinal))
    }
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
        let count = self.count;
        Ok((1..=self.degree).map(move |step| ((ordinal as usize + step) % count) as u32))
    }
    fn distance(&self, _: &[f32], ordinal: u32, _: Option<&RuntimeTaskContext>) -> Result<f64> {
        let mut scored = self.scored.borrow_mut();
        scored.push(ordinal);
        if let Some((count, token)) = &self.cancel
            && scored.len() == *count
        {
            token.cancel();
        }
        Ok(f64::from(ordinal))
    }
}

fn ring(count: usize) -> RingGraph {
    RingGraph {
        count,
        degree: 8,
        scored: RefCell::default(),
        cancel: None,
    }
}

#[test]
fn diskann_small_domain_scan_is_bounded_by_the_beam_and_admitted_work() {
    // The domain is capped at a third of beam * degree (16 * 8).
    for (count, scans) in [(42, true), (43, false), (4096, false)] {
        let graph = ring(count);
        let output = search_diskann(&graph, &[0.0, 0.0], 4, None, options(16)).unwrap();
        assert_eq!(output.report.adaptive_exact_scan, scans, "{count}");
        if scans {
            assert_eq!(output.report.neighbor_reads, 8, "one probe expansion");
            let mut scored = graph.scored.borrow().clone();
            scored.sort_unstable();
            assert_eq!(scored, (0..42).collect::<Vec<_>>());
        }
    }
    // Within the cap, a traversal that stays local keeps going: 24 probe
    // expansions of the ring discover 32 vertices, at least 1/14 of 448 only.
    for (count, scans) in [(448, true), (449, false)] {
        let output = search_diskann(&ring(count), &[0.0, 0.0], 4, None, options(384)).unwrap();
        assert_eq!(output.report.adaptive_exact_scan, scans, "{count}");
    }
    // A scan that does not fit the admitted work leaves the traversal, which
    // does fit here, in place.
    for (work, scans) in [(42, true), (41, false)] {
        let task = RuntimeTaskContext::default().with_work_limit(work);
        for (max_visited, task) in [(work, None), (4096, Some(&task))] {
            let output = search_diskann(
                &ring(42),
                &[0.0, 0.0],
                4,
                None,
                DiskAnnSearchOptions {
                    max_visited,
                    task,
                    ..options(16)
                },
            )
            .unwrap();
            assert_eq!(output.report.adaptive_exact_scan, scans);
            assert_eq!(
                output.hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
                [0, 1, 2, 3]
            );
            if let Some(task) = task {
                assert_eq!(task.work_units(), output.report.visited_nodes);
            }
        }
    }
    // Memory admission is unchanged and precedes any distance.
    let graph = ring(42);
    let bound = options(16).working_memory_bound(42, 4).unwrap();
    for (available, admitted) in [(bound - 1, false), (bound, true)] {
        let result = search_diskann(
            &graph,
            &[0.0, 0.0],
            4,
            None,
            DiskAnnSearchOptions {
                max_working_bytes: available,
                ..options(16)
            },
        );
        assert_eq!(result.is_ok(), admitted);
        assert_eq!(graph.scored.borrow().is_empty(), !admitted);
    }
}

#[test]
fn diskann_small_domain_scan_cancellation_returns_no_output() {
    let token = RuntimeCancellationToken::new();
    let task = RuntimeTaskContext::without_deadline(token.clone());
    let graph = RingGraph {
        // After the probe, beyond what a full traversal would score.
        cancel: Some((40, token)),
        ..ring(42)
    };
    let result = search_diskann(
        &graph,
        &[0.0, 0.0],
        4,
        None,
        DiskAnnSearchOptions {
            task: Some(&task),
            ..options(16)
        },
    );
    assert!(matches!(result, Err(ProjectionError::Cancelled(_))));
    assert_eq!(graph.scored.borrow().len(), 40);
}

#[test]
fn diskann_scratch_starts_small_for_large_graphs_and_respects_cancellation_on_clean_reset() {
    for (count, max_visited) in [(1_000_000, 1_000_000), (2_000_000, 1_000_000)] {
        let mut scratch = Scratch::new(count, 128, max_visited).unwrap();
        assert!(!scratch.seen.is_dense());
        assert_eq!(scratch.bridges.capacity(), 0);
        assert!(
            scratch.allocated_bytes() <= 16 * 1024,
            "expected small initial scratch for count={count}, got {} bytes",
            scratch.allocated_bytes()
        );
        scratch.reset(None).unwrap();
        let token = RuntimeCancellationToken::new();
        token.cancel();
        let task = RuntimeTaskContext::without_deadline(token);
        assert!(matches!(
            scratch.reset(Some(&task)),
            Err(ProjectionError::Cancelled(_))
        ));
    }

    // Beam-scaled direct-dense policy between 128 KiB and 256 KiB:
    // narrow beams stay Sparse32 (4 KiB), default beam=128 goes direct-dense
    // (avoiding guaranteed mid-query promotion), and graphs > 256 KiB stay Sparse32.
    let narrow_150k = Scratch::new(150_000, 32, 150_000).unwrap();
    assert!(!narrow_150k.seen.is_dense());
    assert_eq!(narrow_150k.bridges.capacity(), 0);
    let wide_150k = Scratch::new(150_000, 128, 150_000).unwrap();
    assert!(wide_150k.seen.is_dense());
    assert_eq!(wide_150k.bridges.capacity(), 0);
    let wide_300k = Scratch::new(300_000, 128, 300_000).unwrap();
    assert!(!wide_300k.seen.is_dense());
    assert_eq!(wide_300k.bridges.capacity(), 0);
}

#[test]
fn diskann_seen_sparse_updates_growth_and_dense_promotion_preserve_all_states() {
    // count <= max_visited and > DENSE_DIRECT_THRESHOLD: starts Sparse32 (4 KiB),
    // grows by 4x, then promotes to Dense once `next_slots * 16 > count`.
    let count = 200_000usize;
    let mut seen = Seen::new(count, 16, count).unwrap();
    assert!(!seen.is_dense());
    assert_eq!(seen.allocated_bytes(), 1_024 * size_of::<u32>());

    let mut expected = vec![0u8; count];
    // Insert 9,000 distinct ordinals (triggers 1024 -> 4096 -> Dense
    // promotion once next_slots = 16384 and 16384 * 16 > 200_000).
    for i in 0..9_000u32 {
        let ordinal = i * 21;
        seen.set(ordinal, 1, None).unwrap();
        expected[ordinal as usize] = 1;
        // Updating an already-present ordinal must preserve state without inflating load.
        let updated = ((i % 3) + 1) as u8;
        seen.set(ordinal, updated, None).unwrap();
        expected[ordinal as usize] = updated;
    }
    assert!(seen.is_dense());
    for (ordinal, &state) in expected.iter().enumerate() {
        assert_eq!(seen.state(ordinal as u32), state, "ordinal {ordinal}");
    }

    // count > max_visited: stays Sparse32 across doublings and resets cleanly.
    let mut sparse = Seen::new(100_000, 16, 1000).unwrap();
    assert!(!sparse.is_dense());
    for i in 0..600u32 {
        let ordinal = i * 101;
        let state = ((i % 3) + 1) as u8;
        sparse.set(ordinal, 1, None).unwrap();
        sparse.set(ordinal, state, None).unwrap();
    }
    assert!(!sparse.is_dense());
    for i in 0..600u32 {
        let ordinal = i * 101;
        assert_eq!(sparse.state(ordinal), ((i % 3) + 1) as u8);
        assert_eq!(sparse.state(ordinal + 1), 0);
    }
    sparse.reset(None).unwrap();
    for i in 0..600u32 {
        assert_eq!(sparse.state(i * 101), 0);
    }
}

#[test]
fn diskann_dense_repeated_reset_clears_all_states_across_cycles() {
    let mut seen = Seen::new(256, 16, 256).unwrap();
    assert!(seen.is_dense());
    for cycle in 0..130u32 {
        let a = cycle % 256;
        let b = (cycle * 7 + 3) % 256;
        assert_eq!(seen.state(a), 0, "stale state before set in cycle {cycle}");
        seen.set(a, 1, None).unwrap();
        seen.set(b, 3, None).unwrap();
        assert_eq!(seen.state(b), 3);
        if a != b {
            assert_eq!(seen.state(a), 1);
        }
        seen.reset(None).unwrap();
        assert_eq!(seen.state(a), 0, "state survived reset in cycle {cycle}");
        assert_eq!(seen.state(b), 0, "state survived reset in cycle {cycle}");
    }
}

#[test]
fn diskann_bridges_allocation_stays_lazy_and_bounded() {
    for max_bridges in [5usize, 70, 200, 5_000] {
        let mut scratch = Scratch::new(max_bridges, 16, max_bridges).unwrap();
        assert_eq!(scratch.bridges.capacity(), 0);
        for ordinal in 0..max_bridges as u32 {
            scratch.push_bridge(ordinal);
            assert!(
                scratch.bridges.capacity() <= max_bridges,
                "bridges capacity {} exceeded max_bridges {max_bridges}",
                scratch.bridges.capacity()
            );
        }
        assert_eq!(scratch.bridges.len(), max_bridges);
        for ordinal in (0..max_bridges as u32).rev() {
            assert_eq!(scratch.bridges.pop(), Some(ordinal));
        }
        assert!(scratch.bridges.is_empty());
        // Oscillating push/pop across chunk boundaries reuses allocated chunks
        // without exceeding max_bridges or breaking LIFO ordering.
        let cap_after_first = scratch.bridges.capacity();
        for ordinal in 0..max_bridges as u32 {
            scratch.push_bridge(ordinal ^ 1);
        }
        assert_eq!(scratch.bridges.capacity(), cap_after_first);
        for ordinal in (0..max_bridges as u32).rev() {
            assert_eq!(scratch.bridges.pop(), Some(ordinal ^ 1));
        }
        scratch.bridges.clear();
        assert!(scratch.bridges.is_empty());
        assert!(scratch.bridges.capacity() <= INITIAL_BRIDGE_CHUNK.min(max_bridges));
    }
}

#[test]
fn diskann_scratch_growth_peak_stays_within_exact_admitted_budget() {
    // 1. count > max_visited, including the 524,289-visit final Sparse32 rehash
    //    (1,048,576 -> 2,097,152 slots) plus worst-case bridges.
    for (count, beam, max_visited, visits, push_bridges) in [
        (20_000usize, 16usize, 5_000usize, 5_000usize, true),
        (1_100_000, 16, 1_000_000, 525_000, false),
        // 2. count <= max_visited and > DENSE_DIRECT_THRESHOLD, hitting Sparse32 -> Dense promotion with bridges.
        (200_000, 16, 200_000, 10_000, true),
        // 3. Direct-dense path + bridge overflow boundary.
        (100, 16, 100, 100, true),
        (500, 16, 500, 500, true),
        // 4. Huge virtual graph (> 2^30) using pre-sized Sparse64.
        (u32::MAX as usize, 4, 4, 4, true),
    ] {
        let budget = scratch_bytes(count, beam, max_visited).unwrap();
        let mut scratch = Scratch::new(count, beam, max_visited).unwrap();
        for ordinal in 0..visits as u32 {
            scratch.set_seen(ordinal, 1, None).unwrap();
            if push_bridges {
                scratch.set_seen(ordinal, 3, None).unwrap();
                scratch.push_bridge(ordinal);
            }
        }
        assert!(
            scratch.peak_allocated_bytes() <= budget,
            "count={count} max_visited={max_visited} push_bridges={push_bridges}: peak {} exceeded admitted budget {budget}",
            scratch.peak_allocated_bytes()
        );
    }

    // Exercise an actual traversal triggering Sparse32 growth under exact max_working_bytes.
    struct ChainGraph {
        count: usize,
        chain_len: usize,
    }
    impl DiskAnnRead for ChainGraph {
        fn len(&self) -> usize {
            self.count
        }
        fn dimension(&self) -> usize {
            2
        }
        fn max_degree(&self) -> usize {
            1
        }
        fn metric(&self) -> VectorDistance {
            VectorDistance::Euclidean
        }
        fn entry_point(&self) -> Option<u32> {
            Some(0)
        }
        fn id(&self, ordinal: u32) -> Result<u64> {
            Ok(u64::from(ordinal))
        }
        fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
            let next = ((ordinal as usize) + 1 < self.chain_len).then_some(ordinal + 1);
            Ok(next.into_iter())
        }
        fn distance(
            &self,
            _query: &[f32],
            ordinal: u32,
            _task: Option<&RuntimeTaskContext>,
        ) -> Result<f64> {
            Ok((self.chain_len.saturating_sub(ordinal as usize)) as f64)
        }
    }
    let graph = ChainGraph {
        count: 20_000,
        chain_len: 5_000,
    };
    let search_opts = DiskAnnSearchOptions {
        beam_width: 16,
        max_visited: 5_000,
        max_working_bytes: usize::MAX,
        task: None,
        result_bound: None,
    };
    let exact_bound = search_opts.working_memory_bound(graph.len(), 4).unwrap();
    let output = search_diskann(
        &graph,
        &[0.0, 0.0],
        4,
        None,
        DiskAnnSearchOptions {
            max_working_bytes: exact_bound,
            ..search_opts
        },
    )
    .unwrap();
    assert_eq!(output.report.visited_nodes, 5_000);
    assert_eq!(output.hits[0].id, 4_999);
}

#[test]
fn diskann_search_accepts_unbounded_max_visited_on_dense_graphs() {
    for (count, beam_width, top_k) in [(2usize, 1usize, 1usize), (10_000, 16, 4)] {
        let graph = VirtualGraph { count, link: None };
        let opts = DiskAnnSearchOptions {
            beam_width,
            max_visited: usize::MAX,
            max_working_bytes: usize::MAX,
            task: None,
            result_bound: None,
        };
        let bound = opts.working_memory_bound(count, top_k).unwrap();
        let output = search_diskann(
            &graph,
            &[0.0, 0.0],
            top_k,
            None,
            DiskAnnSearchOptions {
                max_working_bytes: bound,
                ..opts
            },
        )
        .unwrap();
        assert_eq!(output.report.visited_nodes, 1);
        assert_eq!(output.hits.len(), 1);
        assert_eq!(output.hits[0].id, 0);
    }
}

#[test]
fn diskann_sparse_growth_checks_cancellation_in_bounded_chunks() {
    // 1. Mid-rehash cancellation (Sparse32 16_384 -> 65_536 slots = 16 init + 4 migrate chunks).
    let mut sparse = Seen::new(1_000_000, 16, 200_000).unwrap();
    for ordinal in 0..8_192u32 {
        sparse.set(ordinal, 1, None).unwrap();
    }
    assert_eq!(sparse.allocated_bytes(), 16_384 * size_of::<u32>());
    let token = RuntimeCancellationToken::new();
    let task = RuntimeTaskContext::without_deadline(token.clone());
    let mut checks = 0usize;
    let err = sparse.grow_sparse32_with_checkpoint(8_192, 1, || {
        checks += 1;
        if checks == 4 {
            token.cancel();
        }
        checkpoint(Some(&task))
    });
    assert!(matches!(err, Err(ProjectionError::Cancelled(_))));
    assert_eq!(checks, 4);
    assert_eq!(sparse.allocated_bytes(), 16_384 * size_of::<u32>());
    assert_eq!(sparse.state(8_191), 1);
    assert_eq!(sparse.state(8_192), 0);

    // 2. Mid-promotion cancellation (Sparse32 4_096 -> Dense(200_000) = 13 init + 1 migrate chunks).
    let mut promoting = Seen::new(200_000, 16, 200_000).unwrap();
    for ordinal in 0..2_048u32 {
        promoting.set(ordinal, 2, None).unwrap();
    }
    assert!(!promoting.is_dense());
    let token = RuntimeCancellationToken::new();
    let task = RuntimeTaskContext::without_deadline(token.clone());
    let mut checks = 0usize;
    let err = promoting.grow_sparse32_with_checkpoint(2_048, 1, || {
        checks += 1;
        if checks == 3 {
            token.cancel();
        }
        checkpoint(Some(&task))
    });
    assert!(matches!(err, Err(ProjectionError::Cancelled(_))));
    assert_eq!(checks, 3);
    assert!(!promoting.is_dense());
    assert_eq!(promoting.state(2_047), 2);
    assert_eq!(promoting.state(2_048), 0);

    // 3. Pre-cancelled task on `Scratch::set_seen` cancels before allocating the replacement.
    let mut scratch = Scratch::new(200_000, 16, 200_000).unwrap();
    for ordinal in 0..2_048u32 {
        scratch.set_seen(ordinal, 1, None).unwrap();
    }
    let peak_before = scratch.peak_allocated_bytes();
    let cancelled = RuntimeCancellationToken::new();
    cancelled.cancel();
    let cancelled_task = RuntimeTaskContext::without_deadline(cancelled);
    let err = scratch.set_seen(2_048, 1, Some(&cancelled_task));
    assert!(matches!(err, Err(ProjectionError::Cancelled(_))));
    assert_eq!(scratch.peak_allocated_bytes(), peak_before);
    assert!(!scratch.seen.is_dense());
}

#[test]
fn diskann_working_memory_bound_matches_exact_legacy_formula() {
    for (count, beam, max_visited, top_k) in [
        (5usize, 1usize, 1_000_000usize, 1usize),
        (42, 16, 1_000_000, 4),
        (100, 16, 100, 4),
        (10_000, 64, 1_000_000, 10),
        (1_000_000, 128, 1_000_000, 10),
        (2_000_000, 128, 1_000_000, 10),
    ] {
        let seen_bytes = if count <= max_visited {
            count
        } else {
            sparse_slots(max_visited).unwrap() * size_of::<u64>()
        };
        let expected = seen_bytes
            + count.min(max_visited) * size_of::<u32>()
            + beam.min(count) * size_of::<Neighbor>()
            + top_k.min(count) * size_of::<DiskAnnHit>();
        let opts = DiskAnnSearchOptions {
            beam_width: beam,
            max_visited,
            ..options(beam)
        };
        assert_eq!(opts.working_memory_bound(count, top_k).unwrap(), expected);
    }
}

#[test]
fn diskann_sparse_growth_bounds_collision_probe_work_for_cancellation() {
    // 1. Strided ordinals (i * 65_536) must spread across buckets rather than collapsing to 0.
    let mask = 65_536usize - 1;
    let unique_buckets: std::collections::HashSet<usize> = (0..1_024u32)
        .map(|i| Seen::hash32(i.wrapping_mul(65_536)) & mask)
        .collect();
    assert!(
        unique_buckets.len() > 900,
        "expected strided ordinals to spread across buckets, got {}",
        unique_buckets.len()
    );

    // 2. Construct an adversarial set where 1,500 ordinals all hash to bucket 0 in
    //    the 65_536-slot target table (~1.12M collision probes if unchecked).
    let target_mask = 65_536usize - 1;
    let mut colliding = Vec::with_capacity(1_500);
    let mut candidate = 1u32;
    while colliding.len() < 1_500 {
        if (Seen::hash32(candidate) & target_mask) == 0 {
            colliding.push(candidate);
        }
        candidate += 1;
    }

    let mut sparse = Seen::new(200_000_000, 16, 200_000).unwrap();
    for &ordinal in &colliding {
        sparse.set(ordinal, 2, None).unwrap();
    }
    let mut filler = 1u32;
    let mut inserted = colliding.len();
    while inserted < 8_192 {
        if sparse.state(filler) == 0 {
            sparse.set(filler, 1, None).unwrap();
            inserted += 1;
        }
        filler += 1;
    }
    assert_eq!(sparse.allocated_bytes(), 16_384 * size_of::<u32>());

    // Trigger 16_384 -> 65_536 growth. Initialization takes 1 (entry) + 16 (65536/4096) = 17
    // checkpoints; cancel during collision probing at checkpoint 20 (well before the ~275
    // checkpoints a complete 1.12M-probe migration would require).
    let trigger = filler + 10_000;
    assert_eq!(sparse.state(trigger), 0);
    let token = RuntimeCancellationToken::new();
    let task = RuntimeTaskContext::without_deadline(token.clone());
    let mut checks = 0usize;
    let err = sparse.grow_sparse32_with_checkpoint(trigger, 1, || {
        checks += 1;
        if checks == 20 {
            token.cancel();
        }
        checkpoint(Some(&task))
    });
    assert!(matches!(err, Err(ProjectionError::Cancelled(_))));
    assert_eq!(checks, 20);
    // Original table must remain completely intact on cancellation.
    assert_eq!(sparse.allocated_bytes(), 16_384 * size_of::<u32>());
    for &ordinal in &colliding {
        assert_eq!(sparse.state(ordinal), 2);
    }
    assert_eq!(sparse.state(trigger), 0);
}

#[test]
fn mapped_vector_build_is_byte_identical_to_the_owned_build() {
    use std::io::Write;
    const COUNT: usize = 700;
    const DIMENSION: usize = 24;
    let mut random = 0x1234_5678_9abc_def0u64;
    let mut next = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    };
    let vectors: Vec<Vec<f32>> = (0..COUNT)
        .map(|_| (0..DIMENSION).map(|_| next()).collect())
        .collect();
    let path = std::env::temp_dir().join(format!(
        "hawdb-mapped-diskann-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    {
        let mut file = std::fs::File::create(&path).unwrap();
        for vector in &vectors {
            for coordinate in vector {
                file.write_all(&coordinate.to_le_bytes()).unwrap();
            }
        }
    }
    let config = DiskAnnBuildConfig {
        max_degree: 8,
        build_beam: 24,
        max_working_bytes: usize::MAX,
        ..Default::default()
    };
    let entries: Vec<(u64, Vec<f32>)> = vectors
        .iter()
        .enumerate()
        .map(|(ordinal, vector)| (ordinal as u64, vector.clone()))
        .collect();
    let owned =
        DiskAnnIndex::build(DIMENSION, VectorDistance::Cosine, entries, config, None).unwrap();
    let file = std::fs::File::open(&path).unwrap();
    // SAFETY: the private temp file is complete and never modified.
    let map = unsafe { memmap2::Mmap::map(&file).unwrap() };
    // SAFETY: same private immutable file.
    let mapped_vectors = unsafe { MappedVectors::new(map, 0, DIMENSION, COUNT) }.unwrap();
    let mapped = DiskAnnIndex::build_mapped(
        DIMENSION,
        VectorDistance::Cosine,
        mapped_vectors,
        config,
        None,
    )
    .unwrap();
    let identity = DiskAnnArtifactIdentity {
        source_digest: [7; 32],
        binding_digest: [9; 32],
        source_epoch: 3,
        generation: 5,
    };
    let (mut left, mut right) = (Vec::new(), Vec::new());
    owned.write_artifact(&mut left, identity, None).unwrap();
    mapped.write_artifact(&mut right, identity, None).unwrap();
    assert_eq!(
        left, right,
        "mapped and owned graphs must serialize identically"
    );
    // The mapped bound excludes only the per-vector heap copy.
    let owned_bound = DiskAnnIndex::build_memory_bound(COUNT, DIMENSION, config).unwrap();
    let mapped_bound = DiskAnnIndex::build_memory_bound_mapped(COUNT, DIMENSION, config).unwrap();
    assert_eq!(
        owned_bound - mapped_bound,
        COUNT * DIMENSION * size_of::<f32>()
    );
    assert!(mapped.retained_bytes() < owned.retained_bytes());
    drop(mapped);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn prune_caps_candidate_pool_at_build_beam() {
    let entries = vec![
        (0, vec![0.0, 0.0]),
        (1, vec![1.0, 0.0]),
        (2, vec![2.0, 0.0]),
        (3, vec![3.0, 0.0]),
        (4, vec![4.0, 0.0]),
        (5, vec![0.0, 5.0]),
        (6, vec![0.0, 6.0]),
    ];
    let config = DiskAnnBuildConfig {
        max_degree: 3,
        build_beam: 4,
        alpha: 1.2,
        max_working_bytes: usize::MAX,
        ..Default::default()
    };
    let index =
        DiskAnnIndex::build(2, VectorDistance::Euclidean, entries.clone(), config, None).unwrap();
    // Pruning just `[1]` returns `1` plus the mandatory successor backbone for `0`.
    let base = index.prune(0, &[1], 1.2, None).unwrap();
    let far = if base.contains(&5) { 6 } else { 5 };
    // `2, 3, 4` are occluded by `1`, while `far` is orthogonal and unoccluded.
    // Because `build_beam = 4` keeps only `[1, 2, 3, 4]`, `far` is excluded.
    let pruned = index.prune(0, &[1, 2, 3, 4, far], 1.2, None).unwrap();
    assert!(pruned.contains(&1));
    assert!(!pruned.contains(&far));

    // Raising `build_beam` from 4 to 5 admits `far` into the prune pool.
    let wider_beam = DiskAnnIndex::build(
        2,
        VectorDistance::Euclidean,
        entries,
        DiskAnnBuildConfig {
            max_degree: 3,
            build_beam: 5,
            alpha: 1.2,
            max_working_bytes: usize::MAX,
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let wider_base = wider_beam.prune(0, &[1], 1.2, None).unwrap();
    let wider_far = if wider_base.contains(&5) { 6 } else { 5 };
    let admitted = wider_beam
        .prune(0, &[1, 2, 3, 4, wider_far], 1.2, None)
        .unwrap();
    assert!(admitted.contains(&wider_far));
}

#[test]
fn diskann_candidate_filter_matches_binary_search_for_all_domain_shapes() {
    let empty: &[u64] = &[];
    let empty_filter = CandidateFilter::from_candidates(
        CandidateSet {
            ids: empty,
            exact: true,
        },
        false,
    );
    assert!(!empty_filter.contains(0));
    assert!(!empty_filter.contains(u64::MAX));

    let single = [42u64];
    let single_filter = CandidateFilter::from_candidates(
        CandidateSet {
            ids: &single,
            exact: true,
        },
        false,
    );
    assert!(matches!(
        single_filter,
        CandidateFilter::Range {
            first: 42,
            last: 42
        }
    ));
    assert!(single_filter.contains(42));
    assert!(!single_filter.contains(41));
    assert!(!single_filter.contains(43));

    let contiguous: Vec<u64> = (100..250).collect();
    let range_filter = CandidateFilter::from_candidates(
        CandidateSet {
            ids: &contiguous,
            exact: true,
        },
        false,
    );
    assert!(matches!(
        range_filter,
        CandidateFilter::Range {
            first: 100,
            last: 249
        }
    ));
    for id in [0, 99, 100, 175, 249, 250, u64::MAX] {
        assert_eq!(
            range_filter.contains(id),
            contiguous.binary_search(&id).is_ok()
        );
    }

    let complete_filter = CandidateFilter::from_candidates(
        CandidateSet {
            ids: &contiguous,
            exact: true,
        },
        true,
    );
    assert!(matches!(complete_filter, CandidateFilter::All));
    assert!(complete_filter.contains(0));

    let sparse = [10u64, 25, 26, 99, 500];
    let sparse_filter = CandidateFilter::from_candidates(
        CandidateSet {
            ids: &sparse,
            exact: true,
        },
        false,
    );
    assert!(matches!(sparse_filter, CandidateFilter::SortedSlice { .. }));
    for id in [0, 9, 10, 11, 25, 26, 50, 99, 100, 500, 501, u64::MAX] {
        assert_eq!(
            sparse_filter.contains(id),
            sparse.binary_search(&id).is_ok()
        );
    }

    // End-to-end equivalence across complete, contiguous-range, and sparse allowlists,
    // plus fail-closed cancellation and work-limit checks in `admit`.
    let n = 512usize;
    let dim = 16usize;
    let entries: Vec<(u64, Vec<f32>)> = (0..n as u64)
        .map(|id| {
            let mut v = vec![0.0f32; dim];
            for (d, slot) in v.iter_mut().enumerate() {
                let x = ((id
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(d as u64))
                    >> 32) as u32;
                *slot = (x as f32 / u32::MAX as f32) * 2.0 - 1.0;
            }
            (id, v)
        })
        .collect();
    let index = DiskAnnIndex::build(
        dim,
        VectorDistance::Cosine,
        entries,
        DiskAnnBuildConfig {
            max_degree: 16,
            build_beam: 32,
            alpha: 1.2,
            max_working_bytes: usize::MAX,
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let query = vec![0.25f32; dim];
    let all_ids: Vec<u64> = (0..n as u64).collect();
    let range_ids: Vec<u64> = (100..350).collect();
    let sparse_ids: Vec<u64> = (0..n as u64).filter(|id| id % 3 == 0).collect();

    let unfiltered = search_diskann(&index, &query, 10, None, options(32)).unwrap();
    let complete = search_diskann(
        &index,
        &query,
        10,
        Some(CandidateSet {
            ids: &all_ids,
            exact: true,
        }),
        options(32),
    )
    .unwrap();
    assert_eq!(complete.hits, unfiltered.hits);
    assert_eq!(
        complete.report.visited_nodes,
        unfiltered.report.visited_nodes
    );

    for ids in [&range_ids, &sparse_ids] {
        let filtered = search_diskann(
            &index,
            &query,
            10,
            Some(CandidateSet { ids, exact: true }),
            options(32),
        )
        .unwrap();
        assert_eq!(filtered.hits.len(), 10);
        for hit in &filtered.hits {
            assert!(ids.binary_search(&hit.id).is_ok());
        }
    }

    // Cancellation during traversal still fails closed immediately.
    let token = RuntimeCancellationToken::new();
    token.cancel();
    let cancelled = RuntimeTaskContext::without_deadline(token);
    let err = search_diskann(
        &index,
        &query,
        10,
        Some(CandidateSet {
            ids: &all_ids,
            exact: true,
        }),
        DiskAnnSearchOptions {
            task: Some(&cancelled),
            ..options(32)
        },
    );
    assert!(matches!(err, Err(ProjectionError::Cancelled(_))));

    // Work budget exhaustion still fails closed without partial hits.
    let exhausted = search_diskann(
        &index,
        &query,
        10,
        Some(CandidateSet {
            ids: &all_ids,
            exact: true,
        }),
        DiskAnnSearchOptions {
            max_visited: 4,
            ..options(32)
        },
    );
    assert!(matches!(exhausted, Err(ProjectionError::Admission(_))));
}

#[test]
fn beam_next_unexpanded_cursor_tracks_front_inserts_and_resets() {
    let index = DiskAnnIndex::build(
        2,
        VectorDistance::Cosine,
        vec![
            (0, vec![1.0, 0.0]),
            (1, vec![0.9, 0.1]),
            (2, vec![0.8, 0.2]),
            (3, vec![0.7, 0.3]),
        ],
        DiskAnnBuildConfig::default(),
        None,
    )
    .unwrap();
    let mut scratch = Scratch::new(4, 4, 32).unwrap();
    let opts = options(4);
    let mut report = DiskAnnSearchReport::default();

    // Populate beam with two entries and mark both expanded.
    retain(&index, 2, 2, 0.3, &mut scratch, opts, &mut report).unwrap();
    retain(&index, 3, 3, 0.4, &mut scratch, opts, &mut report).unwrap();
    scratch.beam[0].expanded = true;
    scratch.beam[1].expanded = true;
    scratch.next_unexpanded = 2;

    // Front insertion rewinds next_unexpanded to the newly inserted slot.
    retain(&index, 1, 1, 0.2, &mut scratch, opts, &mut report).unwrap();
    assert_eq!(scratch.next_unexpanded, 0);
    assert_eq!(scratch.beam[0].id, 1);
    assert!(!scratch.beam[0].expanded);

    // Inserting strictly after expanded prefix leaves next_unexpanded unchanged.
    scratch.beam[0].expanded = true;
    scratch.next_unexpanded = 1;
    retain(&index, 0, 0, 0.25, &mut scratch, opts, &mut report).unwrap();
    assert_eq!(scratch.next_unexpanded, 1);
    assert_eq!(scratch.beam[1].id, 0);

    // Full-beam eviction past cursor keeps cursor intact.
    scratch.beam[1].expanded = true;
    scratch.next_unexpanded = 2;
    retain(&index, 3, 99, 0.35, &mut scratch, opts, &mut report).unwrap();
    assert_eq!(scratch.next_unexpanded, 2);

    // Reset clears both beam and cursor.
    scratch.reset(None).unwrap();
    assert!(scratch.beam.is_empty());
    assert_eq!(scratch.next_unexpanded, 0);
}

#[test]
fn search_diskann_with_scratch_reuses_buffers_lazy_beam_and_matches_fresh() {
    let build = |count: usize| {
        let entries = (0..count)
            .map(|i| {
                let angle = i as f32 * 0.17;
                (
                    i as u64,
                    vec![
                        angle.cos(),
                        angle.sin(),
                        (angle * 0.5).cos(),
                        (angle * 0.5).sin(),
                    ],
                )
            })
            .collect();
        DiskAnnIndex::build(4, VectorDistance::Cosine, entries, Default::default(), None).unwrap()
    };
    let small = build(24);
    let large = build(64);
    let query = [0.2f32, 0.7, 0.5, 0.1];
    let opts = DiskAnnSearchOptions {
        beam_width: 48,
        max_visited: 1024,
        max_working_bytes: 1024 * 1024,
        ..Default::default()
    };

    // Budget refusal leaves scratch completely unallocated.
    let mut scratch = DiskAnnSearchScratch::default();
    let refused = search_diskann_with_scratch(
        &large,
        &query,
        4,
        None,
        DiskAnnSearchOptions {
            max_working_bytes: 1,
            ..opts
        },
        &mut scratch,
    );
    assert!(matches!(
        refused,
        Err(ProjectionError::ResourceBudgetExceeded { .. })
    ));
    assert_eq!(scratch.allocated_bytes(), 0);

    // Unfiltered search sizes initial beam to beam_width and matches fresh.
    let expected_small = search_diskann(&small, &query, 4, None, opts).unwrap();
    let reused_small =
        search_diskann_with_scratch(&small, &query, 4, None, opts, &mut scratch).unwrap();
    assert_eq!(reused_small.hits, expected_small.hits);
    assert_eq!(
        reused_small.report.distance_comparisons,
        expected_small.report.distance_comparisons
    );
    assert!(scratch.beam_capacity() <= opts.beam_width);

    // Reusing the same scratch on a larger graph matches fresh output exactly.
    let expected_large = search_diskann(&large, &query, 4, None, opts).unwrap();
    let reused_large =
        search_diskann_with_scratch(&large, &query, 4, None, opts, &mut scratch).unwrap();
    assert_eq!(reused_large.hits, expected_large.hits);
    assert_eq!(
        reused_large.report.distance_comparisons,
        expected_large.report.distance_comparisons
    );
    assert!(scratch.beam_capacity() <= opts.beam_width);

    // Filtered search with sorted allowlist <= beam_width sizes beam tightly and matches fresh.
    let allow: Vec<u64> = (0..20).collect();
    let candidates = Some(CandidateSet {
        ids: &allow,
        exact: true,
    });
    let mut filt_scratch = DiskAnnSearchScratch::default();
    let expected_filt = search_diskann(&large, &query, 4, candidates, opts).unwrap();
    let reused_filt =
        search_diskann_with_scratch(&large, &query, 4, candidates, opts, &mut filt_scratch)
            .unwrap();
    assert_eq!(reused_filt.hits, expected_filt.hits);
    assert_eq!(
        reused_filt.report.visited_nodes,
        expected_filt.report.visited_nodes
    );
    assert_eq!(filt_scratch.beam_capacity(), allow.len());

    // Reusing the filtered scratch (capacity 20) for an unfiltered search
    // (beam_width = 48) reserves the full target capacity after clear().
    let reused_unfiltered_after_filt =
        search_diskann_with_scratch(&large, &query, 4, None, opts, &mut filt_scratch).unwrap();
    assert_eq!(reused_unfiltered_after_filt.hits, expected_large.hits);
    assert_eq!(filt_scratch.beam_capacity(), opts.beam_width);

    // Reusing a large scratch under a tighter budget releases retained buffers
    // first and fits a smaller graph cleanly without overlapping allocations.
    let tight_small_budget = opts.working_memory_bound(small.len(), 4).unwrap().max(1);
    assert!(filt_scratch.allocated_bytes() > tight_small_budget);
    let tight_opts = DiskAnnSearchOptions {
        max_working_bytes: tight_small_budget,
        ..opts
    };
    let reused_tight =
        search_diskann_with_scratch(&small, &query, 4, None, tight_opts, &mut filt_scratch)
            .unwrap();
    assert_eq!(reused_tight.hits, expected_small.hits);
    assert!(filt_scratch.allocated_bytes() <= tight_small_budget);

    // Shrinking back to a smaller graph stays exact and never exceeds beam_width.
    let reused_small_again =
        search_diskann_with_scratch(&small, &query, 4, None, opts, &mut scratch).unwrap();
    assert_eq!(reused_small_again.hits, expected_small.hits);
    assert!(scratch.beam_capacity() <= opts.beam_width);

    // Release frees all retained buffers.
    scratch.release();
    assert_eq!(scratch.allocated_bytes(), 0);
}

#[test]
fn search_diskann_with_scratch_and_excluded_matches_domain_and_handles_bounds() {
    let entries: Vec<(u64, Vec<f32>)> = (0..120)
        .map(|i| {
            let angle = i as f32 * 0.13;
            (
                i as u64,
                vec![
                    angle.cos(),
                    angle.sin(),
                    (angle * 0.7).cos(),
                    (angle * 0.7).sin(),
                ],
            )
        })
        .collect();
    let index = DiskAnnIndex::build(
        4,
        hawdb_core::VectorDistance::Cosine,
        entries,
        DiskAnnBuildConfig::default(),
        None,
    )
    .unwrap();
    let query = [1.0f32, 0.0, 1.0, 0.0];
    let opts = DiskAnnSearchOptions {
        beam_width: 48,
        max_visited: 4096,
        max_working_bytes: 16 << 20,
        ..Default::default()
    };

    // Exclude the entry point and several neighbors; results must omit every excluded ordinal
    // and match the allowlist domain on the exact completion path.
    let mut excluded = vec![false; index.len()];
    if let Some(entry) = index.entry_point() {
        excluded[entry as usize] = true;
    }
    for ordinal in (0..index.len()).step_by(7) {
        excluded[ordinal] = true;
    }
    let allowed: Vec<u64> = (0..index.len() as u64)
        .filter(|&id| !excluded[id as usize])
        .collect();
    let mut scratch = DiskAnnSearchScratch::default();
    let via_excluded = search_diskann_with_scratch_and_excluded(
        &index,
        &query,
        8,
        ExcludedOrdinals::Flags(&excluded),
        opts,
        &mut scratch,
    )
    .unwrap();
    assert_eq!(via_excluded.hits.len(), 8);
    assert!(via_excluded
        .hits
        .iter()
        .all(|hit| !excluded[hit.id as usize]));
    assert!(via_excluded
        .hits
        .windows(2)
        .all(|pair| (pair[0].distance, pair[0].id) <= (pair[1].distance, pair[1].id)));
    let via_allowlist = search_diskann(
        &index,
        &query,
        8,
        Some(CandidateSet {
            ids: &allowed,
            exact: true,
        }),
        opts,
    )
    .unwrap();
    assert_eq!(via_excluded.hits.len(), via_allowlist.hits.len());
    assert!(via_allowlist
        .hits
        .iter()
        .all(|hit| !excluded[hit.id as usize]));

    // Exact completion path must also skip excluded ordinals.
    let exact_opts = DiskAnnSearchOptions {
        beam_width: 64,
        max_visited: 4096,
        max_working_bytes: 16 << 20,
        ..Default::default()
    };
    let exact_excluded = search_diskann_with_scratch_and_excluded(
        &index,
        &query,
        8,
        ExcludedOrdinals::Flags(&excluded),
        exact_opts,
        &mut scratch,
    )
    .unwrap();
    assert!(exact_excluded
        .hits
        .iter()
        .all(|hit| !excluded[hit.id as usize]));

    // 100% excluded returns empty hits without error.
    let all_excluded = vec![true; index.len()];
    let empty = search_diskann_with_scratch_and_excluded(
        &index,
        &query,
        8,
        ExcludedOrdinals::Flags(&all_excluded),
        opts,
        &mut scratch,
    )
    .unwrap();
    assert!(empty.hits.is_empty());

    // Length mismatch and combining candidates + excluded fail cleanly.
    let short = vec![false; index.len() - 1];
    assert!(search_diskann_with_scratch_and_excluded(
        &index,
        &query,
        8,
        ExcludedOrdinals::Flags(&short),
        opts,
        &mut scratch
    )
    .is_err());
    assert!(search_diskann_inner(
        &index,
        &query,
        8,
        Some(CandidateSet {
            ids: &allowed,
            exact: true
        }),
        Some(ExcludedOrdinals::Flags(&excluded)),
        opts,
        Some(&mut scratch),
    )
    .is_err());

    // Cancelled task stops cleanly.
    let token = hawdb_core::RuntimeCancellationToken::new();
    token.cancel();
    let cancelled = hawdb_core::RuntimeTaskContext::new(token, None);
    let cancel_opts = DiskAnnSearchOptions {
        task: Some(&cancelled),
        ..opts
    };
    assert!(search_diskann_with_scratch_and_excluded(
        &index,
        &query,
        8,
        ExcludedOrdinals::Flags(&excluded),
        cancel_opts,
        &mut scratch,
    )
    .is_err());
}
