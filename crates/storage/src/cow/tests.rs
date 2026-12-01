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
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Clone, Default)]
struct Weight {
    bytes: u64,
    visits: Arc<AtomicUsize>,
}

impl CowPageWeight for Weight {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn delta_pressure_bytes(&self) -> u64 {
        self.visits.fetch_add(1, Ordering::Relaxed);
        self.bytes
    }
}

fn verify(map: &CowSegmentedMap<u64, Weight>) {
    let expected = map
        .values()
        .map(|value| u128::from(value.bytes))
        .sum::<u128>();
    assert_eq!(
        map.delta_pressure_bytes(),
        u64::try_from(expected).unwrap_or(u64::MAX)
    );
    assert_eq!(map.len(), map.iter().count());
    for (key, value) in map.iter() {
        assert_eq!(map.get(key).unwrap().bytes, value.bytes);
    }
}

#[test]
fn checkpoint_delta_pressure_tracks_all_mutations_and_snapshots_without_read_hydration() {
    let visits = Arc::new(AtomicUsize::new(0));
    let mut map = (0..1057)
        .map(|key| {
            (
                key,
                Weight {
                    bytes: key + 1,
                    visits: visits.clone(),
                },
            )
        })
        .collect::<BTreeMap<_, _>>()
        .into();
    verify(&map);
    let snapshot = map.clone();
    let original = map.delta_pressure_bytes();
    map.insert(
        1057,
        Weight {
            bytes: 2000,
            visits: visits.clone(),
        },
    );
    map.insert(
        50,
        Weight {
            bytes: 0,
            visits: visits.clone(),
        },
    );
    map.get_mut(&100).unwrap().bytes = 3000;
    map.entry_or_default(2000).bytes = 7000;
    map.remove(&10);
    map.remove(&u64::MAX);
    assert!(map.get_mut(&u64::MAX).is_none());
    map.rebalance_key(&100);
    map.retain(|key, value| {
        value.bytes /= 2;
        key % 5 != 0
    });
    verify(&map);
    verify(&snapshot);
    assert_eq!(snapshot.delta_pressure_bytes(), original);
    assert_eq!(snapshot.len(), 1057);
    let before = visits.load(Ordering::Relaxed);
    for _ in 0..1025 {
        assert_eq!(snapshot.delta_pressure_bytes(), original);
        assert_eq!(
            map.clone().delta_pressure_bytes(),
            map.delta_pressure_bytes()
        );
    }
    assert_eq!(visits.load(Ordering::Relaxed), before);
}

#[test]
fn checkpoint_delta_pressure_recovers_exactly_after_saturated_totals() {
    let mut map = CowSegmentedMap::default();
    for key in 0..2u64 {
        map.insert(
            key,
            Weight {
                bytes: u64::MAX,
                ..Weight::default()
            },
        );
    }
    verify(&map);
    map.remove(&0);
    assert_eq!(map.delta_pressure_bytes(), u64::MAX);
    map.get_mut(&1).unwrap().bytes = 5;
    assert_eq!(map.delta_pressure_bytes(), 5);
    verify(&map);
}

#[test]
fn checkpoint_delta_pressure_unwind_updates_mutated_values_and_retains_a_searchable_directory() {
    let mut map = (0..1057)
        .map(|key| {
            (
                key,
                Weight {
                    bytes: key,
                    ..Weight::default()
                },
            )
        })
        .collect::<BTreeMap<_, _>>()
        .into();
    verify(&map);
    let snapshot = map.clone();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        map.get_mut(&5).unwrap().bytes = 1005;
        panic!("after pressure-tracked mutation");
    }));
    assert!(result.is_err());
    verify(&map);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        map.retain(|key, value| {
            value.bytes += 17;
            assert!(*key < 600, "after preceding pages were removed");
            false
        });
    }));
    assert!(result.is_err());
    verify(&map);
    verify(&snapshot);
    assert_eq!(snapshot.len(), 1057);
    for key in 0..1057 {
        assert_eq!(snapshot.get(&key).unwrap().bytes, key);
    }
    map.insert(
        0,
        Weight {
            bytes: 99,
            ..Weight::default()
        },
    );
    assert_eq!(map.get(&0).unwrap().bytes, 99);
    verify(&map);
}

/// The maintained consolidation debt equals the per-posting walk through every
/// map mutation path, on live maps and on the snapshots they share pivots
/// with (#2112).
#[test]
fn adjacency_consolidation_debt_tracks_every_mutation_path_and_snapshot() {
    use crate::adjacency::{
        OrderedAdjacencyEntry, ADJACENCY_DELTA_CONSOLIDATION_ENTRIES, ADJACENCY_PIVOT_MIN_DEGREE,
    };
    fn walked(map: &CowSegmentedMap<u64, AdjacencyPostingList>) -> u64 {
        map.values()
            .map(|posting| posting.consolidation_estimated_entries() as u64)
            .sum()
    }
    fn entry(value: u64) -> OrderedAdjacencyEntry {
        OrderedAdjacencyEntry {
            neighbor_id: NodeId(value),
            relationship_id: RelId(value),
        }
    }
    // Deterministic xorshift: no test-only dependency.
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    let groups = 8u64;
    let mut map: CowSegmentedMap<u64, AdjacencyPostingList> = (0..groups)
        .map(|key| {
            let degree = if key % 2 == 0 {
                ADJACENCY_PIVOT_MIN_DEGREE as u64 + key
            } else {
                key
            };
            (key, (0..degree).map(entry).collect::<BTreeSet<_>>().into())
        })
        .collect::<BTreeMap<_, AdjacencyPostingList>>()
        .into();
    assert_eq!(map.consolidation_debt_entries(), walked(&map));
    let mut snapshots = Vec::new();
    let mut max_debt = 0;
    for step in 0..8_000u64 {
        let key = next(groups + 1);
        // Mostly posting edits; structural changes are rare enough that
        // shared hub pivots accumulate mini-deltas past the threshold.
        match next(1_000) {
            // Snapshots share pivots, so hub mutations become mini-deltas.
            0..=4 => snapshots.push((map.clone(), walked(&map))),
            5..=6 if !snapshots.is_empty() => {
                snapshots.swap_remove(next(snapshots.len() as u64) as usize);
            }
            7 => {
                if let Some(mut posting) = map.get_mut(&key) {
                    posting.consolidate();
                }
            }
            8 => {
                map.remove(&key);
            }
            9 => {
                map.insert(
                    key,
                    (0..next(200)).map(entry).collect::<BTreeSet<_>>().into(),
                );
            }
            10 => map.retain(|key, posting| {
                if key % 3 == step % 3 {
                    posting.consolidate();
                }
                key % 5 != step % 5
            }),
            11..=400 => {
                let value = next(900);
                map.entry_or_default(key).remove(&entry(value));
            }
            _ => {
                let value = next(900);
                map.entry_or_default(key).insert(entry(value));
            }
        }
        assert_eq!(
            map.consolidation_debt_entries(),
            walked(&map),
            "step {step}"
        );
        for (snapshot, debt) in &snapshots {
            assert_eq!(snapshot.consolidation_debt_entries(), *debt);
        }
        max_debt = max_debt.max(map.consolidation_debt_entries());
    }
    for (snapshot, debt) in &snapshots {
        assert_eq!(walked(snapshot), *debt);
    }
    // The run reached real consolidation debt, not only zeros.
    assert!(
        max_debt >= ADJACENCY_DELTA_CONSOLIDATION_ENTRIES as u64,
        "{max_debt}"
    );
}
