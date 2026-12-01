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

// Drifted maintained adjacency debt is corrected and counted (#2112): a
// planning walk corrects each direction's total to its walked value, and a
// subtraction below zero saturates instead of wrapping. Debug builds assert
// at both points; these tests suppress that to run the release paths.

/// Restores the debug assertions when a drift test ends or panics.
struct AdjacencyDebtDriftExpected;

impl AdjacencyDebtDriftExpected {
    fn start() -> Self {
        hawdb_storage::cow::expect_maintained_weight_drift_for_test(true);
        Self
    }
}

impl Drop for AdjacencyDebtDriftExpected {
    fn drop(&mut self) {
        hawdb_storage::cow::expect_maintained_weight_drift_for_test(false);
    }
}

/// A source with consolidation debt on its outgoing posting and two sinks
/// with debt on their incoming postings, all mini-deltas over pivots
/// `snapshot` still shares. Returns the store, snapshot, source and a sink.
fn store_with_two_way_adjacency_debt(
    catalog: &mut Catalog,
) -> (GraphStore, GraphStore, NodeId, NodeId) {
    let mut store = GraphStore::in_memory();
    let source = store
        .create_node(catalog, "Hub", BTreeMap::new())
        .unwrap();
    let sink = store
        .create_node(catalog, "Hub", BTreeMap::new())
        .unwrap();
    let other_sink = store
        .create_node(catalog, "Hub", BTreeMap::new())
        .unwrap();
    let leaf_count = DENSE_ADJACENCY_DEGREE_THRESHOLD
        + hawdb_storage::adjacency::ADJACENCY_DELTA_CONSOLIDATION_ENTRIES;
    let leaves = (0..leaf_count)
        .map(|_| store.create_node(catalog, "Leaf", BTreeMap::new()).unwrap())
        .collect::<Vec<_>>();
    let link = |store: &mut GraphStore, catalog: &mut Catalog, leaf: NodeId| {
        store
            .create_relationship(catalog, source, leaf, "OUT", BTreeMap::new())
            .unwrap();
        for target in [sink, other_sink] {
            store
                .create_relationship(catalog, leaf, target, "IN", BTreeMap::new())
                .unwrap();
        }
    };
    for leaf in leaves.iter().take(DENSE_ADJACENCY_DEGREE_THRESHOLD) {
        link(&mut store, catalog, *leaf);
    }
    let snapshot = store.snapshot();
    for leaf in leaves.iter().skip(DENSE_ADJACENCY_DEGREE_THRESHOLD) {
        link(&mut store, catalog, *leaf);
    }
    (store, snapshot, source, sink)
}

#[test]
fn planning_walk_corrects_adjacency_debt_drifted_high_per_direction() {
    let mut catalog = Catalog::default();
    let (mut store, snapshot, source, _) = store_with_two_way_adjacency_debt(&mut catalog);
    let walked_out = store.outgoing.consolidation_debt_entries();
    let walked_in = store.incoming.consolidation_debt_entries();
    assert!(walked_out > 0 && walked_in > 0);
    let walked = store.adjacency_consolidation_plan().estimated_entries;
    assert_eq!(walked as u64, walked_out + walked_in);
    assert_eq!(store.adjacency_debt_corrections(), 0);

    let _drift = AdjacencyDebtDriftExpected::start();
    // Outgoing drifts high, incoming low; each direction is checked and
    // corrected against its own walk.
    store.outgoing.corrupt_consolidation_debt_entries_for_test(1_000);
    store
        .incoming
        .corrupt_consolidation_debt_entries_for_test(-100);
    assert_eq!(store.incoming.consolidation_debt_entries(), walked_in - 100);
    assert_eq!(
        store.storage_pressure_snapshot(None).adjacency_debt_entries as u64,
        walked_out + 1_000 + walked_in - 100
    );

    // One planning walk corrects both directions, one correction each.
    assert_eq!(store.adjacency_consolidation_plan().estimated_entries, walked);
    assert_eq!(store.outgoing.consolidation_debt_entries(), walked_out);
    assert_eq!(store.incoming.consolidation_debt_entries(), walked_in);
    assert_eq!(store.adjacency_debt_corrections(), 2);
    assert_eq!(
        store.storage_pressure_snapshot(None).adjacency_debt_entries,
        walked
    );
    // Consistent totals need no further correction.
    assert_eq!(
        store.bounded_adjacency_consolidation_estimated_entries(usize::MAX),
        walked
    );
    assert_eq!(store.adjacency_debt_corrections(), 2);

    // The correction is an offset: exact per-posting updates still apply.
    let leaf = store
        .create_node(&mut catalog, "Leaf", BTreeMap::new())
        .unwrap();
    store
        .create_relationship(&mut catalog, source, leaf, "OUT", BTreeMap::new())
        .unwrap();
    assert_eq!(store.outgoing.consolidation_debt_entries(), walked_out + 1);
    assert_eq!(
        store.adjacency_consolidation_plan().estimated_entries,
        walked + 1
    );
    store.consolidate_bounded_adjacency_deltas(usize::MAX);
    assert_eq!(store.adjacency_debt_entries(), 0);
    assert_eq!(store.adjacency_debt_corrections(), 2);

    // The snapshot kept its own exact totals and shares the walk counter.
    assert_eq!(snapshot.adjacency_consolidation_plan().estimated_entries, 0);
    assert_eq!(snapshot.adjacency_debt_corrections(), 2);
}

#[test]
fn adjacency_debt_drifted_low_saturates_instead_of_wrapping_then_walk_corrects_it() {
    let mut catalog = Catalog::default();
    let (mut store, _snapshot, _, sink) = store_with_two_way_adjacency_debt(&mut catalog);
    let walked_out = store.outgoing.consolidation_debt_entries();
    let walked_in = store.incoming.consolidation_debt_entries();
    // Two sinks carry equal incoming debt.
    let sink_debt = walked_in / 2;
    assert!(sink_debt > 1);

    let _drift = AdjacencyDebtDriftExpected::start();
    // The incoming total drifts to 1, below the sink posting's own debt, so
    // the next write to that posting subtracts more than the total holds.
    store
        .incoming
        .corrupt_consolidation_debt_entries_for_test(-i64::try_from(walked_in - 1).unwrap());
    assert_eq!(store.incoming.consolidation_debt_entries(), 1);
    let leaf = store
        .create_node(&mut catalog, "Leaf", BTreeMap::new())
        .unwrap();
    store
        .create_relationship(&mut catalog, leaf, sink, "IN", BTreeMap::new())
        .unwrap();
    // Saturated at zero, then the sink's new debt was added: no wraparound
    // to a huge total, and the saturation is counted.
    assert_eq!(store.incoming.consolidation_debt_saturations(), 1);
    assert_eq!(store.adjacency_debt_corrections(), 1);
    assert_eq!(store.incoming.consolidation_debt_entries(), sink_debt + 1);
    let reported = store.storage_pressure_snapshot(None).adjacency_debt_entries as u64;
    assert_eq!(reported, walked_out + sink_debt + 1);

    // The other sink's debt was lost to the saturation; the planning walk
    // restores the exact total and counts that correction too.
    let walked = store.adjacency_consolidation_plan().estimated_entries;
    assert_eq!(walked as u64, walked_out + walked_in + 1);
    assert_eq!(store.incoming.consolidation_debt_entries(), walked_in + 1);
    assert_eq!(store.adjacency_debt_corrections(), 2);
    assert_eq!(
        store.storage_pressure_snapshot(None).adjacency_debt_entries,
        walked
    );
    // Writes after the correction stay exact without further corrections.
    let leaf = store
        .create_node(&mut catalog, "Leaf", BTreeMap::new())
        .unwrap();
    store
        .create_relationship(&mut catalog, leaf, sink, "IN", BTreeMap::new())
        .unwrap();
    assert_eq!(
        store.adjacency_consolidation_plan().estimated_entries,
        walked + 1
    );
    assert_eq!(store.adjacency_debt_corrections(), 2);
}

#[test]
fn adjacency_debt_saturation_count_survives_emptying_refilling_and_replacing_the_map() {
    let mut catalog = Catalog::default();
    let (mut store, snapshot, _, sink) = store_with_two_way_adjacency_debt(&mut catalog);
    let walked_in = store.incoming.consolidation_debt_entries();

    let _drift = AdjacencyDebtDriftExpected::start();
    store
        .incoming
        .corrupt_consolidation_debt_entries_for_test(-i64::try_from(walked_in - 1).unwrap());
    let leaf = store
        .create_node(&mut catalog, "Leaf", BTreeMap::new())
        .unwrap();
    store
        .create_relationship(&mut catalog, leaf, sink, "IN", BTreeMap::new())
        .unwrap();
    assert_eq!(store.incoming.consolidation_debt_saturations(), 1);
    assert_eq!(store.adjacency_debt_corrections(), 1);
    // Clones share the count, so an earlier snapshot sees it too.
    assert_eq!(snapshot.adjacency_debt_corrections(), 1);

    let (key, posting) = store
        .incoming
        .iter()
        .next()
        .map(|(key, posting)| (*key, posting.clone()))
        .unwrap();
    // Emptying the map, then inserting into the empty map, keeps the count.
    // The drifted-low total makes emptying saturate once more.
    store.incoming.retain(|_, _| false);
    assert_eq!(store.incoming.len(), 0);
    let saturations = store.incoming.consolidation_debt_saturations();
    assert_eq!(saturations, 2);
    store.incoming.insert(key, posting.clone());
    assert_eq!(store.incoming.consolidation_debt_saturations(), saturations);
    // Replacing the whole map the way out-of-core checkpoint adoption does
    // keeps it as well.
    store.incoming = store.incoming.emptied();
    store.outgoing = store.outgoing.emptied();
    assert_eq!(store.incoming.len(), 0);
    store.incoming.insert(key, posting);
    assert_eq!(store.incoming.consolidation_debt_saturations(), saturations);
    assert_eq!(store.adjacency_debt_corrections(), saturations);
    assert_eq!(snapshot.adjacency_debt_corrections(), saturations);
}
