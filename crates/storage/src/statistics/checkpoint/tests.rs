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
use crate::background::CheckpointWorkProbe;
use hawdb_qos::{LocalQosPolicy, LocalQosScheduler};
use std::sync::atomic::Ordering;
use std::sync::Arc;

fn scheduler() -> LocalQosScheduler {
    LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(4),
        ..LocalQosPolicy::default()
    })
}

fn chain(size: u64) -> (CowSegmentedMap<NodeId, NodeRecord>, crate::cow::CowRelMap) {
    let mut nodes = CowSegmentedMap::default();
    let mut relationships = crate::cow::CowRelMap::default();
    for id in 0..size {
        nodes.insert(
            NodeId(id),
            NodeRecord {
                id: NodeId(id),
                labels: BTreeSet::from([LabelId(0)]),
                properties: BTreeMap::from([
                    ("rank".into(), Value::Int(id as i64)),
                    (
                        "late".into(),
                        if id + 1 == size {
                            Value::List(vec![])
                        } else {
                            Value::Int(id as i64)
                        },
                    ),
                ]),
            },
        );
        if id > 0 {
            relationships.insert(
                RelId(id),
                RelRecord {
                    id: RelId(id),
                    source: NodeId(id - 1),
                    target: NodeId(id),
                    rel_type: RelTypeId(0),
                    properties: BTreeMap::from([("rank".into(), Value::Int(id as i64))]),
                },
            );
        }
    }
    (nodes, relationships)
}

fn assert_cancelled<T: std::fmt::Debug>(result: Result<T, CheckpointWorkError>) {
    assert!(
        matches!(result, Err(CheckpointWorkError::Stopped(_))),
        "{result:?}"
    );
}

#[test]
fn checkpoint_units_statistics_preserve_complete_counts_paths_and_late_exclusion() {
    let (nodes, relationships) = chain(4);
    let basic = compute_basic_statistics(&nodes, &relationships, 73);
    let expected = compute_statistics_with_basic(&nodes, &relationships, None, basic.clone());
    let scheduler = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let actual = compute_with_work_context(
        &nodes,
        &relationships,
        None,
        basic,
        &probe.context(scheduler.clone()),
    )
    .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(actual.node_count, 4);
    assert_eq!(actual.relationship_count, 3);
    assert_eq!(actual.computed_at_commit_epoch, 73);
    assert_eq!(actual.bounded_path_complete_through_hop, Some(3));
    assert!(actual.property_distributions[&(LabelId(0), "rank".into())].is_valid());
    assert!(!actual
        .property_distributions
        .contains_key(&(LabelId(0), "late".into())));
    assert_eq!(
        actual.property_histograms[&(LabelId(0), "rank".into())],
        (0..4).map(Value::Int).collect::<Vec<_>>()
    );
    assert!(!actual
        .property_distinct_counts
        .contains_key(&(LabelId(0), "late".into())));
    assert!(!actual
        .property_histograms
        .contains_key(&(LabelId(0), "late".into())));
    assert_eq!(actual.rel_type_source_counts[&RelTypeId(0)], 3);
    assert_eq!(actual.rel_type_target_counts[&RelTypeId(0)], 3);
    for hop in 1..=3 {
        let key = (LabelId(0), RelTypeId(0), LabelId(0), hop);
        assert_eq!(actual.bounded_path_counts[&key], (4 - hop) as u64);
        assert_eq!(
            actual.bounded_path_source_distinct_counts[&key],
            (4 - hop) as u64
        );
        assert_eq!(
            actual.bounded_path_target_distinct_counts[&key],
            (4 - hop) as u64
        );
    }
    assert!(probe.completed.load(Ordering::SeqCst) > 50);
    assert_eq!(probe.peak_units.load(Ordering::SeqCst), 1);
    assert_eq!(probe.io_waves.load(Ordering::SeqCst), 0);
    probe.assert_released(&scheduler);
}

#[test]
fn checkpoint_units_statistics_histograms_keep_legacy_quantiles_without_full_vector() {
    for len in [0usize, 1, 128, 129, 1024, 1025, 4096, 4097, 8193] {
        let values = (0..len)
            .map(|value| Value::Int(value as i64))
            .collect::<BTreeSet<_>>();
        let expected = sample_histogram_values(values.clone());
        let scheduler = scheduler();
        let probe = Arc::new(CheckpointWorkProbe::default());
        let actual =
            sample_values_with_work_context(values, &probe.context(scheduler.clone())).unwrap();
        assert_eq!(actual, expected, "distinct={len}");
        assert_eq!(probe.completed.load(Ordering::SeqCst), len.div_ceil(1024));
        probe.assert_released(&scheduler);
    }
    let scheduler = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe.cancel_after.store(2, Ordering::SeqCst);
    assert_cancelled(sample_values_with_work_context(
        (0..8193).map(Value::Int).collect(),
        &probe.context(scheduler.clone()),
    ));
    assert_eq!(probe.completed.load(Ordering::SeqCst), 2);
    probe.assert_released(&scheduler);
}

#[test]
fn checkpoint_units_statistics_cancel_records_exclusion_and_path_visits_then_retry() {
    let (nodes, relationships) = chain(64);
    let basic = compute_basic_statistics(&nodes, &relationships, 41);
    let expected = compute_statistics_with_basic(&nodes, &relationships, None, basic.clone());
    let scheduler = scheduler();
    for limit in [1, 17, 127, 257, 511] {
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_after.store(limit, Ordering::SeqCst);
        assert_cancelled(compute_with_work_context(
            &nodes,
            &relationships,
            None,
            basic.clone(),
            &probe.context(scheduler.clone()),
        ));
        assert_eq!(probe.completed.load(Ordering::SeqCst), limit);
        probe.assert_released(&scheduler);
    }
    // Exercise cancellation specifically while retiring a previously eligible
    // large group and during a path expansion, independent of earlier stages.
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe.cancel_after.store(17, Ordering::SeqCst);
    let mut values = BTreeMap::from([(7, (0..2048).map(Value::Int).collect())]);
    let mut excluded = BTreeSet::new();
    assert_cancelled(collect_value_with_work_context(
        &mut values,
        &mut excluded,
        7,
        &Value::List(vec![]),
        false,
        &mut distribution::PropertyValueBudget::default(),
        &probe.context(scheduler.clone()),
    ));
    assert!(excluded.contains(&7));
    assert!(!values.contains_key(&7));
    assert_eq!(probe.completed.load(Ordering::SeqCst), 17);
    probe.assert_released(&scheduler);
    let outgoing = relationships
        .values()
        .map(|r| ((r.source, r.rel_type), vec![r.target]))
        .collect();
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe.cancel_after.store(80, Ordering::SeqCst);
    assert_cancelled(bounded_paths_with_work_context(
        &nodes,
        &outgoing,
        3,
        &probe.context(scheduler.clone()),
    ));
    assert_eq!(probe.completed.load(Ordering::SeqCst), 80);
    probe.assert_released(&scheduler);
    let retry = Arc::new(CheckpointWorkProbe::default());
    assert_eq!(
        compute_with_work_context(
            &nodes,
            &relationships,
            None,
            basic,
            &retry.context(scheduler.clone())
        )
        .unwrap(),
        expected
    );
    retry.assert_released(&scheduler);
}

#[test]
fn checkpoint_units_statistics_global_path_budget_does_not_publish_partial_counts() {
    let (nodes, _) = chain(30);
    let targets = (0..30).map(NodeId).collect::<Vec<_>>();
    let outgoing = (0..30)
        .map(|id| ((NodeId(id), RelTypeId(0)), targets.clone()))
        .collect();
    let expected = compute_bounded_path_statistics(&nodes, &outgoing, 3);
    let actual =
        bounded_paths_with_work_context(&nodes, &outgoing, 3, &Default::default()).unwrap();
    assert!(expected.truncated && actual.truncated);
    assert!(actual.counts.is_empty());
    assert!(actual.source_distinct_counts.is_empty());
    assert!(actual.target_distinct_counts.is_empty());
}

#[test]
fn checkpoint_units_statistics_index_samples_cover_scalar_composite_and_skipped_entries() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Memory");
    let other = catalog.get_or_create_label("Other");
    let scalar_id = catalog.get_or_create_property_index(label, "rank");
    let fulltext_id =
        catalog.get_or_create_property_index_with_kind(label, "rank", IndexKind::FullText);
    let composite_id =
        catalog.get_or_create_composite_property_index(label, &["rank".into(), "scope".into()]);
    let mut scalar = NodePropertyIndex::default();
    let mut composite = CompositePropertyIndex::default();
    let rank_scope: Arc<[String]> = Arc::from(["rank".into(), "scope".into()]);
    let scope_rank: Arc<[String]> = Arc::from(["scope".into(), "rank".into()]);
    for id in 0..2048u64 {
        scalar
            .entry_or_default((label, "rank".into(), Value::Int((id % 512) as i64)))
            .insert(NodeId(id));
        scalar
            .entry_or_default((other, "rank".into(), Value::Int(id as i64)))
            .insert(NodeId(id));
        composite
            .entry_or_default((
                label,
                CompositePropertyKey::new(
                    Arc::clone(&rank_scope),
                    vec![Value::Int((id % 512) as i64), Value::String("a".into())],
                ),
            ))
            .insert(NodeId(id));
        composite
            .entry_or_default((
                label,
                CompositePropertyKey::new(
                    Arc::clone(&scope_rank),
                    vec![Value::String("a".into()), Value::Int(id as i64)],
                ),
            ))
            .insert(NodeId(id));
    }
    let scheduler = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let actual = index_samples_with_work_context(
        &catalog,
        &scalar,
        &composite,
        &probe.context(scheduler.clone()),
    )
    .unwrap();
    assert_eq!(
        actual,
        compute_index_statistics_samples(&catalog, &scalar, &composite)
    );
    assert_eq!(actual[&scalar_id], IndexStatisticsSample::exact(2048, 512));
    assert_eq!(
        actual[&composite_id],
        IndexStatisticsSample::exact(2048, 512)
    );
    assert!(!actual.contains_key(&fulltext_id));
    probe.assert_released(&scheduler);
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe.cancel_after.store(17, Ordering::SeqCst);
    assert_cancelled(index_samples_with_work_context(
        &catalog,
        &scalar,
        &composite,
        &probe.context(scheduler.clone()),
    ));
    assert_eq!(probe.completed.load(Ordering::SeqCst), 17);
    probe.assert_released(&scheduler);
}

#[test]
fn checkpoint_units_statistics_index_samples_scale_linearly_with_entries_not_index_product() {
    let mut catalog = Catalog::default();
    let mut scalar = NodePropertyIndex::default();
    let mut composite = CompositePropertyIndex::default();
    let mut expected_scalar = Vec::new();

    // 24 distinct (label, property) scalar indexes plus duplicate Equality/Range on label 0
    // and prefix-adjacent property names ("p0" vs "p0_extra" vs "p0\0") + unindexed noise.
    let mut label0 = LabelId(0);
    for idx in 0..24u64 {
        let label = catalog.get_or_create_label(&format!("L{idx}"));
        if idx == 0 {
            label0 = label;
        }
        let prop = format!("p{idx}");
        let eq_id =
            catalog.get_or_create_property_index_with_kind(label, &prop, IndexKind::Equality);
        expected_scalar.push((eq_id, 200u64, 100u64));
        if idx == 0 {
            let range_id =
                catalog.get_or_create_property_index_with_kind(label, &prop, IndexKind::Range);
            expected_scalar.push((range_id, 200u64, 100u64));
            let _fulltext_id =
                catalog.get_or_create_property_index_with_kind(label, &prop, IndexKind::FullText);
            // Prefix-adjacent and NUL-suffixed unindexed entries must never bleed into "p0".
            for extra in 0..50u64 {
                scalar
                    .entry_or_default((label, "p0_extra".into(), Value::Int(extra as i64)))
                    .insert(NodeId(10_000 + extra));
                scalar
                    .entry_or_default((label, "p0\0".into(), Value::Int(extra as i64)))
                    .insert(NodeId(20_000 + extra));
                scalar
                    .entry_or_default((label, "p0\0".into(), Value::Null))
                    .insert(NodeId(30_000 + extra));
            }
        }
        for row in 0..200u64 {
            let value = if row == 0 {
                Value::Null
            } else {
                Value::Int((row % 100) as i64)
            };
            scalar
                .entry_or_default((label, Arc::<str>::from(prop.as_str()), value))
                .insert(NodeId(idx * 1000 + row));
        }
    }
    // Note: row == 0 inserts Value::Null, while rows 1..200 hit Int(0..100) => 101 unique values
    // (Value::Null + Int(0..=99)). Adjust expectation for exact unique count.
    for (_, _, unique) in &mut expected_scalar {
        *unique = 101;
    }

    // Multiple composite indexes sharing the same leading property ("space_id") plus a distinct
    // leading property ("kind") and unindexed composite entries.
    let comp_a = catalog
        .get_or_create_composite_property_index(label0, &["space_id".into(), "created_at".into()]);
    let comp_b = catalog
        .get_or_create_composite_property_index(label0, &["space_id".into(), "updated_at".into()]);
    let comp_c = catalog
        .get_or_create_composite_property_index(label0, &["kind".into(), "created_at".into()]);
    let schema_a: Arc<[String]> = Arc::from(["space_id".to_string(), "created_at".to_string()]);
    let schema_b: Arc<[String]> = Arc::from(["space_id".to_string(), "updated_at".to_string()]);
    let schema_c: Arc<[String]> = Arc::from(["kind".to_string(), "created_at".to_string()]);
    let schema_noise: Arc<[String]> =
        Arc::from(["unindexed".to_string(), "created_at".to_string()]);
    for row in 0..150u64 {
        composite
            .entry_or_default((
                label0,
                CompositePropertyKey::new(
                    Arc::clone(&schema_a),
                    vec![
                        Value::String("default".into()),
                        Value::Int((row % 50) as i64),
                    ],
                ),
            ))
            .insert(NodeId(row));
        composite
            .entry_or_default((
                label0,
                CompositePropertyKey::new(
                    Arc::clone(&schema_b),
                    vec![
                        Value::String("default".into()),
                        Value::Int((row % 30) as i64),
                    ],
                ),
            ))
            .insert(NodeId(row));
        composite
            .entry_or_default((
                label0,
                CompositePropertyKey::new(
                    Arc::clone(&schema_c),
                    vec![Value::String("note".into()), Value::Int((row % 25) as i64)],
                ),
            ))
            .insert(NodeId(row));
        // Unindexed composite entries on another schema must be skipped by exact schema range.
        composite
            .entry_or_default((
                label0,
                CompositePropertyKey::new(
                    Arc::clone(&schema_noise),
                    vec![Value::String("noise".into()), Value::Int(row as i64)],
                ),
            ))
            .insert(NodeId(row));
    }

    let scheduler = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let actual = index_samples_with_work_context(
        &catalog,
        &scalar,
        &composite,
        &probe.context(scheduler.clone()),
    )
    .unwrap();
    assert_eq!(
        actual,
        compute_index_statistics_samples(&catalog, &scalar, &composite)
    );
    for (index_id, expected_size, expected_unique) in expected_scalar {
        assert_eq!(
            actual[&index_id],
            IndexStatisticsSample::exact(expected_size, expected_unique),
            "scalar index {index_id:?}"
        );
    }
    assert_eq!(actual[&comp_a], IndexStatisticsSample::exact(150, 50));
    assert_eq!(actual[&comp_b], IndexStatisticsSample::exact(150, 30));
    assert_eq!(actual[&comp_c], IndexStatisticsSample::exact(150, 25));

    // Quadratic full-map scanning would visit 25 scalar indexes * 2525 entries (>63,000 units)
    // plus 3 composite indexes * 255 entries. Bounded schema ranges visit only indexed entries
    // once (~24*101 + 105 entries plus per-index registration/sample units).
    let completed = probe.completed.load(Ordering::SeqCst);
    assert!(
        completed < 3_500,
        "expected linear work units (< 3500), got {completed}"
    );
    probe.assert_released(&scheduler);
}

#[test]
fn checkpoint_units_statistics_shared_leading_composite_schemas_visit_each_entry_once_and_cancel() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Memory");
    let scalar = NodePropertyIndex::default();
    let mut composite = CompositePropertyIndex::default();

    // Scale N=32 composite schemas all sharing leading property "space_id" with M=40 keys each.
    let schema_count = 32usize;
    let keys_per_schema = 40u64;
    let mut index_ids = Vec::with_capacity(schema_count);
    for idx in 0..schema_count {
        let second = format!("p_{idx:02}");
        let id = catalog
            .get_or_create_composite_property_index(label, &["space_id".into(), second.clone()]);
        index_ids.push(id);
        let schema: Arc<[String]> = Arc::from(["space_id".to_string(), second]);
        for row in 0..keys_per_schema {
            composite
                .entry_or_default((
                    label,
                    CompositePropertyKey::new(
                        Arc::clone(&schema),
                        vec![Value::String("default".into()), Value::Int(row as i64)],
                    ),
                ))
                .insert(NodeId((idx as u64) * 1000 + row));
        }
    }
    // Add unindexed sibling entries under the same label and same leading property "space_id"
    // so any widened prefix or full-label scan visits unindexed noise too.
    let noise_schema: Arc<[String]> =
        Arc::from(["space_id".to_string(), "unindexed_noise".to_string()]);
    for row in 0..200u64 {
        composite
            .entry_or_default((
                label,
                CompositePropertyKey::new(
                    Arc::clone(&noise_schema),
                    vec![Value::String("default".into()), Value::Int(row as i64)],
                ),
            ))
            .insert(NodeId(900_000 + row));
    }

    let mut sync_visited = 0_u64;
    let expected =
        compute_index_statistics_samples_counted(&catalog, &scalar, &composite, &mut sync_visited);
    let scheduler = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let mut checkpoint_visited = 0_u64;
    let actual = index_samples_with_work_context_counted(
        &catalog,
        &scalar,
        &composite,
        &probe.context(scheduler.clone()),
        &mut checkpoint_visited,
    )
    .unwrap();
    assert_eq!(actual, expected);
    for index_id in &index_ids {
        assert_eq!(
            actual[index_id],
            IndexStatisticsSample::exact(keys_per_schema, keys_per_schema)
        );
    }

    // M * N = 1,280 indexed entries. Widening each schema scan to the label or leading-property
    // prefix would visit N * (M * N + noise) = 32 * 1,480 = 47,360 entries (40,960 even without
    // noise). Exact schema-partitioned bounds visit each indexed entry strictly once.
    let total_keys = (schema_count as u64) * keys_per_schema;
    assert_eq!(
        sync_visited, total_keys,
        "sync path must visit only the {total_keys} indexed entries before filtering, got {sync_visited}"
    );
    assert_eq!(
        checkpoint_visited, total_keys,
        "checkpoint path must visit only the {total_keys} indexed entries before filtering, got {checkpoint_visited}"
    );
    let total_units = probe.completed.load(Ordering::SeqCst) as u64;
    assert!(
        total_units >= checkpoint_visited,
        "checkpoint work units ({total_units}) must cover every visited entry ({checkpoint_visited})"
    );
    // 1 unit per schema registration + 1 unit per visited entry + 1 unit per sample insert.
    assert_eq!(
        total_units,
        total_keys + (schema_count as u64) * 2,
        "expected exact linear checkpoint work units ({} + 2 * {}), got {total_units}",
        total_keys,
        schema_count
    );
    probe.assert_released(&scheduler);

    // Verify cancellation inside composite range scanning stops at the exact bounded unit limit.
    for limit in [1usize, 33, 67, 129, 257] {
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_after.store(limit, Ordering::SeqCst);
        let mut cancelled_visited = 0_u64;
        assert_cancelled(index_samples_with_work_context_counted(
            &catalog,
            &scalar,
            &composite,
            &probe.context(scheduler.clone()),
            &mut cancelled_visited,
        ));
        assert_eq!(probe.completed.load(Ordering::SeqCst), limit);
        assert!(
            cancelled_visited <= limit as u64,
            "cancelled scan visited {cancelled_visited} entries beyond unit limit {limit}"
        );
        probe.assert_released(&scheduler);
    }
}

#[test]
fn checkpoint_units_statistics_retained_clone_matches_supported_groups_and_stale_epoch() {
    let (nodes, relationships) = chain(4);
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Memory");
    let index = catalog.get_or_create_property_index(label, "rank");
    let mut source = compute_statistics(&nodes, &relationships, 10);
    source.histogram_sample_limit = 256;
    source
        .index_samples
        .insert(index, IndexStatisticsSample::exact(4, 4));
    source
        .index_samples
        .insert(IndexId(999), IndexStatisticsSample::exact(4, 4));
    for (name, histogram) in [
        ("empty", vec![]),
        ("bad", vec![Value::Binary(vec![1])]),
        ("incomplete", vec![Value::Int(1)]),
    ] {
        let key = (label, name.into());
        source.property_distinct_counts.insert(key.clone(), 1);
        source.property_histograms.insert(key.clone(), histogram);
        if name != "incomplete" {
            source.sampled_property_histograms.insert(key, false);
        }
    }
    let basic = BasicGraphStatistics {
        computed_at_commit_epoch: 99,
        node_count: 7,
        relationship_count: 8,
        label_counts: BTreeMap::from([(label, 7)]),
        rel_type_counts: BTreeMap::from([(RelTypeId(0), 8)]),
    };
    let mut expected = source.clone();
    crate::statistics_refresh::retain_supported_property_statistics(&mut expected, Some(&catalog));
    crate::statistics_refresh::retain_valid_index_statistics_samples(&mut expected, &catalog);
    expected.node_count = basic.node_count;
    expected.relationship_count = basic.relationship_count;
    expected.label_counts = basic.label_counts.clone();
    expected.rel_type_counts = basic.rel_type_counts.clone();
    let scheduler = scheduler();
    let probe = Arc::new(CheckpointWorkProbe::default());
    assert_eq!(
        clone_retained_with_work_context(
            &source,
            &catalog,
            basic.clone(),
            &probe.context(scheduler.clone())
        )
        .unwrap(),
        expected
    );
    probe.assert_released(&scheduler);
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe.cancel_after.store(17, Ordering::SeqCst);
    assert_cancelled(clone_retained_with_work_context(
        &source,
        &catalog,
        basic,
        &probe.context(scheduler.clone()),
    ));
    assert_eq!(probe.completed.load(Ordering::SeqCst), 17);
    probe.assert_released(&scheduler);
}
