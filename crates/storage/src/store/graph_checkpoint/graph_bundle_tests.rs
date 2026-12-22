// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::relational::{
    RelationalColumnSchema, RelationalInsertMode, RelationalRow, RelationalScalarType,
    RelationalTableSchema, RelationalTransaction, RelationalValue, RelationalWrite,
};

fn graph_files(root: &Path) -> BTreeSet<String> {
    fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| crate::artifact_files::parse_graph_generation_file(name).is_some())
        .collect()
}

#[test]
fn relational_only_checkpoint_carries_graph_files_across_generations_and_reopen() {
    let path = std::env::temp_dir().join(format!(
        "hawdb-graph-bundle-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    for id in 0..100 {
        store
            .create_node(
                &mut catalog,
                "Note",
                BTreeMap::from([("id".into(), Value::Int(id))]),
            )
            .unwrap();
    }
    store.checkpoint(&catalog).unwrap();
    let baseline = graph_files(&path);
    assert!(!baseline.is_empty());
    let graph_epoch = store.graph_change_commit_epoch().unwrap();
    let baseline_bytes = baseline
        .iter()
        .map(|name| (name.clone(), fs::read(path.join(name)).unwrap()))
        .collect::<BTreeMap<_, _>>();
    #[cfg(unix)]
    let baseline_inodes = {
        use std::os::unix::fs::MetadataExt;
        baseline
            .iter()
            .map(|name| (name.clone(), fs::metadata(path.join(name)).unwrap().ino()))
            .collect::<BTreeMap<_, _>>()
    };
    let table = RelationalTableSchema {
        materialized_view: None,
        name: "messages".into(),
        columns: vec![RelationalColumnSchema {
            name: "body".into(),
            scalar_type: RelationalScalarType::Text,
            nullable: false,
            default: None,
        }],
        primary_key: vec!["body".into()],
        unique_constraints: vec![],
        foreign_keys: vec![],
        indexes: vec![],
    };
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(table)],
            },
        )
        .unwrap();
    for round in 0..4 {
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "messages".into(),
                        rows: vec![RelationalRow::new(vec![RelationalValue::Text(format!(
                            "body-{round}"
                        ))])],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        assert_eq!(store.graph_change_commit_epoch().unwrap(), graph_epoch);
        let manifest =
            crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
        assert_eq!(manifest.graph_generation(), Some(1));
        assert_eq!(manifest.graph_source_commit_epoch(), graph_epoch);
        assert!(manifest.checkpoint_epoch > manifest.graph_generation().unwrap());
        for (name, bytes) in &baseline_bytes {
            assert_eq!(fs::read(path.join(name)).unwrap(), *bytes);
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                assert_eq!(
                    fs::metadata(path.join(name)).unwrap().ino(),
                    baseline_inodes[name]
                );
            }
        }
        assert_eq!(
            graph_files(&path),
            baseline,
            "relational-only round{round} must not create or replace graph generations"
        );
    }
    store.scrub_storage().unwrap();
    let backup = path.with_extension("backup");
    let restored = path.with_extension("restore");
    store.backup_to(&catalog, &backup).unwrap();
    crate::store::backup::restore_storage_backup(&backup, &restored).unwrap();
    let mut restored_catalog = Catalog::default();
    let restored_store = GraphStore::open(&restored, &mut restored_catalog).unwrap();
    assert_eq!(restored_store.node_count_for_label(None), 100);
    assert_eq!(restored_store.relational_state().row_count("messages"), 4);
    drop(restored_store);
    fs::remove_dir_all(backup).unwrap();
    fs::remove_dir_all(restored).unwrap();
    drop(store);
    let mut reopened = GraphStore::open(&path, &mut catalog).unwrap();
    assert_eq!(reopened.node_count_for_label(None), 100);
    assert_eq!(reopened.relational_state().row_count("messages"), 4);
    reopened
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "messages".into(),
                    rows: vec![RelationalRow::new(vec![RelationalValue::Text(
                        "after-reopen".into(),
                    )])],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
    reopened.checkpoint(&catalog).unwrap();
    assert_eq!(reopened.relational_state().row_count("messages"), 5);
    assert_eq!(graph_files(&path), baseline);
    for (name, bytes) in &baseline_bytes {
        assert_eq!(fs::read(path.join(name)).unwrap(), *bytes);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(
                fs::metadata(path.join(name)).unwrap().ino(),
                baseline_inodes[name]
            );
        }
    }
    drop(reopened);
    fs::remove_dir_all(path).unwrap();
}

fn assert_projection_debt(store: &GraphStore, has_debt: bool) {
    let pressure = store.storage_pressure_snapshot(None);
    assert_eq!(
        pressure.projection_debt_operations > 0,
        has_debt,
        "{pressure:?}"
    );
    assert_eq!(
        pressure
            .reason_codes
            .contains(&crate::pressure::StoragePressureReasonCode::ProjectionDebt),
        has_debt
    );
}

#[test]
fn carried_projection_debt_tracks_graph_changes_in_live_and_detached_views() {
    let path = std::env::temp_dir().join(format!(
        "hawdb-graph-debt-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::SyncOnEveryWrite,
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            ..Default::default()
        },
    )
    .unwrap();
    store
        .create_node(&mut catalog, "Note", BTreeMap::new())
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                    materialized_view: None,
                    name: "debt_rows".into(),
                    columns: vec![RelationalColumnSchema {
                        name: "id".into(),
                        scalar_type: RelationalScalarType::BigInt,
                        nullable: false,
                        default: None,
                    }],
                    primary_key: vec!["id".into()],
                    unique_constraints: vec![],
                    foreign_keys: vec![],
                    indexes: vec![],
                })],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    assert!(store.is_out_of_core());
    assert!(store.persistent_property_projection.is_some());
    let manifest =
        crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
    assert!(manifest.graph_generation().unwrap() < manifest.checkpoint_epoch);
    assert_projection_debt(&store, false);
    assert_projection_debt(&store.snapshot(), false);
    drop(store);
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::SyncOnEveryWrite,
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            ..Default::default()
        },
    )
    .unwrap();
    assert_projection_debt(&store, false);
    assert_projection_debt(&store.snapshot(), false);
    store
        .create_node(&mut catalog, "Note", BTreeMap::new())
        .unwrap();
    assert_projection_debt(&store, true);
    let dirty_snapshot = store.snapshot();
    assert_projection_debt(&dirty_snapshot, true);
    store.checkpoint(&catalog).unwrap();
    assert_projection_debt(&store, false);
    assert_projection_debt(&dirty_snapshot, true);
    drop(dirty_snapshot);
    drop(store);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn graph_wal_replay_and_non_wal_catalog_changes_force_a_new_bundle() {
    let path = std::env::temp_dir().join(format!(
        "hawdb-graph-fences-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    store
        .create_node(
            &mut catalog,
            "Note",
            BTreeMap::from([("id".into(), Value::Int(1))]),
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let original = store.canonical_segment_manifest().unwrap().generation;
    store.checkpoint(&catalog).unwrap();
    assert_eq!(
        store.canonical_segment_manifest().unwrap().generation,
        original
    );
    // Direct Catalog edits do not advance the WAL graph fence.
    let fence = store.graph_change_commit_epoch().unwrap();
    catalog.get_or_create_label("NewSchema");
    store.checkpoint(&catalog).unwrap();
    let schema_generation = store.canonical_segment_manifest().unwrap().generation;
    assert_ne!(schema_generation, original);
    assert_eq!(store.graph_change_commit_epoch().unwrap(), fence);
    store
        .create_node(
            &mut catalog,
            "Note",
            BTreeMap::from([("id".into(), Value::Int(2))]),
        )
        .unwrap();
    drop(store); // replayed graph changes must also disable carry
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    store.checkpoint(&catalog).unwrap();
    assert_ne!(
        store.canonical_segment_manifest().unwrap().generation,
        schema_generation
    );
    assert_eq!(store.node_count_for_label(None), 2);
    assert!(catalog.label_id("NewSchema").is_some());
    store.scrub_storage().unwrap();
    drop(store);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn carried_candidate_cancellation_and_graph_catch_up_keep_the_base_complete() {
    let path = std::env::temp_dir().join(format!(
        "hawdb-graph-candidate-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    store
        .create_node(
            &mut catalog,
            "Note",
            BTreeMap::from([("id".into(), Value::Int(1))]),
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    store.checkpoint(&catalog).unwrap();
    let base_files = graph_files(&path);
    let source = store.checkpoint_source();
    let candidate = source
        .prepare_checkpoint_candidate(&catalog)
        .unwrap()
        .unwrap();
    drop(candidate); // private checkpoint cleanup must not remove carried G
    assert_eq!(graph_files(&path), base_files);
    let mut candidate = source
        .prepare_checkpoint_candidate(&catalog)
        .unwrap()
        .unwrap();
    store
        .create_node(
            &mut catalog,
            "Note",
            BTreeMap::from([("id".into(), Value::Int(2))]),
        )
        .unwrap();
    candidate.catch_up(&store).unwrap();
    store
        .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
        .unwrap();
    drop(candidate);
    assert_eq!(store.node_count_for_label(None), 2);
    // The candidate's canonical base is still old G; new graph data lives in
    // its replay suffix and must force the following checkpoint to rebuild.
    assert_eq!(store.canonical_segment_manifest().unwrap().generation.0, 1);
    drop(source);
    store.checkpoint(&catalog).unwrap();
    assert!(store.canonical_segment_manifest().unwrap().generation.0 > 1);
    drop(store);
    let reopened = GraphStore::open(&path, &mut catalog).unwrap();
    assert_eq!(reopened.node_count_for_label(None), 2);
    drop(reopened);
    fs::remove_dir_all(path).unwrap();
}

fn adjacency_fixture(
    mode: StorageResidencyMode,
) -> (PathBuf, Catalog, GraphStore, NodeId, NodeId, RelId) {
    let path = std::env::temp_dir().join(format!(
        "hawdb-adjacency-carry-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::SyncOnEveryWrite,
        WalReplayConfig {
            residency_mode: mode,
            ..Default::default()
        },
    )
    .unwrap();
    let first = store
        .create_node(
            &mut catalog,
            "Note",
            BTreeMap::from([("value".into(), Value::Int(0))]),
        )
        .unwrap();
    let second = store
        .create_node(
            &mut catalog,
            "Note",
            BTreeMap::from([("value".into(), Value::Int(0))]),
        )
        .unwrap();
    let relationship = store
        .create_relationship(
            &mut catalog,
            first,
            second,
            "LINK",
            BTreeMap::from([("weight".into(), Value::Int(0))]),
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    (path, catalog, store, first, second, relationship)
}

fn adjacency_binding(
    path: &Path,
) -> hawdb_storage::canonical_adjacency::CanonicalAdjacencyGenerationArtifacts {
    crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb"))
        .unwrap()
        .canonical_adjacency_generation_artifacts
        .unwrap()
}

fn change_relationship_property(store: &mut GraphStore, catalog: &mut Catalog, weight: i64) {
    store
        .set_relationship_property(
            catalog,
            crate::mutation::RelationshipPropertyUpdate {
                source_label: "Note".into(),
                filter: None,
                rel_type: "LINK".into(),
                target_label: "Note".into(),
                target_filter: None,
                rel_filter: None,
                property: "weight".into(),
                value: Value::Int(weight),
            },
        )
        .unwrap();
}

#[test]
fn node_property_checkpoint_carries_adjacency_across_reopen_backup_and_scrub() {
    for mode in [
        StorageResidencyMode::Materialized,
        StorageResidencyMode::OutOfCore,
    ] {
        let (path, mut catalog, mut store, first, _, relationship) = adjacency_fixture(mode);
        let binding = adjacency_binding(&path);
        let files = graph_files(&path)
            .into_iter()
            .filter(|name| crate::artifact_files::parse_adjacency_generation_file(name).is_some())
            .map(|name| {
                let bytes = fs::read(path.join(&name)).unwrap();
                (name, bytes)
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(files.len(), 3);
        for round in 1..5 {
            store
                .set_node_property(&mut catalog, "Note", None, "value", Value::Int(round))
                .unwrap();
            store.checkpoint(&catalog).unwrap();
            assert_eq!(adjacency_binding(&path), binding);
            assert_eq!(
                store.node_owned(first).unwrap().unwrap().properties["value"],
                Value::Int(round)
            );
            assert_eq!(
                store
                    .relationship_owned(relationship)
                    .unwrap()
                    .unwrap()
                    .properties["weight"],
                Value::Int(0)
            );
            for (name, bytes) in &files {
                assert_eq!(fs::read(path.join(name)).unwrap(), *bytes);
            }
            store.scrub_storage().unwrap();
            drop(store);
            store = GraphStore::open_with_durability_and_replay_config(
                &path,
                &mut catalog,
                DurabilityPolicy::SyncOnEveryWrite,
                WalReplayConfig {
                    residency_mode: mode,
                    ..Default::default()
                },
            )
            .unwrap();
        }
        let backup = path.with_extension("backup");
        let restored = path.with_extension("restored");
        store.backup_to(&catalog, &backup).unwrap();
        crate::store::backup::restore_storage_backup(&backup, &restored).unwrap();
        let mut restored_catalog = Catalog::default();
        let mut restored_store = GraphStore::open(&restored, &mut restored_catalog).unwrap();
        assert_eq!(
            restored_store
                .node_owned(first)
                .unwrap()
                .unwrap()
                .properties["value"],
            Value::Int(4)
        );
        restored_store.scrub_storage().unwrap();
        drop(restored_store);
        // Inline relationship properties must invalidate even without topology changes.
        change_relationship_property(&mut store, &mut catalog, 9);
        store.checkpoint(&catalog).unwrap();
        assert_ne!(adjacency_binding(&path).generation, binding.generation);
        assert_eq!(
            store
                .relationship_owned(relationship)
                .unwrap()
                .unwrap()
                .properties["weight"],
            Value::Int(9)
        );
        drop(store);
        fs::remove_dir_all(path).unwrap();
        fs::remove_dir_all(backup).unwrap();
        fs::remove_dir_all(restored).unwrap();
    }
}

#[test]
fn carried_adjacency_reader_pin_survives_rebuilds_then_reclaims_only_its_family() {
    let (path, mut catalog, mut store, _, _, _) =
        adjacency_fixture(StorageResidencyMode::OutOfCore);
    store
        .set_node_property(&mut catalog, "Note", None, "value", Value::Int(1))
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let view = store.published_read_view();
    let adjacency = view.adjacency_generation().unwrap().0;
    let canonical = view.graph_generation().unwrap().0;
    assert_ne!(adjacency, canonical);
    let pins = crate::read_view::PhysicalGenerationPins::from_views([view]);
    for weight in 1..5 {
        change_relationship_property(&mut store, &mut catalog, weight);
        let prepared = store.prepare_checkpoint(&catalog).unwrap().unwrap();
        store
            .publish_prepared_checkpoint_with_reader_generations(
                prepared,
                Some(view.visible_commit_epoch()),
                &pins,
                None,
            )
            .unwrap();
        assert!(path
            .join(canonical_adjacency_artifact_generation_file(adjacency))
            .exists());
    }
    // Retaining adjacency A never retains unrelated canonical records at A.
    assert!(!path
        .join(canonical_artifact_generation_file(adjacency))
        .exists());
    let prepared = store.prepare_checkpoint(&catalog).unwrap().unwrap();
    store
        .publish_prepared_checkpoint_with_reader_generations(
            prepared,
            None,
            &Default::default(),
            None,
        )
        .unwrap();
    assert!(!path
        .join(canonical_adjacency_artifact_generation_file(adjacency))
        .exists());
    drop(store);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn candidate_adjacency_carry_preserves_relationship_suffix_invalidation() {
    let (path, mut catalog, mut store, first, _, relationship) =
        adjacency_fixture(StorageResidencyMode::OutOfCore);
    let binding = adjacency_binding(&path);
    store
        .set_node_property(&mut catalog, "Note", None, "value", Value::Int(1))
        .unwrap();
    let source = store.checkpoint_source();
    let mut candidate = source
        .prepare_checkpoint_candidate(&catalog)
        .unwrap()
        .unwrap();
    change_relationship_property(&mut store, &mut catalog, 8);
    candidate.catch_up(&store).unwrap();
    store
        .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
        .unwrap();
    assert_eq!(adjacency_binding(&path), binding);
    assert_eq!(
        store.node_owned(first).unwrap().unwrap().properties["value"],
        Value::Int(1)
    );
    assert_eq!(
        store
            .relationship_owned(relationship)
            .unwrap()
            .unwrap()
            .properties["weight"],
        Value::Int(8)
    );
    drop(candidate);
    drop(source);
    drop(store);
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    assert_eq!(
        store
            .relationship_owned(relationship)
            .unwrap()
            .unwrap()
            .properties["weight"],
        Value::Int(8)
    );
    store.checkpoint(&catalog).unwrap();
    assert_ne!(adjacency_binding(&path).generation, binding.generation);
    store.scrub_storage().unwrap();
    drop(store);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn adjacency_wal_classification_recurses_and_rejects_inline_relationship_updates() {
    let node = WalOp::SetNodeProperty {
        id: NodeId(1),
        property: "value".into(),
        value: Value::Int(2),
    };
    assert!(node.changes_graph());
    assert!(!node.changes_adjacency());
    let graph_only = WalOp::Batch(vec![
        WalOp::Batch(vec![node]),
        WalOp::MarkInitialImportSource {
            source_fingerprint: "fixture".into(),
        },
    ]);
    assert!(!graph_only.changes_adjacency());
    let relationship = WalOp::SetRelationshipProperty {
        id: RelId(1),
        property: "weight".into(),
        value: Value::Int(3),
    };
    assert!(relationship.changes_adjacency());
    assert!(WalOp::Batch(vec![graph_only, WalOp::Batch(vec![relationship])]).changes_adjacency());
}

#[test]
fn adjacency_carry_refuses_catalog_and_nondefault_build_configuration() {
    let (path, mut catalog, mut store, _, _, _) =
        adjacency_fixture(StorageResidencyMode::OutOfCore);
    let original = adjacency_binding(&path);
    store
        .set_node_property(&mut catalog, "Note", None, "value", Value::Int(1))
        .unwrap();
    catalog.get_or_create_label("DirectSchemaEdit");
    store.checkpoint(&catalog).unwrap();
    let after_catalog = adjacency_binding(&path);
    assert_ne!(after_catalog.generation, original.generation);
    let mut config = DerivedArtifactBuildConfig::default();
    config.adjacency.target_block_bytes = std::num::NonZeroU64::new(32 * 1024).unwrap();
    store
        .checkpoint_with_reader_epoch_and_build_config(&catalog, None, config)
        .unwrap();
    assert_ne!(
        adjacency_binding(&path).generation,
        after_catalog.generation
    );
    drop(store);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn mixed_node_property_and_relational_wal_replays_before_adjacency_carry() {
    let (path, mut catalog, mut store, first, _, _) =
        adjacency_fixture(StorageResidencyMode::OutOfCore);
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                    materialized_view: None,
                    name: "mixed_rows".into(),
                    columns: vec![RelationalColumnSchema {
                        name: "id".into(),
                        scalar_type: RelationalScalarType::BigInt,
                        nullable: false,
                        default: None,
                    }],
                    primary_key: vec!["id".into()],
                    unique_constraints: vec![],
                    foreign_keys: vec![],
                    indexes: vec![],
                })],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let binding = adjacency_binding(&path);
    let epoch = store.commit_epoch();
    store
        .commit_mutations_and_relational(
            &mut catalog,
            vec![GraphMutation::SetNodeProperty {
                label: "Note".into(),
                filter: None,
                property: "value".into(),
                value: Value::Int(7),
            }],
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "mixed_rows".into(),
                    rows: vec![RelationalRow::new(vec![RelationalValue::BigInt(7)])],
                    mode: RelationalInsertMode::Error,
                }],
            },
            MutationLimits::default(),
        )
        .unwrap();
    assert_eq!(store.commit_epoch(), epoch + 1);
    drop(store);
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    assert_eq!(store.commit_epoch(), epoch + 1);
    assert_eq!(
        store.node_owned(first).unwrap().unwrap().properties["value"],
        Value::Int(7)
    );
    assert_eq!(store.relational_state().row_count("mixed_rows"), 1);
    store.checkpoint(&catalog).unwrap();
    assert_eq!(adjacency_binding(&path), binding);
    store.scrub_storage().unwrap();
    drop(store);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn zero_wal_reclamation_after_reopen_preserves_previous_carried_graph_and_adjacency_until_aged_out()
{
    let (path, mut catalog, mut store, first, second, _) =
        adjacency_fixture(StorageResidencyMode::Materialized);
    // Gen 1 (A_adj): nodes + relationship -> graph bundle 1 and adjacency 1.
    let adj_1_binding = adjacency_binding(&path);
    assert_eq!(adj_1_binding.generation, 1);
    let adj_1_files = graph_files(&path)
        .into_iter()
        .filter(|name| crate::artifact_files::parse_adjacency_generation_file(name) == Some(1))
        .map(|name| {
            let bytes = fs::read(path.join(&name)).unwrap();
            (name, bytes)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(adj_1_files.len(), 3);

    // Gen 2 (A_graph): node-property edit publishes graph bundle 2 while
    // independently carrying adjacency 1.
    store
        .set_node_property(&mut catalog, "Note", None, "value", Value::Int(10))
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let manifest_2 =
        crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
    assert_eq!(manifest_2.checkpoint_epoch, 2);
    assert_eq!(manifest_2.graph_generation(), Some(2));
    assert_eq!(adjacency_binding(&path).generation, 1);
    let graph_2_non_adj_files = graph_files(&path)
        .into_iter()
        .filter(|name| {
            crate::artifact_files::parse_adjacency_generation_file(name).is_none()
                && crate::artifact_files::parse_graph_generation_file(name) == Some(2)
        })
        .map(|name| {
            let bytes = fs::read(path.join(&name)).unwrap();
            (name, bytes)
        })
        .collect::<BTreeMap<_, _>>();
    assert!(!graph_2_non_adj_files.is_empty());

    // Gen 3 (B): relational-only checkpoint carries graph bundle 2 AND
    // independently carried adjacency 1.
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                    materialized_view: None,
                    name: "reclaim_carry_rows".into(),
                    columns: vec![RelationalColumnSchema {
                        name: "id".into(),
                        scalar_type: RelationalScalarType::BigInt,
                        nullable: false,
                        default: None,
                    }],
                    primary_key: vec!["id".into()],
                    unique_constraints: vec![],
                    foreign_keys: vec![],
                    indexes: vec![],
                })],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let manifest_3 =
        crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
    assert_eq!(manifest_3.checkpoint_epoch, 3);
    assert_eq!(manifest_3.graph_generation(), Some(2));
    assert_eq!(adjacency_binding(&path).generation, 1);

    // Gen 4 (C): add a new relationship so BOTH graph bundle and adjacency
    // advance to gen 4. Inject a removal failure on obsolete checkpoint.2.hawdb
    // so we also verify non-uncertain debt older than B is still reclaimed.
    store
        .create_relationship(
            &mut catalog,
            second,
            first,
            "LINK",
            BTreeMap::from([("weight".into(), Value::Int(99))]),
        )
        .unwrap();
    let obsolete_checkpoint_2 = path.join("checkpoint.2.hawdb");
    let obsolete_checkpoint_2_bytes = fs::metadata(&obsolete_checkpoint_2).unwrap().len();
    crate::store::set_generation_reclamation_remove_failpoint(Some("checkpoint.2.hawdb".into()));
    let checkpoint_4 = store.checkpoint(&catalog);
    crate::store::set_generation_reclamation_remove_failpoint(None);
    checkpoint_4.unwrap();
    let manifest_4 =
        crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
    assert_eq!(manifest_4.checkpoint_epoch, 4);
    assert_eq!(manifest_4.graph_generation(), Some(4));
    assert_eq!(adjacency_binding(&path).generation, 4);
    assert!(obsolete_checkpoint_2.exists());
    assert!(path.join("checkpoint.3.hawdb").exists());
    drop(store);

    // Close and reopen C with no reader pins. Open leaves previous_graph_generation
    // and previous_adjacency_generation as None. Zero-WAL reclamation before the
    // next checkpoint must preserve B (gen 3), B's carried graph bundle (gen 2),
    // and B's independently carried adjacency (gen 1), while still reclaiming
    // obsolete checkpoint.2.hawdb.
    let mut reopened = GraphStore::open(&path, &mut catalog).unwrap();
    {
        let durable = reopened.durable.as_ref().unwrap();
        assert_eq!(durable.previous_graph_generation, None);
        assert_eq!(durable.previous_adjacency_generation, None);
    }
    let reclaimed = reopened.reclaim_obsolete_generations(None).unwrap();
    assert!(reclaimed >= obsolete_checkpoint_2_bytes);
    assert!(!obsolete_checkpoint_2.exists());
    assert!(
        path.join("checkpoint.3.hawdb").exists(),
        "rollback checkpoint B must survive zero-WAL reclamation after reopen"
    );
    for (name, bytes) in &graph_2_non_adj_files {
        assert_eq!(
            fs::read(path.join(name)).unwrap(),
            *bytes,
            "carried graph file {name} required by previous checkpoint B must survive reopen reclamation"
        );
    }
    for (name, bytes) in &adj_1_files {
        assert_eq!(
            fs::read(path.join(name)).unwrap(),
            *bytes,
            "independently carried adjacency file {name} required by previous checkpoint B must survive reopen reclamation"
        );
    }
    reopened.scrub_storage().unwrap();

    // Publish D (gen 5) so B (gen 3) ages out and C (gen 4) becomes the new
    // predecessor with known physical bindings. B's checkpoint, carried graph
    // bundle 2, and carried adjacency 1 are now safely reclaimed.
    reopened
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "reclaim_carry_rows".into(),
                    rows: vec![RelationalRow::new(vec![RelationalValue::BigInt(1)])],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
    reopened.checkpoint(&catalog).unwrap();
    assert!(!path.join("checkpoint.3.hawdb").exists());
    for name in graph_2_non_adj_files.keys() {
        assert!(
            !path.join(name).exists(),
            "carried graph file {name} should be reclaimed once B ages out"
        );
    }
    for name in adj_1_files.keys() {
        assert!(
            !path.join(name).exists(),
            "carried adjacency file {name} should be reclaimed once B ages out"
        );
    }
    reopened.scrub_storage().unwrap();
    drop(reopened);
    fs::remove_dir_all(path).unwrap();
}

fn non_projection_graph_files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    graph_files(root)
        .into_iter()
        .filter(|name| {
            crate::artifact_files::parse_property_projection_generation_file(name).is_none()
        })
        .map(|name| (name.clone(), fs::read(root.join(&name)).unwrap()))
        .collect()
}

#[cfg(unix)]
fn file_inodes(root: &Path, names: impl Iterator<Item = String>) -> BTreeMap<String, u64> {
    use std::os::unix::fs::MetadataExt;
    names
        .map(|name| (name.clone(), fs::metadata(root.join(&name)).unwrap().ino()))
        .collect()
}

#[test]
fn index_only_ddl_wal_classification_preserves_graph_data_and_adjacency() {
    for op in [
        WalOp::CreateIndex {
            label: "Note".into(),
            property: "tag".into(),
        },
        WalOp::CreateCompositeIndex {
            label: "Note".into(),
            properties: vec!["tag".into(), "rank".into()],
        },
        WalOp::CreateRangeIndex {
            label: "Note".into(),
            property: "rank".into(),
        },
        WalOp::CreateFullTextIndex {
            label: "Note".into(),
            property: "body".into(),
        },
    ] {
        assert!(op.changes_graph());
        assert!(op.changes_property_projection());
        assert!(!op.changes_graph_data());
        assert!(!op.changes_adjacency());
    }
    for op in [
        WalOp::CreateUniqueConstraint {
            label: "Note".into(),
            property: "tag".into(),
        },
        WalOp::CreateNodePropertyExistsConstraint {
            label: "Note".into(),
            property: "tag".into(),
        },
        WalOp::CreateRelationshipUniqueConstraint {
            rel_type: "LINK".into(),
            property: "weight".into(),
        },
        WalOp::CreateRelationshipPropertyExistsConstraint {
            rel_type: "LINK".into(),
            property: "weight".into(),
        },
    ] {
        assert!(op.changes_graph());
        assert!(!op.changes_property_projection());
        assert!(!op.changes_graph_data());
        assert!(!op.changes_adjacency());
    }
}

#[test]
fn index_only_ddl_reuses_canonical_spill_and_adjacency_across_reopen_backup_and_scrub() {
    for mode in [
        StorageResidencyMode::Materialized,
        StorageResidencyMode::OutOfCore,
    ] {
        let path = std::env::temp_dir().join(format!(
            "hawdb-index-ddl-reuse-{mode:?}-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::SyncOnEveryWrite,
            WalReplayConfig {
                residency_mode: mode,
                ..Default::default()
            },
        )
        .unwrap();
        store
            .create_property_index(&mut catalog, "Note", "id")
            .unwrap();
        let mut expected_ids = Vec::new();
        let mut prev = None;
        for i in 0..40i64 {
            let node = store
                .create_node(
                    &mut catalog,
                    "Note",
                    BTreeMap::from([
                        ("id".into(), Value::Int(i)),
                        ("rank".into(), Value::Int(i * 10)),
                    ]),
                )
                .unwrap();
            if (100..=200).contains(&(i * 10)) {
                expected_ids.push(node);
            }
            if let Some(prev_id) = prev {
                store
                    .create_relationship(
                        &mut catalog,
                        prev_id,
                        node,
                        "LINK",
                        BTreeMap::from([("weight".into(), Value::Int(i))]),
                    )
                    .unwrap();
            }
            prev = Some(node);
        }
        store.checkpoint(&catalog).unwrap();
        let gen1_manifest =
            crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
        assert_eq!(gen1_manifest.graph_generation(), Some(1));
        assert_eq!(gen1_manifest.property_projection_generation(), Some(1));
        assert_eq!(
            gen1_manifest
                .canonical_adjacency_generation_artifacts
                .unwrap()
                .generation,
            1
        );
        let baseline_data = non_projection_graph_files(&path);
        assert!(!baseline_data.is_empty());
        #[cfg(unix)]
        let baseline_inodes = file_inodes(&path, baseline_data.keys().cloned());

        // Add a range index on an existing label and checkpoint.
        store
            .create_range_property_index(&mut catalog, "Note", "rank")
            .unwrap();
        store.checkpoint(&catalog).unwrap();

        let gen2_manifest =
            crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
        assert_eq!(gen2_manifest.checkpoint_epoch, 2);
        assert_eq!(gen2_manifest.graph_generation(), Some(1));
        assert_eq!(
            gen2_manifest
                .canonical_adjacency_generation_artifacts
                .unwrap()
                .generation,
            1
        );
        assert_eq!(gen2_manifest.property_projection_generation(), Some(2));
        assert!(
            gen2_manifest.property_projection_source_commit_epoch()
                > gen2_manifest.graph_source_commit_epoch()
        );
        assert_eq!(non_projection_graph_files(&path), baseline_data);
        #[cfg(unix)]
        assert_eq!(
            file_inodes(&path, baseline_data.keys().cloned()),
            baseline_inodes
        );
        assert!(path
            .join(property_projection_manifest_generation_file(2))
            .exists());
        assert!(path
            .join(property_projection_artifact_generation_file(2))
            .exists());

        let label_id = catalog.label_id("Note").unwrap();
        let proj = store.persistent_property_projection_manifest().unwrap();
        assert!(proj.supports(label_id, "id", PersistentPropertyProjectionKind::Equality));
        assert!(proj.supports(label_id, "rank", PersistentPropertyProjectionKind::Range));
        let lower = (Value::Int(100), true);
        let upper = (Value::Int(200), true);
        let mut got_ids = Vec::new();
        store
            .visit_nodes_by_property_range_owned(
                label_id,
                "rank",
                Some(&lower),
                Some(&upper),
                |node| {
                    got_ids.push(node.id);
                    GraphScanControl::Continue
                },
            )
            .unwrap();
        assert_eq!(got_ids, expected_ids);

        store.scrub_storage().unwrap();
        let backup = path.with_extension("backup");
        let restored = path.with_extension("restored");
        store.backup_to(&catalog, &backup).unwrap();
        crate::store::backup::restore_storage_backup(&backup, &restored).unwrap();
        let mut restored_catalog = Catalog::default();
        let mut restored_store = GraphStore::open_with_durability_and_replay_config(
            &restored,
            &mut restored_catalog,
            DurabilityPolicy::SyncOnEveryWrite,
            WalReplayConfig {
                residency_mode: mode,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(restored_store
            .persistent_property_projection_manifest()
            .unwrap()
            .supports(
                restored_catalog.label_id("Note").unwrap(),
                "rank",
                PersistentPropertyProjectionKind::Range
            ));
        let mut restored_ids = Vec::new();
        restored_store
            .visit_nodes_by_property_range_owned(
                restored_catalog.label_id("Note").unwrap(),
                "rank",
                Some(&lower),
                Some(&upper),
                |node| {
                    restored_ids.push(node.id);
                    GraphScanControl::Continue
                },
            )
            .unwrap();
        assert_eq!(restored_ids, expected_ids);
        restored_store.scrub_storage().unwrap();
        drop(restored_store);

        // Reopen preserves the independent projection binding and query results.
        drop(store);
        let mut reopened = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::SyncOnEveryWrite,
            WalReplayConfig {
                residency_mode: mode,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(reopened
            .persistent_property_projection_manifest()
            .unwrap()
            .supports(label_id, "rank", PersistentPropertyProjectionKind::Range));
        let mut reopened_ids = Vec::new();
        reopened
            .visit_nodes_by_property_range_owned(
                label_id,
                "rank",
                Some(&lower),
                Some(&upper),
                |node| {
                    reopened_ids.push(node.id);
                    GraphScanControl::Continue
                },
            )
            .unwrap();
        assert_eq!(reopened_ids, expected_ids);
        reopened.scrub_storage().unwrap();

        // A structural schema change (new label) must still force a full rewrite.
        catalog.get_or_create_label("NewSchemaLabel");
        reopened.checkpoint(&catalog).unwrap();
        let gen3_manifest =
            crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
        let full_rebuild_gen = gen3_manifest.checkpoint_epoch;
        assert!(full_rebuild_gen > gen2_manifest.checkpoint_epoch);
        assert_eq!(gen3_manifest.graph_generation(), Some(full_rebuild_gen));
        assert_eq!(
            gen3_manifest
                .canonical_adjacency_generation_artifacts
                .unwrap()
                .generation,
            full_rebuild_gen
        );
        assert_eq!(
            gen3_manifest.property_projection_generation(),
            Some(full_rebuild_gen)
        );
        reopened.scrub_storage().unwrap();

        drop(reopened);
        fs::remove_dir_all(path).unwrap();
        fs::remove_dir_all(backup).unwrap();
        fs::remove_dir_all(restored).unwrap();
    }
}

#[test]
fn constraint_only_ddl_reuses_entire_graph_bundle() {
    let path = std::env::temp_dir().join(format!(
        "hawdb-constraint-ddl-reuse-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::SyncOnEveryWrite,
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            ..Default::default()
        },
    )
    .unwrap();
    for i in 0..10i64 {
        store
            .create_node(
                &mut catalog,
                "Note",
                BTreeMap::from([("id".into(), Value::Int(i))]),
            )
            .unwrap();
    }
    store.checkpoint(&catalog).unwrap();
    let baseline = graph_files(&path);
    #[cfg(unix)]
    let baseline_inodes = file_inodes(&path, baseline.iter().cloned());

    store
        .create_unique_constraint(&mut catalog, "Note", "id")
        .unwrap();
    store
        .create_node_property_exists_constraint(&mut catalog, "Note", "id")
        .unwrap();
    store.checkpoint(&catalog).unwrap();

    let manifest =
        crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
    assert_eq!(manifest.checkpoint_epoch, 2);
    assert_eq!(manifest.graph_generation(), Some(1));
    assert_eq!(
        manifest
            .canonical_adjacency_generation_artifacts
            .unwrap()
            .generation,
        1
    );
    assert_eq!(manifest.property_projection_generation(), Some(1));
    assert_eq!(graph_files(&path), baseline);
    #[cfg(unix)]
    assert_eq!(
        file_inodes(&path, baseline.iter().cloned()),
        baseline_inodes
    );

    // Duplicate value must still be rejected by the constraint.
    assert!(store
        .create_node(
            &mut catalog,
            "Note",
            BTreeMap::from([("id".into(), Value::Int(0))]),
        )
        .is_err());
    store.scrub_storage().unwrap();
    drop(store);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn carried_property_projection_reader_pin_and_reopen_reclamation_preserve_only_needed_families() {
    let (path, mut catalog, mut store, _, _, _) =
        adjacency_fixture(StorageResidencyMode::OutOfCore);
    // Gen 2: node property change -> graph=2, adj=1, proj=2.
    store
        .set_node_property(&mut catalog, "Note", None, "value", Value::Int(1))
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    // Gen 3: index-only DDL -> graph=2, adj=1, proj=3.
    store
        .create_range_property_index(&mut catalog, "Note", "value")
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let view = store.published_read_view();
    assert_eq!(view.graph_generation().unwrap().0, 2);
    assert_eq!(view.adjacency_generation().unwrap().0, 1);
    assert_eq!(view.property_projection_generation().unwrap().0, 3);
    let pins = crate::read_view::PhysicalGenerationPins::from_views([view]);

    // Gen 4 and 5: advance all families so projection 3 is no longer current or previous.
    for weight in 1..=2 {
        change_relationship_property(&mut store, &mut catalog, weight);
        let prepared = store.prepare_checkpoint(&catalog).unwrap().unwrap();
        store
            .publish_prepared_checkpoint_with_reader_generations(
                prepared,
                Some(view.visible_commit_epoch()),
                &pins,
                None,
            )
            .unwrap();
    }
    assert!(path
        .join(property_projection_artifact_generation_file(3))
        .exists());
    // Pinning projection 3 must not retain unrelated canonical records at 3.
    assert!(!path.join(canonical_artifact_generation_file(3)).exists());

    // Dropping the pin and checkpointing reclaims projection 3 once it is no longer previous.
    let prepared = store.prepare_checkpoint(&catalog).unwrap().unwrap();
    store
        .publish_prepared_checkpoint_with_reader_generations(
            prepared,
            None,
            &Default::default(),
            None,
        )
        .unwrap();
    assert!(!path
        .join(property_projection_artifact_generation_file(3))
        .exists());
    drop(store);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn index_only_ddl_crash_before_manifest_publish_recovers_cleanly() {
    let (path, mut catalog, mut store, _, _, _) =
        adjacency_fixture(StorageResidencyMode::OutOfCore);
    store
        .create_range_property_index(&mut catalog, "Note", "value")
        .unwrap();
    crate::store::set_checkpoint_failpoint(Some(CheckpointPublishStage::WalPrepared));
    let failed = store.checkpoint(&catalog);
    crate::store::set_checkpoint_failpoint(None);
    assert!(failed.is_err());
    drop(store);

    // Reopening replays the WAL entry for the new index over gen 1 cleanly.
    let mut reopened_catalog = Catalog::default();
    let mut reopened = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut reopened_catalog,
        DurabilityPolicy::SyncOnEveryWrite,
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            ..Default::default()
        },
    )
    .unwrap();
    let label_id = reopened_catalog.label_id("Note").unwrap();
    assert!(reopened_catalog
        .property_index_id_with_kind(label_id, "value", IndexKind::Range)
        .is_some());
    reopened.checkpoint(&reopened_catalog).unwrap();
    let manifest =
        crate::durable_manifest::DurableManifest::load(&path.join("manifest.hawdb")).unwrap();
    assert_eq!(manifest.graph_generation(), Some(1));
    assert_eq!(manifest.property_projection_generation(), Some(2));
    assert!(reopened
        .persistent_property_projection_manifest()
        .unwrap()
        .supports(label_id, "value", PersistentPropertyProjectionKind::Range));
    reopened.scrub_storage().unwrap();
    drop(reopened);
    fs::remove_dir_all(path).unwrap();
}
