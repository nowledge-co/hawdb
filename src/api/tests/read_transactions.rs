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
use crate::store::StorageResidencyMode;
use crate::DatabaseReadTransaction;
use std::sync::{Arc, Barrier};

#[test]
fn read_transaction_retains_carried_graph_base_until_release() {
    let path = unique_test_dir("read_transaction_carried_graph");
    let mut db = Database::open_with_config(
        &path,
        DatabaseConfig {
            storage_residency_mode: StorageResidencyMode::OutOfCore,
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let automatic_suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    let mut transaction = db.begin_transaction().unwrap();
    transaction
        .query("CREATE (:Carried {id: 1, title: 'old'})")
        .unwrap();
    transaction
        .query_sql("CREATE TABLE carried_rows (id INTEGER PRIMARY KEY)")
        .unwrap();
    transaction
        .query_sql("INSERT INTO carried_rows VALUES (0)")
        .unwrap();
    transaction.commit().unwrap();
    // The schema transaction already checkpoints. Dirty both families before
    // the explicit baseline so C=G and its row descriptor is still needed.
    db.query("MATCH (n:Carried) SET n.marker = 1").unwrap();
    db.query_sql("INSERT INTO carried_rows VALUES (-1)")
        .unwrap();
    db.checkpoint().unwrap();
    let initial_graph = db
        .runtime
        .get()
        .unwrap()
        .store
        .canonical_segment_manifest()
        .unwrap()
        .generation
        .0;
    assert_eq!(
        db.published_read_view()
            .unwrap()
            .physical_generation()
            .unwrap()
            .0,
        initial_graph,
        "the baseline must publish graph and row families together"
    );
    let initial_root = db
        .runtime
        .get()
        .unwrap()
        .store
        .durable_root_path()
        .unwrap()
        .to_path_buf();
    let initial_row_checkpoint = initial_root
        .join(hawdb_storage::relational::relational_row_page_root_descriptor_file(initial_graph));
    assert!(
        initial_row_checkpoint.exists(),
        "the row-G reclamation oracle needs a real source file"
    );
    db.query_sql("INSERT INTO carried_rows VALUES (100)")
        .unwrap();
    db.checkpoint().unwrap();
    let mut reader = db.begin_read_transaction().unwrap();
    let view = reader.published_read_view();
    let physical = view.physical_generations().collect::<Vec<_>>();
    assert_eq!(physical.len(), 3);
    assert_ne!(
        physical[0], physical[1],
        "reader must own C and an older graph G"
    );
    assert_eq!(physical[2], view.adjacency_generation().unwrap());
    assert!(
        physical[2] < physical[1],
        "node properties retain an older adjacency A"
    );
    let graph_generation = physical[1].0;
    let root = db
        .runtime
        .get()
        .unwrap()
        .store
        .durable_root_path()
        .unwrap()
        .to_path_buf();
    let canonical = root
        .join(hawdb_storage::artifact_files::canonical_artifact_generation_file(graph_generation));
    let obsolete_row_checkpoint = root.join(
        hawdb_storage::relational::relational_row_page_root_descriptor_file(graph_generation),
    );
    assert!(canonical.exists());
    assert!(
        obsolete_row_checkpoint.exists(),
        "row G must still exist when the C/G reader is registered"
    );
    db.query("MATCH (n:Carried) SET n.title = 'new'").unwrap();
    for id in 1..=4 {
        db.query_sql(&format!("INSERT INTO carried_rows VALUES ({id})"))
            .unwrap();
        db.checkpoint().unwrap();
        assert!(canonical.exists(), "a live C/G reader must retain G");
        let rows = reader
            .query("MATCH (n:Carried) RETURN n.title AS title")
            .unwrap()
            .rows;
        assert_eq!(rows[0]["title"], Value::String("old".into()));
    }
    assert!(
        !obsolete_row_checkpoint.exists(),
        "retaining G must not retain unrelated old row checkpoint G"
    );
    drop(reader);
    db.query_sql("INSERT INTO carried_rows VALUES (5)").unwrap();
    db.checkpoint().unwrap();
    assert!(!canonical.exists(), "released G must become reclaimable");
    let rows = db
        .query("MATCH (n:Carried) RETURN n.title AS title")
        .unwrap()
        .rows;
    assert_eq!(rows[0]["title"], Value::String("new".into()));
    drop(automatic_suspension);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn read_transaction_keeps_snapshot_before_later_commit() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, title: 'Before snapshot'})")
        .unwrap();

    let mut read_tx = db.begin_read_transaction().unwrap();
    db.query("CREATE (:Memory {id: 2, title: 'After snapshot'})")
        .unwrap();

    let before = read_tx
        .query("MATCH (m:Memory) WHERE m.id = 1 RETURN m.title AS title")
        .unwrap();
    assert_eq!(
        before.rows[0].get("title"),
        Some(&Value::String("Before snapshot".to_string()))
    );
    let after = read_tx
        .query("MATCH (m:Memory) WHERE m.id = 2 RETURN m.title AS title")
        .unwrap();
    assert!(after.rows.is_empty());

    let latest = db
        .query("MATCH (m:Memory) WHERE m.id = 2 RETURN m.title AS title")
        .unwrap();
    assert_eq!(
        latest.rows[0].get("title"),
        Some(&Value::String("After snapshot".to_string()))
    );
}

#[test]
fn published_read_view_separates_logical_visibility_from_physical_generation() {
    let path = unique_test_dir("published_read_view_identity");
    let mut db = Database::open(&path).unwrap();

    let empty = db.published_read_view().unwrap();
    assert_eq!(empty.visible_commit_epoch(), 1);
    assert_eq!(
        empty.checkpoint_commit_epoch(),
        Some(empty.visible_commit_epoch())
    );
    assert!(empty.physical_generation().is_some());

    db.query("CREATE (:Memory {id: 1, title: 'Checkpoint base'})")
        .unwrap();
    db.checkpoint().unwrap();
    let checkpointed = db.published_read_view().unwrap();
    assert_eq!(checkpointed.visible_commit_epoch(), 2);
    assert_eq!(checkpointed.checkpoint_commit_epoch(), Some(2));
    let first_generation = checkpointed.physical_generation().unwrap();
    assert!(first_generation > empty.physical_generation().unwrap());
    assert!(checkpointed.physical_base_is_current());
    assert!(!checkpointed.has_delta_after_physical_generation());

    db.query("CREATE (:Memory {id: 2, title: 'Logical delta'})")
        .unwrap();
    let reader = db.begin_read_transaction().unwrap();
    let pinned = reader.published_read_view();
    assert_eq!(pinned.visible_commit_epoch(), 3);
    assert_eq!(pinned.checkpoint_commit_epoch(), Some(2));
    assert_eq!(pinned.physical_generation(), Some(first_generation));
    assert!(!pinned.physical_base_is_current());
    assert!(pinned.has_delta_after_physical_generation());

    db.checkpoint().unwrap();
    let current = db.published_read_view().unwrap();
    assert_eq!(current.visible_commit_epoch(), 3);
    assert_eq!(current.checkpoint_commit_epoch(), Some(3));
    assert!(current.physical_generation().unwrap() > first_generation);
    assert!(current.physical_base_is_current());
    assert_eq!(reader.published_read_view(), pinned);

    drop(reader);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn read_transaction_keeps_parameterized_query_snapshot() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'root', title: 'Before snapshot'})-[:LINKS]->(:Entity {id: 'mid', name: 'Mid'})")
            .unwrap();

    let mut read_tx = db.begin_read_transaction().unwrap();
    let leaf = {
        let mut branch_runtime_access = db.runtime.get_mut().unwrap();
        let branch_runtime = &mut *branch_runtime_access;
        branch_runtime.store.create_node(
            &mut branch_runtime.catalog,
            "Entity",
            BTreeMap::from([
                ("id".to_string(), Value::String("leaf".to_string())),
                ("name".to_string(), Value::String("Leaf".to_string())),
            ]),
        )
    }
    .unwrap();
    {
        let mut branch_runtime_access = db.runtime.get_mut().unwrap();
        let branch_runtime = &mut *branch_runtime_access;
        branch_runtime.store.create_relationship(
            &mut branch_runtime.catalog,
            NodeId(0),
            leaf,
            "LINKS",
            BTreeMap::new(),
        )
    }
    .unwrap();

    let parameters = BTreeMap::from([("id".to_string(), Value::String("root".to_string()))]);
    let entity = read_tx
        .query_with_params(
            "MATCH (m:Memory) WHERE m.id = $id RETURN m.title AS title",
            &parameters,
        )
        .unwrap();
    assert_eq!(
        entity.rows[0].get("title"),
        Some(&Value::String("Before snapshot".to_string()))
    );
    let scoped_entity = read_tx
        .query_with_params(
            "MATCH (m:Memory) WHERE m.id = $id AND m.title = $title RETURN m.id AS id",
            &BTreeMap::from([
                ("id".to_string(), Value::String("root".to_string())),
                (
                    "title".to_string(),
                    Value::String("Before snapshot".to_string()),
                ),
            ]),
        )
        .unwrap();
    assert_eq!(scoped_entity.rows.len(), 1);
    let entity_batch = read_tx
        .query_with_params(
            "MATCH (n) WHERE n.id IN $ids RETURN n.id AS id ORDER BY id",
            &BTreeMap::from([(
                "ids".to_string(),
                Value::List(vec![
                    Value::String("root".to_string()),
                    Value::String("leaf".to_string()),
                ]),
            )]),
        )
        .unwrap();
    assert_eq!(entity_batch.rows.len(), 1);
    assert_eq!(
        entity_batch.rows[0].get("id"),
        Some(&Value::String("root".to_string()))
    );
    let property_batch = read_tx
        .query_with_params(
            "MATCH (n) WHERE n.id IN $ids RETURN n.id AS id, n.title AS title, n.name AS name",
            &BTreeMap::from([(
                "ids".to_string(),
                Value::List(vec![
                    Value::String("root".to_string()),
                    Value::String("leaf".to_string()),
                ]),
            )]),
        )
        .unwrap();
    assert_eq!(property_batch.rows.len(), 1);
    assert_eq!(
        property_batch.rows[0].get("title"),
        Some(&Value::String("Before snapshot".to_string()))
    );

    let snapshot_neighbors = read_tx
        .query_with_params(
            "MATCH (m:Memory)-[:LINKS]->(e:Entity) WHERE m.id = $id \
             RETURN e.id AS id ORDER BY id LIMIT 8",
            &parameters,
        )
        .unwrap();
    assert_eq!(snapshot_neighbors.rows.len(), 1);
    assert_eq!(
        snapshot_neighbors.rows[0].get("id"),
        Some(&Value::String("mid".to_string()))
    );

    let latest_neighbors = db
        .query_with_params(
            "MATCH (m:Memory)-[:LINKS]->(e:Entity) WHERE m.id = $id \
             RETURN e.id AS id ORDER BY id LIMIT 8",
            &parameters,
        )
        .unwrap();
    assert_eq!(latest_neighbors.rows.len(), 2);
    assert!(latest_neighbors
        .rows
        .iter()
        .any(|row| row.get("id") == Some(&Value::String("leaf".to_string()))));

    let snapshot_paths = read_tx
        .query_with_params(
            "MATCH (m:Memory)-[:LINKS]->(e:Entity) \
             WHERE m.id = $source_id AND e.id = $target_id RETURN e.id AS id LIMIT 4",
            &BTreeMap::from([
                ("source_id".to_string(), Value::String("root".to_string())),
                ("target_id".to_string(), Value::String("leaf".to_string())),
            ]),
        )
        .unwrap();
    assert!(snapshot_paths.rows.is_empty());

    let snapshot_subgraph = read_tx
        .query_with_params(
            "MATCH (m:Memory)-[:LINKS]->(e:Entity) WHERE m.id = $id \
             RETURN m.id AS source_id, e.id AS target_id LIMIT 8",
            &parameters,
        )
        .unwrap();
    assert_eq!(snapshot_subgraph.rows.len(), 1);
    assert_eq!(
        snapshot_subgraph.rows[0].get("target_id"),
        Some(&Value::String("mid".to_string()))
    );
}

#[test]
fn read_transaction_retrieves_knowledge_from_pinned_snapshot() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'root', title: 'Snapshot retrieval', content: 'snapshot retrieval root'})-[:MENTIONS]->(:Entity {id: 'before', name: 'Before'})")
            .unwrap();
    let mut search_index = SearchIndex::in_memory();
    db.rebuild_search_projection(&mut search_index, SearchRebuildOptions::default())
        .unwrap();

    let read_tx = db.begin_read_transaction().unwrap();
    let after = {
        let mut branch_runtime_access = db.runtime.get_mut().unwrap();
        let branch_runtime = &mut *branch_runtime_access;
        branch_runtime.store.create_node(
            &mut branch_runtime.catalog,
            "Entity",
            BTreeMap::from([
                ("id".to_string(), Value::String("after".to_string())),
                ("name".to_string(), Value::String("After".to_string())),
            ]),
        )
    }
    .unwrap();
    {
        let mut branch_runtime_access = db.runtime.get_mut().unwrap();
        let branch_runtime = &mut *branch_runtime_access;
        branch_runtime.store.create_relationship(
            &mut branch_runtime.catalog,
            NodeId(0),
            after,
            "MENTIONS",
            BTreeMap::new(),
        )
    }
    .unwrap();
    db.query("CREATE (:Memory {id: 'later', title: 'Snapshot retrieval', content: 'snapshot retrieval later'})")
        .unwrap();

    let snapshot_output = read_tx
        .retrieve_knowledge(
            &search_index,
            &KnowledgeRetrievalRequest {
                query_text: "snapshot retrieval".to_string(),
                query_embedding: None,
                mode: SearchMode::Text,
                limit: 4,
                offset: 0,
                rank_window: None,
                search_fusion_weights: SearchFusionWeights::default(),
                metadata_filters: BTreeMap::new(),
                candidate_limit: None,
                candidate_scoring: KnowledgeCandidateScoringPolicy::Max,
                graph_seed_limit: 8,
                graph_context_limit: 8,
                graph_context_max_hops: 1,
            },
        )
        .unwrap();
    assert_eq!(snapshot_output.graph_commit_epoch, 1);
    assert_eq!(snapshot_output.graph_context_paths.len(), 2);
    assert!(snapshot_output
        .graph_context_paths
        .iter()
        .all(|path| path.target_external_id.as_deref() == Some("before")));
    assert!(snapshot_output
        .graph_context_paths
        .iter()
        .all(|path| path.target_external_id.as_deref() != Some("after")));
    assert!(snapshot_output
        .graph_seeds
        .iter()
        .all(|seed| seed.entity.external_id.as_deref() != Some("later")));

    let latest_output = db
        .retrieve_knowledge(
            &search_index,
            &KnowledgeRetrievalRequest {
                query_text: "snapshot retrieval".to_string(),
                query_embedding: None,
                mode: SearchMode::Text,
                limit: 4,
                offset: 0,
                rank_window: None,
                search_fusion_weights: SearchFusionWeights::default(),
                metadata_filters: BTreeMap::new(),
                candidate_limit: None,
                candidate_scoring: KnowledgeCandidateScoringPolicy::Max,
                graph_seed_limit: 8,
                graph_context_limit: 8,
                graph_context_max_hops: 1,
            },
        )
        .unwrap();
    assert_eq!(latest_output.graph_commit_epoch, 4);
    assert!(latest_output
        .graph_context_paths
        .iter()
        .any(|path| path.target_external_id.as_deref() == Some("after")));
    assert!(latest_output
        .graph_seeds
        .iter()
        .any(|seed| seed.entity.external_id.as_deref() == Some("later")));
}

#[test]
fn read_transaction_rebuilds_search_projection_from_pinned_snapshot() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'snapshot', title: 'Pinned projection', content: 'snapshot only'})",
    )
    .unwrap();
    let read_tx = db.begin_read_transaction().unwrap();
    db.query("CREATE (:Memory {id: 'live', title: 'Pinned projection', content: 'live only'})")
        .unwrap();

    let mut snapshot_index = SearchIndex::in_memory();
    let summary = read_tx
        .rebuild_search_projection(&mut snapshot_index, SearchRebuildOptions::default())
        .unwrap();

    assert_eq!(summary.scanned_nodes, 1);
    assert_eq!(summary.indexed_documents, 1);
    assert!(snapshot_index.document("memory:snapshot").is_some());
    assert!(snapshot_index.document("memory:live").is_none());
    assert_eq!(
        snapshot_index
            .projection_freshness()
            .source_graph_commit_epoch,
        Some(1)
    );

    let mut live_index = SearchIndex::in_memory();
    db.rebuild_search_projection(&mut live_index, SearchRebuildOptions::default())
        .unwrap();
    assert!(live_index.document("memory:snapshot").is_some());
    assert!(live_index.document("memory:live").is_some());
    assert_eq!(
        live_index.projection_freshness().source_graph_commit_epoch,
        Some(2)
    );
}

#[test]
fn read_transaction_repairs_search_projection_metadata_from_pinned_snapshot() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'snapshot', title: 'Pinned projection', content: 'snapshot only', source_id: 'before', space_id: 'snapshot-space'})",
    )
    .unwrap();
    let read_tx = db.begin_read_transaction().unwrap();
    db.query(
        "MATCH (m:Memory {id: 'snapshot'}) SET m.source_id = 'after', m.space_id = 'live-space'",
    )
    .unwrap();

    let mut snapshot_index = SearchIndex::in_memory();
    snapshot_index
        .upsert(SearchDocument {
            id: "memory:snapshot".to_string(),
            title: "Existing title".to_string(),
            content: "Existing body should stay".to_string(),
            embedding: Some(vec![1.0, 0.0]),
            metadata: BTreeMap::from([("kind".to_string(), "stale".to_string())]),
        })
        .unwrap();

    let summary = read_tx
        .repair_search_projection_metadata(&mut snapshot_index, MetadataRepairOptions::default())
        .unwrap();

    assert_eq!(summary.scanned_nodes, 1);
    assert_eq!(summary.repaired_documents, 1);
    let document = snapshot_index.document("memory:snapshot").unwrap();
    assert_eq!(document.title, "Existing title");
    assert_eq!(document.content, "Existing body should stay");
    assert_eq!(document.embedding, Some(vec![1.0, 0.0]));
    assert_eq!(
        document.metadata.get("source_id").map(String::as_str),
        Some("before")
    );
    assert_eq!(
        document.metadata.get("space_id").map(String::as_str),
        Some("snapshot-space")
    );

    db.repair_search_projection_metadata(&mut snapshot_index, MetadataRepairOptions::default())
        .unwrap();
    let live_document = snapshot_index.document("memory:snapshot").unwrap();
    assert_eq!(
        live_document.metadata.get("source_id").map(String::as_str),
        Some("after")
    );
    assert_eq!(
        live_document.metadata.get("space_id").map(String::as_str),
        Some("live-space")
    );
}

#[test]
fn read_transaction_survives_later_checkpoint() {
    let path = unique_test_dir("read_tx_checkpoint");
    {
        let mut db = Database::open(&path).unwrap();
        db.query("CREATE (:Memory {id: 1, title: 'Pinned snapshot'})")
            .unwrap();

        let mut read_tx = db.begin_read_transaction().unwrap();
        db.query("CREATE (:Memory {id: 2, title: 'Checkpoint commit'})")
            .unwrap();
        db.checkpoint().unwrap();

        let pinned = read_tx
            .query("MATCH (m:Memory) WHERE m.id = 1 RETURN m.title AS title")
            .unwrap();
        assert_eq!(
            pinned.rows[0].get("title"),
            Some(&Value::String("Pinned snapshot".to_string()))
        );
        let later = read_tx
            .query("MATCH (m:Memory) WHERE m.id = 2 RETURN m.title AS title")
            .unwrap();
        assert!(later.rows.is_empty());
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn read_transaction_pins_checkpoint_manifest_until_drop() {
    let path = unique_test_dir("read_tx_manifest_pin");
    {
        let mut db = Database::open(&path).unwrap();
        let bootstrap_generation = db
            .storage_reclamation_watermark()
            .unwrap()
            .checkpoint_epoch
            .unwrap();
        let first_generation;
        db.query("CREATE (:Memory {id: 1, title: 'Pinned snapshot'})")
            .unwrap();

        {
            let _read_tx = db.begin_read_transaction().unwrap();
            db.query("CREATE (:Memory {id: 2, title: 'Newer commit'})")
                .unwrap();
            db.checkpoint().unwrap();
            let manifest = std::fs::read_to_string(active_runtime_manifest_path(&path)).unwrap();
            assert!(manifest.contains("checkpoint_commit_epoch\t3\n"));
            assert!(manifest.contains("oldest_reader_commit_epoch\t2\n"));
            assert!(manifest.contains("safe_reclaim_commit_epoch\t1\n"));
            let watermark = db.storage_reclamation_watermark().unwrap();
            assert_eq!(watermark.current_commit_epoch, 3);
            first_generation = watermark.checkpoint_epoch.unwrap();
            assert!(first_generation > bootstrap_generation);
            assert_eq!(watermark.checkpoint_commit_epoch, Some(3));
            assert_eq!(watermark.oldest_reader_commit_epoch, Some(2));
            assert_eq!(watermark.safe_reclaim_commit_epoch, 1);
            assert!(watermark.durable);
        }

        db.checkpoint().unwrap();
        let manifest = std::fs::read_to_string(active_runtime_manifest_path(&path)).unwrap();
        assert!(manifest.contains("checkpoint_commit_epoch\t3\n"));
        assert!(manifest.contains("oldest_reader_commit_epoch\tnone\n"));
        assert!(manifest.contains("safe_reclaim_commit_epoch\t3\n"));
        let watermark = db.storage_reclamation_watermark().unwrap();
        assert_eq!(watermark.current_commit_epoch, 3);
        assert!(watermark.checkpoint_epoch.unwrap() > first_generation);
        assert_eq!(watermark.checkpoint_commit_epoch, Some(3));
        assert_eq!(watermark.oldest_reader_commit_epoch, None);
        assert_eq!(watermark.safe_reclaim_commit_epoch, 3);
        assert!(watermark.durable);
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn out_of_core_reader_pin_retains_its_canonical_generation_until_drop() {
    let path = unique_test_dir("out_of_core_reader_generation_pin");
    let config = DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&path, config).unwrap();
    db.query("CREATE (:Memory {id: 1, title: 'Pinned snapshot'})")
        .unwrap();
    db.checkpoint().unwrap();

    let mut reader = db.begin_read_transaction().unwrap();
    let pinned_view = reader.published_read_view();
    assert_eq!(pinned_view.visible_commit_epoch(), 2);
    assert_eq!(pinned_view.checkpoint_commit_epoch(), Some(2));
    let pinned_generation = pinned_view.physical_generation().unwrap().0;
    let data = active_storage_root(&path);
    let mut generations = vec![(
        pinned_generation,
        db.storage_residency_report()
            .unwrap()
            .canonical_generation
            .unwrap(),
    )];
    for id in 2..=5 {
        db.query_with_params(
            "CREATE (:Memory {id: $id, title: 'Newer'})",
            &BTreeMap::from([("id".to_string(), Value::Int(id))]),
        )
        .unwrap();
        db.checkpoint().unwrap();
        generations.push((
            db.published_read_view()
                .unwrap()
                .physical_generation()
                .unwrap()
                .0,
            db.storage_residency_report()
                .unwrap()
                .canonical_generation
                .unwrap(),
        ));
    }

    for (prefix, graph) in [("canonical", true), ("checkpoint", false)] {
        for (index, &(checkpoint, canonical)) in generations.iter().enumerate() {
            let generation = if graph { canonical } else { checkpoint };
            let expected = index == 0 || index >= generations.len() - 2;
            assert_eq!(
                data.join(format!("{prefix}.{generation}.hawdb")).exists(),
                expected
            );
        }
    }
    let pinned = reader
        .query("MATCH (m:Memory) RETURN m.id AS id ORDER BY id")
        .unwrap();
    assert_eq!(pinned.rows.len(), 1);
    assert_eq!(pinned.rows[0].get("id"), Some(&Value::Int(1)));
    assert_eq!(reader.published_read_view(), pinned_view);

    drop(reader);
    db.checkpoint().unwrap();
    let current_generation = db
        .published_read_view()
        .unwrap()
        .physical_generation()
        .unwrap()
        .0;
    for &(_, generation) in &generations[..generations.len() - 1] {
        assert!(!data.join(format!("canonical.{generation}.hawdb")).exists());
    }
    let current_graph = db
        .storage_residency_report()
        .unwrap()
        .canonical_generation
        .unwrap();
    assert_eq!(current_graph, generations.last().unwrap().1);
    assert!(data
        .join(format!("canonical.{current_graph}.hawdb"))
        .exists());
    assert_ne!(current_generation, current_graph);
    for generation in [generations.last().unwrap().0, current_generation] {
        assert!(data.join(format!("checkpoint.{generation}.hawdb")).exists());
    }
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn current_only_reader_pin_retains_pinned_generation_and_reclaims_previous() {
    let path = unique_test_dir("current_only_reader_generation_pin");
    let config = DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        checkpoint_generation_retention: crate::CheckpointGenerationRetention::CurrentOnly,
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&path, config).unwrap();
    db.query("CREATE (:Memory {id: 1, title: 'Pinned snapshot'})")
        .unwrap();
    db.checkpoint().unwrap();

    let mut reader = db.begin_read_transaction().unwrap();
    let pinned_view = reader.published_read_view();
    let pinned_generation = pinned_view.physical_generation().unwrap().0;
    let data = active_storage_root(&path);
    let mut generations = vec![(
        pinned_generation,
        db.storage_residency_report()
            .unwrap()
            .canonical_generation
            .unwrap(),
    )];
    for id in 2..=5 {
        db.query_with_params(
            "CREATE (:Memory {id: $id, title: 'Newer'})",
            &BTreeMap::from([("id".to_string(), Value::Int(id))]),
        )
        .unwrap();
        db.checkpoint().unwrap();
        generations.push((
            db.published_read_view()
                .unwrap()
                .physical_generation()
                .unwrap()
                .0,
            db.storage_residency_report()
                .unwrap()
                .canonical_generation
                .unwrap(),
        ));
    }

    // The reader pins its exact generation. `CurrentOnly` retains that
    // generation and the selected generation, but not the superseded
    // intermediate or immediately previous generations.
    for (index, &(checkpoint, canonical)) in generations.iter().enumerate() {
        let expected = index == 0 || index == generations.len() - 1;
        for (prefix, generation) in [("canonical", canonical), ("checkpoint", checkpoint)] {
            assert_eq!(
                data.join(format!("{prefix}.{generation}.hawdb")).exists(),
                expected,
                "{prefix}.{generation}.hawdb at generation index {index}"
            );
        }
    }
    let pinned = reader
        .query("MATCH (m:Memory) RETURN m.id AS id ORDER BY id")
        .unwrap();
    assert_eq!(pinned.rows.len(), 1);
    assert_eq!(pinned.rows[0].get("id"), Some(&Value::Int(1)));
    assert_eq!(reader.published_read_view(), pinned_view);

    drop(reader);
    db.checkpoint().unwrap();
    let current_checkpoint = db
        .published_read_view()
        .unwrap()
        .physical_generation()
        .unwrap()
        .0;
    let current_graph = db
        .storage_residency_report()
        .unwrap()
        .canonical_generation
        .unwrap();
    assert!(!data
        .join(format!("canonical.{}.hawdb", generations[0].1))
        .exists());
    assert!(!data
        .join(format!("checkpoint.{}.hawdb", generations[0].0))
        .exists());
    for &(checkpoint, canonical) in &generations {
        assert_eq!(
            data.join(format!("canonical.{canonical}.hawdb")).exists(),
            canonical == current_graph
        );
        assert_eq!(
            data.join(format!("checkpoint.{checkpoint}.hawdb")).exists(),
            checkpoint == current_checkpoint
        );
    }
    assert!(data
        .join(format!("checkpoint.{current_checkpoint}.hawdb"))
        .exists());
    assert!(data
        .join(format!("canonical.{current_graph}.hawdb"))
        .exists());
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn overlapping_pinned_reads_survive_serialized_durable_commit() {
    let path = unique_test_dir("overlapping_pinned_reads");
    let mut db = Database::open(&path).unwrap();
    db.query("CREATE (:Memory {id: 1, title: 'Pinned snapshot'})")
        .unwrap();

    let first_reader = db.begin_read_transaction().unwrap();
    let second_reader = db.begin_read_transaction().unwrap();
    let readers_started = Arc::new(Barrier::new(3));
    let readers_release = Arc::new(Barrier::new(3));
    let spawn_reader = |mut reader: DatabaseReadTransaction| {
        let readers_started = Arc::clone(&readers_started);
        let readers_release = Arc::clone(&readers_release);
        std::thread::spawn(move || {
            readers_started.wait();
            let before = reader
                .query("MATCH (m:Memory {id: 1}) RETURN m.title AS title")
                .unwrap();
            let after = reader
                .query("MATCH (m:Memory {id: 2}) RETURN m.title AS title")
                .unwrap();
            readers_release.wait();
            (before, after)
        })
    };
    let first = spawn_reader(first_reader);
    let second = spawn_reader(second_reader);

    readers_started.wait();
    db.query("CREATE (:Memory {id: 2, title: 'Durable commit'})")
        .unwrap();
    db.checkpoint().unwrap();
    let watermark = db.storage_reclamation_watermark().unwrap();
    assert_eq!(watermark.current_commit_epoch, 3);
    assert_eq!(watermark.oldest_reader_commit_epoch, Some(2));
    assert_eq!(watermark.safe_reclaim_commit_epoch, 1);
    assert!(watermark.durable);

    readers_release.wait();
    for reader in [first, second] {
        let (before, after) = reader.join().unwrap();
        assert_eq!(
            before.rows[0].get("title"),
            Some(&Value::String("Pinned snapshot".to_string()))
        );
        assert!(after.rows.is_empty());
    }
    assert_eq!(
        db.storage_reclamation_watermark()
            .unwrap()
            .oldest_reader_commit_epoch,
        None
    );
    drop(db);

    let mut reopened = Database::open(&path).unwrap();
    let durable = reopened
        .query("MATCH (m:Memory {id: 2}) RETURN m.title AS title")
        .unwrap();
    assert_eq!(
        durable.rows[0].get("title"),
        Some(&Value::String("Durable commit".to_string()))
    );
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn in_memory_reclamation_watermark_tracks_reader_pins() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, title: 'Pinned snapshot'})")
        .unwrap();

    {
        let _read_tx = db.begin_read_transaction().unwrap();
        db.query("CREATE (:Memory {id: 2, title: 'Newer commit'})")
            .unwrap();
        let watermark = db.storage_reclamation_watermark().unwrap();
        assert_eq!(watermark.current_commit_epoch, 2);
        assert_eq!(watermark.checkpoint_epoch, None);
        assert_eq!(watermark.checkpoint_commit_epoch, None);
        assert_eq!(watermark.oldest_reader_commit_epoch, Some(1));
        assert_eq!(watermark.safe_reclaim_commit_epoch, 0);
        assert!(!watermark.durable);
    }

    let watermark = db.storage_reclamation_watermark().unwrap();
    assert_eq!(watermark.current_commit_epoch, 2);
    assert_eq!(watermark.oldest_reader_commit_epoch, None);
    assert_eq!(watermark.safe_reclaim_commit_epoch, 2);
    assert!(!watermark.durable);
}

#[test]
fn read_transaction_rejects_mutations() {
    let db = Database::new();
    let mut read_tx = db.begin_read_transaction().unwrap();
    let error = read_tx
        .query("CREATE (:Memory {id: 1, title: 'No writes'})")
        .unwrap_err();
    assert!(error.to_string().contains("must not be a mutation"));
}

#[test]
fn read_transaction_rejects_checkpoint_control() {
    let db = Database::new();
    let mut read_tx = db.begin_read_transaction().unwrap();
    let error = read_tx.query("CHECKPOINT").unwrap_err();

    assert!(error
        .to_string()
        .contains("CHECKPOINT is not allowed inside a read transaction"));
}

#[test]
fn read_transaction_retains_independent_adjacency_origin_until_release() {
    let path = unique_test_dir("read_transaction_independent_adjacency");
    let mut db = Database::open_with_config(
        &path,
        DatabaseConfig {
            storage_residency_mode: StorageResidencyMode::OutOfCore,
            ..Default::default()
        },
    )
    .unwrap();
    let automatic_suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    db.query("CREATE (:PinnedNote {id: 1, value: 0})-[:LINK {weight: 0}]->(:PinnedTarget {id: 2})")
        .unwrap();
    db.checkpoint().unwrap();
    db.query("MATCH (n:PinnedNote) SET n.value = 1").unwrap();
    db.checkpoint().unwrap();
    let mut reader = db.begin_read_transaction().unwrap();
    let view = reader.published_read_view();
    let adjacency = view.adjacency_generation().unwrap().0;
    assert!(adjacency < view.graph_generation().unwrap().0);
    let root = active_storage_root(&path);
    let old_adjacency = root.join(
        hawdb_storage::artifact_files::canonical_adjacency_artifact_generation_file(adjacency),
    );
    let query = "MATCH (n:PinnedNote)-[r:LINK]->() RETURN n.value AS value, r.weight AS weight";
    let expected = reader.query(query).unwrap().rows;
    assert_eq!(expected.len(), 1);
    assert_eq!(expected[0]["value"], Value::Int(1));
    assert_eq!(expected[0]["weight"], Value::Int(0));
    for weight in 1..5 {
        db.query_with_params(
            "MATCH ()-[r:LINK]->() SET r.weight = $weight",
            &BTreeMap::from([("weight".into(), Value::Int(weight))]),
        )
        .unwrap();
        db.checkpoint().unwrap();
        assert!(old_adjacency.exists());
        assert_eq!(reader.query(query).unwrap().rows, expected);
        assert_eq!(
            db.query(query).unwrap().rows[0]["weight"],
            Value::Int(weight)
        );
    }
    assert!(!root
        .join(hawdb_storage::artifact_files::canonical_artifact_generation_file(adjacency))
        .exists());
    drop(reader);
    db.checkpoint().unwrap();
    assert!(!old_adjacency.exists());
    db.scrub_storage().unwrap();
    drop(automatic_suspension);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

/// #2161: adjacency entries reference the canonical relationship instead of
/// copying it, so a reader resolves edge properties from its own snapshot. A
/// read transaction opened before edge updates keeps seeing the old values
/// across later checkpoints, in the default residency (the out-of-core case is
/// `read_transaction_retains_independent_adjacency_origin_until_release`).
#[test]
fn read_transaction_keeps_edge_properties_of_its_snapshot_across_checkpoints() {
    let path = unique_test_dir("read_transaction_edge_properties_snapshot");
    let mut db = Database::open(&path).unwrap();
    let automatic_suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    db.query("CREATE (:EdgeNote {id: 1})-[:LINK {weight: 0, label: 'old'}]->(:EdgeTarget {id: 2})")
        .unwrap();
    db.checkpoint().unwrap();
    let mut reader = db.begin_read_transaction().unwrap();
    let query = "MATCH (:EdgeNote)-[r:LINK]->(t) RETURN r.weight AS weight, r.label AS label, t.id AS target";
    let expected = reader.query(query).unwrap().rows;
    assert_eq!(expected.len(), 1);
    assert_eq!(expected[0]["weight"], Value::Int(0));
    for weight in 1..4 {
        db.query_with_params(
            "MATCH ()-[r:LINK]->() SET r.weight = $weight, r.label = 'new'",
            &BTreeMap::from([("weight".into(), Value::Int(weight))]),
        )
        .unwrap();
        db.checkpoint().unwrap();
        assert_eq!(reader.query(query).unwrap().rows, expected);
        let current = db.query(query).unwrap().rows;
        assert_eq!(current[0]["weight"], Value::Int(weight));
        assert_eq!(current[0]["label"], Value::String("new".into()));
    }
    drop(reader);
    drop(automatic_suspension);
}

/// #2161 upgrade path: a store whose adjacency was written with inline
/// relationship payloads (releases before the change) is opened by the new
/// code, which adds, updates and deletes edges on the same endpoint. Reads
/// then merge the legacy generation with the new changes. A checkpoint
/// writes the next adjacency generation from the canonical relationships, so
/// it holds reference entries only. Before that checkpoint and after a
/// reopen, every edge reads exactly as in a control store built by the new
/// code alone.
#[cfg(feature = "test-support")]
#[test]
fn legacy_inline_adjacency_store_upgrades_through_mixed_checkpoints() {
    const READS: [&str; 2] = [
        "MATCH (:Hub {id: 0})-[r:LINK]->(l) RETURN r.k AS k, r.w AS w, r.tag AS tag, l.id AS leaf ORDER BY k",
        "MATCH (l:Leaf)<-[r:LINK]-(:Hub) RETURN r.k AS k, r.w AS w, r.tag AS tag, l.id AS leaf ORDER BY k",
    ];

    fn read_all(db: &mut Database) -> Vec<String> {
        READS
            .iter()
            .flat_map(|query| {
                db.query(query)
                    .unwrap()
                    .rows
                    .iter()
                    .map(|row| format!("{row:?}"))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Bytes of the newest checkpointed adjacency artifact.
    fn latest_adjacency_bytes(path: &std::path::Path) -> u64 {
        let mut latest = None;
        for branch in std::fs::read_dir(path.join("branches")).unwrap() {
            let data = branch.unwrap().path().join("data");
            let Ok(entries) = std::fs::read_dir(&data) else {
                continue;
            };
            for entry in entries {
                let entry = entry.unwrap();
                let name = entry.file_name().into_string().unwrap();
                let Some(generation) = name
                    .strip_prefix("adjacency.")
                    .and_then(|rest| rest.strip_suffix(".hawdb"))
                    .and_then(|generation| generation.parse::<u64>().ok())
                else {
                    continue;
                };
                let bytes = entry.metadata().unwrap().len();
                if latest.is_none_or(|(newest, _)| generation > newest) {
                    latest = Some((generation, bytes));
                }
            }
        }
        latest.expect("a checkpointed adjacency artifact").1
    }

    struct Build {
        before_upgrade_checkpoint: Vec<String>,
        after_reopen: Vec<String>,
        first_adjacency_bytes: u64,
        second_adjacency_bytes: u64,
    }

    fn build(path: &std::path::Path, legacy_first_generation: bool) -> Build {
        let mut db = Database::open(path).unwrap();
        let automatic_suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
        db.query("CREATE (:Hub {id: 0})").unwrap();
        for k in 0..40 {
            let parameters = BTreeMap::from([("k".into(), Value::Int(k))]);
            db.query_with_params("CREATE (:Leaf {id: $k})", &parameters)
                .unwrap();
            db.query_with_params(
                "MATCH (h:Hub {id: 0}), (l:Leaf {id: $k}) CREATE (h)-[:LINK {k: $k, w: $k, tag: 'old'}]->(l)",
                &parameters,
            )
            .unwrap();
        }
        // Only this handle's first checkpoint writes the legacy shape.
        let set_legacy = |db: &Database, enabled: bool| {
            db.runtime
                .get()
                .unwrap()
                .store
                .set_legacy_inline_adjacency_payloads(enabled);
        };
        set_legacy(&db, legacy_first_generation);
        let first = db.checkpoint();
        set_legacy(&db, false);
        first.unwrap();
        drop(automatic_suspension);
        drop(db);
        let first_adjacency_bytes = latest_adjacency_bytes(path);

        let mut db = Database::open(path).unwrap();
        let automatic_suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
        for k in 40..60 {
            let parameters = BTreeMap::from([("k".into(), Value::Int(k))]);
            db.query_with_params("CREATE (:Leaf {id: $k})", &parameters)
                .unwrap();
            db.query_with_params(
                "MATCH (h:Hub {id: 0}), (l:Leaf {id: $k}) CREATE (h)-[:LINK {k: $k, w: $k, tag: 'new'}]->(l)",
                &parameters,
            )
            .unwrap();
        }
        for k in (0..60).filter(|k| k % 3 == 0) {
            db.query_with_params(
                "MATCH (:Hub)-[r:LINK {k: $k}]->() SET r.w = $w, r.tag = 'updated'",
                &BTreeMap::from([
                    ("k".into(), Value::Int(k)),
                    ("w".into(), Value::Int(k * 100)),
                ]),
            )
            .unwrap();
        }
        for k in (0..60).filter(|k| k % 7 == 1) {
            db.query_with_params(
                "MATCH (:Hub)-[r:LINK {k: $k}]->() DELETE r",
                &BTreeMap::from([("k".into(), Value::Int(k))]),
            )
            .unwrap();
        }
        // Before the upgrade checkpoint, reads merge the legacy generation with
        // the uncheckpointed changes.
        let before_upgrade_checkpoint = read_all(&mut db);
        db.checkpoint().unwrap();
        drop(automatic_suspension);
        drop(db);
        let second_adjacency_bytes = latest_adjacency_bytes(path);

        let mut db = Database::open(path).unwrap();
        Build {
            before_upgrade_checkpoint,
            after_reopen: read_all(&mut db),
            first_adjacency_bytes,
            second_adjacency_bytes,
        }
    }

    let legacy = build(&unique_test_dir("legacy_inline_adjacency_upgrade"), true);
    let control = build(&unique_test_dir("legacy_inline_adjacency_control"), false);
    // The legacy generation really carries inline payloads; the upgrade
    // checkpoint rewrites the whole adjacency generation from canonical
    // relationships, so it ends up the same size as the control's.
    assert!(
        legacy.first_adjacency_bytes > control.first_adjacency_bytes,
        "legacy {} control {}",
        legacy.first_adjacency_bytes,
        control.first_adjacency_bytes
    );
    assert_eq!(
        legacy.second_adjacency_bytes,
        control.second_adjacency_bytes
    );
    // 60 edges minus the k % 7 == 1 deletions, read in both directions.
    assert_eq!(
        legacy.after_reopen.len(),
        2 * (60 - (0..60).filter(|k| k % 7 == 1).count())
    );
    assert_eq!(
        legacy.before_upgrade_checkpoint,
        control.before_upgrade_checkpoint
    );
    assert_eq!(legacy.after_reopen, control.after_reopen);
    assert_eq!(legacy.before_upgrade_checkpoint, legacy.after_reopen);
    assert!(legacy
        .after_reopen
        .iter()
        .any(|row| row.contains("updated")));
}

/// #2161: relationship MERGE over checkpointed reference entries matches by
/// key first and resolves the record only for edges to the same target. With
/// parallel edges between one pair it resolves them and must find exactly the
/// one whose properties match, without creating another.
#[test]
fn merge_resolves_parallel_reference_edges_and_matches_the_right_one() {
    let path = unique_test_dir("merge_parallel_reference_edges");
    let config = || DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    };
    {
        let mut db = Database::open_with_config(&path, config()).unwrap();
        db.query("CREATE (:Hub {id: 0})").unwrap();
        db.query("CREATE (:Target {id: 1})").unwrap();
        db.query("CREATE (:Target {id: 2})").unwrap();
        for k in 0..50 {
            db.query_with_params(
                "MATCH (h:Hub {id: 0}), (t:Target {id: 1}) CREATE (h)-[:PAR {k: $k}]->(t)",
                &BTreeMap::from([("k".into(), Value::Int(k))]),
            )
            .unwrap();
        }
        db.checkpoint().unwrap();
    }
    let mut db = Database::open_with_config(&path, config()).unwrap();
    let id_of = |db: &mut Database, k: i64| {
        db.query_with_params(
            "MATCH (:Hub)-[r:PAR {k: $k}]->(:Target {id: 1}) RETURN id(r) AS id",
            &BTreeMap::from([("k".into(), Value::Int(k))]),
        )
        .unwrap()
        .rows
        .iter()
        .map(|row| row["id"].clone())
        .collect::<Vec<_>>()
    };
    let count = |db: &mut Database| {
        db.query("MATCH (:Hub)-[r:PAR]->() RETURN count(r) AS n")
            .unwrap()
            .rows[0]["n"]
            .clone()
    };
    let expected = id_of(&mut db, 37);
    assert_eq!(expected.len(), 1);
    let resolves = |db: &Database| {
        db.storage_residency_report()
            .unwrap()
            .graph_index_reads
            .adjacency_canonical_resolves
    };

    // A parallel edge with matching properties is found, not duplicated.
    let before = resolves(&db);
    let merged = db
        .query("MATCH (h:Hub {id: 0}), (t:Target {id: 1}) MERGE (h)-[r:PAR {k: 37}]->(t) RETURN id(r) AS id")
        .unwrap()
        .rows
        .iter()
        .map(|row| row["id"].clone())
        .collect::<Vec<_>>();
    assert_eq!(merged, expected);
    assert_eq!(count(&mut db), Value::Int(50));
    assert!(resolves(&db) > before, "the parallel edges were resolved");

    // The same pattern towards another target resolves nothing and creates.
    let before = resolves(&db);
    db.query("MATCH (h:Hub {id: 0}), (t:Target {id: 2}) MERGE (h)-[:PAR {k: 37}]->(t)")
        .unwrap();
    assert_eq!(
        resolves(&db),
        before,
        "no edge to target 2 needs its record"
    );
    assert_eq!(count(&mut db), Value::Int(51));

    // No parallel edge matches: every one is resolved, then one is created.
    db.query("MATCH (h:Hub {id: 0}), (t:Target {id: 1}) MERGE (h)-[:PAR {k: 999}]->(t)")
        .unwrap();
    assert_eq!(count(&mut db), Value::Int(52));
    assert_eq!(id_of(&mut db, 37), expected);
    drop(db);
    let mut db = Database::open_with_config(&path, config()).unwrap();
    assert_eq!(count(&mut db), Value::Int(52));
    assert_eq!(id_of(&mut db, 37), expected);
}
