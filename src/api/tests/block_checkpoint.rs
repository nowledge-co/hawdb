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
use crate::{BranchCreateRequest, BranchSelector, DatabaseConfig};
use hawdb_storage::config::{CheckpointBlockMode, StorageResidencyMode};

fn block_config() -> DatabaseConfig {
    let mut config = DatabaseConfig {
        checkpoint_block_mode: CheckpointBlockMode::Block,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        max_read_result_payload_bytes: Some(128 * 1024 * 1024),
        ..DatabaseConfig::default()
    };
    config.execution_memory.batch_payload_bytes =
        std::num::NonZeroUsize::new(64 * 1024 * 1024).unwrap();
    config
}

fn assert_block_generation(database: &Database) {
    let runtime = database.runtime.peek().unwrap();
    let head = runtime.store.admitted_branch_head().unwrap();
    let objects = hawdb_storage::immutable_object::ImmutableObjectStore::open(
        database
            .project_root_path
            .as_ref()
            .unwrap()
            .join("branches/objects"),
    )
    .unwrap();
    let root =
        hawdb_storage::sealed_root::SealedRoot::decode(&objects.read(head.sealed_root).unwrap())
            .unwrap();
    let manifest = hawdb_storage::durable_manifest::DurableManifest::load(
        &objects.object_path(root.durable_manifest),
    )
    .unwrap();
    assert!(
        manifest.checkpoint_block_manifest_reference().is_some(),
        "checkpoint did not select block mode"
    );
}

#[test]
fn block_checkpoint_branch_reopens_with_its_own_generation() {
    let path = super::unique_test_dir("block_checkpoint_branch");
    let mut database = Database::open_with_config(&path, block_config()).unwrap();
    database
        .query("CREATE (:Document {id: 'root', body: 'main'})")
        .unwrap();
    database.checkpoint().unwrap();
    assert_block_generation(&database);
    let main = database
        .describe_branch(BranchSelector::Name("main".into()))
        .unwrap();
    let current = database.current_branch().unwrap().unwrap();
    let child = database
        .create_branch(BranchCreateRequest {
            name: Some("child".into()),
            parent: BranchSelector::Id(main.id),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: "block-child".into(),
        })
        .unwrap();
    database.use_branch(BranchSelector::Id(child.id)).unwrap();
    database
        .query("CREATE (:Document {id: 'child', body: 'branch'})")
        .unwrap();
    database.checkpoint().unwrap();
    assert_block_generation(&database);
    let rows = database
        .query("MATCH (d:Document) RETURN d.id AS id ORDER BY id")
        .unwrap();
    assert_eq!(rows.rows.len(), 2, "{rows:?}");
    drop(database);

    let mut reopened = Database::open_with_config(&path, block_config()).unwrap();
    reopened.use_branch(BranchSelector::Id(child.id)).unwrap();
    let rows = reopened
        .query("MATCH (d:Document) RETURN d.id AS id ORDER BY id")
        .unwrap();
    assert_eq!(rows.rows.len(), 2, "{rows:?}");
    reopened.checkpoint().unwrap();
    assert_block_generation(&reopened);
    drop(reopened);

    let mut reopened = Database::open(&path).unwrap();
    reopened.use_branch(BranchSelector::Id(child.id)).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (d:Document) RETURN d.id AS id ORDER BY id")
            .unwrap()
            .rows
            .len(),
        2
    );
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn block_checkpoint_pruning_keeps_first_record_after_each_boundary() {
    let path = super::unique_test_dir("block_checkpoint_boundary");
    let mut database = Database::open_with_config(&path, block_config()).unwrap();
    for index in 0..1_024 {
        database
            .query(&format!("CREATE (:Document {{id: {index}, body: 'x'}})"))
            .unwrap();
    }
    database
        .query("CREATE (:BucketBoundary {id: 1024, bucket_marker: 'bucket'})")
        .unwrap();
    // A >2 MiB record forces a size-boundary flush before the next record.
    let large = "y".repeat(2 * 1024 * 1024 + 1);
    database
        .query_with_params(
            "CREATE (:Document {id: 2000, body: $body})",
            &std::collections::BTreeMap::from([("body".to_string(), Value::String(large))]),
        )
        .unwrap();
    database
        .query("CREATE (:SizeBoundary {id: 2001, size_marker: 'size'})")
        .unwrap();
    database.checkpoint().unwrap();
    assert_block_generation(&database);
    assert_eq!(
        database
            .query("MATCH (n:BucketBoundary) RETURN n.bucket_marker AS marker")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(
        database
            .query("MATCH (n:SizeBoundary) WHERE n.size_marker = 'size' RETURN n.id")
            .unwrap()
            .rows
            .len(),
        1
    );
    drop(database);

    let mut reopened = Database::open_with_config(&path, block_config()).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:BucketBoundary) RETURN n.bucket_marker AS marker")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(
        reopened
            .query("MATCH (n:BucketBoundary) WHERE n.bucket_marker = 'bucket' RETURN n.id")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(
        reopened
            .query("MATCH (n:SizeBoundary) WHERE n.size_marker = 'size' RETURN n.id")
            .unwrap()
            .rows
            .len(),
        1
    );
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn block_mode_falls_back_for_records_that_need_property_spill() {
    let path = super::unique_test_dir("block_checkpoint_spill_fallback");
    let mut database = Database::open_with_config(&path, block_config()).unwrap();
    let large = "z".repeat(9 * 1024 * 1024);
    database
        .query_with_params(
            "CREATE (:Huge {body: $body})",
            &std::collections::BTreeMap::from([("body".to_string(), Value::String(large.clone()))]),
        )
        .unwrap();
    database
        .query_with_params(
            "MATCH (n:Huge) SET n.second = $body",
            &std::collections::BTreeMap::from([("body".to_string(), Value::String(large.clone()))]),
        )
        .unwrap();
    database.query("CREATE (:HugeTarget {id: 2})").unwrap();
    database
        .query("MATCH (a:Huge), (b:HugeTarget) CREATE (a)-[:HUGE {first: 'x'}]->(b)")
        .unwrap();
    database
        .query_with_params(
            "MATCH ()-[r:HUGE]->() SET r.second = $body",
            &std::collections::BTreeMap::from([("body".to_string(), Value::String(large.clone()))]),
        )
        .unwrap();
    database.checkpoint().unwrap();
    assert_eq!(
        database
            .query("MATCH (n:Huge) RETURN size(n.body) AS body, size(n.second) AS second")
            .unwrap()
            .rows[0]
            .values()
            .map(|value| value.to_string())
            .collect::<Vec<_>>(),
        vec![(9 * 1024 * 1024).to_string(), (9 * 1024 * 1024).to_string()]
    );
    drop(database);

    let mut reopened = Database::open_with_config(&path, block_config()).unwrap();
    assert_eq!(
        reopened
            .query("MATCH ()-[r:HUGE]->() RETURN size(r.second) AS second")
            .unwrap()
            .rows
            .len(),
        1
    );
    reopened.query("CREATE (:HugeTarget {id: 3})").unwrap();
    reopened.checkpoint().unwrap();
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn block_checkpoint_candidate_publishes_a_valid_sealed_root() {
    let path = super::unique_test_dir("block_checkpoint_candidate");
    let mut database = Database::open_with_config(&path, block_config()).unwrap();
    database
        .query("CREATE (:Document {id: 'candidate'})")
        .unwrap();
    let (source, catalog) = {
        let runtime = database.runtime.peek().unwrap();
        (runtime.store.checkpoint_source(), runtime.catalog.clone())
    };
    let mut candidate = source
        .prepare_checkpoint_candidate(&catalog)
        .unwrap()
        .unwrap();
    {
        let mut runtime = database.runtime.get_mut().unwrap();
        candidate.catch_up(&runtime.store).unwrap();
        runtime.catalog = runtime
            .store
            .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
            .unwrap();
    }
    assert_block_generation(&database);
    drop(candidate);
    drop(source);
    drop(database);
    let mut reopened = Database::open_with_config(&path, block_config()).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Document) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        1
    );
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn block_mode_falls_back_for_large_relationships_with_only_small_nodes() {
    let path = super::unique_test_dir("block_checkpoint_relationship_spill");
    let mut database = Database::open_with_config(&path, block_config()).unwrap();
    database
        .query("CREATE (:Small)-[:BIG {first: 'x'}]->(:Small)")
        .unwrap();
    let params = std::collections::BTreeMap::from([(
        "body".to_string(),
        Value::String("z".repeat(9 * 1024 * 1024)),
    )]);
    // Each acknowledged write fits the WAL record limit; their combined
    // relationship record requires the monolithic property-spill path.
    database
        .query_with_params("MATCH ()-[r:BIG]->() SET r.first = $body", &params)
        .unwrap();
    database
        .query_with_params("MATCH ()-[r:BIG]->() SET r.second = $body", &params)
        .unwrap();
    database.checkpoint().unwrap();
    drop(database);
    for round in 0..2 {
        let mut reopened = Database::open_with_config(&path, block_config()).unwrap();
        let rows = reopened
            .query("MATCH ()-[r:BIG]->() RETURN size(r.first) AS first, size(r.second) AS second")
            .unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(
            rows.rows[0]
                .values()
                .map(|value| value.to_string())
                .collect::<Vec<_>>(),
            vec![(9 * 1024 * 1024).to_string(); 2]
        );
        if round == 0 {
            reopened.query("CREATE (:Small)").unwrap();
            reopened.checkpoint().unwrap();
        }
    }
    std::fs::remove_dir_all(path).unwrap();
}
