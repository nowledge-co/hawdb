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
    DatabaseConfig {
        checkpoint_block_mode: CheckpointBlockMode::Block,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    }
}

#[test]
fn block_checkpoint_branch_reopens_with_its_own_generation() {
    let path = super::unique_test_dir("block_checkpoint_branch");
    let mut database = Database::open_with_config(&path, block_config()).unwrap();
    database
        .query("CREATE (:Document {id: 'root', body: 'main'})")
        .unwrap();
    database.checkpoint().unwrap();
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
