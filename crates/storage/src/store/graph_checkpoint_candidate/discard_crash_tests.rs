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

//! Discarding a prepared candidate is crash safe (#2081): its generation is
//! never referenced by the published manifest, so a crash before or after
//! the removal leaves a store that reopens, and the leftover generation is
//! replaced by the next checkpoint.

use super::*;

struct Root(PathBuf);

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn add(store: &mut GraphStore, catalog: &mut Catalog, id: i64) {
    store
        .create_node(
            catalog,
            "Memory",
            BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("body".into(), Value::String("d".repeat(1024))),
            ]),
        )
        .unwrap();
}

fn seeded() -> (Root, Catalog, GraphStore) {
    let root = Root(std::env::temp_dir().join(format!(
        "hawdb-2081-discard-crash-{}",
        hawdb_core::generate_uuidv7().unwrap()
    )));
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&root.0, &mut catalog).unwrap();
    for id in 0..64 {
        add(&mut store, &mut catalog, id);
    }
    (root, catalog, store)
}

fn assert_nodes(store: &GraphStore, count: i64) {
    assert_eq!(store.node_count_for_label(None), count as usize);
    for id in 0..count {
        let node = store.node_owned(crate::NodeId(id as u64)).unwrap().unwrap();
        assert_eq!(node.properties["id"], Value::Int(id));
        assert_eq!(node.properties["body"], Value::String("d".repeat(1024)));
    }
}

/// Checkpoint generation files newer than the published checkpoint.
fn unpublished_checkpoints(root: &Path, published: u64) -> Vec<String> {
    fs::read_dir(root)
        .unwrap()
        .filter_map(|entry| entry.unwrap().file_name().into_string().ok())
        .filter(|name| {
            name.strip_prefix("checkpoint.")
                .and_then(|rest| rest.strip_suffix(".hawdb"))
                .and_then(|generation| generation.parse::<u64>().ok())
                .is_some_and(|generation| generation > published)
        })
        .collect()
}

fn published_generation(store: &GraphStore) -> u64 {
    let durable = store.durable.as_ref().unwrap();
    DurableManifest::load(&durable.root_path.join("manifest.hawdb"))
        .unwrap()
        .checkpoint_generation
        .unwrap_or(0)
}

fn prepare(store: &GraphStore, catalog: &Catalog) -> (CheckpointCandidate, PathBuf) {
    let candidate = store
        .checkpoint_source()
        .prepare_checkpoint_candidate(catalog)
        .unwrap()
        .unwrap();
    let generation = candidate.prepared.as_ref().unwrap().generation;
    let path = store
        .durable
        .as_ref()
        .unwrap()
        .root_path
        .join(checkpoint_generation_file(generation));
    assert!(
        path.exists(),
        "prepared generation {generation} has no file"
    );
    (candidate, path)
}

fn reopen_and_checkpoint(root: &Path, mut catalog: Catalog) {
    let mut store = GraphStore::open(root, &mut catalog).unwrap();
    assert_nodes(&store, 64);
    add(&mut store, &mut catalog, 64);
    store.checkpoint(&catalog).unwrap();
    let published = published_generation(&store);
    assert!(unpublished_checkpoints(root, published).is_empty());
    drop(store);
    let store = GraphStore::open(root, &mut catalog).unwrap();
    assert_nodes(&store, 65);
}

#[test]
fn crash_before_prepared_discard_reopens_and_next_checkpoint_replaces_the_orphan() {
    let (root, catalog, store) = seeded();
    let published = published_generation(&store);
    let (mut candidate, path) = prepare(&store, &catalog);
    // Crash point: the process stops before the candidate's files are
    // removed. Retaining artifacts skips exactly that removal on drop.
    candidate.retain_artifacts = true;
    drop(candidate);
    drop(store);
    assert!(path.exists());
    assert_eq!(unpublished_checkpoints(&root.0, published).len(), 1);
    reopen_and_checkpoint(&root.0, catalog);
}

#[test]
fn crash_after_prepared_discard_reopens_and_checkpoints() {
    let (root, catalog, store) = seeded();
    let published = published_generation(&store);
    let (candidate, path) = prepare(&store, &catalog);
    drop(candidate);
    assert!(!path.exists());
    assert!(unpublished_checkpoints(&root.0, published).is_empty());
    drop(store);
    reopen_and_checkpoint(&root.0, catalog);
}

#[test]
fn discard_refuses_a_published_generation() {
    let (root, catalog, mut store) = seeded();
    store.checkpoint(&catalog).unwrap();
    let published = published_generation(&store);
    let durable = store.durable.as_ref().unwrap();
    let path = durable
        .root_path
        .join(checkpoint_generation_file(published));
    assert!(path.exists());
    assert!(durable
        .discard_prepared_checkpoint(published, &root.0.join("absent-staging"))
        .is_err());
    assert!(path.exists());
    drop(store);
    let mut catalog = catalog;
    let store = GraphStore::open(&root.0, &mut catalog).unwrap();
    assert_nodes(&store, 64);
}
