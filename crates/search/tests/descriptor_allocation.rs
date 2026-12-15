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

//! Isolate allocator instrumentation from the library and its other tests.

#[path = "support/allocation.rs"]
mod allocation;
use allocation::measure;

use hawdb_search::{SearchDocument, SearchOutOfCoreGenerationWriter, SearchOutOfCoreReader};
use std::collections::BTreeMap;
#[path = "support/directory.rs"]
mod directory;
use directory::TestDirectory;

fn round_trip(bytes: usize, report: bool) -> usize {
    let root = TestDirectory::new("hawdb-descriptor-allocation");
    let mut value = " ".repeat(bytes);
    value.replace_range(..1, "x");
    value.replace_range(bytes - 1.., "y");
    let source = SearchDocument {
        id: "large-document".into(),
        title: "descriptor encoding sentinel".into(),
        content: String::new(),
        embedding: None,
        metadata: BTreeMap::from([("note".into(), value)]),
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root.0, Default::default()).unwrap();
    writer.push(source.clone()).unwrap();
    // This window includes spool decode, analysis, segment encoding and
    // publication. Caller-owned input and subsequent hydration are excluded.
    let (result, total) = measure(|| writer.finish());
    let result = result.unwrap();
    assert_eq!(result.document_count, 1);
    // The value exceeds the segment value-summary bound, so the descriptor
    // omits it instead of hex-encoding it (#1746).
    assert!(
        result.descriptor_bytes < 8 * 1024,
        "{}",
        result.descriptor_bytes
    );
    let reader = SearchOutOfCoreReader::open(&root.0).unwrap();
    assert_eq!(
        reader
            .hydrate_documents(std::slice::from_ref(&source.id))
            .unwrap()
            .documents,
        vec![source]
    );
    if report {
        println!("source_bytes={bytes} requested_bytes={total}");
    }
    total
}

#[test]
fn generation_descriptor_avoids_materializing_hex_dictionary() {
    // Initialize shared analyzer state before observing allocator requests.
    let baseline_bytes = 1024;
    round_trip(baseline_bytes, false);
    let baseline = round_trip(baseline_bytes, true);
    let results = [1024 * 1024, 3 * 1024 * 1024].map(|bytes| (bytes, round_trip(bytes, true)));
    for (bytes, requested) in results {
        // Host accounting now includes fixed native Zstd workspaces. Exclude
        // the warmed small-input floor while retaining the per-byte budget for
        // source/dictionary and analyzer costs, without hex/body/footer copies.
        let growth = requested.saturating_sub(baseline);
        assert!(
            growth <= (bytes - baseline_bytes) * 12,
            "source={bytes}, requested={requested}, baseline={baseline}, growth={growth}"
        );
    }
}

fn repeated_labels(count: usize, json: bool) -> (usize, usize) {
    let root = TestDirectory::new("hawdb-descriptor-labels");
    let value = if json {
        format!("[{}\"x\"]", "\"x\",".repeat(count - 1))
    } else {
        format!("{}x", "x,".repeat(count - 1))
    };
    let bytes = value.len();
    let source = SearchDocument {
        id: "repeated-labels".into(),
        title: String::new(),
        content: String::new(),
        embedding: None,
        metadata: BTreeMap::from([("labels".into(), value)]),
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root.0, Default::default()).unwrap();
    writer.push(source.clone()).unwrap();
    let (result, requested) = measure(|| writer.finish());
    let result = result.unwrap();
    assert_eq!(result.document_count, 1);
    assert!(result.descriptor_bytes < 2048);
    let reader = SearchOutOfCoreReader::open(&root.0).unwrap();
    assert_eq!(
        reader
            .hydrate_documents(std::slice::from_ref(&source.id))
            .unwrap()
            .documents,
        vec![source]
    );
    println!("label_count={count} json={json} source_bytes={bytes} requested_bytes={requested}");
    (bytes, requested)
}

#[test]
fn generation_descriptor_does_not_collect_repeated_labels() {
    round_trip(1024, false);
    // CompactDeduplicated scales both content and metadata FrameEncoder Zstd
    // workspaces with small block sizes below ~1 MiB; comparing 128K vs 512K
    // labels keeps total allocations strictly within the 8x growth bound
    // while still catching any per-label collection.
    let results = [false, true].map(|json| {
        let [small, large] = [128 * 1024, 512 * 1024].map(|count| repeated_labels(count, json));
        (json, small, large)
    });
    for (json, small, large) in results {
        // Exclude the fixed generation/analyzer floor. Growing the input must
        // not also grow a label array and per-occurrence owned strings.
        let growth = large.1.saturating_sub(small.1);
        assert!(
            growth <= (large.0 - small.0) * 8,
            "json={json}, small={small:?}, large={large:?}, growth={growth}"
        );
    }
}

#[test]
fn concurrent_projection_fixtures_keep_independent_directories() {
    let publish = std::sync::Barrier::new(2);
    let mut roots = std::thread::scope(|scope| {
        let tasks: Vec<_> = (0..2)
            .map(|index| {
                let publish = &publish;
                scope.spawn(move || {
                    let root = TestDirectory::new("hawdb-descriptor-concurrent");
                    let mut writer =
                        SearchOutOfCoreGenerationWriter::create(&root.0, Default::default())
                            .unwrap();
                    writer
                        .push(SearchDocument {
                            id: format!("document-{index}"),
                            title: String::new(),
                            content: String::new(),
                            embedding: None,
                            metadata: BTreeMap::new(),
                        })
                        .unwrap();
                    publish.wait();
                    assert_eq!(writer.finish().unwrap().document_count, 1);
                    root
                })
            })
            .collect();
        tasks
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_ne!(roots[0].0, roots[1].0);
    let removed = roots.remove(0);
    let removed_path = removed.0.clone();
    drop(removed);
    assert!(!removed_path.exists());
    let reader = SearchOutOfCoreReader::open(&roots[0].0).unwrap();
    let documents = reader
        .hydrate_documents(&["document-1".to_string()])
        .unwrap()
        .documents;
    assert_eq!(documents.len(), 1);
    assert_eq!(documents[0].id, "document-1");
}
