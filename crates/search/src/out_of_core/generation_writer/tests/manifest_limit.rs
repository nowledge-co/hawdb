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

//! The active manifest limit is the same on publication and read (#2117).

use super::*;
use crate::out_of_core::manifest_limit::test_override::override_out_of_core_manifest_limit_for_tests;
use crate::SearchOutOfCoreReader;
use hawdb_core::SearchProjectionRebuildReason;
use std::sync::Arc;

fn append(reader: &SearchOutOfCoreReader, id: &str) -> Result<()> {
    SearchOutOfCoreGenerationWriter::prepare_delta(
        reader,
        SearchProjectionDelta {
            upserts: vec![SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: id.to_string(),
                title: format!("Appended {id}"),
                body: "manifest limit segment".to_string(),
                embedding: Some(vec![1.0, 0.25]),
                source_id: None,
                metadata: BTreeMap::new(),
            }],
            deletes: Vec::new(),
            max_operations: None,
            source_graph_commit_epoch: None,
        },
        SearchOutOfCoreGenerationBuildOptions::default(),
    )?
    .finish()
    .map(|_| ())
}

fn projection(name: &str) -> PathBuf {
    let root = test_dir(name);
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &root,
        SearchOutOfCoreGenerationBuildOptions::default(),
    )
    .unwrap();
    writer.push(document(0)).unwrap();
    writer.push(document(1)).unwrap();
    writer.finish().unwrap();
    root
}

fn manifest_len(root: &Path) -> u64 {
    fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE))
        .unwrap()
        .len() as u64
}

fn assert_manifest_limit(error: &HawDBError, limit: u64, root: &Path) {
    match error {
        HawDBError::SearchProjectionRebuildRequired {
            reason:
                SearchProjectionRebuildReason::ManifestLimitExceeded {
                    manifest_bytes,
                    limit_bytes,
                },
            projection,
            message,
        } => {
            assert_eq!(*limit_bytes, limit, "{error}");
            assert!(*manifest_bytes > limit, "{error}");
            assert!(message.contains("rebuild the search projection"), "{error}");
            if let Some(projection) = projection {
                assert_eq!(
                    fs::canonicalize(projection).unwrap(),
                    fs::canonicalize(root).unwrap()
                );
            }
        }
        other => panic!("expected search_projection_rebuild_required, got {other:?}"),
    }
    assert_eq!(error.code(), "search_projection_rebuild_required");
    assert!(!error.is_retryable());
}

/// A publication whose manifest would exceed the read limit is refused with
/// the typed error before anything is published; the active generation stays
/// selected and readable.
#[test]
fn over_limit_publication_is_refused_and_keeps_the_generation_readable() {
    let root = projection("manifest_limit_publication");
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    append(&reader, "first").unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    // One more segment adds kilobytes; the current head still fits.
    let limit = before.len() as u64 + 16;
    let _limit = override_out_of_core_manifest_limit_for_tests(&root, limit).unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let generation = reader.generation();

    let error = append(&reader, "second").unwrap_err();

    assert_manifest_limit(&error, limit, &root);
    assert!(
        error.to_string().contains("nothing was published"),
        "{error}"
    );
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    let reopened = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reopened.generation(), generation);
    assert!(reopened
        .hydrate_documents(&["memory:first".to_string()])
        .is_ok());
    assert!(reopened
        .hydrate_documents(&["memory:second".to_string()])
        .is_err());
    assert_eq!(stage_directories(&root), 0);
    drop(_limit);
    fs::remove_dir_all(root).unwrap();
}

/// A manifest already over the limit (as releases before #2117 could write
/// it) is the typed error, not `Storage`, on open, on refresh and at the
/// start of the next publication. A refresh keeps the previous reader.
#[test]
fn over_limit_manifest_read_is_typed_on_open_refresh_and_publication() {
    let root = projection("manifest_limit_read");
    let limit = manifest_len(&root);
    let mut reader = Arc::new(SearchOutOfCoreReader::open(&root).unwrap());
    let generation = reader.generation();
    append(&reader, "grows").unwrap();
    assert!(manifest_len(&root) > limit);
    let _limit = override_out_of_core_manifest_limit_for_tests(&root, limit).unwrap();

    assert_manifest_limit(
        &SearchOutOfCoreReader::open(&root).unwrap_err(),
        limit,
        &root,
    );
    assert_manifest_limit(
        &SearchOutOfCoreReader::refresh_shared(&mut reader).unwrap_err(),
        limit,
        &root,
    );
    assert_eq!(reader.generation(), generation);
    assert!(reader
        .hydrate_documents(&["memory:000000".to_string()])
        .is_ok());
    assert_manifest_limit(&append(&reader, "next").unwrap_err(), limit, &root);
    drop(_limit);
    assert!(SearchOutOfCoreReader::open(&root).is_ok());
    fs::remove_dir_all(root).unwrap();
}
