// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! #1763: a selector that requires a newer reader is refused with a typed
//! error before field decode; base selectors keep their pre-#1763 bytes.

use super::super::{
    SearchOutOfCoreManifestBody, SearchOutOfCoreReader, MAX_OUT_OF_CORE_MANIFEST_BYTES,
    OUT_OF_CORE_MANIFEST_FILE,
};
use super::*;
use crate::{
    SearchIndex, SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
    SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        // These cases pin selector versions 1 and 2, which describe content
        // artifacts written before #1917; `content_blocks::tests` covers the
        // version-3 selector of block-framed artifacts.
        crate::out_of_core::content_blocks::tests::WRITE_STREAM1.set(true);
        Self(
            std::env::var_os("TEST_TMPDIR")
                .map_or_else(std::env::temp_dir, PathBuf::from)
                .join(format!(
                    "hawdb-manifest-version-{name}-{}",
                    hawdb_core::generate_uuidv7().unwrap()
                )),
        )
    }

    fn search(&self) -> PathBuf {
        self.0.join("search")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn row(id: &str, body: &str) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: id.into(),
        title: format!("title {id}"),
        body: body.into(),
        embedding: Some(vec![1.0, 0.5]),
        source_id: None,
        metadata: BTreeMap::new(),
    }
}

fn delta(epoch: u64, upserts: Vec<SearchProjectionRow>) -> SearchProjectionDelta {
    SearchProjectionDelta {
        upserts,
        deletes: Vec::new(),
        max_operations: None,
        source_graph_commit_epoch: Some(epoch),
    }
}

fn resident(path: &Path) {
    let mut index = SearchIndex::open(path).unwrap();
    index
        .apply_projection_delta(delta(3, vec![row("a", "version alpha")]))
        .unwrap();
    index.checkpoint().unwrap();
}

fn out_of_core(path: &Path) {
    let options = SearchOutOfCoreGenerationBuildOptions {
        source_graph_commit_epoch: Some(4),
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(path, options)
        .unwrap()
        .with_storage_format(crate::out_of_core::SearchOutOfCoreStorageFormat::Compatible);
    for id in ["a", "b"] {
        writer
            .push(row(id, "version base").into_document())
            .unwrap();
    }
    writer.finish().unwrap();
}

fn selector(root: &Path) -> Vec<u8> {
    std::fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap()
}

/// What a reader of selector version `supported` makes of `bytes`.
fn read_as(bytes: &[u8], supported: u16) -> Result<SearchOutOfCoreManifestBody> {
    SearchOutOfCoreManifestBody::decode_for_reader_version(bytes, None, supported)
}

/// A selector body predating #1763 carries neither version field, and a
/// release predating the version fields could decode it.
fn assert_base_selector(bytes: &[u8]) {
    let text = std::str::from_utf8(bytes).unwrap();
    for field in [
        "format_version",
        "min_reader_version",
        "content_source_graph_commit_epoch",
    ] {
        assert!(!text.contains(field), "{field} in {text}");
    }
    let manifest = read_as(bytes, BASE_VERSION).unwrap();
    assert_eq!(manifest.format_version, BASE_VERSION);
    assert_eq!(manifest.min_reader_version, BASE_VERSION);
}

/// Rewrite the selector body as a future writer would, with a valid
/// checksum: `edit` gets the body as JSON.
fn future_selector(
    bytes: &[u8],
    edit: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>),
) -> Vec<u8> {
    let mut envelope: serde_json::Value = serde_json::from_slice(bytes).unwrap();
    edit(envelope["body"].as_object_mut().unwrap());
    let body = serde_json::to_vec(&envelope["body"]).unwrap();
    let mut out = BODY_PREFIX.to_vec();
    out.extend_from_slice(&body);
    out.extend_from_slice(CHECKSUM_MARKER);
    out.extend_from_slice(checksum_bytes(&body).to_string().as_bytes());
    out.push(b'}');
    out
}

/// The first selector version this reader does not support.
const FUTURE_VERSION: u16 = READER_VERSION + 1;

fn future_version(body: &mut serde_json::Map<String, serde_json::Value>) {
    body.insert("format_version".into(), FUTURE_VERSION.into());
    body.insert("min_reader_version".into(), FUTURE_VERSION.into());
    body.insert("field_from_the_future".into(), true.into());
}

fn assert_refused(error: HawDBError, found: u16, supported: u16) {
    assert!(!matches!(error, HawDBError::Storage(_)), "{error:?}");
    // Hosts tell this refusal apart by the exported format constant.
    let HawDBError::UnsupportedStorageFormat(refusal) = &error else {
        panic!("{error:?}");
    };
    assert_eq!(
        refusal.format(),
        hawdb_core::SEARCH_PROJECTION_MANIFEST_FORMAT
    );
    assert_eq!(refusal.format(), "search projection manifest");
    assert_eq!(
        error,
        HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
            format: SEARCH_PROJECTION_MANIFEST_FORMAT,
            found,
            supported,
        })
    );
}

#[test]
fn newer_selector_is_refused_with_a_typed_error_before_field_decode() {
    let root = Dir::new("newer");
    let path = root.search();
    resident(&path);
    let future = future_selector(&selector(&path), future_version);
    std::fs::write(path.join(OUT_OF_CORE_MANIFEST_FILE), &future).unwrap();

    // The unknown field would fail the strict decode as `Storage`; the
    // version gate refuses first, on every open path.
    assert_refused(
        read_as(&future, READER_VERSION).unwrap_err(),
        FUTURE_VERSION,
        READER_VERSION,
    );
    assert_refused(
        SearchOutOfCoreReader::open(&path).err().unwrap(),
        FUTURE_VERSION,
        READER_VERSION,
    );
    assert_refused(
        SearchIndex::open(&path).err().unwrap(),
        FUTURE_VERSION,
        READER_VERSION,
    );
    assert_eq!(
        SearchIndex::open(&path).err().unwrap().to_string(),
        format!("unsupported search projection manifest version {FUTURE_VERSION}; this reader supports version {READER_VERSION}")
    );
    // A version that does not fit the error's field saturates.
    let huge = future_selector(&selector(&path), |body| {
        body.insert("min_reader_version".into(), 70_000.into());
    });
    assert_refused(
        read_as(&huge, READER_VERSION).unwrap_err(),
        u16::MAX,
        READER_VERSION,
    );
}

#[test]
fn damaged_or_inconsistent_selectors_stay_storage_failures() {
    let root = Dir::new("damaged");
    let path = root.search();
    out_of_core(&path);
    let future = future_selector(&selector(&path), future_version);
    // A checksum mismatch is corruption, not a newer format.
    let mut damaged = future.clone();
    let digit = damaged.len() - 2;
    damaged[digit] = if damaged[digit] == b'0' { b'1' } else { b'0' };
    assert!(matches!(
        read_as(&damaged, READER_VERSION),
        Err(HawDBError::Storage(_))
    ));
    // So is a selector that is not a canonical envelope.
    let mut padded = future.clone();
    padded.push(b' ');
    assert!(matches!(
        read_as(&padded, READER_VERSION),
        Err(HawDBError::Storage(_))
    ));
    // An intact selector whose versions contradict each other.
    let manifest = read_as(&selector(&path), READER_VERSION).unwrap();
    for (format_version, min_reader_version) in [(1, 2), (2, 0), (2, 3)] {
        let mut body = manifest.clone();
        body.format_version = format_version;
        body.min_reader_version = min_reader_version;
        let checksum = checksum_bytes(&serde_json::to_vec(&body).unwrap());
        let bytes =
            serde_json::to_vec(&super::super::SearchOutOfCoreManifestEnvelope { body, checksum })
                .unwrap();
        // A version up to this reader's passes its gate and is still
        // inconsistent with the fields this reader knows.
        let supported = min_reader_version.max(READER_VERSION);
        let error = read_as(&bytes, supported).unwrap_err();
        assert_eq!(
            error,
            HawDBError::Storage(
                "search out-of-core manifest header or segment set is invalid".into()
            ),
            "{format_version} {min_reader_version}"
        );
    }
    // A supported version still rejects unknown fields strictly.
    let unknown = future_selector(&selector(&path), |body| {
        body.insert("field_from_the_future".into(), true.into());
    });
    assert!(matches!(
        read_as(&unknown, READER_VERSION),
        Err(HawDBError::Storage(_))
    ));
}

#[test]
fn unversioned_selectors_stay_readable_and_byte_identical() {
    let root = Dir::new("unversioned");
    let resident_path = root.0.join("resident");
    resident(&resident_path);
    assert_base_selector(&selector(&resident_path));
    SearchIndex::open(&resident_path).unwrap();

    let path = root.search();
    out_of_core(&path);
    let bytes = selector(&path);
    assert_base_selector(&bytes);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(reader.document_count(), 2);
    // Re-encoding a base selector reproduces its bytes exactly.
    let manifest = read_as(&bytes, READER_VERSION).unwrap();
    assert_eq!(manifest.encode().unwrap(), bytes);
}

#[test]
fn epoch_advanced_selector_requires_version_two_and_round_trips() {
    let root = Dir::new("advanced");
    let path = root.search();
    out_of_core(&path);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    reader.advance_source_graph_commit_epoch(9).unwrap();
    drop(reader);

    let bytes = selector(&path);
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(
        text.contains(&format!(
            "\"format_version\":{READER_VERSION},\"min_reader_version\":2"
        )),
        "{text}"
    );
    let manifest = read_as(&bytes, READER_VERSION).unwrap();
    assert_eq!(manifest.min_reader_version, CONTENT_EPOCH_VERSION);
    assert_eq!(manifest.format_version, READER_VERSION);
    assert_eq!(manifest.content_source_graph_commit_epoch, Some(4));
    assert_eq!(manifest.source_graph_commit_epoch, Some(9));
    assert_eq!(manifest.encode().unwrap(), bytes);
    assert_eq!(
        read_as(&manifest.encode().unwrap(), READER_VERSION).unwrap(),
        manifest
    );
    // A version-1 reader with the gate refuses it with the typed error
    // instead of failing on the unknown content epoch.
    assert_refused(read_as(&bytes, BASE_VERSION).unwrap_err(), 2, BASE_VERSION);
    let reopened = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(reopened.source_graph_commit_epoch(), Some(9));

    // An advance stamps the version even from a selector decoded without one,
    // and a chained advance keeps it.
    reopened.advance_source_graph_commit_epoch(11).unwrap();
    let chained = read_as(&selector(&path), READER_VERSION).unwrap();
    assert_eq!(chained.min_reader_version, CONTENT_EPOCH_VERSION);
    assert_eq!(chained.content_source_graph_commit_epoch, Some(4));
}

#[test]
fn content_publication_after_an_advance_returns_to_the_base_version() {
    let root = Dir::new("after-advance");
    // Resident: a checkpoint after an advance.
    let resident_path = root.0.join("resident");
    resident(&resident_path);
    let mut index = SearchIndex::open(&resident_path).unwrap();
    index.advance_source_graph_commit_epoch(6).unwrap();
    assert!(read_as(&selector(&resident_path), BASE_VERSION).is_err());
    index
        .apply_projection_delta(delta(8, vec![row("b", "version beta")]))
        .unwrap();
    index.checkpoint().unwrap();
    drop(index);
    assert_base_selector(&selector(&resident_path));
    assert_eq!(
        SearchIndex::open(&resident_path).unwrap().document_count(),
        2
    );

    // Out-of-core: an incremental delta after an advance.
    let path = root.search();
    out_of_core(&path);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    reader.advance_source_graph_commit_epoch(9).unwrap();
    drop(reader);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        delta(12, vec![row("c", "after advance")]),
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(reader);
    let bytes = selector(&path);
    assert_base_selector(&bytes);
    assert!(bytes.len() as u64 <= MAX_OUT_OF_CORE_MANIFEST_BYTES);
    assert_eq!(
        SearchOutOfCoreReader::open(&path).unwrap().document_count(),
        3
    );
}

#[test]
fn writers_refuse_to_publish_over_a_newer_selector() {
    let root = Dir::new("writers");
    let path = root.search();
    out_of_core(&path);
    // A reader and a resident index opened before a newer HawDB published.
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let resident_path = root.0.join("resident");
    resident(&resident_path);
    let mut index = SearchIndex::open(&resident_path).unwrap();
    let future = future_selector(&selector(&path), future_version);
    std::fs::write(path.join(OUT_OF_CORE_MANIFEST_FILE), &future).unwrap();
    let resident_future = future_selector(&selector(&resident_path), future_version);
    std::fs::write(
        resident_path.join(OUT_OF_CORE_MANIFEST_FILE),
        &resident_future,
    )
    .unwrap();
    let files = |root: &Path| {
        let mut names = std::fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<Vec<_>>();
        names.sort();
        names
    };
    let before = files(&path);

    // A new-generation build over the directory.
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &path,
        SearchOutOfCoreGenerationBuildOptions {
            source_graph_commit_epoch: Some(20),
            ..Default::default()
        },
    )
    .unwrap();
    writer
        .push(row("n", "new generation").into_document())
        .unwrap();
    assert_refused(
        writer.finish().err().unwrap(),
        FUTURE_VERSION,
        READER_VERSION,
    );
    assert_eq!(selector(&path), future);

    // An incremental update from the stale reader.
    let refused = SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        delta(21, vec![row("d", "incremental")]),
        Default::default(),
    )
    .and_then(|prepared| prepared.finish().map(|_| ()));
    assert_refused(refused.unwrap_err(), FUTURE_VERSION, READER_VERSION);
    assert_eq!(selector(&path), future);
    assert_eq!(files(&path), before);

    // A resident checkpoint.
    index
        .apply_projection_delta(delta(22, vec![row("r", "resident")]))
        .unwrap();
    assert_refused(
        index.checkpoint().unwrap_err(),
        FUTURE_VERSION,
        READER_VERSION,
    );
    assert_eq!(selector(&resident_path), resident_future);
}

#[test]
fn content_encoding_and_value_summary_versions_compose_across_publication() {
    for stream1 in [true, false] {
        for omitted in [false, true] {
            let root = Dir::new("feature-versions");
            let path = root.search();
            crate::out_of_core::content_blocks::tests::WRITE_STREAM1.set(stream1);
            let mut writer = SearchOutOfCoreGenerationWriter::create(
                &path,
                SearchOutOfCoreGenerationBuildOptions {
                    source_graph_commit_epoch: Some(4),
                    ..Default::default()
                },
            )
            .unwrap()
            .with_storage_format(crate::out_of_core::SearchOutOfCoreStorageFormat::Compatible);
            let mut original = row("a", "version base");
            if omitted {
                original.metadata.insert("content".into(), "x".repeat(1024));
            }
            writer.push(original.into_document()).unwrap();
            writer.finish().unwrap();
            let required = if omitted {
                4
            } else if stream1 {
                1
            } else {
                3
            };
            let check = |expected| {
                let bytes = selector(&path);
                let manifest = read_as(&bytes, READER_VERSION).unwrap();
                assert_eq!(manifest.min_reader_version, expected);
                assert_eq!(manifest.encode().unwrap(), bytes);
                for supported in 1..expected {
                    assert_refused(read_as(&bytes, supported).unwrap_err(), expected, supported);
                }
                assert!(manifest.segments.iter().any(|segment| {
                    segment.content_encoding.is_stream1() == stream1
                        && segment.descriptor_version == omitted.then_some(4)
                }));
            };
            check(required);
            // Old versioned selectors still read, including blocks1 written
            // before value summaries acquired their own selector version.
            if !omitted {
                let reader = SearchOutOfCoreReader::open(&path).unwrap();
                reader.advance_source_graph_commit_epoch(5).unwrap();
                let legacy_version = if stream1 { 2 } else { 3 };
                let mut body = read_as(&selector(&path), READER_VERSION).unwrap();
                body.format_version = legacy_version;
                let checksum = checksum_bytes(&serde_json::to_vec(&body).unwrap());
                let legacy = serde_json::to_vec(&super::super::SearchOutOfCoreManifestEnvelope {
                    body,
                    checksum,
                })
                .unwrap();
                std::fs::write(path.join(OUT_OF_CORE_MANIFEST_FILE), &legacy).unwrap();
                let manifest = read_as(&legacy, READER_VERSION).unwrap();
                assert_eq!(manifest.min_reader_version, legacy_version);
                SearchOutOfCoreReader::open(&path).unwrap();
            }
            let reader = SearchOutOfCoreReader::open(&path).unwrap();
            reader.advance_source_graph_commit_epoch(6).unwrap();
            check(required.max(CONTENT_EPOCH_VERSION));
            // A short-field append must retain an earlier V4 descriptor's
            // requirement even though the new descriptor itself is V3.
            let reader = SearchOutOfCoreReader::open(&path).unwrap();
            SearchOutOfCoreGenerationWriter::prepare_delta(
                &reader,
                delta(7, vec![row("b", "short append")]),
                Default::default(),
            )
            .unwrap()
            .finish()
            .unwrap();
            check(required);
            let reader = SearchOutOfCoreReader::open(&path).unwrap();
            assert_eq!(reader.document_count(), 2);
            let mut deletion = delta(8, Vec::new());
            deletion.deletes.push("memory:b".into());
            SearchOutOfCoreGenerationWriter::prepare_delta(&reader, deletion, Default::default())
                .unwrap()
                .finish()
                .unwrap();
            check(required);
            assert_eq!(
                SearchOutOfCoreReader::open(&path).unwrap().document_count(),
                1
            );
            crate::out_of_core::content_blocks::tests::WRITE_STREAM1.set(false);
        }
    }
}

#[test]
fn metadata_version_probe_cancels_while_splitting_a_malformed_envelope() {
    let mut bytes = BODY_PREFIX.to_vec();
    bytes.extend(std::iter::repeat_n(b' ', 64 << 10));
    let token = hawdb_core::RuntimeCancellationToken::new();
    let task = hawdb_core::RuntimeTaskContext::new(token.clone(), None);
    let result = crate::build_control::observation::cancel_after(4, token, || {
        check_reader_version_with_context(&bytes, READER_VERSION, Some(&task))
    });
    assert!(
        matches!(result, Err(HawDBError::RuntimeTaskStopped(_))),
        "selector splitting must observe cancellation during its bounded scan: {result:?}"
    );
}

#[test]
fn governed_manifest_decode_cancels_while_splitting_a_malformed_envelope() {
    let mut bytes = BODY_PREFIX.to_vec();
    bytes.extend(std::iter::repeat_n(b' ', 64 << 10));
    let token = hawdb_core::RuntimeCancellationToken::new();
    let task = hawdb_core::RuntimeTaskContext::new(token.clone(), None);
    let result = crate::build_control::observation::cancel_after(4, token, || {
        SearchOutOfCoreManifestBody::decode_with_context(&bytes, Some(&task))
    });
    assert!(
        matches!(result, Err(HawDBError::RuntimeTaskStopped(_))),
        "an existing governed decoder must observe scan cancellation: {result:?}"
    );
}

#[test]
fn typed_language_and_combined_selectors_enforce_distinct_reader_versions() {
    use crate::{SearchAnalyzerLexicon, SearchLanguage, SearchLexicalAnalyzerMode};

    let build_case = |name: &str, typed: bool, language: Option<SearchLanguage>| -> Vec<u8> {
        let root = Dir::new(name);
        let path = root.search();
        let mut options = SearchOutOfCoreGenerationBuildOptions {
            source_graph_commit_epoch: Some(4),
            ..Default::default()
        };
        if let Some(lang) = language {
            options.analyzer_lexicon =
                SearchAnalyzerLexicon::default().with_analyzer_language(lang);
        }
        let mut writer = SearchOutOfCoreGenerationWriter::create(&path, options)
            .unwrap()
            .with_storage_format(crate::out_of_core::SearchOutOfCoreStorageFormat::Compatible)
            .with_typed_metadata_synopsis(typed);
        let mut doc = row("a", "Rechnungen verlängern");
        doc.metadata.insert("valid_from".into(), "100".into());
        doc.metadata.insert("valid_to".into(), "200".into());
        writer.push(doc.into_document()).unwrap();
        writer.finish().unwrap();
        selector(&path)
    };

    // 1. Typed-only selector pins v10: v10 and v12 accept; v1..=v9 refuse.
    let typed_only = build_case("typed-only-v10", true, None);
    let typed_manifest = read_as(&typed_only, TYPED_METADATA_SYNOPSIS_VERSION).unwrap();
    assert_eq!(
        typed_manifest.min_reader_version,
        TYPED_METADATA_SYNOPSIS_VERSION
    );
    assert_eq!(typed_manifest.format_version, READER_VERSION);
    assert_eq!(typed_manifest.analyzer_language, None);
    assert_eq!(
        typed_manifest.lexical_analyzer_mode,
        SearchLexicalAnalyzerMode::Legacy
    );
    assert!(typed_manifest.segments.iter().all(|s| {
        s.descriptor_version == Some(crate::out_of_core::TYPED_SYNOPSIS_DESCRIPTOR_VERSION)
    }));
    assert_eq!(
        read_as(&typed_only, READER_VERSION).unwrap(),
        typed_manifest
    );
    for supported in BASE_VERSION..TYPED_METADATA_SYNOPSIS_VERSION {
        assert_refused(
            read_as(&typed_only, supported).unwrap_err(),
            TYPED_METADATA_SYNOPSIS_VERSION,
            supported,
        );
    }

    // 2. Language-only selector pins v12: v12 accepts; v1..=v11 (including
    //    typed-only v10 readers) refuse with UnsupportedVersion.
    let language_only = build_case("language-only-v12", false, Some(SearchLanguage::German));
    let lang_manifest = read_as(&language_only, READER_VERSION).unwrap();
    assert_eq!(lang_manifest.min_reader_version, LANGUAGE_ANALYZER_VERSION);
    assert_eq!(lang_manifest.format_version, READER_VERSION);
    assert_eq!(
        lang_manifest.analyzer_language,
        Some(SearchLanguage::German)
    );
    assert_eq!(
        lang_manifest.lexical_analyzer_mode,
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert!(lang_manifest.segments.iter().all(|s| {
        s.descriptor_version != Some(crate::out_of_core::TYPED_SYNOPSIS_DESCRIPTOR_VERSION)
    }));
    for supported in BASE_VERSION..LANGUAGE_ANALYZER_VERSION {
        assert_refused(
            read_as(&language_only, supported).unwrap_err(),
            LANGUAGE_ANALYZER_VERSION,
            supported,
        );
    }

    // 3. Combined typed + language selector pins v12 while preserving V5
    //    descriptors: v12 accepts; v1..=v11 refuse.
    let combined = build_case("combined-v12", true, Some(SearchLanguage::German));
    let combined_manifest = read_as(&combined, READER_VERSION).unwrap();
    assert_eq!(
        combined_manifest.min_reader_version,
        LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(combined_manifest.format_version, READER_VERSION);
    assert_eq!(
        combined_manifest.analyzer_language,
        Some(SearchLanguage::German)
    );
    assert!(combined_manifest.segments.iter().all(|s| {
        s.descriptor_version == Some(crate::out_of_core::TYPED_SYNOPSIS_DESCRIPTOR_VERSION)
    }));
    for supported in BASE_VERSION..LANGUAGE_ANALYZER_VERSION {
        assert_refused(
            read_as(&combined, supported).unwrap_err(),
            LANGUAGE_ANALYZER_VERSION,
            supported,
        );
    }

    // 4. A broken/forged selector that pairs `analyzer_language` with a
    //    v10 `min_reader_version` fails strict decode as `Storage`.
    let forged_v10_lang = future_selector(&language_only, |body| {
        body.insert(
            "min_reader_version".into(),
            TYPED_METADATA_SYNOPSIS_VERSION.into(),
        );
    });
    assert!(matches!(
        read_as(&forged_v10_lang, READER_VERSION),
        Err(HawDBError::Storage(_))
    ));
}

#[test]
fn compound_splitting_selector_pins_v13_and_rejects_mismatched_reopen() {
    use crate::SearchAnalyzerLexicon;
    use crate::SearchLanguage;

    let root = Dir::new("compound-splitting-v13");
    let path = root.search();
    let compound_lexicon = SearchAnalyzerLexicon::default()
        .with_analyzer_language(SearchLanguage::German)
        .with_compound_splitting(true);
    let options = SearchOutOfCoreGenerationBuildOptions {
        source_graph_commit_epoch: Some(7),
        analyzer_lexicon: compound_lexicon.clone(),
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, options).unwrap();
    writer
        .push(row("c1", "Stromrechnung für März").into_document())
        .unwrap();
    writer.finish().unwrap();

    let bytes = selector(&path);
    let manifest = read_as(&bytes, READER_VERSION).unwrap();
    assert_eq!(manifest.min_reader_version, COMPOUND_SPLITTING_VERSION);
    assert_eq!(manifest.format_version, READER_VERSION);
    assert!(manifest.compound_splitting);
    for supported in BASE_VERSION..COMPOUND_SPLITTING_VERSION {
        assert_refused(
            read_as(&bytes, supported).unwrap_err(),
            COMPOUND_SPLITTING_VERSION,
            supported,
        );
    }
    // Forged selector dropping min_reader_version below v13 or dropping
    // analyzer_language must fail strict decode as Storage.
    let forged_v12 = future_selector(&bytes, |body| {
        body.insert(
            "min_reader_version".into(),
            LANGUAGE_ANALYZER_VERSION.into(),
        );
    });
    assert!(matches!(
        read_as(&forged_v12, READER_VERSION),
        Err(HawDBError::Storage(_))
    ));
    let forged_no_lang = future_selector(&bytes, |body| {
        body.remove("analyzer_language");
        body.insert("lexical_analyzer_mode".into(), "legacy".into());
    });
    assert!(matches!(
        read_as(&forged_no_lang, READER_VERSION),
        Err(HawDBError::Storage(_))
    ));

    // Reopening with compound_splitting=false must fail closed.
    let non_compound_lexicon =
        SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::German);
    let mismatch = crate::out_of_core::SearchOutOfCoreReader::open_with_config_and_analyzer(
        &path,
        Default::default(),
        non_compound_lexicon,
    );
    assert!(matches!(mismatch, Err(HawDBError::Semantic(_))));
    let ok = crate::out_of_core::SearchOutOfCoreReader::open_with_config_and_analyzer(
        &path,
        Default::default(),
        compound_lexicon,
    )
    .unwrap();
    assert!(ok.compound_splitting());
}

#[test]
fn cjk_language_selector_pins_v14_and_refuses_older_readers() {
    use crate::SearchAnalyzerLexicon;
    use crate::SearchLanguage;

    for (name, language, doc) in [
        ("zh", SearchLanguage::Chinese, "資料庫 廣東話"),
        ("ja", SearchLanguage::Japanese, "サーバー 検索"),
        ("ko", SearchLanguage::Korean, "한국어 검색"),
    ] {
        let root = Dir::new(&format!("cjk-v14-{name}"));
        let path = root.search();
        let lexicon = SearchAnalyzerLexicon::default().with_analyzer_language(language);
        let options = SearchOutOfCoreGenerationBuildOptions {
            source_graph_commit_epoch: Some(9),
            analyzer_lexicon: lexicon.clone(),
            ..Default::default()
        };
        let mut writer = SearchOutOfCoreGenerationWriter::create(&path, options).unwrap();
        writer.push(row("c1", doc).into_document()).unwrap();
        writer.finish().unwrap();

        let bytes = selector(&path);
        let manifest = read_as(&bytes, READER_VERSION).unwrap();
        assert_eq!(
            manifest.min_reader_version, CJK_LANGUAGE_ANALYZER_VERSION,
            "language={language:?}"
        );
        assert_eq!(manifest.format_version, READER_VERSION);
        assert_eq!(manifest.analyzer_language, Some(language));
        for supported in BASE_VERSION..CJK_LANGUAGE_ANALYZER_VERSION {
            assert_refused(
                read_as(&bytes, supported).unwrap_err(),
                CJK_LANGUAGE_ANALYZER_VERSION,
                supported,
            );
        }

        // Forged selectors lowering CJK below v14 or pairing CJK with
        // compound_splitting must fail strict decode as Storage.
        for low_version in [LANGUAGE_ANALYZER_VERSION, COMPOUND_SPLITTING_VERSION] {
            let forged_low = future_selector(&bytes, |body| {
                body.insert("min_reader_version".into(), low_version.into());
            });
            assert!(
                matches!(
                    read_as(&forged_low, READER_VERSION),
                    Err(HawDBError::Storage(_))
                ),
                "language={language:?} low_version={low_version}"
            );
        }
        let forged_compound = future_selector(&bytes, |body| {
            body.insert("compound_splitting".into(), true.into());
        });
        assert!(
            matches!(
                read_as(&forged_compound, READER_VERSION),
                Err(HawDBError::Storage(_))
            ),
            "language={language:?}"
        );
    }

    // European languages stay at v12 and German compound stays at v13.
    let de_root = Dir::new("cjk-v14-de-stays-v12");
    let de_path = de_root.search();
    let mut de_writer = SearchOutOfCoreGenerationWriter::create(
        &de_path,
        SearchOutOfCoreGenerationBuildOptions {
            source_graph_commit_epoch: Some(9),
            analyzer_lexicon: SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::German),
            ..Default::default()
        },
    )
    .unwrap();
    de_writer
        .push(row("d1", "Rechnungen").into_document())
        .unwrap();
    de_writer.finish().unwrap();
    let de_manifest = read_as(&selector(&de_path), READER_VERSION).unwrap();
    assert_eq!(de_manifest.min_reader_version, LANGUAGE_ANALYZER_VERSION);
    assert_eq!(de_manifest.format_version, READER_VERSION);

    let dc_root = Dir::new("cjk-v14-de-compound-stays-v13");
    let dc_path = dc_root.search();
    let mut dc_writer = SearchOutOfCoreGenerationWriter::create(
        &dc_path,
        SearchOutOfCoreGenerationBuildOptions {
            source_graph_commit_epoch: Some(9),
            analyzer_lexicon: SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::German)
                .with_compound_splitting(true),
            ..Default::default()
        },
    )
    .unwrap();
    dc_writer
        .push(row("d2", "Stromrechnung").into_document())
        .unwrap();
    dc_writer.finish().unwrap();
    let dc_manifest = read_as(&selector(&dc_path), READER_VERSION).unwrap();
    assert_eq!(dc_manifest.min_reader_version, COMPOUND_SPLITTING_VERSION);
    assert_eq!(dc_manifest.format_version, READER_VERSION);
}

#[test]
fn indic_language_selector_pins_v15_and_refuses_older_readers() {
    use crate::SearchAnalyzerLexicon;
    use crate::SearchLanguage;

    for (name, language, doc) in [
        ("ml", SearchLanguage::Malayalam, "കേരളം മലയാളം"),
        ("ta", SearchLanguage::Tamil, "தமிழ்நாடு புத்தகங்கள்"),
    ] {
        let root = Dir::new(&format!("indic-v15-{name}"));
        let path = root.search();
        let lexicon = SearchAnalyzerLexicon::default().with_analyzer_language(language);
        let options = SearchOutOfCoreGenerationBuildOptions {
            source_graph_commit_epoch: Some(11),
            analyzer_lexicon: lexicon,
            ..Default::default()
        };
        let mut writer = SearchOutOfCoreGenerationWriter::create(&path, options).unwrap();
        writer.push(row("c1", doc).into_document()).unwrap();
        writer.finish().unwrap();

        let bytes = selector(&path);
        let manifest = read_as(&bytes, READER_VERSION).unwrap();
        assert_eq!(
            manifest.min_reader_version, INDIC_LANGUAGE_ANALYZER_VERSION,
            "language={language:?}"
        );
        assert_eq!(manifest.format_version, READER_VERSION);
        assert_eq!(manifest.analyzer_language, Some(language));
        for supported in BASE_VERSION..INDIC_LANGUAGE_ANALYZER_VERSION {
            assert_refused(
                read_as(&bytes, supported).unwrap_err(),
                INDIC_LANGUAGE_ANALYZER_VERSION,
                supported,
            );
        }

        // Forged selectors lowering Indic below v15 or pairing Indic with
        // compound_splitting must fail strict decode as Storage.
        for low_version in [
            LANGUAGE_ANALYZER_VERSION,
            COMPOUND_SPLITTING_VERSION,
            CJK_LANGUAGE_ANALYZER_VERSION,
        ] {
            let forged_low = future_selector(&bytes, |body| {
                body.insert("min_reader_version".into(), low_version.into());
            });
            assert!(
                matches!(
                    read_as(&forged_low, READER_VERSION),
                    Err(HawDBError::Storage(_))
                ),
                "language={language:?} low_version={low_version}"
            );
        }
        let forged_compound = future_selector(&bytes, |body| {
            body.insert("compound_splitting".into(), true.into());
        });
        assert!(
            matches!(
                read_as(&forged_compound, READER_VERSION),
                Err(HawDBError::Storage(_))
            ),
            "language={language:?}"
        );
    }

    // Existing European (v12), German compound (v13), and Chinese (v14) stay at their floors.
    for (name, lexicon, expected_min) in [
        (
            "de",
            SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::German),
            LANGUAGE_ANALYZER_VERSION,
        ),
        (
            "de-compound",
            SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::German)
                .with_compound_splitting(true),
            COMPOUND_SPLITTING_VERSION,
        ),
        (
            "zh",
            SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::Chinese),
            CJK_LANGUAGE_ANALYZER_VERSION,
        ),
    ] {
        let root = Dir::new(&format!("indic-v15-stays-{name}"));
        let path = root.search();
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &path,
            SearchOutOfCoreGenerationBuildOptions {
                source_graph_commit_epoch: Some(11),
                analyzer_lexicon: lexicon,
                ..Default::default()
            },
        )
        .unwrap();
        writer
            .push(row("d1", "Rechnungen 資料庫").into_document())
            .unwrap();
        writer.finish().unwrap();
        let manifest = read_as(&selector(&path), READER_VERSION).unwrap();
        assert_eq!(manifest.min_reader_version, expected_min, "case={name}");
        assert_eq!(manifest.format_version, READER_VERSION);
    }
}

#[test]
fn hindi_language_selector_pins_v16_and_refuses_older_readers() {
    use crate::SearchAnalyzerLexicon;
    use crate::SearchLanguage;

    let root = Dir::new("hindi-v16-hi");
    let path = root.search();
    let lexicon = SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::Hindi);
    let options = SearchOutOfCoreGenerationBuildOptions {
        source_graph_commit_epoch: Some(11),
        analyzer_lexicon: lexicon,
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, options).unwrap();
    writer
        .push(row("c1", "किताबें फ़ाइल चाँद").into_document())
        .unwrap();
    writer.finish().unwrap();

    let bytes = selector(&path);
    let manifest = read_as(&bytes, READER_VERSION).unwrap();
    assert_eq!(manifest.min_reader_version, HINDI_LANGUAGE_ANALYZER_VERSION);
    assert_eq!(manifest.format_version, READER_VERSION);
    assert_eq!(manifest.analyzer_language, Some(SearchLanguage::Hindi));
    for supported in BASE_VERSION..HINDI_LANGUAGE_ANALYZER_VERSION {
        assert_refused(
            read_as(&bytes, supported).unwrap_err(),
            HINDI_LANGUAGE_ANALYZER_VERSION,
            supported,
        );
    }

    // Forged selectors lowering Hindi below v16 or pairing Hindi with
    // compound_splitting must fail strict decode as Storage.
    for low_version in [
        LANGUAGE_ANALYZER_VERSION,
        COMPOUND_SPLITTING_VERSION,
        CJK_LANGUAGE_ANALYZER_VERSION,
        INDIC_LANGUAGE_ANALYZER_VERSION,
    ] {
        let forged_low = future_selector(&bytes, |body| {
            body.insert("min_reader_version".into(), low_version.into());
        });
        assert!(
            matches!(
                read_as(&forged_low, READER_VERSION),
                Err(HawDBError::Storage(_))
            ),
            "low_version={low_version}"
        );
    }
    let forged_compound = future_selector(&bytes, |body| {
        body.insert("compound_splitting".into(), true.into());
    });
    assert!(matches!(
        read_as(&forged_compound, READER_VERSION),
        Err(HawDBError::Storage(_))
    ));

    // Existing Malayalam and Tamil stay pinned at v15 while stamping format_version = 16.
    for (name, language, doc) in [
        ("ml", SearchLanguage::Malayalam, "കേരളം മലയാളം"),
        ("ta", SearchLanguage::Tamil, "தமிழ்நாடு புத்தகங்கள்"),
    ] {
        let root = Dir::new(&format!("hindi-v16-keeps-v15-{name}"));
        let path = root.search();
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &path,
            SearchOutOfCoreGenerationBuildOptions {
                source_graph_commit_epoch: Some(11),
                analyzer_lexicon: SearchAnalyzerLexicon::default().with_analyzer_language(language),
                ..Default::default()
            },
        )
        .unwrap();
        writer.push(row("d1", doc).into_document()).unwrap();
        writer.finish().unwrap();
        let manifest = read_as(&selector(&path), READER_VERSION).unwrap();
        assert_eq!(
            manifest.min_reader_version, INDIC_LANGUAGE_ANALYZER_VERSION,
            "case={name}"
        );
        assert_eq!(manifest.format_version, READER_VERSION);
    }
}
