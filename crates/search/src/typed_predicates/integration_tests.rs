// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Integration and format tests for typed search predicates, optional V5
//! segment synopses (manifest v10), postings/overlay/ACL composition, and
//! Filtered DiskANN pre-filtering.

use super::*;
#[cfg(feature = "full-text-search")]
use crate::out_of_core::{
    manifest_version, SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
    SearchOutOfCoreReader, SearchOutOfCoreStorageFormat, TYPED_SYNOPSIS_DESCRIPTOR_VERSION,
};
use crate::{
    decode_search_segment_descriptor_text, encode_search_segment_descriptor_body, encode_string,
    split_checksum, SearchDocument, SearchSegmentDescriptorStreamDecoder,
};
#[cfg(feature = "full-text-search")]
use crate::{
    SearchFusionWeights, SearchIndex, SearchMode, SearchProjectionKind, SearchProjectionRow,
    SearchQueryOptions,
};
#[cfg(feature = "full-text-search")]
use hawdb_optimizer_predicate::{
    IntervalBoundMode, MissingStartPolicy, TypedSearchPredicate, TypedSearchPredicateSet,
    TypedSearchValue,
};
#[cfg(feature = "full-text-search")]
use std::collections::BTreeMap;
use std::collections::BTreeSet;
#[cfg(feature = "full-text-search")]
use std::path::{Path, PathBuf};
#[cfg(feature = "full-text-search")]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(feature = "full-text-search")]
struct TempDir(PathBuf);

#[cfg(feature = "full-text-search")]
impl TempDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "hawdb_typed_predicates_{label}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

#[cfg(feature = "full-text-search")]
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(feature = "full-text-search")]
fn read_manifest_body(dir: &Path) -> serde_json::Value {
    let bytes = std::fs::read(dir.join(crate::out_of_core::OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let env: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    env["body"].clone()
}

#[cfg(feature = "full-text-search")]
fn rewrite_manifest_body(dir: &Path, body: &serde_json::Value) {
    let body_bytes = serde_json::to_vec(body).unwrap();
    let checksum = crate::checksum_bytes(&body_bytes);
    let mut out = Vec::with_capacity(body_bytes.len() + 64);
    out.extend_from_slice(b"{\"body\":");
    out.extend_from_slice(&body_bytes);
    out.extend_from_slice(format!(",\"checksum\":{checksum}}}").as_bytes());
    std::fs::write(dir.join(crate::out_of_core::OUT_OF_CORE_MANIFEST_FILE), out).unwrap();
}

#[cfg(feature = "full-text-search")]
fn query_options(limit: usize, metadata_filters: BTreeMap<String, String>) -> SearchQueryOptions {
    SearchQueryOptions {
        limit,
        offset: 0,
        rank_window: None,
        fusion_weights: SearchFusionWeights::default(),
        metadata_filters,
        policy_epoch: None,
    }
}

fn make_doc(
    id: &str,
    text: &str,
    embedding: Option<Vec<f32>>,
    meta: &[(&str, &str)],
) -> SearchDocument {
    SearchDocument {
        id: id.to_string(),
        title: id.to_string(),
        content: text.to_string(),
        embedding,
        metadata: meta
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
    }
}

#[cfg(feature = "full-text-search")]
fn make_row(
    external_id: &str,
    text: &str,
    embedding: Option<Vec<f32>>,
    meta: &[(&str, &str)],
) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: external_id.to_string(),
        title: external_id.to_string(),
        body: text.to_string(),
        embedding,
        source_id: None,
        metadata: meta
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
    }
}

fn signed_descriptor(body: &str) -> String {
    let checksum = crate::checksum_bytes(body.as_bytes());
    format!("{body}checksum\t{checksum}\n")
}

#[test]
fn v5_descriptor_round_trip_and_corruption_matrix_fails_closed() {
    let docs = [
        make_doc(
            "memory:001",
            "alpha",
            None,
            &[
                ("valid_from", "100"),
                ("valid_to", "200"),
                ("big_id", "9007199254740993"),
            ],
        ),
        make_doc(
            "memory:002",
            "beta",
            None,
            &[("valid_from", "bad"), ("big_id", "9007199254740994")],
        ),
    ];
    let refs = docs.iter().collect::<Vec<_>>();
    let fields = BTreeSet::from([
        "valid_from".to_string(),
        "valid_to".to_string(),
        "big_id".to_string(),
    ]);
    let entry = crate::SearchSegmentDescriptorEntry::from_documents_with_typed_synopsis(
        0, &refs, &fields, true,
    );
    let descriptor = crate::SearchSegmentDescriptor {
        target_documents: 128,
        document_count: 2,
        segments: vec![entry],
    };
    let body = encode_search_segment_descriptor_body(&descriptor);
    assert!(body.starts_with("HAWDB_SEARCH_SEGMENTS_V5\n"));
    let text = signed_descriptor(&body);
    let decoded = decode_search_segment_descriptor_text(&text).unwrap();
    assert!(decoded.segments[0].has_typed_synopsis);
    assert_eq!(
        decoded.segments[0].typed_synopsis["big_id"]
            .int64
            .unwrap()
            .min_val,
        9_007_199_254_740_993
    );
    assert!(decoded.segments[0].typed_synopsis["valid_to"].has_null);
    assert!(
        decoded.segments[0].typed_synopsis["valid_from"]
            .timestamp_millis
            .unwrap()
            .has_malformed
    );

    let field_hex = encode_string("valid_from");
    let v4_with_typed = format!(
        "HAWDB_SEARCH_SEGMENTS_V4\ntarget_documents\t128\ndocument_count\t2\nsegment\t0\t{}\t{}\t2\t0\t0\t0\t0\ntyped\t{field_hex}\tT\t1\t1\t0\t1\t100\t100\n",
        encode_string("memory:001"),
        encode_string("memory:002"),
    );
    assert!(decode_search_segment_descriptor_text(&signed_descriptor(&v4_with_typed)).is_err());

    let bad_cases = [
        // Unknown kind tag
        format!("typed\t{field_hex}\tX\t2\t0\t0\t2\t100\t200\n"),
        // Duplicate (field, kind)
        format!("typed\t{field_hex}\tT\t2\t0\t0\t2\t100\t200\ntyped\t{field_hex}\tT\t2\t0\t0\t2\t100\t200\n"),
        // min > max
        format!("typed\t{field_hex}\tT\t2\t0\t0\t2\t300\t200\n"),
        // valid_count > non_null_count
        format!("typed\t{field_hex}\tT\t1\t1\t0\t2\t100\t200\n"),
        // has_null mismatch
        format!("typed\t{field_hex}\tT\t1\t0\t0\t1\t100\t100\n"),
        // has_malformed mismatch
        format!("typed\t{field_hex}\tT\t2\t0\t0\t1\t100\t100\n"),
        // valid_count == 0 with non-empty min/max
        format!("typed\t{field_hex}\tT\t1\t1\t1\t0\t100\t100\n"),
        // invalid flag
        format!("typed\t{field_hex}\tT\t2\t2\t0\t2\t100\t200\n"),
    ];
    for case in bad_cases {
        let bad_body = format!(
            "HAWDB_SEARCH_SEGMENTS_V5\ntarget_documents\t128\ndocument_count\t2\nsegment\t0\t{}\t{}\t2\t0\t0\t0\t0\n{case}",
            encode_string("memory:001"),
            encode_string("memory:002"),
        );
        assert!(
            decode_search_segment_descriptor_text(&signed_descriptor(&bad_body)).is_err(),
            "expected error for malformed V5 case: {case}"
        );
    }

    // Checksum mismatch fails closed.
    let (_tail_body, crc) = split_checksum(&text).unwrap();
    let bad_crc = format!("{body}checksum\t{}\n", crc ^ 1);
    assert!(decode_search_segment_descriptor_text(&bad_crc).is_err());

    // Mid-file V5 header line after a V4 header must fail closed.
    let mid_file_v5 = format!(
        "HAWDB_SEARCH_SEGMENTS_V4\ntarget_documents\t128\ndocument_count\t2\nHAWDB_SEARCH_SEGMENTS_V5\nsegment\t0\t{}\t{}\t2\t0\t0\t0\t0\ntyped\t{field_hex}\tT\t1\t1\t0\t1\t100\t100\n",
        encode_string("memory:001"),
        encode_string("memory:002"),
    );
    assert!(decode_search_segment_descriptor_text(&signed_descriptor(&mid_file_v5)).is_err());

    // Cross-kind I/T disagreement with non_null_count == 0 must fail closed
    // in both retained and streaming (retain_metadata = false) decoders.
    let cross_kind_zero_body = format!(
        "HAWDB_SEARCH_SEGMENTS_V5\ntarget_documents\t128\ndocument_count\t2\nsegment\t0\t{}\t{}\t2\t0\t0\t0\t0\ntyped\t{field_hex}\tI\t0\t1\t0\t0\t\t\ntyped\t{field_hex}\tT\t1\t1\t0\t1\t100\t100\n",
        encode_string("memory:001"),
        encode_string("memory:002"),
    );
    assert!(
        decode_search_segment_descriptor_text(&signed_descriptor(&cross_kind_zero_body)).is_err()
    );
    let mut streaming = SearchSegmentDescriptorStreamDecoder::new(false, false);
    let mut streaming_err = None;
    for line in cross_kind_zero_body.lines() {
        if let Err(err) = streaming.feed_line(line, None) {
            streaming_err = Some(err);
            break;
        }
    }
    assert!(
        streaming_err.is_some(),
        "expected streaming decoder to reject I/T disagreement when non_null_count == 0"
    );
}

#[test]
#[cfg(feature = "full-text-search")]
fn default_writer_stays_pre_v10_and_opt_in_v5_prunes_and_refuses_older_readers() {
    // Default writer emits legacy V3/V4 (< v10).
    let legacy_dir = TempDir::new("legacy-default");
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            legacy_dir.path(),
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap()
        .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
        writer
            .push(make_doc(
                "memory:001",
                "temporal graph fact",
                None,
                &[
                    ("valid_from", "100"),
                    ("valid_to", "200"),
                    ("big_id", "9007199254740993"),
                ],
            ))
            .unwrap();
        writer
            .push(make_doc(
                "memory:002",
                "temporal graph fact",
                None,
                &[("valid_from", "bad-ts"), ("big_id", "9007199254740995")],
            ))
            .unwrap();
        writer.finish().unwrap();
    }
    let legacy_body = read_manifest_body(legacy_dir.path());
    assert!(
        legacy_body
            .get("min_reader_version")
            .and_then(|v| v.as_u64())
            .unwrap_or(1)
            < u64::from(manifest_version::TYPED_METADATA_SYNOPSIS_VERSION)
    );
    assert!(legacy_body["segments"]
        .as_array()
        .unwrap()
        .iter()
        .all(|seg| {
            seg.get("descriptor_version").and_then(|v| v.as_u64())
                != Some(u64::from(TYPED_SYNOPSIS_DESCRIPTOR_VERSION))
        }));
    let legacy_reader = SearchOutOfCoreReader::open(legacy_dir.path()).unwrap();

    // V1/V3 fallback without migration still evaluates IntervalOverlaps,
    // BitemporalAsOf, and >2^53 Int64 accurately and counts malformed entries.
    let fallback_out = legacy_reader
        .search_with_typed_options_detailed(
            "temporal",
            None,
            SearchMode::Text,
            query_options(10, BTreeMap::new()).with_typed_predicates(TypedSearchPredicateSet::new(
                vec![TypedSearchPredicate::interval_overlaps(
                    "valid_from",
                    "valid_to",
                    Some(150),
                    Some(250),
                    IntervalBoundMode::HalfOpen,
                    MissingStartPolicy::Exclude,
                )],
            )),
        )
        .unwrap();
    assert_eq!(
        fallback_out
            .output()
            .result
            .hits
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["memory:001"]
    );
    assert!(!fallback_out.typed_predicate_report().typed_synopsis_used);
    assert_eq!(
        fallback_out
            .typed_predicate_report()
            .malformed_typed_metadata_count,
        1
    );

    let big_out = legacy_reader
        .search_with_typed_options_detailed(
            "temporal",
            None,
            SearchMode::Text,
            query_options(10, BTreeMap::new()).with_typed_predicates(TypedSearchPredicateSet::new(
                vec![TypedSearchPredicate::eq(
                    "big_id",
                    TypedSearchValue::Int64(9_007_199_254_740_993),
                )],
            )),
        )
        .unwrap();
    assert_eq!(
        big_out
            .output()
            .result
            .hits
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["memory:001"]
    );

    // Opt-in V5 writer emits descriptor_version = 5 and min_reader_version = 10.
    let v5_dir = TempDir::new("v5-opt-in");
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            v5_dir.path(),
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap()
        .with_typed_metadata_synopsis(true);
        for i in 0..10 {
            writer
                .push(make_doc(
                    &format!("memory:{i:03}"),
                    "temporal fact",
                    None,
                    &[
                        ("valid_from", "100"),
                        ("valid_to", "200"),
                        ("group", "active"),
                    ],
                ))
                .unwrap();
        }
        writer.finish().unwrap();
    }
    let v5_body = read_manifest_body(v5_dir.path());
    assert_eq!(
        v5_body["min_reader_version"].as_u64(),
        Some(u64::from(manifest_version::TYPED_METADATA_SYNOPSIS_VERSION))
    );
    assert_eq!(
        v5_body["segments"][0]["descriptor_version"].as_u64(),
        Some(u64::from(TYPED_SYNOPSIS_DESCRIPTOR_VERSION))
    );
    let desc_file = v5_body["segments"][0]["descriptor_file"].as_str().unwrap();
    let desc_text = std::fs::read_to_string(v5_dir.path().join(desc_file)).unwrap();
    assert!(desc_text.starts_with("HAWDB_SEARCH_SEGMENTS_V5\n"));

    // Older reader (v9) refuses v10 manifest with UnsupportedStorageFormat.
    let manifest_bytes = std::fs::read(
        v5_dir
            .path()
            .join(crate::out_of_core::OUT_OF_CORE_MANIFEST_FILE),
    )
    .unwrap();
    let older = manifest_version::check_reader_version(&manifest_bytes, 9);
    assert!(matches!(
        older,
        Err(HawDBError::UnsupportedStorageFormat(_))
    ));

    let v5_reader = SearchOutOfCoreReader::open(v5_dir.path()).unwrap();
    // Disjoint interval query prunes the entire segment with zero metadata reads.
    let pruned = v5_reader
        .search_with_typed_options_detailed(
            "temporal",
            None,
            SearchMode::Text,
            query_options(10, BTreeMap::new()).with_typed_predicates(TypedSearchPredicateSet::new(
                vec![TypedSearchPredicate::interval_overlaps(
                    "valid_from",
                    "valid_to",
                    Some(200),
                    Some(300),
                    IntervalBoundMode::HalfOpen,
                    MissingStartPolicy::Exclude,
                )],
            )),
        )
        .unwrap();
    assert!(pruned.output().result.hits.is_empty());
    assert!(pruned.typed_predicate_report().typed_synopsis_used);
    let pushdown = &pruned
        .output()
        .result
        .candidate_set
        .metadata_predicate_pushdown;
    assert!(pushdown.segment_count > 0);
    assert_eq!(
        pruned.typed_predicate_report().typed_pruned_segment_count,
        pushdown.segment_count
    );
    assert_eq!(pruned.output().metrics.metadata_segment_bytes_read, 0);
    assert_eq!(pushdown.scanned_segment_count, 0);

    // Tampering descriptor_version to 4 while keeping V5 header fails closed on open.
    let tamper_dir = TempDir::new("v5-mismatch");
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        tamper_dir.path(),
        SearchOutOfCoreGenerationBuildOptions::default(),
    )
    .unwrap()
    .with_typed_metadata_synopsis(true);
    writer
        .push(make_doc(
            "memory:001",
            "temporal",
            None,
            &[("valid_from", "100")],
        ))
        .unwrap();
    writer.finish().unwrap();
    let mut tampered = read_manifest_body(tamper_dir.path());
    tampered["segments"][0]["descriptor_version"] = serde_json::json!(4);
    rewrite_manifest_body(tamper_dir.path(), &tampered);
    assert!(SearchOutOfCoreReader::open(tamper_dir.path()).is_err());
}

#[test]
#[cfg(feature = "full-text-search")]
fn postings_do_not_bypass_typed_predicates() {
    let dir = TempDir::new("postings-typed");
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            dir.path(),
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap()
        .with_typed_metadata_synopsis(true);
        for (id, group, start, end) in [
            ("memory:001", "team", "100", "200"),
            ("memory:002", "team", "300", "400"),
            ("memory:003", "ops", "150", "250"),
        ] {
            writer
                .push(make_doc(
                    id,
                    "shared term",
                    None,
                    &[("group", group), ("valid_from", start), ("valid_to", end)],
                ))
                .unwrap();
        }
        writer.finish().unwrap();
    }
    let reader = SearchOutOfCoreReader::open(dir.path()).unwrap();
    let out = reader
        .search_with_typed_options_detailed(
            "shared",
            None,
            SearchMode::Text,
            query_options(10, BTreeMap::from([("group".into(), "team".into())]))
                .with_typed_predicates(TypedSearchPredicateSet::new(vec![
                    TypedSearchPredicate::interval_overlaps(
                        "valid_from",
                        "valid_to",
                        Some(150),
                        Some(250),
                        IntervalBoundMode::HalfOpen,
                        MissingStartPolicy::Exclude,
                    ),
                ])),
        )
        .unwrap();
    let ids = out
        .output()
        .result
        .hits
        .iter()
        .map(|h| h.id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ids, vec!["memory:001"]);
    let pushdown = &out
        .output()
        .result
        .candidate_set
        .metadata_predicate_pushdown;
    assert_eq!(pushdown.postings_segment_count, 0);
    assert_eq!(pushdown.postings_prefiltered_segment_count, 1);
    assert!(pushdown.postings_residual_predicate_count >= 1);
}

#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn delta_overlay_applies_typed_predicates_in_text_vector_and_hybrid_modes() {
    let dir = TempDir::new("overlay-typed");
    let build_options = SearchOutOfCoreGenerationBuildOptions::default();
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(dir.path(), build_options.clone())
            .unwrap()
            .with_typed_metadata_synopsis(true);
        writer
            .push(make_doc(
                "memory:001",
                "temporal overlay",
                Some(vec![1.0, 0.0, 0.0, 0.0]),
                &[("valid_from", "100"), ("valid_to", "200")],
            ))
            .unwrap();
        writer.finish().unwrap();
    }
    let reader = SearchOutOfCoreReader::open(dir.path()).unwrap();
    let mut overlay = crate::out_of_core::SearchOutOfCoreDeltaOverlay::default();
    overlay
        .validate_and_apply(
            crate::SearchProjectionDelta {
                upserts: vec![
                    make_row(
                        "002",
                        "temporal overlay",
                        Some(vec![1.0, 0.0, 0.0, 0.0]),
                        &[("valid_from", "100"), ("valid_to", "150")],
                    ),
                    make_row(
                        "003",
                        "temporal overlay",
                        Some(vec![0.9, 0.1, 0.0, 0.0]),
                        &[("valid_from", "160"), ("valid_to", "250")],
                    ),
                ],
                ..Default::default()
            },
            &reader,
            &build_options,
            &crate::RuntimeTaskContext::default(),
        )
        .unwrap();

    let pred = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
        "valid_from",
        "valid_to",
        Some(175),
        Some(225),
        IntervalBoundMode::HalfOpen,
        MissingStartPolicy::Exclude,
    )]);
    for mode in [SearchMode::Text, SearchMode::Vector, SearchMode::Hybrid] {
        let out = reader
            .search_with_typed_options_execution_options(
                Some(&overlay),
                "temporal",
                Some(&[1.0, 0.0, 0.0, 0.0]),
                mode,
                query_options(10, BTreeMap::new()).with_typed_predicates(pred.clone()),
                crate::CompressedVectorSearchMode::Disabled,
                crate::VectorSearchExecutionOptions::default(),
            )
            .unwrap();
        let ids = out
            .output()
            .result
            .hits
            .iter()
            .map(|h| h.id.as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(
            ids,
            BTreeSet::from(["memory:001", "memory:003"]),
            "mode={mode:?}"
        );
    }
}

#[test]
#[cfg(all(feature = "acl", feature = "full-text-search"))]
fn acl_composition_cannot_be_weakened_by_typed_predicates() {
    let mut index = SearchIndex::in_memory().with_typed_metadata_synopsis(true);
    index.runtime_capabilities.access_control = true;
    index
        .upsert(make_doc(
            "memory:team",
            "secret project",
            None,
            &[("space_id", "team"), ("valid_from", "100")],
        ))
        .unwrap();
    index
        .upsert(make_doc(
            "memory:private",
            "secret project",
            None,
            &[("space_id", "private"), ("valid_from", "100")],
        ))
        .unwrap();
    let acl = crate::SearchAccessControlContext::visibility_scopes(7, "space_id", ["team"]);
    // Attempt to widen space_id via typed predicate must NOT bypass ACL.
    let attempt = TypedSearchPredicateSet::new(vec![
        TypedSearchPredicate::eq("space_id", TypedSearchValue::String("private".into())),
        TypedSearchPredicate::gte("valid_from", TypedSearchValue::TimestampMillis(50)),
    ]);
    let res = index
        .try_search_with_typed_options_access_control(
            "secret",
            None,
            SearchMode::Text,
            query_options(10, BTreeMap::new()).with_typed_predicates(attempt),
            acl,
        )
        .unwrap();
    assert!(res.result().hits.is_empty());
}

#[test]
#[cfg(all(feature = "vector-search", feature = "full-text-search"))]
fn filtered_diskann_pre_filters_expired_nearest_neighbors_and_matches_exact() {
    let query = vec![1.0_f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let mut docs = Vec::new();
    // 20 closest vectors are expired/retracted (post-filter top-5 would be empty!).
    for i in 0..20 {
        let angle = (i as f32) * 0.002;
        let emb = vec![angle.cos(), angle.sin(), 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        docs.push(make_doc(
            &format!("expired:{i:03}"),
            "historical fact",
            Some(emb),
            &[
                ("recorded_at", "100"),
                ("retracted_at", "400"),
                ("valid_from", "100"),
                ("valid_to", "300"),
            ],
        ));
    }
    // 60 farther vectors are valid as of known_at=500, valid_at=250.
    for i in 0..60 {
        let angle = 0.25 + (i as f32) * 0.01;
        let emb = vec![angle.cos(), angle.sin(), 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        docs.push(make_doc(
            &format!("valid:{i:03}"),
            "live fact",
            Some(emb),
            &[
                ("recorded_at", "100"),
                ("valid_from", "200"),
                ("valid_to", "300"),
            ],
        ));
    }
    let bitemporal = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::bitemporal_as_of(
        "recorded_at",
        Some("retracted_at"),
        "valid_from",
        "valid_to",
        500,
        250,
        IntervalBoundMode::HalfOpen,
    )]);

    // Resident DiskANN vs exact parity
    let mut resident = SearchIndex::in_memory().with_typed_metadata_synopsis(true);
    for doc in &docs {
        resident.upsert(doc.clone()).unwrap();
    }
    let typed_req = crate::candidate_evidence::SearchCandidateRequest::vector(query.clone(), 5)
        .with_typed_predicates(bitemporal.clone());
    let ann_res = resident
        .try_search_typed_candidates_with_report_context(
            &typed_req,
            crate::VectorSearchExecutionOptions::default(),
        )
        .unwrap();
    let exact_res = resident
        .try_search_typed_candidates_with_report_context(
            &typed_req.clone().with_exact_vector_search(),
            crate::VectorSearchExecutionOptions::default(),
        )
        .unwrap();
    let ann_ids = ann_res
        .accept_bounded()
        .hits
        .iter()
        .map(|h| h.id.as_str())
        .collect::<Vec<_>>();
    let exact_ids = exact_res
        .accept_bounded()
        .hits
        .iter()
        .map(|h| h.id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ann_ids.len(), 5);
    assert_eq!(ann_ids, exact_ids);
    assert!(ann_ids.iter().all(|id| id.starts_with("valid:")));
    assert!(ann_res.typed_predicate_report().is_some());
    assert!(ann_res
        .report_json()
        .get("typed_predicate_pushdown")
        .is_some());

    // Legacy SearchCandidateOutput JSON stays byte-identical (omits typed_predicate_pushdown).
    let legacy_res = resident
        .search_candidates_with_report(&crate::candidate_evidence::SearchCandidateRequest::vector(
            query.clone(),
            5,
        ))
        .unwrap();
    assert!(legacy_res.typed_predicate_report().is_none());
    assert!(legacy_res
        .report_json()
        .get("typed_predicate_pushdown")
        .is_none());

    // Out-of-core DiskANN vs exact parity
    let ooc_dir = TempDir::new("ooc-diskann-typed");
    {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            ooc_dir.path(),
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap()
        .with_typed_metadata_synopsis(true);
        let mut sorted = docs;
        sorted.sort_by(|a, b| a.id.cmp(&b.id));
        for doc in sorted {
            writer.push(doc).unwrap();
        }
        writer.finish().unwrap();
    }
    let ooc_reader = SearchOutOfCoreReader::open(ooc_dir.path()).unwrap();
    let ooc_ann = ooc_reader
        .search_typed_candidates_with_report_context(
            &typed_req,
            crate::VectorSearchExecutionOptions::default(),
        )
        .unwrap();
    let ooc_exact = ooc_reader
        .search_typed_candidates_with_report_context(
            &typed_req.with_exact_vector_search(),
            crate::VectorSearchExecutionOptions::default(),
        )
        .unwrap();
    let ooc_ann_ids = ooc_ann
        .accept_bounded()
        .hits
        .iter()
        .map(|h| h.id.as_str())
        .collect::<Vec<_>>();
    let ooc_exact_ids = ooc_exact
        .accept_bounded()
        .hits
        .iter()
        .map(|h| h.id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ooc_ann_ids.len(), 5);
    assert_eq!(ooc_ann_ids, ooc_exact_ids);
    assert_eq!(ooc_ann_ids, exact_ids);
    assert!(
        ooc_ann
            .typed_predicate_report()
            .unwrap()
            .typed_synopsis_used
    );
}
