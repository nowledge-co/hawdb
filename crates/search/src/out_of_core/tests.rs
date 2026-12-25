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

#[test]
#[cfg(target_os = "linux")]
fn stale_stage_sweep_removes_only_dead_owner_directories() {
    let root = std::env::temp_dir().join(format!(
        "hawdb-stage-sweep-{}-{}",
        std::process::id(),
        TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&root).unwrap();
    let dead = 4_194_303u32;
    assert!(
        !Path::new("/proc").join(dead.to_string()).exists(),
        "test pid unexpectedly alive"
    );
    let own = std::process::id();
    let names = [
        generation_stage_dir_name(dead, 1),
        generation_stage_dir_name(dead, 2),
        generation_stage_dir_name(own, 7),
        generation_stage_dir_name(1, 3),
        ".search-generation.notapid.4.stage".to_string(),
        format!(".search-generation.{dead}.5.stage.keep"),
    ];
    for name in &names {
        fs::create_dir_all(root.join(name).join("inner")).unwrap();
        fs::write(root.join(name).join("inner/f"), b"x").unwrap();
    }
    // A dead-owner stage that a selector (or the previous selector)
    // mentions is kept.
    fs::write(root.join(PREVIOUS_MANIFEST_FILE), &names[1]).unwrap();
    // A symlink named like a dead stage is never followed or removed.
    let outside = root.join("outside");
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("precious"), b"y").unwrap();
    std::os::unix::fs::symlink(&outside, root.join(generation_stage_dir_name(dead, 9))).unwrap();

    sweep_dead_generation_stages(&root);

    assert!(!root.join(&names[0]).exists(), "dead stage removed");
    assert!(root.join(&names[1]).exists(), "selector-referenced kept");
    assert!(root.join(&names[2]).exists(), "own live stage kept");
    assert!(root.join(&names[3]).exists(), "other live pid kept");
    assert!(root.join(&names[4]).exists(), "malformed name kept");
    assert!(root.join(&names[5]).exists(), "suffix mismatch kept");
    assert!(
        outside.join("precious").exists(),
        "symlink target untouched"
    );
    // Idempotent.
    sweep_dead_generation_stages(&root);
    assert!(root.join(&names[2]).exists());
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(target_os = "linux")]
fn stale_stage_sweep_protects_cross_namespace_and_recent_unscoped_stages() {
    let root = std::env::temp_dir().join(format!(
        "hawdb-stage-sweep-ns-{}-{}",
        std::process::id(),
        TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&root).unwrap();
    let dead = 4_194_303u32;
    assert!(
        !Path::new("/proc").join(dead.to_string()).exists(),
        "test pid unexpectedly alive"
    );
    let own = std::process::id();
    let foreign_scope = "00000000000000000000000000000000-1";
    let foreign_recent = generation_stage_dir_name_with_scope(dead, 10, Some(foreign_scope));
    let foreign_pid_collision = generation_stage_dir_name_with_scope(own, 11, Some(foreign_scope));
    let foreign_active_inner = generation_stage_dir_name_with_scope(dead, 12, Some(foreign_scope));
    let unscoped_recent = generation_stage_dir_name_with_scope(dead, 13, None);
    let unscoped_live = generation_stage_dir_name_with_scope(1, 14, None);
    let own_same_ns = generation_stage_dir_name(own, 15);
    let foreign_stale = generation_stage_dir_name_with_scope(dead, 16, Some(foreign_scope));
    let unscoped_stale = generation_stage_dir_name_with_scope(dead, 17, None);

    for name in [
        &foreign_recent,
        &foreign_pid_collision,
        &foreign_active_inner,
        &unscoped_recent,
        &unscoped_live,
        &own_same_ns,
        &foreign_stale,
        &unscoped_stale,
    ] {
        fs::create_dir_all(root.join(name).join("inner")).unwrap();
        fs::write(root.join(name).join("inner/f"), b"x").unwrap();
    }

    let stale_time = SystemTime::now() - STAGE_STALE_GRACE_PERIOD - Duration::from_secs(60);
    // Old stage directory with a recently touched inner file must stay kept.
    std::fs::File::open(root.join(&foreign_active_inner))
        .unwrap()
        .set_modified(stale_time)
        .unwrap();
    std::fs::File::open(root.join(&foreign_active_inner).join("inner"))
        .unwrap()
        .set_modified(stale_time)
        .unwrap();
    // Stages whose directory and all inner entries aged past the grace window
    // are reclaimed even across namespaces.
    for stale_name in [&foreign_stale, &unscoped_stale] {
        let dir = root.join(stale_name);
        std::fs::File::open(dir.join("inner/f"))
            .unwrap()
            .set_modified(stale_time)
            .unwrap();
        std::fs::File::open(dir.join("inner"))
            .unwrap()
            .set_modified(stale_time)
            .unwrap();
        std::fs::File::open(&dir)
            .unwrap()
            .set_modified(stale_time)
            .unwrap();
    }

    sweep_dead_generation_stages(&root);

    assert!(
        root.join(&foreign_recent).exists(),
        "recent cross-namespace stage with non-existent local pid must be kept"
    );
    assert!(
        root.join(&foreign_pid_collision).exists(),
        "recent cross-namespace stage colliding with own pid must be kept"
    );
    assert!(
        root.join(&foreign_active_inner).exists(),
        "cross-namespace stage with recently updated inner file must be kept"
    );
    assert!(
        root.join(&unscoped_recent).exists(),
        "recently touched unscoped stage with non-existent local pid must be kept"
    );
    assert!(root.join(&unscoped_live).exists(), "live unscoped kept");
    assert!(root.join(&own_same_ns).exists(), "own same-ns kept");
    assert!(
        !root.join(&foreign_stale).exists(),
        "stale cross-namespace stage past grace window must be swept"
    );
    assert!(
        !root.join(&unscoped_stale).exists(),
        "stale unscoped stage with dead local pid past grace window must be swept"
    );

    // Once the remaining foreign/unscoped stages age past the grace window,
    // they are swept too, while locally live stages remain untouched.
    let future_now = SystemTime::now() + STAGE_STALE_GRACE_PERIOD + Duration::from_secs(60);
    sweep_dead_generation_stages_with(&root, future_now, STAGE_STALE_GRACE_PERIOD);

    assert!(!root.join(&foreign_recent).exists());
    assert!(!root.join(&foreign_pid_collision).exists());
    assert!(!root.join(&foreign_active_inner).exists());
    assert!(!root.join(&unscoped_recent).exists());
    assert!(root.join(&unscoped_live).exists());
    assert!(root.join(&own_same_ns).exists());

    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(target_os = "linux")]
fn generation_stage_dir_name_fits_preflight_capacity_and_round_trips() {
    let scoped = generation_stage_dir_name(u32::MAX, u64::MAX);
    assert!(
        scoped.capacity() <= 128,
        "stage name capacity {} exceeded 128",
        scoped.capacity()
    );
    let parsed = parse_generation_stage_dir_name(&scoped).expect("valid scoped stage name");
    assert_eq!(parsed.pid, u32::MAX);
    assert_eq!(parsed.scope, linux_pid_namespace_scope().as_deref());

    let unscoped = generation_stage_dir_name_with_scope(42, 7, None);
    let parsed_unscoped =
        parse_generation_stage_dir_name(&unscoped).expect("valid unscoped stage name");
    assert_eq!(parsed_unscoped.pid, 42);
    assert_eq!(parsed_unscoped.scope, None);
}
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
mod admitted_working;
#[cfg(feature = "full-text-search")]
mod bm25_windows;
#[cfg(feature = "full-text-search")]
mod candidate_budget;
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
mod delta_overlay;
#[cfg(feature = "full-text-search")]
mod lexical_dir_diag;
#[cfg(feature = "full-text-search")]
mod long_query;
mod reader_admission;
#[cfg(feature = "full-text-search")]
mod span_budget;
mod target_admission;
#[cfg(feature = "full-text-search")]
mod text_seed;
mod value_summary_bounds;
mod vector_segments;

use super::*;
use crate::{
    SearchFusionWeights, SearchLexicalFeasibilityCoverage, SearchLexicalFeasibilityMetrics,
    SearchLexicalProductionQualificationReport, SearchProjectionCleanupOptions,
};
use std::io::{Seek, SeekFrom};

fn load_artifact_closure(
    root: &Path,
    config: &SearchOutOfCoreConfig,
    analyzer_lexicon: &SearchAnalyzerLexicon,
    lexical_term_policy: SearchLexicalTermPolicy,
    lexical_source_policy: SearchLexicalSourcePolicy,
) -> Result<(
    SearchOutOfCoreManifestBody,
    Vec<SearchOutOfCoreSegmentReader>,
    mutation_run::MutationVisibility,
)> {
    let manifest_path = root.join(OUT_OF_CORE_MANIFEST_FILE);
    let manifest_bytes = read_bounded_file(&manifest_path, MAX_OUT_OF_CORE_MANIFEST_BYTES)?;
    let manifest = SearchOutOfCoreManifestBody::decode(&manifest_bytes)?;
    let closure = load_artifact_closure_for_manifest(
        root,
        config,
        analyzer_lexicon,
        lexical_term_policy,
        lexical_source_policy,
        manifest,
        None,
        None,
    )?;
    Ok((closure.manifest, closure.segments, closure.visibility))
}

static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

thread_local! {
    // Each libtest thread owns its fresh fixture domains through cleanup.
    // Existing unknown roots on Windows require conservative alias probes;
    // fixtures must not borrow another concurrent test's exhausted domain.
    static TEST_PROJECTS: std::cell::RefCell<Vec<hawdb_storage::file_descriptors::ProjectFileDescriptors>> = const { std::cell::RefCell::new(Vec::new()) };
}

pub(super) fn test_dir(name: &str) -> PathBuf {
    let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let path = crate::test_temp_dir().join(format!(
        "hawdb-search-out-of-core-{name}-{}-{sequence}",
        std::process::id()
    ));
    let files = hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire(
        &path,
        hawdb_storage::file_descriptors::DEFAULT_MAX_OPEN_FILES,
    )
    .unwrap();
    TEST_PROJECTS.with_borrow_mut(|owners| owners.push(files));
    path
}

pub(super) fn options(limit: usize, rank_window: Option<usize>) -> SearchQueryOptions {
    SearchQueryOptions {
        limit,
        offset: 0,
        rank_window,
        fusion_weights: SearchFusionWeights::default(),
        metadata_filters: BTreeMap::new(),
        policy_epoch: None,
    }
}

#[test]
fn resident_sidecar_producer_references_reject_installed_same_length_changes() {
    check_resident_producer_changes(0..3);
}

#[test]
fn resident_segment_and_lexical_producer_references_reject_installed_same_length_changes() {
    check_resident_producer_changes(3..7);
}

#[test]
fn resident_generation_snapshot_reference_rejects_installed_same_length_changes() {
    check_resident_producer_changes(7..8);
}

fn check_resident_producer_changes(artifacts: std::ops::Range<usize>) {
    for artifact in artifacts {
        let path = test_dir("resident-sidecar-producer-reference");
        let mut index = SearchIndex::open(&path).unwrap();
        index.upsert(document(0, "team")).unwrap();
        index.checkpoint().unwrap();
        let selected = fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
        AFTER_RESIDENT_SIDECARS.with(|hook| hook.set(Some(artifact)));
        let error = index.checkpoint().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("differs from its producer reference"),
            "artifact {artifact}: {error}"
        );
        assert_eq!(
            fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
            selected
        );
        assert_eq!(
            SearchOutOfCoreReader::open(&path).unwrap().document_count(),
            1
        );
        index.checkpoint().unwrap();
        let bytes = fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
        let manifest = SearchOutOfCoreManifestBody::decode(&bytes).unwrap();
        let segment = &manifest.segments[0];
        let lexical_payload =
            crate::lexical_projection::artifact_file(segment.objects.lexical_generation);
        for (name, object) in [
            (&segment.descriptor_file, segment.objects.descriptor),
            (&segment.payload_file, segment.objects.payload),
            (
                &segment.lexical_manifest_file,
                segment.objects.lexical_manifest,
            ),
            (&lexical_payload, segment.objects.lexical_payload),
            (&segment.metadata_payload_file, segment.objects.metadata),
            (&segment.vector_payload_file, segment.objects.vector),
            (&segment.layout_file, segment.objects.layout),
        ] {
            assert_eq!(
                object,
                ArtifactObject::for_bytes(&fs::read(path.join(name)).unwrap())
            );
        }
        assert_eq!(
            SearchOutOfCoreReader::open(&path).unwrap().document_count(),
            1
        );
        drop(index);
        fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn bound_artifact_read_retains_one_encoded_buffer() {
    let _serial = crate::test_allocation::serial();
    let root = test_dir("bound-artifact-allocation");
    let path = root.join("artifact");
    // Cross the final geometric growth boundary of a large descriptor.
    let data = vec![b'x'; 17 * 1024 * 1024 + 4096];
    fs::write(&path, &data).unwrap();
    let checksum = checksum_bytes(&data);
    // Shared descriptor state and droppable test hooks are fixture owners,
    // so initialize them before tracking this read's encoded buffer.
    drop(
        read_bound_artifact(
            &path,
            data.len() as u64,
            checksum,
            64 * 1024 * 1024,
            "allocation fixture",
        )
        .unwrap(),
    );
    let baseline = crate::test_allocation::live();
    let (bytes, peak) = crate::test_allocation::measure(|| {
        read_bound_artifact(
            &path,
            data.len() as u64,
            checksum,
            64 * 1024 * 1024,
            "allocation fixture",
        )
        .unwrap()
    });
    assert_eq!(bytes, data);
    let peak = peak.saturating_sub(baseline);
    assert!(
        peak <= data.len() + 64 * 1024,
        "bound artifact retained {peak} allocated bytes for {} encoded bytes",
        data.len()
    );
    drop(bytes);
    assert_eq!(crate::test_allocation::live(), baseline);
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(any(unix, windows))]
fn search_range_adapter_preserves_exact_reads_and_eof_errors() {
    let directory = test_dir("positioned-read-adapter");
    let path = directory.join("range.hawdb");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    file.write_all(b"abcdefgh").unwrap();
    let mut bytes = [0; 4];
    read_search_range(&file, 2, &mut bytes).unwrap();
    assert_eq!(&bytes, b"cdef");
    let error = read_search_range(&file, 6, &mut bytes).unwrap_err();
    #[cfg(unix)]
    assert_eq!(
        error,
        HawDBError::Storage("failed to fill whole buffer".to_string())
    );
    #[cfg(windows)]
    assert_eq!(
        error,
        HawDBError::Storage("search range read reached an unexpected EOF".to_string())
    );
    assert_eq!(
        read_search_range(&file, u64::MAX, &mut bytes).unwrap_err(),
        HawDBError::Storage("read range end overflows u64".to_string())
    );
    drop(file);
    fs::remove_file(path).unwrap();
    fs::remove_dir(directory).unwrap();
}

pub(super) fn document(number: usize, space: &str) -> SearchDocument {
    SearchDocument {
        id: format!("memory:{number:03}"),
        title: std::iter::repeat_n("graph", number % 3 + 1)
            .collect::<Vec<_>>()
            .join(" "),
        content: format!("storage memory document {number}"),
        embedding: Some(vec![number as f32 + 1.0, (16 - number) as f32]),
        metadata: BTreeMap::from([
            ("kind".to_string(), "memory".to_string()),
            ("external_id".to_string(), number.to_string()),
            ("space_id".to_string(), space.to_string()),
        ]),
    }
}

fn production_identity() -> crate::ProductionQualificationIdentity {
    crate::ProductionQualificationIdentity {
        source_revision: "test-revision".to_string(),
        rust_toolchain: "test-toolchain".to_string(),
        target_os: "linux".to_string(),
        target_arch: "x86_64".to_string(),
        enabled_features: vec!["full-text-search".to_string(), "vector-search".to_string()],
        durable_format_version: 1,
        schema_version: 1,
        configuration_digest: "test-config".to_string(),
        deployment_profile: "production-replica".to_string(),
        dataset_fingerprint: "test-dataset".to_string(),
        canonical_graph_commit_epoch: 42,
        policy_version: crate::PRODUCTION_QUALIFICATION_POLICY_VERSION,
    }
}

fn assert_search_parity(expected: &SearchResultSet, actual: &SearchResultSet) {
    assert_eq!(actual.total_hits, expected.total_hits);
    assert_eq!(
        actual.filtered_document_count,
        expected.filtered_document_count
    );
    assert_eq!(actual.hits.len(), expected.hits.len());
    for (actual, expected) in actual.hits.iter().zip(&expected.hits) {
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.vector_rank, expected.vector_rank);
        assert_eq!(actual.text_rank, expected.text_rank);
        assert!((actual.score - expected.score).abs() < 1e-12);
        assert!((actual.vector_score - expected.vector_score).abs() < 1e-12);
        assert!((actual.text_score - expected.text_score).abs() < 1e-12);
        assert_eq!(actual.matched_terms, expected.matched_terms);
        assert_eq!(actual.matched_spans, expected.matched_spans);
    }
}

#[test]
fn out_of_core_text_vector_and_hybrid_match_resident_search() {
    let path = test_dir("parity");
    let mut index = SearchIndex::open(&path).unwrap();
    for number in 0..12 {
        index.upsert(document(number, "team")).unwrap();
    }
    index.checkpoint().unwrap();
    let resident = SearchIndex::open(&path).unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(reader.document_count(), 12);
    assert_eq!(reader.resident_document_count(), 0);
    let hydrated = reader
        .hydrate_documents(&["memory:003".to_string(), "memory:001".to_string()])
        .unwrap();
    assert_eq!(
        hydrated
            .documents
            .iter()
            .map(|document| document.id.as_str())
            .collect::<Vec<_>>(),
        vec!["memory:003", "memory:001"]
    );
    assert_eq!(hydrated.metrics.hydrated_documents, 2);

    let query_embedding = [1.0, 0.5];
    let modes: &[(SearchMode, Option<usize>)] = &[
        #[cfg(feature = "full-text-search")]
        (SearchMode::Text, None),
        #[cfg(feature = "vector-search")]
        (SearchMode::Vector, None),
        #[cfg(all(feature = "full-text-search", feature = "vector-search"))]
        (SearchMode::Hybrid, Some(6)),
    ];
    for &(mode, rank_window) in modes {
        let options = options(5, rank_window);
        let expected = resident
            .try_search_with_options(
                "graph storage",
                Some(&query_embedding),
                mode,
                options.clone(),
            )
            .unwrap();
        let actual = reader
            .search_with_options("graph storage", Some(&query_embedding), mode, options)
            .unwrap();
        assert_search_parity(&expected, &actual.result);
        assert!(actual.metrics.hydrated_documents <= 5);
    }
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn out_of_core_text_search_uses_chinese_word_segmentation() {
    let path = test_dir("chinese-tokenization");
    let term = "\u{5206}\u{5e03}\u{5f0f}\u{7cfb}\u{7edf}";
    let mut index = SearchIndex::open(&path).unwrap();
    index
        .upsert(SearchDocument {
            id: "memory:cn".to_string(),
            title: "\u{73b0}\u{4ee3}\u{5206}\u{5e03}\u{5f0f}\u{7cfb}\u{7edf}\u{6570}\u{636e}\u{5e93}\u{8bbe}\u{8ba1}".to_string(),
            content: String::new(),
            embedding: None,
            metadata: BTreeMap::new(),
        })
        .unwrap();
    index.checkpoint().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();

    let output = reader
        .search_with_options(term, None, SearchMode::Text, options(10, None))
        .unwrap();

    assert_eq!(output.result.hits[0].id, "memory:cn");
    assert!(output.result.hits[0]
        .matched_terms
        .iter()
        .any(|token| token == term));
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn out_of_core_candidate_spill_applies_metadata_before_ranking() {
    let path = test_dir("metadata");
    let spill = path.join("spill");
    let mut index = SearchIndex::open(&path).unwrap();
    for number in 0..10 {
        let space = if number < 4 { "team" } else { "private" };
        index.upsert(document(number, space)).unwrap();
    }
    index.checkpoint().unwrap();
    let config = SearchOutOfCoreConfig {
        spill_directory: spill.clone(),
        ..SearchOutOfCoreConfig::default()
    };
    let reader = SearchOutOfCoreReader::open_with_config(&path, config).unwrap();
    let mut options = options(10, None);
    options
        .metadata_filters
        .insert("space_id".to_string(), "team".to_string());
    let output = reader
        .search_with_options("graph", None, SearchMode::Text, options)
        .unwrap();
    assert_eq!(output.result.filtered_document_count, 4);
    assert_eq!(output.result.total_hits, 4);
    assert_eq!(
        output.result.candidate_set.representation,
        "spilled_sorted_document_ids"
    );
    assert!(output.metrics.candidate_spill_bytes > 0);
    assert!(fs::read_dir(spill).unwrap().next().is_none());
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn out_of_core_filter_and_vector_scoring_do_not_hydrate_full_documents() {
    let path = test_dir("sidecar-read-paths");
    let mut index = SearchIndex::open(&path).unwrap();
    for number in 0..4 {
        index.upsert(document(number, "team")).unwrap();
    }
    index.checkpoint().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();

    let mut filtered = options(0, None);
    filtered
        .metadata_filters
        .insert("space_id".to_string(), "team".to_string());
    let text = reader
        .search_with_options("graph", None, SearchMode::Text, filtered)
        .unwrap();
    assert_eq!(text.result.total_hits, 4);
    assert!(text.metrics.metadata_segment_bytes_read > 0);
    assert_eq!(text.metrics.vector_segment_bytes_read, 0);
    assert_eq!(text.metrics.hydration_segment_bytes_read, 0);
    assert_eq!(text.metrics.peak_segment_document_bytes, 0);

    let vector = reader
        .search_with_options("", Some(&[1.0, 0.5]), SearchMode::Vector, options(0, None))
        .unwrap();
    assert_eq!(vector.result.total_hits, 4);
    assert_eq!(vector.metrics.metadata_segment_bytes_read, 0);
    assert!(vector.metrics.vector_segment_bytes_read > 0);
    assert_eq!(vector.metrics.hydration_segment_bytes_read, 0);
    assert_eq!(vector.metrics.peak_segment_document_bytes, 0);
    fs::remove_dir_all(path).unwrap();
}

/// Exact vector-only reads larger than a reader cap or their admitted
/// score entries are typed budget refusals, never storage faults (#1748).
#[test]
#[cfg(feature = "vector-search")]
fn out_of_core_exact_vector_window_and_hydration_caps_are_typed_budget_errors() {
    let path = test_dir("exact-vector-caps");
    let mut index = SearchIndex::open(&path).unwrap();
    for number in 0..4 {
        index.upsert(document(number, "team")).unwrap();
    }
    index.checkpoint().unwrap();
    let reader = SearchOutOfCoreReader::open_with_config(
        &path,
        SearchOutOfCoreConfig {
            max_score_entries: NonZeroUsize::new(8).unwrap(),
            max_hydrated_documents: NonZeroUsize::new(2).unwrap(),
            ..SearchOutOfCoreConfig::default()
        },
    )
    .unwrap();
    let exact = |limit: usize, rank_window: Option<usize>, working_bytes: usize| {
        reader
            .search_with_options_compressed_vector_projection_execution_options(
                "",
                Some(&[1.0, 0.5]),
                SearchMode::Vector,
                options(limit, rank_window),
                CompressedVectorSearchMode::Disabled,
                VectorSearchExecutionOptions::bounded(NonZeroUsize::MIN, working_bytes, None)
                    .with_exact_search(),
            )
            .unwrap_err()
    };
    let assert_entries = |error: HawDBError, budget: u64, option: &str, text: &str| {
        assert!(error.to_string().contains(text), "{error}");
        match error {
            HawDBError::ResourceBudgetExceeded(details) => {
                assert_eq!(details.resource, ResourceBudgetKind::MetadataEntries);
                assert_eq!(details.budget, budget, "{details:?}");
                assert_eq!(details.budget_option.as_str(), option, "{details:?}");
            }
            other => panic!("{other:?}"),
        }
    };
    assert_entries(
        exact(3, None, 1 << 20),
        2,
        "SearchOutOfCoreConfig.max_hydrated_documents",
        "search hydration requested 3 documents, exceeding 2",
    );
    assert_entries(
        exact(1, Some(9), 1 << 20),
        8,
        MAX_SCORE_ENTRIES_OPTION,
        "search rank window exceeds the admitted 8 score entries",
    );
    // 512 working bytes admit 512 / 128 / 2 = 2 scored documents.
    assert_entries(
        exact(2, None, 512),
        2,
        "VectorSearchExecutionOptions.max_working_bytes",
        "search vector uniqueness check requires more than 2 document ids",
    );
    let unhydrated = SearchOutOfCoreReader::open_with_config(
        &path,
        SearchOutOfCoreConfig {
            max_score_entries: NonZeroUsize::new(2).unwrap(),
            ..SearchOutOfCoreConfig::default()
        },
    )
    .unwrap();
    assert_entries(
        unhydrated
            .search_with_options("", Some(&[1.0, 0.5]), SearchMode::Vector, options(3, None))
            .unwrap_err(),
        2,
        MAX_SCORE_ENTRIES_OPTION,
        "search page window requires 3 score entries, exceeding 2",
    );
    // An admission below one score entry pair refuses the window itself.
    assert_entries(
        exact(1, None, 256),
        1,
        "VectorSearchExecutionOptions.max_working_bytes",
        "search vector uniqueness check requires more than 1 document ids",
    );
    assert_entries(
        exact(2, None, 256),
        1,
        "VectorSearchExecutionOptions.max_working_bytes",
        "search rank window exceeds the admitted 1 score entries",
    );
    fs::remove_dir_all(path).unwrap();
}

/// An offset and limit whose sum overflows is a caller mistake, not a
/// storage fault (#1754).
#[test]
#[cfg(feature = "full-text-search")]
fn out_of_core_offset_and_limit_overflow_is_a_semantic_error() {
    let path = test_dir("offset-limit-overflow");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let overflowing = SearchQueryOptions {
        offset: usize::MAX,
        ..options(1, None)
    };
    let error = reader
        .search_with_options("storage", None, SearchMode::Text, overflowing.clone())
        .unwrap_err();
    assert!(matches!(error, HawDBError::Semantic(_)), "{error:?}");
    let error = reader
        .search_candidates_with_options("storage", None, SearchMode::Text, overflowing)
        .unwrap_err();
    assert!(matches!(error, HawDBError::Semantic(_)), "{error:?}");
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

/// `diskann_graph_unavailable` means "DiskANN is configured but a layer has
/// no graph". A plain RaBitQ store scans exactly by design and a DiskANN
/// store navigates its graph; neither reports it. A DiskANN store with one
/// layer lacking a graph (a delta whose zero vector keeps the legacy
/// encoding) reports it.
#[test]
#[cfg(feature = "vector-search")]
fn diskann_graph_unavailable_is_reported_only_where_diskann_is_configured() {
    let code = |path: &Path| {
        let reader = SearchOutOfCoreReader::open(path).unwrap();
        reader
            .search_with_options_compressed_vector_projection_mode(
                "",
                Some(&[1.0, 0.5]),
                SearchMode::Vector,
                options(1, None),
                CompressedVectorSearchMode::Disabled,
            )
            .unwrap()
            .result
            .fallback_reason_codes
            .contains(&SearchFallbackReasonCode::DiskAnnGraphUnavailable)
    };
    for diskann in [false, true] {
        let path = test_dir("diskann-graph-unavailable");
        let mut index = SearchIndex::open(&path).unwrap();
        if !diskann {
            index.set_rabitq_projection_build_options(Default::default());
        }
        index.upsert(document(0, "team")).unwrap();
        index.checkpoint().unwrap();
        drop(index);
        assert!(!code(&path), "diskann = {diskann}");
    }
    // Mixed layers: a DiskANN base plus a delta whose all-zero vector keeps
    // the legacy RaBitQ encoding.
    let path = test_dir("diskann-graph-unavailable-mixed");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();
    drop(index);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta {
            upserts: vec![crate::SearchProjectionRow {
                kind: crate::SearchProjectionKind::Memory,
                external_id: "zero".into(),
                title: "zero".into(),
                body: "zero vector".into(),
                embedding: Some(vec![0.0, 0.0]),
                source_id: None,
                metadata: BTreeMap::new(),
            }],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(reader);
    assert!(code(&path));
}

#[test]
#[cfg(feature = "vector-search")]
fn out_of_core_vector_execution_options_enforce_memory_and_cancellation() {
    for diskann in [false, true] {
        check_vector_execution_options(diskann);
    }
}

#[cfg(feature = "vector-search")]
fn check_vector_execution_options(diskann: bool) {
    let path = test_dir("vector-execution-options");
    let mut index = SearchIndex::open(&path).unwrap();
    if !diskann {
        index.set_rabitq_projection_build_options(Default::default());
    }
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();

    let memory_error = reader
        .search_with_options_compressed_vector_projection_execution_options(
            "",
            Some(&[1.0, 0.5]),
            SearchMode::Vector,
            options(1, None),
            CompressedVectorSearchMode::Disabled,
            VectorSearchExecutionOptions::bounded(NonZeroUsize::MIN, 64, None),
        )
        .unwrap_err();
    if diskann {
        assert!(
            matches!(&memory_error, HawDBError::ResourceBudgetExceeded(details)
                if details.resource == hawdb_core::ResourceBudgetKind::MemoryBytes),
            "{memory_error:?}"
        );
    } else {
        assert!(
            matches!(&memory_error, HawDBError::ResourceBudgetExceeded(details)
                if details.resource == hawdb_core::ResourceBudgetKind::MetadataEntries
                    && details.budget == 0
                    && details.budget_option
                        == hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes),
            "{memory_error:?}"
        );
        assert!(memory_error
            .to_string()
            .contains("uniqueness check exceeds the admitted working memory"));
    }

    let cancellation = crate::RuntimeCancellationToken::new();
    let task_context = crate::RuntimeTaskContext::without_deadline(cancellation.clone());
    assert!(cancellation.cancel());
    let cancellation_error = reader
        .search_with_options_compressed_vector_projection_execution_options(
            "",
            Some(&[1.0, 0.5]),
            SearchMode::Vector,
            options(1, None),
            CompressedVectorSearchMode::Disabled,
            VectorSearchExecutionOptions::bounded(NonZeroUsize::MIN, 1024, Some(&task_context)),
        )
        .unwrap_err();
    assert!(cancellation_error.to_string().contains("cancelled"));
    fs::remove_dir_all(path).unwrap();
}

#[cfg(all(feature = "acl", feature = "full-text-search"))]
#[test]
fn out_of_core_acl_excludes_hidden_documents_from_bm25_candidates() {
    let path = test_dir("acl");
    let mut reference = SearchIndex::in_memory();
    let mut index = SearchIndex::open(&path).unwrap();
    for number in 0..2 {
        let allowed = document(number, "team");
        reference.upsert(allowed.clone()).unwrap();
        index.upsert(allowed).unwrap();
    }
    let mut hidden = document(9, "private");
    hidden.title = "graph graph graph graph graph graph".to_string();
    index.upsert(hidden).unwrap();
    index.checkpoint().unwrap();
    let expected = reference
        .try_search_with_options("graph", None, SearchMode::Text, options(10, None))
        .unwrap();
    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    reader.set_runtime_capabilities(
        RuntimeCapabilities::default().with(RuntimeCapability::AccessControl, true),
    );
    let actual = reader
        .search_with_options_access_control(
            "graph",
            None,
            SearchMode::Text,
            options(10, None),
            SearchAccessControlContext::visibility_scopes(7, "space_id", ["team"]),
        )
        .unwrap();
    assert_eq!(actual.result.total_hits, expected.total_hits);
    assert_eq!(actual.result.hits.len(), expected.hits.len());
    for (actual, expected) in actual.result.hits.iter().zip(&expected.hits) {
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.text_rank, expected.text_rank);
        assert_eq!(actual.matched_terms, expected.matched_terms);
        assert_eq!(actual.matched_spans, expected.matched_spans);
    }
    assert_eq!(actual.result.candidate_set.filtered_out_count, 1);
    fs::remove_dir_all(path).unwrap();
}

#[cfg(all(feature = "acl", feature = "full-text-search"))]
#[test]
fn out_of_core_access_control_caller_mistakes_are_semantic_errors() {
    let path = test_dir("acl-caller-mistakes");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();
    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    reader.set_runtime_capabilities(
        RuntimeCapabilities::default().with(RuntimeCapability::AccessControl, true),
    );
    let search = |policy_epoch, access_control| {
        reader.search_with_options_access_control(
            "graph",
            None,
            SearchMode::Text,
            SearchQueryOptions {
                policy_epoch,
                ..options(10, None)
            },
            access_control,
        )
    };
    // A matching epoch and a valid context still search.
    search(
        Some(7),
        SearchAccessControlContext::visibility_scopes(7, "space_id", ["team"]),
    )
    .unwrap();
    // A mismatched epoch or a malformed context is the caller's mistake,
    // not a storage fault (#1767).
    for (policy_epoch, access_control) in SearchAccessControlContext::invalid_requests_for_test() {
        let error = search(policy_epoch, access_control.clone()).unwrap_err();
        assert!(
            matches!(error, HawDBError::Semantic(_)),
            "{access_control:?}: {error:?}"
        );
    }
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn out_of_core_hydration_and_candidate_budgets_fail_closed() {
    let path = test_dir("budgets");
    let mut index = SearchIndex::open(&path).unwrap();
    let mut large = document(0, "team");
    large.content = "graph ".repeat(256);
    index.upsert(large).unwrap();
    index.checkpoint().unwrap();

    let hydration_config = SearchOutOfCoreConfig {
        max_hydrated_bytes: NonZeroU64::new(32).unwrap(),
        ..SearchOutOfCoreConfig::default()
    };
    let hydration_reader =
        SearchOutOfCoreReader::open_with_config(&path, hydration_config).unwrap();
    let error = hydration_reader
        .search_with_options("graph", None, SearchMode::Text, options(1, None))
        .unwrap_err();
    assert!(error.to_string().contains("search hydration requires"));
    assert!(matches!(
        error,
        HawDBError::ResourceBudgetExceeded(details)
            if details.budget_option == hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedBytes
    ));

    let span_config = SearchOutOfCoreConfig {
        max_matched_spans: NonZeroUsize::new(1).unwrap(),
        ..SearchOutOfCoreConfig::default()
    };
    let span_reader = SearchOutOfCoreReader::open_with_config(&path, span_config).unwrap();
    let span_output = span_reader
        .search_with_options("graph", None, SearchMode::Text, options(1, None))
        .unwrap();
    assert_eq!(span_output.result.hits.len(), 1);
    assert_eq!(span_output.result.hits[0].matched_spans.len(), 1);
    assert_eq!(
        span_output.result.hits[0].matched_terms,
        vec!["graph".to_string()]
    );

    let spill_config = SearchOutOfCoreConfig {
        spill_directory: path.join("spill-budget"),
        max_candidate_spill_bytes: NonZeroU64::new(1).unwrap(),
        ..SearchOutOfCoreConfig::default()
    };
    let spill_reader = SearchOutOfCoreReader::open_with_config(&path, spill_config).unwrap();
    let mut filtered = options(1, None);
    filtered
        .metadata_filters
        .insert("space_id".to_string(), "team".to_string());
    let error = spill_reader
        .search_with_options("graph", None, SearchMode::Text, filtered)
        .unwrap_err();
    assert!(error.to_string().contains("candidate spill requires"));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn out_of_core_segment_corruption_fails_during_late_hydration() {
    let path = test_dir("corruption");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let payload_path = path.join(
        &reader
            .manifest
            .segments
            .first()
            .expect("manifest has a segment")
            .payload_file,
    );
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(payload_path)
        .unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    #[cfg(feature = "full-text-search")]
    {
        let unhydrated = reader
            .search_with_options("graph", None, SearchMode::Text, options(0, None))
            .unwrap();
        assert_eq!(unhydrated.result.total_hits, 1);
        assert_eq!(unhydrated.metrics.hydration_segment_bytes_read, 0);
        let error = reader
            .search_with_options("graph", None, SearchMode::Text, options(1, None))
            .unwrap_err();
        assert!(error.to_string().contains("payload checksum mismatch"));
    }
    let error = reader
        .hydrate_documents(&[document(0, "team").id])
        .unwrap_err();
    assert!(error.to_string().contains("payload checksum mismatch"));
    drop(file);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn out_of_core_reader_rejects_duplicate_manifest_segment_ids() {
    let path = test_dir("multiple-manifest-segments");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();

    let manifest_path = path.join(OUT_OF_CORE_MANIFEST_FILE);
    let envelope: SearchOutOfCoreManifestEnvelope =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let mut body = envelope.body;
    let duplicate = body.segments[0].clone();
    body.segments.push(duplicate);
    let body_bytes = serde_json::to_vec(&body).unwrap();
    let bytes = serde_json::to_vec(&SearchOutOfCoreManifestEnvelope {
        body,
        checksum: checksum_bytes(&body_bytes),
    })
    .unwrap();
    fs::write(&manifest_path, bytes).unwrap();

    let error = SearchOutOfCoreReader::open(&path).unwrap_err();
    assert!(error.to_string().contains("duplicate segment ids"));
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn out_of_core_reader_and_generation_update_reject_duplicate_manifest_documents() {
    let path = test_dir("duplicate-segment-documents");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();

    let manifest_path = path.join(OUT_OF_CORE_MANIFEST_FILE);
    let envelope: SearchOutOfCoreManifestEnvelope =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let mut body = envelope.body;
    let mut duplicate = body.segments[0].clone();
    duplicate.segment_id = 1;
    body.segments.push(duplicate);
    body.document_count = 2;
    let body_bytes = serde_json::to_vec(&body).unwrap();
    let bytes = serde_json::to_vec(&SearchOutOfCoreManifestEnvelope {
        body,
        checksum: checksum_bytes(&body_bytes),
    })
    .unwrap();
    fs::write(&manifest_path, &bytes).unwrap();

    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let error = reader
        .search_with_options("graph", None, SearchMode::Text, options(1, None))
        .unwrap_err();
    assert!(error.to_string().contains("duplicate document"));
    let error = reader
        .hydrate_documents(&[document(0, "team").id])
        .unwrap_err();
    assert!(error.to_string().contains("duplicate document"));
    #[cfg(feature = "vector-search")]
    {
        let error = reader
            .search_with_options("", Some(&[1.0, 16.0]), SearchMode::Vector, options(1, None))
            .unwrap_err();
        assert!(error.to_string().contains("duplicate document"));
    }
    let error = SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta::default(),
        Default::default(),
    )
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("duplicate document content artifacts"));
    assert_eq!(fs::read(&manifest_path).unwrap(), bytes);
    fs::remove_dir_all(path).unwrap();
}

#[cfg(feature = "full-text-search")]
fn publish_two_artifact_manifest(
    path: &Path,
    initial_document: SearchDocument,
    next_document: SearchDocument,
) {
    publish_two_artifact_manifest_with_options(
        path,
        initial_document,
        Default::default(),
        next_document,
        Default::default(),
    );
}

#[cfg(feature = "full-text-search")]
fn publish_two_artifact_manifest_with_options(
    path: &Path,
    initial_document: SearchDocument,
    initial_options: SearchOutOfCoreGenerationBuildOptions,
    next_document: SearchDocument,
    next_options: SearchOutOfCoreGenerationBuildOptions,
) {
    publish_two_artifact_manifest_with_initial_documents(
        path,
        vec![initial_document],
        initial_options,
        next_document,
        next_options,
    );
}

#[cfg(feature = "full-text-search")]
fn publish_two_artifact_manifest_with_initial_documents(
    path: &Path,
    initial_documents: Vec<SearchDocument>,
    mut initial_options: SearchOutOfCoreGenerationBuildOptions,
    next_document: SearchDocument,
    mut next_options: SearchOutOfCoreGenerationBuildOptions,
) {
    // This family qualifies legacy layered RaBitQ, including mixed
    // quantization and budget fallback. Default graphs have their own CRUD
    // and pin/reopen family in generation_writer::tests::diskann.
    initial_options.vector_backend = None;
    next_options.vector_backend = None;
    let mut initial = SearchOutOfCoreGenerationWriter::create(path, initial_options).unwrap();
    for document in initial_documents {
        initial.push(document).unwrap();
    }
    initial.finish().unwrap();

    // Ordinary readers do not register GC pins. Retain an admitted private
    // capture until the combined manifest selects the first closure again.
    let initial_capture = {
        use crate::build_memory::read::{ReadAdmission, ReadPermit};
        let reader = SearchOutOfCoreReader::open(path).unwrap();
        let governor = crate::build_memory::read::tests::governor();
        let permit = governor
            .try_admit(
                hawdb_qos::RuntimeWorkRequest::background_maintenance(8 << 20)
                    .with_io_wave_slots(1),
            )
            .unwrap();
        let task = permit.bind_task_context(Default::default());
        let memory = crate::build_memory::BuildMemory::new(&task).unwrap();
        let admission = ReadAdmission {
            memory: &memory,
            task: &task,
            permit: ReadPermit::Governed(&permit),
        };
        admitted_root::open(admitted_root::OpenContext {
            root: path,
            config: reader.config.clone(),
            analyzer_lexicon: reader.analyzer_lexicon.clone(),
            lexical_term_policy: reader.lexical_term_policy,
            lexical_source_policy: reader.lexical_source_policy,
            admission: Some(&admission),
            project: Some(&reader._project_files),
            max_artifact_read_bytes: 32 << 20,
            publication: None,
            stationary: None,
            expected_stationary_manifest: None,
            allow_under_exclusive_migration: false,
        })
        .unwrap()
    };
    let manifest_path = path.join(OUT_OF_CORE_MANIFEST_FILE);
    let initial_manifest: SearchOutOfCoreManifestEnvelope =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let initial_segment = initial_manifest
        .body
        .segments
        .into_iter()
        .next()
        .expect("initial manifest has one segment");

    let mut next = SearchOutOfCoreGenerationWriter::create(path, next_options).unwrap();
    next.push(next_document).unwrap();
    next.finish().unwrap();
    if let Some(name) = &initial_segment.rabitq_artifact_file {
        assert!(
            path.join(name).is_file(),
            "the captured first segment must survive replacement cleanup"
        );
    }

    let next_manifest: SearchOutOfCoreManifestEnvelope =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let mut body = next_manifest.body;
    let mut next_segment = body.segments.pop().expect("next manifest has one segment");
    next_segment.segment_id = 1;
    body.segments = vec![initial_segment, next_segment];
    body.document_count = body
        .segments
        .iter()
        .map(|segment| segment.document_count)
        .sum();
    body.documents_digest = body.segments.iter().fold(0, |digest, segment| {
        crate::lexical_projection::DocumentsDigest::combine(digest, segment.documents_digest)
    });
    let body_bytes = serde_json::to_vec(&body).unwrap();
    fs::write(
        &manifest_path,
        serde_json::to_vec(&SearchOutOfCoreManifestEnvelope {
            body,
            checksum: checksum_bytes(&body_bytes),
        })
        .unwrap(),
    )
    .unwrap();
    drop(initial_capture);
}

fn install_delete_mutation_run(
    path: &Path,
    document: &SearchDocument,
    target_segment_id: u64,
    run_generation: u64,
) {
    install_edited_mutation_run(path, document, target_segment_id, run_generation, |_| {});
}

#[cfg(feature = "full-text-search")]
fn install_delete_mutation_runs(
    path: &Path,
    targets: &[(&SearchDocument, u64)],
    run_generation: u64,
) {
    let reader = SearchOutOfCoreReader::open(path).unwrap();
    let entries = targets
        .iter()
        .map(|(document, target_segment_id)| {
            Ok(mutation_run::SearchMutationRunEntry {
                document_id: document.id.clone(),
                target_segment_id: *target_segment_id,
                operation: mutation_run::SearchMutationOperation::Delete,
                retraction: mutation_run::SearchMutationRetraction::from_document(
                    document,
                    &reader.segments[0].lexical_projection,
                    &SearchAnalyzerLexicon::default(),
                )?,
            })
        })
        .collect::<Result<Vec<_>>>()
        .unwrap();
    let manifest_path = path.join(OUT_OF_CORE_MANIFEST_FILE);
    let envelope: SearchOutOfCoreManifestEnvelope =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let mut manifest = envelope.body;
    let mut documents_digest = manifest.segments.iter().fold(0, |digest, segment| {
        crate::lexical_projection::DocumentsDigest::combine(digest, segment.documents_digest)
    });
    for entry in &entries {
        documents_digest = crate::lexical_projection::DocumentsDigest::replace(
            documents_digest,
            entry.retraction.documents_digest,
            0,
        );
    }
    let analyzer_digest = lexical_analyzer_digest(&SearchAnalyzerLexicon::default());
    let run_body =
        mutation_run::SearchMutationRunBody::new(manifest.generation, analyzer_digest, entries)
            .unwrap();
    let run_bytes = run_body.encode().unwrap();
    let run_file = mutation_run::artifact_file(run_generation);
    fs::write(path.join(&run_file), &run_bytes).unwrap();
    manifest.mutation_runs = vec![SearchOutOfCoreMutationRunManifest {
        object: ArtifactObject::for_bytes(&run_bytes),
        generation: manifest.generation,
        file: run_file,
        len: run_bytes.len() as u64,
        checksum: checksum_bytes(&run_bytes),
        entry_count: targets.len(),
        analyzer_digest,
    }];
    manifest.document_count = manifest.document_count.checked_sub(targets.len()).unwrap();
    manifest.documents_digest = documents_digest;
    let body_bytes = serde_json::to_vec(&manifest).unwrap();
    fs::write(
        manifest_path,
        serde_json::to_vec(&SearchOutOfCoreManifestEnvelope {
            body: manifest,
            checksum: checksum_bytes(&body_bytes),
        })
        .unwrap(),
    )
    .unwrap();
}

fn install_edited_mutation_run(
    path: &Path,
    document: &SearchDocument,
    target_segment_id: u64,
    run_generation: u64,
    edit: impl FnOnce(&mut mutation_run::SearchMutationRunEntry),
) {
    let reader = SearchOutOfCoreReader::open(path).unwrap();
    let mut entry = mutation_run::SearchMutationRunEntry {
        document_id: document.id.clone(),
        target_segment_id,
        operation: mutation_run::SearchMutationOperation::Delete,
        retraction: mutation_run::SearchMutationRetraction::from_document(
            document,
            &reader.segments[0].lexical_projection,
            &SearchAnalyzerLexicon::default(),
        )
        .unwrap(),
    };
    edit(&mut entry);
    // Recompute both envelope checksums and the manifest aggregate identity.
    // Invalid fixtures must reach target verification, not fail a checksum.
    let document_digest = entry.retraction.documents_digest;
    let manifest_path = path.join(OUT_OF_CORE_MANIFEST_FILE);
    let envelope: SearchOutOfCoreManifestEnvelope =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let mut manifest = envelope.body;
    manifest.generation = run_generation;
    let analyzer_digest = lexical_analyzer_digest(&SearchAnalyzerLexicon::default());
    let run_body =
        mutation_run::SearchMutationRunBody::new(manifest.generation, analyzer_digest, vec![entry])
            .unwrap();
    let run_bytes = run_body.encode().unwrap();
    let run_file = mutation_run::artifact_file(manifest.generation);
    fs::write(path.join(&run_file), &run_bytes).unwrap();
    manifest.mutation_runs = vec![SearchOutOfCoreMutationRunManifest {
        object: ArtifactObject::for_bytes(&run_bytes),
        generation: manifest.generation,
        file: run_file,
        len: run_bytes.len() as u64,
        checksum: checksum_bytes(&run_bytes),
        entry_count: 1,
        analyzer_digest,
    }];
    manifest.document_count = manifest.document_count.checked_sub(1).unwrap();
    manifest.documents_digest = crate::lexical_projection::DocumentsDigest::replace(
        manifest.segments.iter().fold(0, |digest, segment| {
            crate::lexical_projection::DocumentsDigest::combine(digest, segment.documents_digest)
        }),
        document_digest,
        0,
    );
    let body_bytes = serde_json::to_vec(&manifest).unwrap();
    fs::write(
        manifest_path,
        serde_json::to_vec(&SearchOutOfCoreManifestEnvelope {
            body: manifest,
            checksum: checksum_bytes(&body_bytes),
        })
        .unwrap(),
    )
    .unwrap();
}

#[test]
fn out_of_core_reader_validates_mutation_run_artifact_closure() {
    let path = test_dir("mutation-run-artifact-closure");
    let document = document(0, "team");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document.clone()).unwrap();
    index.checkpoint().unwrap();
    let old_reader = SearchOutOfCoreReader::open(&path).unwrap();
    install_delete_mutation_run(&path, &document, 0, 2);

    // Integrity/cleanup and the public reader must agree on the complete
    // closure: the deleted physical version is retained for target-bound
    // validation but is not visible through hydration or search.
    let manifest: SearchOutOfCoreManifestEnvelope =
        serde_json::from_slice(&fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap()).unwrap();
    let limited = SearchOutOfCoreReader::open_with_config(
        &path,
        SearchOutOfCoreConfig {
            max_mutation_run_bytes: NonZeroU64::new(manifest.body.mutation_runs[0].len - 1)
                .unwrap(),
            ..SearchOutOfCoreConfig::default()
        },
    )
    .unwrap_err();
    assert!(limited
        .to_string()
        .contains("mutation-run artifact exceeds the configured read budget"));
    let reopened = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(reopened.document_count(), 0);
    assert!(reopened
        .hydrate_documents(std::slice::from_ref(&document.id))
        .is_err());
    let (validated, _, _) = load_artifact_closure(
        &path,
        &SearchOutOfCoreConfig::default(),
        &SearchAnalyzerLexicon::default(),
        SearchLexicalTermPolicy::default(),
        SearchLexicalSourcePolicy::default(),
    )
    .unwrap();
    assert_eq!(validated.document_count, 0);
    let generations = published_artifact_generations(&path, &SearchAnalyzerLexicon::default())
        .unwrap()
        .unwrap();
    assert_eq!(generations.active_generation, 2);
    assert_eq!(generations.lexical_generations, BTreeSet::from([1]));
    assert_eq!(generations.out_of_core_generations, BTreeSet::from([1]));
    assert_eq!(generations.mutation_run_generations, BTreeSet::from([2]));

    let cleanup = index.retry_projection_cleanup(SearchProjectionCleanupOptions::default());
    assert_eq!(cleanup.generation_discovery_failures, 0);
    assert!(!cleanup.retry_required, "{cleanup:?}");
    assert!(path.join(&manifest.body.mutation_runs[0].file).is_file());
    assert_eq!(
        old_reader
            .hydrate_documents(std::slice::from_ref(&document.id))
            .unwrap()
            .documents,
        vec![document.clone()]
    );

    fs::write(
        path.join(&manifest.body.mutation_runs[0].file),
        b"corrupt mutation run",
    )
    .unwrap();
    let error = SearchOutOfCoreReader::open(&path).unwrap_err();
    assert!(error
        .to_string()
        .contains("mutation-run artifact length or checksum mismatch"));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn mutation_publication_recovery_ignores_orphaned_run_after_manifest_failure() {
    let path = test_dir("mutation-publication-recovery");
    let document = document(0, "team");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document.clone()).unwrap();
    index.checkpoint().unwrap();

    install_delete_mutation_run(&path, &document, 0, 2);
    let active_manifest = path.join(OUT_OF_CORE_MANIFEST_FILE);
    let published = fs::read(&active_manifest).unwrap();
    let envelope: SearchOutOfCoreManifestEnvelope = serde_json::from_slice(&published).unwrap();
    let mutation_run = envelope.body.mutation_runs[0].file.clone();
    fs::copy(
        path.join(&mutation_run),
        path.join(mutation_run::artifact_file(3)),
    )
    .unwrap();

    // A process crash after the run file is durable but before the
    // manifest publish must leave the previous committed generation
    // selectable. Recovery must not infer a mutation closure from the
    // orphaned artifact alone.
    fs::write(&active_manifest, b"torn manifest tail").unwrap();
    drop(index);
    let mut retry = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    retry.push(document.clone()).unwrap();
    let report = retry.finish().unwrap();
    assert_eq!(report.generation, 2);
    let recovered = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(recovered.generation(), 2);
    assert_eq!(recovered.document_count(), 1);
    assert_eq!(
        recovered
            .hydrate_documents(std::slice::from_ref(&document.id))
            .unwrap()
            .documents,
        vec![document]
    );
    drop(recovered);

    assert!(path.join(mutation_run::artifact_file(3)).exists());
    let active: SearchOutOfCoreManifestEnvelope =
        serde_json::from_slice(&fs::read(&active_manifest).unwrap()).unwrap();
    assert!(active
        .body
        .mutation_runs
        .iter()
        .all(|run| run.generation != 3));
    fs::remove_dir_all(path).unwrap();
}

// Test the shared read implementation through the public constructor. The
// mutation writer and compaction lifecycle remain covered separately.
#[cfg(feature = "full-text-search")]
fn mutation_reader_for_test(path: &Path) -> SearchOutOfCoreReader {
    SearchOutOfCoreReader::open(path).unwrap()
}

#[test]
#[cfg(feature = "full-text-search")]
fn reader_refresh_validates_only_new_retractions_without_compaction() {
    let path = test_dir("refresh-uncompacted-history");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    writer.push(document(0, "team")).unwrap();
    writer.push(document(1, "team")).unwrap();
    writer.finish().unwrap();
    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    let original = reader.primary_segment().clone();
    for round in 0..24 {
        let row = crate::SearchProjectionRow {
            kind: crate::SearchProjectionKind::Memory,
            external_id: "000".into(),
            title: format!("graph revision {round}"),
            body: "graph refresh history ".repeat(32),
            embedding: Some(vec![1.0, round as f32]),
            source_id: None,
            metadata: BTreeMap::new(),
        };
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            crate::SearchProjectionDelta {
                upserts: vec![row.clone()],
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
        let report = reader.refresh().unwrap();
        assert!(report.generation_changed);
        assert_eq!(report.validated_retractions, 1);
        assert_eq!(report.reused_retractions, round);
        assert_eq!(report.opened_content_segments, 1);
        assert_eq!(report.reused_content_segments, round + 1);
        assert!(std::ptr::eq(
            &original.payload,
            &reader.primary_segment().payload
        ));
        assert!(std::ptr::eq(
            &original.descriptor,
            &reader.primary_segment().descriptor
        ));
        assert!(std::ptr::eq(
            &original.layout,
            &reader.primary_segment().layout
        ));
        assert_eq!(reader.manifest.mutation_runs.len(), round + 1);
        assert_eq!(reader.document_count(), 2);
        assert_eq!(
            reader
                .hydrate_documents(&["memory:000".into()])
                .unwrap()
                .documents,
            vec![row.into_document()]
        );
        let fresh = SearchOutOfCoreReader::open(&path).unwrap();
        assert_search_parity(
            &fresh
                .search_with_options("graph", None, SearchMode::Text, options(10, None))
                .unwrap()
                .result,
            &reader
                .search_with_options("graph", None, SearchMode::Text, options(10, None))
                .unwrap()
                .result,
        );
        let unchanged = reader.refresh().unwrap();
        assert!(!unchanged.generation_changed);
        assert_eq!(unchanged.validated_retractions, 0);
        assert_eq!(unchanged.reused_retractions, round + 1);
        assert_eq!(unchanged.opened_content_segments, 0);
        assert_eq!(unchanged.reused_content_segments, round + 2);
    }
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn reader_refresh_rejects_fabricated_new_retractions_and_retains_its_pin() {
    let path = test_dir("refresh-fabricated-target");
    let old = document(0, "team");
    publish_two_artifact_manifest(&path, old.clone(), document(1, "team"));
    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    let generation = reader.generation();
    let expected = reader
        .search_with_options("graph", None, SearchMode::Text, options(10, None))
        .unwrap()
        .result;
    install_edited_mutation_run(&path, &old, 0, generation + 1, |entry| {
        entry.document_id = "memory:missing".into();
    });
    let error = reader.refresh().unwrap_err();
    assert!(
        error.to_string().contains("target document is absent"),
        "{error}"
    );
    assert_eq!(reader.generation(), generation);
    assert_search_parity(
        &expected,
        &reader
            .search_with_options("graph", None, SearchMode::Text, options(10, None))
            .unwrap()
            .result,
    );
    assert!(SearchOutOfCoreReader::open(&path).is_err());
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn reader_refresh_revalidates_a_changed_run_at_a_known_run_generation() {
    let path = test_dir("refresh-changed-run-identity");
    let old = document(0, "team");
    publish_two_artifact_manifest(&path, old.clone(), document(1, "team"));
    install_delete_mutation_run(&path, &old, 0, 3);
    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    let generation = reader.generation();
    let mut manifest = reader.manifest.clone();
    let reference = &mut manifest.mutation_runs[0];
    let mut entry = reader.visibility.retractions().next().unwrap().clone();
    entry.retraction.lexical_document_len += 1;
    let bytes = mutation_run::SearchMutationRunBody::new(
        reference.generation,
        reference.analyzer_digest,
        vec![entry],
    )
    .unwrap()
    .encode()
    .unwrap();
    // Keep the run generation, target and aggregate document identity. Only
    // the immutable run fingerprint changes in this corruption fixture.
    fs::write(path.join(&reference.file), &bytes).unwrap();
    reference.len = bytes.len() as u64;
    reference.object = ArtifactObject::for_bytes(&bytes);
    reference.checksum = checksum_bytes(&bytes);
    manifest.generation += 1;
    fs::write(
        path.join(OUT_OF_CORE_MANIFEST_FILE),
        manifest.encode().unwrap(),
    )
    .unwrap();
    let error = reader.refresh().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not match its target document"),
        "{error}"
    );
    assert_eq!(reader.generation(), generation);
    assert_eq!(reader.document_count(), 1);
    assert!(SearchOutOfCoreReader::open(&path).is_err());
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn reader_refresh_revalidates_changed_content_references() {
    let path = test_dir("refresh-changed-content-reference");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    writer.push(document(0, "team")).unwrap();
    writer.finish().unwrap();
    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    let generation = reader.generation();
    let mut manifest = reader.manifest.clone();
    manifest.generation += 1;
    manifest.segments[0].payload_len += 1;
    manifest.segments[0].objects.payload.byte_length += 1;
    fs::write(
        path.join(OUT_OF_CORE_MANIFEST_FILE),
        manifest.encode().unwrap(),
    )
    .unwrap();
    assert!(reader.refresh().is_err());
    assert_eq!(reader.generation(), generation);
    assert!(SearchOutOfCoreReader::open(&path).is_err());
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn reader_refresh_rejects_missing_pinned_payload_and_lexical_paths() {
    let path = test_dir("refresh-missing-pinned-paths");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    writer.push(document(0, "team")).unwrap();
    writer.finish().unwrap();
    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    let generation = reader.generation();
    let files = [
        reader.manifest.segments[0].payload_file.clone(),
        crate::lexical_projection::artifact_file(
            reader.primary_segment().lexical_projection.generation(),
        ),
    ];
    for file in files {
        let original = path.join(file);
        let retained = path.join("retained-missing-artifact");
        fs::rename(&original, &retained).unwrap();
        assert!(reader.refresh().is_err());
        let mut manifest = reader.manifest.clone();
        manifest.generation += 1;
        fs::write(
            path.join(OUT_OF_CORE_MANIFEST_FILE),
            manifest.encode().unwrap(),
        )
        .unwrap();
        assert!(reader.refresh().is_err());
        assert_eq!(reader.generation(), generation);
        fs::rename(retained, original).unwrap();
        fs::write(
            path.join(OUT_OF_CORE_MANIFEST_FILE),
            reader.manifest.encode().unwrap(),
        )
        .unwrap();
    }
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "vector-search")]
fn reader_refresh_revalidates_changed_global_embedding_identity() {
    let path = test_dir("refresh-embedding-identity");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    writer.push(document(0, "team")).unwrap();
    let report = writer.finish().unwrap();
    assert!(report.rabitq_artifact_bytes > 0);
    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    let generation = reader.generation();
    for field in 0..3 {
        let mut manifest = reader.manifest.clone();
        manifest.generation += 1;
        match field {
            0 => manifest.embedding_model = Some("changed-model".into()),
            1 => manifest.embedding_version = Some("changed-version".into()),
            2 => manifest.embedding_dimension = Some(3),
            _ => unreachable!(),
        }
        fs::write(
            path.join(OUT_OF_CORE_MANIFEST_FILE),
            manifest.encode().unwrap(),
        )
        .unwrap();
        let error = reader.refresh().unwrap_err();
        assert!(error.to_string().contains("identity"), "{error}");
        assert_eq!(reader.generation(), generation);
        assert!(SearchOutOfCoreReader::open(&path).is_err());
    }
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn reader_refresh_rejects_regressed_and_reused_head_generations() {
    let path = test_dir("refresh-head-identity");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    writer.push(document(0, "team")).unwrap();
    writer.finish().unwrap();
    let manifest_path = path.join(OUT_OF_CORE_MANIFEST_FILE);
    let old_bytes = fs::read(&manifest_path).unwrap();
    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta {
            deletes: vec![document(0, "team").id],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    reader.refresh().unwrap();
    let generation = reader.generation();
    let current_bytes = fs::read(&manifest_path).unwrap();
    fs::write(&manifest_path, old_bytes).unwrap();
    let error = reader.refresh().unwrap_err();
    assert!(
        error.to_string().contains("durable head regressed"),
        "{error}"
    );
    assert_eq!(reader.generation(), generation);
    let mut changed = SearchOutOfCoreManifestBody::decode(&current_bytes).unwrap();
    changed.source_graph_commit_epoch = Some(123);
    fs::write(&manifest_path, changed.encode().unwrap()).unwrap();
    let error = reader.refresh().unwrap_err();
    assert!(
        error.to_string().contains("changed an existing generation"),
        "{error}"
    );
    assert_eq!(reader.generation(), generation);
    fs::write(&manifest_path, current_bytes).unwrap();
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn mutation_publication_replacements_match_rebuild_and_can_delete_to_empty() {
    let path = test_dir("mutation-replace-publication");
    let merged_path = test_dir("mutation-replace-publication-merged");
    let old = document(0, "team");
    publish_two_artifact_manifest_with_initial_documents(
        &path,
        vec![old.clone(), document(1, "team")],
        Default::default(),
        document(2, "team"),
        Default::default(),
    );
    install_delete_mutation_run(&path, &old, 0, 3);
    let reader = mutation_reader_for_test(&path);
    let row = |id: &str, body: &str| crate::SearchProjectionRow {
        kind: crate::SearchProjectionKind::Memory,
        external_id: id.into(),
        title: "graph replacement".into(),
        body: body.into(),
        embedding: Some(vec![1.0, 0.0]),
        source_id: None,
        metadata: BTreeMap::new(),
    };
    let revived = row("000", "new graph version");
    let replacement = row("001", "updated graph memory");
    let (delta, _, _) = SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta {
            upserts: vec![replacement.clone(), revived.clone()],
            deletes: vec!["memory:002".into()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    assert_eq!(delta.before_document_count, 2);
    assert_eq!(delta.after_document_count, 2);
    assert_eq!(delta.deleted_documents, 1);
    let current = mutation_reader_for_test(&path);
    let mut merged =
        SearchOutOfCoreGenerationWriter::create(&merged_path, Default::default()).unwrap();
    merged.push(revived.clone().into_document()).unwrap();
    merged.push(replacement.into_document()).unwrap();
    merged.finish().unwrap();
    let merged = SearchOutOfCoreReader::open(&merged_path).unwrap();
    let expected = merged
        .search_with_options("graph", None, SearchMode::Text, options(10, None))
        .unwrap();
    let actual = current
        .search_with_options("graph", None, SearchMode::Text, options(10, None))
        .unwrap();
    assert_search_parity(&expected.result, &actual.result);
    let latest = row("001", "latest graph revision");
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &current,
        crate::SearchProjectionDelta {
            upserts: vec![latest.clone()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    let replaced = mutation_reader_for_test(&path);
    assert_eq!(
        replaced
            .hydrate_documents(&["memory:001".into()])
            .unwrap()
            .documents,
        vec![latest.into_document()]
    );
    assert_eq!(replaced.manifest.mutation_runs.len(), 3);
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &replaced,
        crate::SearchProjectionDelta {
            deletes: vec!["memory:000".into(), "memory:001".into()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    let empty = mutation_reader_for_test(&path);
    assert_eq!(empty.document_count(), 0);
    assert_eq!(empty.manifest.documents_digest, 0);
    assert!(empty
        .search_with_options("graph", None, SearchMode::Text, options(10, None))
        .unwrap()
        .result
        .hits
        .is_empty());
    drop(empty);
    drop(replaced);
    drop(current);
    drop(reader);
    drop(merged);
    fs::remove_dir_all(path).unwrap();
    fs::remove_dir_all(merged_path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn mutation_publication_budget_and_cancel_leave_active_manifest_unchanged() {
    let path = test_dir("mutation-publication-rejection");
    let old = document(0, "team");
    publish_two_artifact_manifest(&path, old.clone(), document(1, "team"));
    install_delete_mutation_run(&path, &old, 0, 3);
    let before = fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let delta = || crate::SearchProjectionDelta {
        deletes: vec!["memory:001".into()],
        ..Default::default()
    };
    let mut reader = mutation_reader_for_test(&path);
    reader.config.max_mutation_run_bytes = NonZeroU64::MIN;
    assert!(
        SearchOutOfCoreGenerationWriter::prepare_delta(&reader, delta(), Default::default())
            .unwrap_err()
            .to_string()
            .contains("mutation term spill exceeds byte admission")
    );
    assert_eq!(
        fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    reader.config.max_mutation_run_bytes = SearchOutOfCoreConfig::default().max_mutation_run_bytes;
    reader.config.max_mutation_working_bytes = NonZeroU64::MIN;
    assert!(
        SearchOutOfCoreGenerationWriter::prepare_delta(&reader, delta(), Default::default())
            .unwrap_err()
            .to_string()
            .contains("mutation-run working set")
    );
    assert_eq!(
        fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    reader.config.max_mutation_working_bytes =
        SearchOutOfCoreConfig::default().max_mutation_working_bytes;
    let token = crate::RuntimeCancellationToken::new();
    let task = crate::RuntimeTaskContext::without_deadline(token.clone());
    let update = SearchOutOfCoreGenerationWriter::prepare_delta_with_context(
        &reader,
        delta(),
        Default::default(),
        task,
    )
    .unwrap();
    assert!(token.cancel());
    assert!(update
        .finish()
        .unwrap_err()
        .to_string()
        .contains("cancelled"));
    assert_eq!(
        fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    drop(reader);
    let reopened = mutation_reader_for_test(&path);
    assert_eq!(reopened.document_count(), 1);
    drop(reopened);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn mutation_delete_publication_reuses_content_and_repeated_delete_is_a_noop() {
    let path = test_dir("mutation-delete-publication");
    let old = document(0, "team");
    let deleted = document(1, "team");
    let live = document(2, "team");
    publish_two_artifact_manifest_with_initial_documents(
        &path,
        vec![old.clone(), deleted.clone()],
        Default::default(),
        live.clone(),
        Default::default(),
    );
    install_delete_mutation_run(&path, &old, 0, 3);
    let reader = mutation_reader_for_test(&path);
    let physical = serde_json::to_vec(&reader.manifest.segments).unwrap();
    let corpus_artifact_bytes: u64 = reader
        .manifest
        .segments
        .iter()
        .map(|segment| {
            segment
                .descriptor_len
                .saturating_add(segment.payload_len)
                .saturating_add(segment.metadata_payload_len)
                .saturating_add(segment.vector_payload_len)
                .saturating_add(segment.layout_len)
                .saturating_add(segment.lexical_manifest_len)
                .saturating_add(segment.rabitq_artifact_len.unwrap_or_default())
        })
        .sum();
    let before_payloads: Vec<_> = reader
        .manifest
        .segments
        .iter()
        .map(|segment| {
            (
                segment.payload_file.clone(),
                fs::read(path.join(&segment.payload_file)).unwrap(),
            )
        })
        .collect();
    let prepare = |reader: &SearchOutOfCoreReader| {
        SearchOutOfCoreGenerationWriter::prepare_delta(
            reader,
            crate::SearchProjectionDelta {
                deletes: vec![deleted.id.clone(), "memory:missing".into()],
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
    };
    let update = prepare(&reader);
    let stale = prepare(&reader);
    assert_eq!(update.delta_report().deleted_documents, 1);
    assert_eq!(update.source_read_metrics().hydrated_documents, 0);
    assert_eq!(update.source_read_metrics().streamed_documents, 1);
    let (_, build, _) = update.finish().unwrap();
    assert_eq!(build.document_count, 1);
    assert_eq!(build.document_payload_bytes, 0);
    assert_eq!(build.lexical_artifact_bytes, 0);
    // The tiny fixture's binary vector sidecars make the corpus about as
    // small as one manifest, so compare the rewritten content bytes instead.
    let rewritten = build.descriptor_bytes
        + build.metadata_payload_bytes
        + build.vector_payload_bytes
        + build.rabitq_artifact_bytes;
    assert!(
        rewritten == 0,
        "delete-only checkpoint rewrote the corpus: {rewritten} of {corpus_artifact_bytes}"
    );
    assert!(stale
        .finish()
        .unwrap_err()
        .to_string()
        .contains("base changed"));
    let reopened = mutation_reader_for_test(&path);
    assert_eq!(
        serde_json::to_vec(&reopened.manifest.segments).unwrap(),
        physical
    );
    assert_eq!(reopened.manifest.mutation_runs.len(), 2);
    assert_eq!(
        build.generation_bytes,
        build.manifest_bytes + reopened.manifest.mutation_runs[1].len
    );
    assert_eq!(
        reopened
            .hydrate_documents(std::slice::from_ref(&live.id))
            .unwrap()
            .documents,
        vec![live.clone()]
    );
    assert!(reopened
        .hydrate_documents(std::slice::from_ref(&deleted.id))
        .is_err());
    for (name, bytes) in before_payloads {
        assert_eq!(fs::read(path.join(name)).unwrap(), bytes);
    }
    let repeated = prepare(&reopened);
    assert_eq!(repeated.delta_report().deleted_documents, 0);
    assert_eq!(repeated.source_read_metrics().hydrated_documents, 0);
    let (_, repeated_build, _) = repeated.finish().unwrap();
    let final_reader = mutation_reader_for_test(&path);
    assert_eq!(final_reader.manifest.mutation_runs.len(), 2);
    assert_eq!(
        repeated_build.generation_bytes,
        repeated_build.manifest_bytes
    );
    assert_eq!(final_reader.document_count(), 1);
    assert_eq!(
        serde_json::to_vec(&final_reader.manifest.segments).unwrap(),
        physical
    );
    drop(final_reader);
    drop(reopened);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn mutation_append_preserves_retractions_and_logical_identity() {
    let path = test_dir("mutation-append-preservation");
    let old = document(0, "team");
    let live = document(1, "team");
    publish_two_artifact_manifest(&path, old.clone(), live.clone());
    install_delete_mutation_run(&path, &old, 0, 3);
    let reader = mutation_reader_for_test(&path);
    let run = reader.manifest.mutation_runs[0].clone();
    let run_bytes = fs::read(path.join(&run.file)).unwrap();
    let appended = crate::SearchProjectionRow {
        kind: crate::SearchProjectionKind::Memory,
        external_id: "999".into(),
        title: "appended".into(),
        body: "graph memory".into(),
        embedding: None,
        source_id: None,
        metadata: BTreeMap::new(),
    };
    let update = SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta {
            upserts: vec![appended.clone()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    assert_eq!(update.source_read_metrics().hydrated_documents, 0);
    let (_, build, _) = update.finish().unwrap();
    assert_eq!(build.document_count, 2);
    let reopened = mutation_reader_for_test(&path);
    assert_eq!(reopened.manifest.mutation_runs.len(), 1);
    assert_eq!(reopened.manifest.mutation_runs[0].file, run.file);
    assert_eq!(fs::read(path.join(&run.file)).unwrap(), run_bytes);
    assert_eq!(reopened.manifest.embedding_dimension, Some(2));
    assert!(reopened
        .hydrate_documents(std::slice::from_ref(&old.id))
        .is_err());
    let ids = [live.id.clone(), "memory:999".into()];
    let output = reopened.hydrate_documents(&ids).unwrap();
    assert_eq!(output.documents, vec![live, appended.into_document()]);
    assert_eq!(reopened.document_count(), 2);
    assert!(!reopened.visibility.is_visible(0, &old.id));
    drop(reopened);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn mutation_rabitq_budget_fallback_is_exact_observable_and_failure_specific() {
    let path = test_dir("mutation-rabitq-budget-fallback");
    let old = document(0, "team");
    let unchanged = document(1, "team");
    let mut replacement = old.clone();
    replacement.content = "updated graph memory".into();
    replacement.embedding = Some(vec![16.0, 1.0]);
    publish_two_artifact_manifest_with_initial_documents(
        &path,
        vec![old.clone(), unchanged],
        Default::default(),
        replacement,
        Default::default(),
    );
    install_edited_mutation_run(&path, &old, 0, 3, |entry| {
        entry.operation = mutation_run::SearchMutationOperation::Replace
    });
    let mut reader = mutation_reader_for_test(&path);
    reader.config.max_vector_candidates = NonZeroUsize::new(4).unwrap();
    // Enough for the retained headers and scalar scoring of two live IDs,
    // but only one byte remains for the ordinal allowlist plus its block.
    let budget = vector_serving::candidate_working_bytes(4).unwrap() + 1;
    reader.config.max_vector_search_working_bytes = NonZeroUsize::new(budget).unwrap();
    let search = |reader: &SearchOutOfCoreReader, mode| {
        reader.search_with_options_compressed_vector_projection_mode(
            "",
            Some(&[1.0, 16.0]),
            SearchMode::Vector,
            options(1, None),
            mode,
        )
    };
    let expected = search(&reader, CompressedVectorSearchMode::Disabled).unwrap();
    // The allowlist working set is a resource refusal naming the option
    // that bound it, not a storage fault (#1767).
    let assert_allowlist_refusal = |error: HawDBError, budget_option: &str| match error {
        HawDBError::ResourceBudgetExceeded(details) => {
            assert_eq!(details.resource, ResourceBudgetKind::MemoryBytes);
            assert_eq!(details.budget_option.as_str(), budget_option, "{details:?}");
            assert!(details.requested > details.budget, "{details:?}");
        }
        other => panic!("{other:?}"),
    };
    assert_allowlist_refusal(
        search(&reader, CompressedVectorSearchMode::Required).unwrap_err(),
        "SearchOutOfCoreConfig.max_vector_search_working_bytes",
    );
    // With a roomy reader cap, the per-query admission binds instead.
    let mut roomy = mutation_reader_for_test(&path);
    roomy.config.max_vector_candidates = NonZeroUsize::new(4).unwrap();
    assert_allowlist_refusal(
        roomy
            .search_with_options_compressed_vector_projection_execution_options(
                "",
                Some(&[1.0, 16.0]),
                SearchMode::Vector,
                options(1, None),
                CompressedVectorSearchMode::Required,
                VectorSearchExecutionOptions::bounded(NonZeroUsize::MIN, budget, None),
            )
            .unwrap_err(),
        "VectorSearchExecutionOptions.max_working_bytes",
    );
    drop(roomy);
    let actual = search(&reader, CompressedVectorSearchMode::Preferred).unwrap();
    assert_search_parity(&expected.result, &actual.result);
    assert!(actual
        .result
        .fallback_reason_codes
        .contains(&SearchFallbackReasonCode::CompressedVectorBudgetExceeded));

    let cancellation = crate::RuntimeCancellationToken::new();
    let task = crate::RuntimeTaskContext::without_deadline(cancellation.clone());
    assert!(cancellation.cancel());
    let error = reader
        .search_with_options_compressed_vector_projection_execution_options(
            "",
            Some(&[1.0, 16.0]),
            SearchMode::Vector,
            options(1, None),
            CompressedVectorSearchMode::Preferred,
            VectorSearchExecutionOptions::bounded(NonZeroUsize::MIN, budget, Some(&task)),
        )
        .unwrap_err();
    assert!(error.to_string().contains("cancelled"), "{error}");

    reader.config.max_vector_search_working_bytes =
        SearchOutOfCoreConfig::default().max_vector_search_working_bytes;
    let mismatch = reader
        .search_with_options_compressed_vector_projection_mode(
            "",
            Some(&[1.0]),
            SearchMode::Vector,
            options(1, None),
            CompressedVectorSearchMode::Preferred,
        )
        .unwrap();
    assert!(mismatch
        .result
        .fallback_reason_codes
        .contains(&SearchFallbackReasonCode::VectorDimensionMismatch));
    assert!(!mismatch
        .result
        .fallback_reason_codes
        .contains(&SearchFallbackReasonCode::CompressedVectorBudgetExceeded));

    // Mapped artifacts are immutable for the reader's lifetime. Drop the
    // mapping before corrupting files, then verify open rejects corruption.
    let segments = reader.manifest.segments.clone();
    drop(reader);
    for segment in &segments {
        let artifact = segment.rabitq_artifact_file.as_ref().unwrap();
        fs::write(path.join(artifact), b"truncated projection").unwrap();
    }
    let error = SearchOutOfCoreReader::open(&path).unwrap_err();
    assert!(error.to_string().contains("RaBitQ artifact"), "{error}");
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn mutation_rabitq_equal_scores_match_merged_logical_id_order() {
    let path = test_dir("mutation-rabitq-ties");
    let merged_path = test_dir("mutation-rabitq-ties-merged");
    let mut old = document(0, "team");
    old.embedding = Some(vec![1.0, 1.0]);
    let mut replacement = old.clone();
    replacement.content = "updated graph memory".into();
    let mut unchanged = document(1, "team");
    unchanged.embedding = replacement.embedding.clone();
    publish_two_artifact_manifest_with_initial_documents(
        &path,
        vec![old.clone(), unchanged.clone()],
        Default::default(),
        replacement.clone(),
        Default::default(),
    );
    install_edited_mutation_run(&path, &old, 0, 3, |entry| {
        entry.operation = mutation_run::SearchMutationOperation::Replace
    });
    let mut reader = mutation_reader_for_test(&path);
    reader.config.max_vector_candidates = NonZeroUsize::new(1).unwrap();
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &merged_path,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: None,
            ..Default::default()
        },
    )
    .unwrap();
    writer.push(replacement).unwrap();
    writer.push(unchanged).unwrap();
    writer.finish().unwrap();
    let mut merged = SearchOutOfCoreReader::open(&merged_path).unwrap();
    merged.config.max_vector_candidates = NonZeroUsize::new(1).unwrap();
    let search = |reader: &SearchOutOfCoreReader| {
        reader
            .search_with_options_compressed_vector_projection_mode(
                "",
                Some(&[1.0, 1.0]),
                SearchMode::Vector,
                options(1, None),
                CompressedVectorSearchMode::Required,
            )
            .unwrap()
    };
    let expected = search(&merged);
    let actual = search(&reader);
    assert_eq!(expected.result.hits[0].id, "memory:000");
    assert_search_parity(&expected.result, &actual.result);
    fs::remove_dir_all(path).unwrap();
    fs::remove_dir_all(merged_path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn mutation_visibility_matches_merged_reads_for_delete_and_replace() {
    for replace in [false, true] {
        let path = test_dir(&format!("mutation-visible-{replace}"));
        let merged_path = test_dir(&format!("mutation-merged-{replace}"));
        let old = document(0, "old-space");
        let mut live = if replace {
            old.clone()
        } else {
            document(1, "live-space")
        };
        live.title = "graph replacement".into();
        live.content = "memory current version".into();
        live.metadata.insert("space_id".into(), "live-space".into());
        live.embedding = Some(vec![16.0, 1.0]);
        publish_two_artifact_manifest(&path, old.clone(), live.clone());
        install_edited_mutation_run(&path, &old, 0, 3, |entry| {
            if replace {
                entry.operation = mutation_run::SearchMutationOperation::Replace;
            }
        });
        let reader = SearchOutOfCoreReader::open(&path).unwrap();
        let mut merged = SearchOutOfCoreGenerationWriter::create(
            &merged_path,
            SearchOutOfCoreGenerationBuildOptions {
                vector_backend: None,
                ..Default::default()
            },
        )
        .unwrap();
        merged.push(live.clone()).unwrap();
        merged.finish().unwrap();
        let merged = SearchOutOfCoreReader::open(&merged_path).unwrap();

        assert_eq!(reader.document_count(), 1);
        assert_eq!(
            reader
                .hydrate_documents(std::slice::from_ref(&live.id))
                .unwrap()
                .documents,
            vec![live.clone()]
        );
        // The deleted id is hidden by the mutation run's visibility, not
        // removed from its content segment.
        // A replacement keeps the id, so it is requested once.
        let mut ids = vec![live.id.clone()];
        if !replace {
            ids.push(old.id.clone());
        }
        ids.push("memory:never".to_string());
        let lookup = reader.lookup_documents(&ids).unwrap();
        assert_eq!(lookup.documents, vec![live.clone()]);
        if replace {
            assert_eq!(lookup.missing_document_ids, vec!["memory:never"]);
        } else {
            // Hydration by id refuses a deleted id as a caller mistake
            // (#1767); lookup reports it missing (#1786).
            let deleted = reader
                .hydrate_documents(std::slice::from_ref(&old.id))
                .unwrap_err();
            assert!(matches!(deleted, HawDBError::Semantic(_)), "{deleted:?}");
            assert_eq!(
                lookup.missing_document_ids,
                vec![old.id.clone(), "memory:never".to_string()]
            );
        }
        let mut modes = vec![SearchMode::Text];
        #[cfg(feature = "vector-search")]
        modes.extend([SearchMode::Vector, SearchMode::Hybrid]);
        for mode in modes.drain(..) {
            for filter in [None, Some("old-space"), Some("live-space")] {
                let mut options = options(10, None);
                if let Some(space) = filter {
                    options
                        .metadata_filters
                        .insert("space_id".into(), space.into());
                }
                let expected = merged
                    .search_with_options("graph", Some(&[1.0, 16.0]), mode, options.clone())
                    .unwrap();
                let actual = reader
                    .search_with_options("graph", Some(&[1.0, 16.0]), mode, options)
                    .unwrap();
                assert_search_parity(&expected.result, &actual.result);
            }
        }
        assert_eq!(
            reader
                .search_with_options("storage", None, SearchMode::Text, options(10, None))
                .unwrap()
                .result
                .total_hits,
            0
        );
        #[cfg(feature = "vector-search")]
        {
            let actual = reader
                .search_with_options_compressed_vector_projection_mode(
                    "",
                    Some(&[1.0, 16.0]),
                    SearchMode::Vector,
                    options(10, None),
                    CompressedVectorSearchMode::Required,
                )
                .unwrap();
            let expected = merged
                .search_with_options_compressed_vector_projection_mode(
                    "",
                    Some(&[1.0, 16.0]),
                    SearchMode::Vector,
                    options(10, None),
                    CompressedVectorSearchMode::Required,
                )
                .unwrap();
            assert_search_parity(&expected.result, &actual.result);
        }
        fs::remove_dir_all(path).unwrap();
        fs::remove_dir_all(merged_path).unwrap();
    }
}

#[test]
#[cfg(feature = "full-text-search")]
fn mutation_compaction_absorbs_a_complete_target_closure() {
    let path = test_dir("mutation-compaction-guard");
    let old = document(0, "old-space");
    let live = document(1, "live-space");
    publish_two_artifact_manifest(&path, old.clone(), live.clone());
    install_delete_mutation_run(&path, &old, 0, 3);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let policy =
        crate::out_of_core::generation_writer::SearchOutOfCoreSegmentCompactionPolicy::default();
    assert!(
        SearchOutOfCoreGenerationWriter::segment_compaction_work_plan(
            &reader,
            policy,
            hawdb_qos::BackgroundWorkHint::default(),
        )
        .unwrap()
        .is_some()
    );
    let report =
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
            .unwrap()
            .unwrap();
    assert_eq!(report.build().document_count, 1);
    drop(reader);
    let reopened = SearchOutOfCoreReader::open(&path).unwrap();
    assert!(reopened.manifest.mutation_runs.is_empty());
    assert_eq!(reopened.manifest.segments.len(), 1);
    assert_eq!(
        reopened
            .hydrate_documents(std::slice::from_ref(&live.id))
            .unwrap()
            .documents,
        vec![live]
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn mutation_compaction_rewrites_entries_outside_the_selected_range() {
    let path = test_dir("mutation-compaction-partial-closure");
    let first = document(0, "first-space");
    let live = document(1, "live-space");
    let outside = document(2, "outside-space");
    publish_two_artifact_manifest(&path, first.clone(), live.clone());

    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let outside_row = crate::SearchProjectionRow {
        kind: crate::SearchProjectionKind::Memory,
        external_id: "002".into(),
        title: outside.title.clone(),
        body: outside.content.clone(),
        embedding: outside.embedding.clone(),
        source_id: None,
        metadata: outside.metadata.clone(),
    };
    let outside = outside_row.clone().into_document();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta {
            upserts: vec![outside_row],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(reader);

    install_delete_mutation_runs(&path, &[(&first, 0), (&outside, 2)], 3);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    // Pairwise, so the outside segment stays unselected (#2116 folds
    // whole runs by default).
    let policy =
        crate::out_of_core::generation_writer::SearchOutOfCoreSegmentCompactionPolicy::default()
            .with_max_merge_segments(NonZeroUsize::new(2).unwrap())
            .unwrap();
    let report =
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
            .unwrap()
            .unwrap();
    assert_eq!(report.build().document_count, 1);
    drop(reader);

    let reopened = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(reopened.document_count(), 1);
    assert_eq!(reopened.manifest.mutation_runs.len(), 1);
    assert_eq!(reopened.manifest.mutation_runs[0].entry_count, 1);
    assert!(reopened
        .hydrate_documents(std::slice::from_ref(&live.id))
        .unwrap()
        .documents
        .contains(&live));
    assert!(reopened
        .hydrate_documents(std::slice::from_ref(&outside.id))
        .is_err());
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn mutation_compaction_publication_failure_preserves_the_active_closure() {
    let path = test_dir("mutation-compaction-publication-failure");
    let old = document(0, "old-space");
    let live = document(1, "live-space");
    publish_two_artifact_manifest(&path, old.clone(), live.clone());
    install_delete_mutation_run(&path, &old, 0, 3);
    let before = fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let error = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        SearchOutOfCoreSegmentCompactionPolicy::default(),
        SearchOutOfCoreGenerationBuildOptions {
            max_generation_bytes: NonZeroU64::MIN,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("published bytes"), "{error}");
    assert_eq!(
        fs::read(path.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    drop(reader);
    let reopened = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(reopened.document_count(), 1);
    assert!(reopened.manifest.mutation_runs.len() == 1);
    assert!(fs::read_dir(&path)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .all(|entry| !entry
            .file_name()
            .to_string_lossy()
            .starts_with(".search-generation.")));
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn mutation_sustained_replacements_append_and_compaction_reopen_each_round() {
    let path = test_dir("mutation-sustained-rounds");
    let mut initial = SearchOutOfCoreGenerationWriter::create(
        &path,
        SearchOutOfCoreGenerationBuildOptions {
            ..Default::default()
        },
    )
    .unwrap();
    initial.push(document(0, "team")).unwrap();
    initial.finish().unwrap();
    for number in 1..32 {
        let reader = SearchOutOfCoreReader::open(&path).unwrap();
        let mut appended = document(number % 16, "team");
        appended.id = format!("memory:{number:03}");
        appended
            .metadata
            .insert("external_id".to_string(), number.to_string());
        let row = crate::SearchProjectionRow {
            kind: crate::SearchProjectionKind::Memory,
            external_id: format!("{number:03}"),
            title: appended.title.clone(),
            body: appended.content.clone(),
            embedding: appended.embedding.clone(),
            source_id: None,
            metadata: appended.metadata.clone(),
        };
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            crate::SearchProjectionDelta {
                upserts: vec![row],
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
    }
    let initial_reader = SearchOutOfCoreReader::open(&path).unwrap();
    assert!(
        initial_reader.manifest.segments.len() >= 2,
        "the sustained fixture must contain multiple immutable segments"
    );
    drop(initial_reader);

    let policy = SearchOutOfCoreSegmentCompactionPolicy::default()
        .with_level_zero_target_bytes(NonZeroU64::new(8 * 1024).unwrap())
        .unwrap();
    let mut compaction_count = 0;
    for round in 0..4 {
        let reader = SearchOutOfCoreReader::open(&path).unwrap();
        let mut replaced = document(round, "replacement-space");
        replaced
            .metadata
            .insert("external_id".to_string(), format!("{round:03}"));
        let mut appended = document(0, "append-space");
        appended.id = format!("memory:{:03}", 100 + round);
        appended
            .metadata
            .insert("external_id".to_string(), (100 + round).to_string());
        let replacement_row = crate::SearchProjectionRow {
            kind: crate::SearchProjectionKind::Memory,
            external_id: format!("{round:03}"),
            title: replaced.title.clone(),
            body: replaced.content.clone(),
            embedding: replaced.embedding.clone(),
            source_id: None,
            metadata: replaced.metadata.clone(),
        };
        let appended_row = crate::SearchProjectionRow {
            kind: crate::SearchProjectionKind::Memory,
            external_id: format!("{:03}", 100 + round),
            title: appended.title.clone(),
            body: appended.content.clone(),
            embedding: appended.embedding.clone(),
            source_id: None,
            metadata: appended.metadata.clone(),
        };
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            crate::SearchProjectionDelta {
                upserts: vec![replacement_row, appended_row],
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
        drop(reader);

        let reader = SearchOutOfCoreReader::open(&path).unwrap();
        let compaction =
            SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
                .unwrap();
        if let Some(report) = &compaction {
            compaction_count += 1;
            assert!(report.source_segment_count() >= 2);
            assert!(report.source_bytes() > 0);
            assert!(report.build().document_count > 0);
        }
        drop(reader);

        let reopened = SearchOutOfCoreReader::open(&path).unwrap();
        assert_eq!(reopened.document_count(), 33 + round);
        assert_eq!(
            reopened
                .hydrate_documents(&[replaced.id.clone()])
                .unwrap()
                .documents,
            vec![replaced]
        );
        assert_eq!(
            reopened
                .hydrate_documents(&[appended.id.clone()])
                .unwrap()
                .documents,
            vec![appended]
        );
        drop(reopened);
    }
    assert!(
        compaction_count > 0,
        "sustained fixture must compact at least once"
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn out_of_core_mutation_retractions_must_match_physical_targets() {
    for corruption in [
        "missing_id",
        "id_gap",
        "other_id",
        "digest",
        "length",
        "missing_term",
        "extra_term",
    ] {
        let path = test_dir(&format!("mutation-retraction-{corruption}"));
        let previous = document(0, "team");
        let mut index = SearchIndex::open(&path).unwrap();
        index.upsert(previous.clone()).unwrap();
        index.upsert(document(2, "team")).unwrap();
        index.checkpoint().unwrap();
        install_edited_mutation_run(&path, &previous, 0, 2, |entry| match corruption {
            "missing_id" => entry.document_id = "memory:missing".into(),
            "id_gap" => entry.document_id = "memory:001".into(),
            "other_id" => entry.document_id = "memory:002".into(),
            "digest" => entry.retraction.documents_digest ^= 1,
            "length" => entry.retraction.lexical_document_len += 1,
            "missing_term" => {
                entry.retraction.unique_terms.owned_mut().pop().unwrap();
            }
            "extra_term" => {
                entry
                    .retraction
                    .unique_terms
                    .owned_mut()
                    .push("zzzzzz".into());
            }
            _ => unreachable!(),
        });
        let error = load_artifact_closure(
            &path,
            &SearchOutOfCoreConfig::default(),
            &SearchAnalyzerLexicon::default(),
            SearchLexicalTermPolicy::default(),
            SearchLexicalSourcePolicy::default(),
        )
        .unwrap_err();
        let expected = if matches!(corruption, "missing_id" | "id_gap") {
            "target document is absent"
        } else {
            "retraction does not match its target document"
        };
        assert!(
            error.to_string().contains(expected),
            "{corruption}: {error}"
        );
        let cleanup = index.retry_projection_cleanup(SearchProjectionCleanupOptions::default());
        assert!(cleanup.retry_required, "{corruption}");
        assert!(cleanup.generation_discovery_failures > 0, "{corruption}");
        assert!(path.join(mutation_run::artifact_file(2)).is_file());
        fs::remove_dir_all(path).unwrap();
    }
}

#[test]
#[cfg(feature = "full-text-search")]
fn out_of_core_mutation_retraction_binds_same_id_to_exact_content_version() {
    for target in [0, 1] {
        let path = test_dir(&format!("mutation-target-version-{target}"));
        let old = document(0, "team");
        let mut replacement = old.clone();
        replacement.content = "a different replacement version".into();
        publish_two_artifact_manifest(&path, old.clone(), replacement);
        install_delete_mutation_run(&path, &old, target, 3);
        let result = load_artifact_closure(
            &path,
            &SearchOutOfCoreConfig::default(),
            &SearchAnalyzerLexicon::default(),
            SearchLexicalTermPolicy::default(),
            SearchLexicalSourcePolicy::default(),
        );
        if target == 0 {
            assert_eq!(result.unwrap().0.document_count, 1);
        } else {
            let error = result.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("retraction does not match its target document"),
                "{error}"
            );
        }
        fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn out_of_core_mutation_retraction_uses_weighted_analyzer_contributions() {
    for stopwords in [false, true] {
        let path = test_dir(&format!("mutation-analyzer-contribution-{stopwords}"));
        let analyzer = if stopwords {
            SearchAnalyzerLexicon::empty().with_stopwords(["memory"])
        } else {
            SearchAnalyzerLexicon::empty()
        };
        let document = SearchDocument {
            id: "memory:contribution".into(),
            title: "graph graph".into(),
            content: "memory graph".into(),
            embedding: None,
            metadata: BTreeMap::new(),
        };
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &path,
            SearchOutOfCoreGenerationBuildOptions {
                analyzer_lexicon: analyzer.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        writer.push(document.clone()).unwrap();
        writer.finish().unwrap();
        let (_, segments, _) = load_artifact_closure(
            &path,
            &SearchOutOfCoreConfig::default(),
            &analyzer,
            SearchLexicalTermPolicy::default(),
            SearchLexicalSourcePolicy::default(),
        )
        .unwrap();
        let retraction = mutation_run::SearchMutationRetraction::from_document(
            &document,
            &segments[0].lexical_projection,
            &analyzer,
        )
        .unwrap();
        // Title: graph twice plus graph_graph, each weighted by two.
        // Body: memory, graph and memory_graph, each weighted by one.
        // Removing memory leaves the distinct memory_graph phrase intact.
        assert_eq!(
            retraction.lexical_document_len,
            if stopwords { 8 } else { 9 }
        );
        assert_eq!(
            retraction.unique_terms.to_vec(),
            if stopwords {
                vec!["graph", "graph_graph", "memory_graph"]
            } else {
                vec!["graph", "graph_graph", "memory", "memory_graph"]
            }
        );
        assert_eq!(
            retraction.documents_digest,
            lexical_documents_digest(&BTreeMap::from([(document.id.clone(), document)]))
        );
        fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn out_of_core_mutation_working_budget_is_enforced_only_for_mutation_closures() {
    let path = test_dir("mutation-working-budget");
    let document = document(0, "team");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document.clone()).unwrap();
    index.checkpoint().unwrap();
    let config = SearchOutOfCoreConfig {
        max_mutation_working_bytes: NonZeroU64::MIN,
        ..Default::default()
    };
    SearchOutOfCoreReader::open_with_config(&path, config.clone()).unwrap();
    install_delete_mutation_run(&path, &document, 0, 2);
    let error = SearchOutOfCoreReader::open_with_config(&path, config).unwrap_err();
    assert!(
        matches!(&error, HawDBError::ResourceBudgetExceeded(cause)
            if cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
                && cause.scope == hawdb_core::ResourceBudgetScope::Operator
                && cause.owner == "search mutation-run reader"
                && cause.budget == 1
                && cause.budget_option == hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxMutationWorkingBytes),
        "{error}"
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn out_of_core_mutation_target_validation_uses_reanalysis_budget() {
    let path = test_dir("mutation-target-hydration-budget");
    let document = document(0, "team");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document.clone()).unwrap();
    index.checkpoint().unwrap();
    install_delete_mutation_run(&path, &document, 0, 2);
    SearchOutOfCoreReader::open_with_config(
        &path,
        SearchOutOfCoreConfig {
            max_hydrated_bytes: NonZeroU64::MIN,
            ..Default::default()
        },
    )
    .unwrap();
    let error = load_artifact_closure(
        &path,
        &SearchOutOfCoreConfig {
            max_reanalysis_working_bytes: NonZeroU64::MIN,
            ..SearchOutOfCoreConfig::default()
        },
        &SearchAnalyzerLexicon::default(),
        SearchLexicalTermPolicy::default(),
        SearchLexicalSourcePolicy::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn out_of_core_reader_rejects_mutation_runs_targeting_inactive_segments() {
    let path = test_dir("mutation-run-inactive-target");
    let document = document(0, "team");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document.clone()).unwrap();
    index.checkpoint().unwrap();
    install_delete_mutation_run(&path, &document, 99, 2);

    let error = SearchOutOfCoreReader::open(&path).unwrap_err();
    assert!(error
        .to_string()
        .contains("targets a segment outside the active manifest"));
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn published_artifact_generations_track_every_manifest_artifact() {
    let path = test_dir("published-artifact-generations");
    publish_two_artifact_manifest(&path, document(0, "team"), document(1, "team"));

    let generations = published_artifact_generations(&path, &SearchAnalyzerLexicon::default())
        .unwrap()
        .unwrap();
    assert_eq!(generations.active_generation, 2);
    assert_eq!(generations.lexical_generations, BTreeSet::from([1, 2]));
    assert_eq!(generations.out_of_core_generations, BTreeSet::from([1, 2]));
    assert!(generations.mutation_run_generations.is_empty());
    #[cfg(feature = "vector-search")]
    assert_eq!(generations.rabitq_generations, BTreeSet::from([1, 2]));
    #[cfg(not(feature = "vector-search"))]
    assert!(generations.rabitq_generations.is_empty());

    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn out_of_core_generation_update_retains_every_ordered_manifest_artifact() {
    let path = test_dir("multi-segment-generation-update");
    publish_two_artifact_manifest(&path, document(0, "team"), document(1, "team"));
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let appended = crate::SearchProjectionRow {
        kind: crate::SearchProjectionKind::Memory,
        external_id: "002".to_string(),
        title: "added graph document".to_string(),
        body: "storage memory document 2".to_string(),
        embedding: Some(vec![3.0, 14.0]),
        source_id: None,
        metadata: BTreeMap::from([("space_id".to_string(), "team".to_string())]),
    };
    let expected_appended = appended.clone().into_document();
    let update = SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        crate::SearchProjectionDelta {
            upserts: vec![appended],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    assert_eq!(update.delta_report().before_document_count, 2);
    assert_eq!(update.delta_report().action, "incremental_segment_append");
    assert_eq!(update.source_read_metrics().hydrated_documents, 0);
    assert_eq!(update.source_read_metrics().segment_range_reads, 0);
    let (_, build, _) = update.finish().unwrap();
    assert_eq!(build.document_count, 3);

    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(reader.manifest.segments.len(), 3);
    assert_eq!(
        reader
            .hydrate_documents(&[
                "memory:000".to_string(),
                "memory:001".to_string(),
                "memory:002".to_string(),
            ])
            .unwrap()
            .documents,
        vec![document(0, "team"), document(1, "team"), expected_appended],
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn out_of_core_multi_segment_metadata_filter_reads_each_artifact() {
    let path = test_dir("multi-segment-metadata-filter");
    publish_two_artifact_manifest(&path, document(0, "team"), document(1, "team"));

    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let mut filtered = options(10, None);
    filtered
        .metadata_filters
        .insert("space_id".to_string(), "team".to_string());
    let output = reader
        .search_with_options("graph", None, SearchMode::Text, filtered)
        .unwrap();
    assert_eq!(output.result.filtered_document_count, 2);
    assert_eq!(output.result.total_hits, 2);
    assert_eq!(
        output
            .result
            .hits
            .iter()
            .map(|hit| hit.id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["memory:000", "memory:001"]),
    );
    assert_eq!(
        output
            .result
            .candidate_set
            .metadata_predicate_pushdown
            .segment_count,
        2
    );
    assert_eq!(output.metrics.candidate_block_reads, 2);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn out_of_core_multi_segment_vector_and_hybrid_query_all_artifacts() {
    let path = test_dir("multi-segment-vector");
    publish_two_artifact_manifest(&path, document(0, "team"), document(1, "team"));
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let query_embedding = [1.0, 16.0];
    let mut filtered = options(10, None);
    filtered
        .metadata_filters
        .insert("space_id".to_string(), "team".to_string());

    let vector = reader
        .search_with_options(
            "",
            Some(&query_embedding),
            SearchMode::Vector,
            filtered.clone(),
        )
        .unwrap();
    assert_eq!(vector.result.filtered_document_count, 2);
    assert_eq!(vector.result.total_hits, 2);
    assert_eq!(
        vector
            .result
            .hits
            .iter()
            .map(|hit| hit.id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["memory:000", "memory:001"]),
    );
    assert_eq!(vector.metrics.candidate_block_reads, 2);
    assert!(vector.metrics.vector_segment_bytes_read > 0);

    let limited = reader
        .search_with_options("", Some(&[16.0, 1.0]), SearchMode::Vector, options(1, None))
        .unwrap();
    assert_eq!(limited.result.total_hits, 2);
    assert_eq!(limited.result.hits.len(), 1);
    assert_eq!(limited.result.hits[0].id, "memory:001");

    let hybrid = reader
        .search_with_options(
            "graph",
            Some(&query_embedding),
            SearchMode::Hybrid,
            filtered.clone(),
        )
        .unwrap();
    assert_eq!(hybrid.result.filtered_document_count, 2);
    assert_eq!(hybrid.result.total_hits, 2);
    assert!(hybrid.metrics.vector_segment_bytes_read > 0);

    let preferred = reader
        .search_with_options_compressed_vector_projection_mode(
            "",
            Some(&query_embedding),
            SearchMode::Vector,
            filtered.clone(),
            CompressedVectorSearchMode::Preferred,
        )
        .unwrap();
    assert_eq!(preferred.result.total_hits, 2);
    assert_eq!(
        preferred.result.retrievers[0].backend,
        "hawdb_rabitq_out_of_core_candidate_projection"
    );
    assert!(!preferred
        .result
        .fallback_reason_codes
        .contains(&SearchFallbackReasonCode::CompressedVectorProjectionUnavailable));
    assert_eq!(preferred.metrics.candidate_block_reads, 2);
    assert!(preferred.metrics.rabitq_payload_bytes_read > 0);
    let required = reader
        .search_with_options_compressed_vector_projection_mode(
            "",
            Some(&query_embedding),
            SearchMode::Vector,
            filtered,
            CompressedVectorSearchMode::Required,
        )
        .unwrap();
    assert_eq!(required.result.total_hits, 2);
    assert_eq!(
        required
            .result
            .hits
            .iter()
            .map(|hit| hit.id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["memory:000", "memory:001"]),
    );
    assert_eq!(required.metrics.candidate_block_reads, 2);
    assert!(required.metrics.rabitq_payload_bytes_read > 0);

    let limited_config = SearchOutOfCoreConfig {
        max_vector_candidates: std::num::NonZeroUsize::new(1).unwrap(),
        ..SearchOutOfCoreConfig::default()
    };
    let limited_reader = SearchOutOfCoreReader::open_with_config(&path, limited_config).unwrap();
    let limited = limited_reader
        .search_with_options_compressed_vector_projection_mode(
            "",
            Some(&[16.0, 1.0]),
            SearchMode::Vector,
            options(1, None),
            CompressedVectorSearchMode::Required,
        )
        .unwrap();
    assert_eq!(limited.result.total_hits, 1);
    assert_eq!(limited.result.hits.len(), 1);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn out_of_core_multi_segment_rabitq_rejects_mixed_quantization() {
    let path = test_dir("multi-segment-rabitq-mixed-quantization");
    publish_two_artifact_manifest_with_options(
        &path,
        document(0, "team"),
        SearchOutOfCoreGenerationBuildOptions {
            rabitq_transform_seed: 1,
            ..Default::default()
        },
        document(1, "team"),
        SearchOutOfCoreGenerationBuildOptions {
            rabitq_transform_seed: 2,
            ..Default::default()
        },
    );
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let error = reader
        .search_with_options_compressed_vector_projection_mode(
            "",
            Some(&[1.0, 16.0]),
            SearchMode::Vector,
            options(1, None),
            CompressedVectorSearchMode::Required,
        )
        .unwrap_err();
    assert!(error.to_string().contains("matching backend parameters"));
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn out_of_core_sidecar_corruption_fails_closed_in_the_consuming_stage() {
    let metadata_path = test_dir("metadata-corruption");
    let mut metadata_index = SearchIndex::open(&metadata_path).unwrap();
    metadata_index.upsert(document(0, "team")).unwrap();
    metadata_index.checkpoint().unwrap();
    let metadata_reader = SearchOutOfCoreReader::open(&metadata_path).unwrap();
    corrupt_first_byte(
        &metadata_path.join(
            &metadata_reader
                .manifest
                .segments
                .first()
                .expect("manifest has a segment")
                .metadata_payload_file,
        ),
    );
    let mut filtered = options(0, None);
    filtered
        .metadata_filters
        .insert("document_id".to_string(), "memory:000".to_string());
    let error = metadata_reader
        .search_with_options("graph", None, SearchMode::Text, filtered)
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("metadata payload checksum mismatch"));
    fs::remove_dir_all(metadata_path).unwrap();

    let vector_path = test_dir("vector-corruption");
    let mut vector_index = SearchIndex::open(&vector_path).unwrap();
    vector_index.upsert(document(0, "team")).unwrap();
    vector_index.checkpoint().unwrap();
    let vector_reader = SearchOutOfCoreReader::open(&vector_path).unwrap();
    corrupt_first_byte(
        &vector_path.join(
            &vector_reader
                .manifest
                .segments
                .first()
                .expect("manifest has a segment")
                .vector_payload_file,
        ),
    );
    let error = vector_reader
        .search_with_options("", Some(&[1.0, 0.5]), SearchMode::Vector, options(0, None))
        .unwrap_err();
    // Binary sidecars verify the head checksum-covered bytes they read.
    assert!(error
        .to_string()
        .contains("vector sidecar has an invalid header"));
    fs::remove_dir_all(vector_path).unwrap();
}

#[test]
fn out_of_core_reader_pins_immutable_generation_across_checkpoint() {
    let path = test_dir("generation");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();
    let old_reader = SearchOutOfCoreReader::open(&path).unwrap();

    index.upsert(document(1, "team")).unwrap();
    index.checkpoint().unwrap();
    let new_reader = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(old_reader.document_count(), 1);
    assert_eq!(new_reader.document_count(), 2);
    assert_eq!(
        old_reader
            .hydrate_documents(&[document(0, "team").id])
            .unwrap()
            .documents,
        vec![document(0, "team")]
    );
    assert!(old_reader
        .hydrate_documents(&[document(1, "team").id])
        .is_err());
    assert_eq!(
        new_reader
            .hydrate_documents(&[document(1, "team").id])
            .unwrap()
            .documents,
        vec![document(1, "team")]
    );
    #[cfg(feature = "full-text-search")]
    {
        let old = old_reader
            .search_with_options("graph", None, SearchMode::Text, options(10, None))
            .unwrap();
        let new = new_reader
            .search_with_options("graph", None, SearchMode::Text, options(10, None))
            .unwrap();
        assert_eq!(old.result.total_hits, 1);
        assert_eq!(new.result.total_hits, 2);
    }
    drop(old_reader);
    drop(new_reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn out_of_core_reader_survives_generation_retention_cleanup() {
    let path = test_dir("generation-retention");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();
    let oldest_reader = SearchOutOfCoreReader::open(&path).unwrap();

    index.upsert(document(1, "team")).unwrap();
    index.checkpoint().unwrap();
    index.upsert(document(2, "team")).unwrap();
    index.checkpoint().unwrap();

    assert_eq!(oldest_reader.document_count(), 1);
    assert_eq!(
        oldest_reader
            .hydrate_documents(&[document(0, "team").id])
            .unwrap()
            .documents,
        vec![document(0, "team")]
    );
    assert!(oldest_reader
        .hydrate_documents(&[document(2, "team").id])
        .is_err());
    let newest_reader = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(newest_reader.document_count(), 3);
    assert_eq!(
        newest_reader
            .hydrate_documents(&[document(2, "team").id])
            .unwrap()
            .documents,
        vec![document(2, "team")]
    );
    drop(newest_reader);
    #[cfg(feature = "full-text-search")]
    {
        let oldest = oldest_reader
            .search_with_options("graph", None, SearchMode::Text, options(10, None))
            .unwrap();
        let newest = SearchOutOfCoreReader::open(&path)
            .unwrap()
            .search_with_options("graph", None, SearchMode::Text, options(10, None))
            .unwrap();
        assert_eq!(oldest.result.total_hits, 1);
        assert_eq!(newest.result.total_hits, 3);
    }
    drop(oldest_reader);
    let cleanup = index.retry_projection_cleanup(SearchProjectionCleanupOptions::default());
    assert!(!cleanup.retry_required, "{cleanup:?}");
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn out_of_core_large_payload_only_retains_one_segment_and_final_page() {
    let path = test_dir("large-payload");
    let mut index = SearchIndex::open(&path).unwrap();
    let content = format!("graph {}", "x ".repeat(64 * 1024));
    for number in 0..8 {
        let mut document = document(number, "team");
        document.content = content.clone();
        index.upsert(document).unwrap();
    }
    index.checkpoint().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let output = reader
        .search_with_options("graph", None, SearchMode::Text, options(1, None))
        .unwrap();
    assert_eq!(reader.resident_document_count(), 0);
    assert_eq!(output.metrics.hydrated_documents, 1);
    assert!(output.metrics.hydrated_bytes < 256 * 1024);
    assert!(output.metrics.peak_segment_document_bytes < 512 * 1024);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn nowledge_out_of_core_facade_uses_the_bounded_reader() {
    let path = test_dir("nowledge-facade");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();
    let projection = SearchOutOfCoreReader::open(&path).unwrap();
    let output = projection
        .search_with_options("graph", None, SearchMode::Text, options(1, None))
        .unwrap();
    assert_eq!(output.result.hits[0].id, "memory:000");
    assert_eq!(output.metrics.hydrated_documents, 1);
    assert_eq!(projection.resident_document_count(), 0);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn production_facade_rejects_unqualified_or_stale_lexical_evidence() {
    let path = test_dir("nowledge-production-qualification");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();
    let qualification = SearchLexicalProductionQualificationReport::evaluate(
        999,
        Some(999),
        100_000,
        true,
        SearchLexicalFeasibilityCoverage::default(),
        SearchLexicalFeasibilityMetrics::default(),
    );

    let projection = SearchOutOfCoreReader::open(&path).unwrap();
    let error = qualification
        .validate_for_projection_and_release(
            &projection.production_qualification_identity(),
            &production_identity(),
        )
        .unwrap_err();
    assert!(error.to_string().contains("projection_identity_mismatch"));
    assert!(error.to_string().contains("workload_coverage_incomplete"));
    // Not storage damage: the reader opened and verified its files (#1932).
    assert!(matches!(
        error,
        HawDBError::SearchProductionQualificationRefused { .. }
    ));
    fs::remove_dir_all(path).unwrap();
}

#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn corrupt_first_byte(path: &Path) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
}

#[cfg(feature = "full-text-search")]
#[test]
fn lazy_out_of_core_open_defers_lexical_block_checksum_until_query() {
    let path = test_dir("lazy-lexical-block-fail-closed");
    let mut index = SearchIndex::open(&path).unwrap();
    index.upsert(document(0, "team")).unwrap();
    index.checkpoint().unwrap();

    // Locate the published lexical artifact and corrupt its last byte (inside a
    // block/payload, keeping the 24-byte header intact).
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let seg = reader
        .manifest
        .segments
        .first()
        .expect("manifest has a segment");
    let lexical_manifest_bytes = fs::read(path.join(&seg.lexical_manifest_file)).unwrap();
    let lexical_artifact = path.join(crate::lexical_projection::artifact_file(
        seg.objects.lexical_generation,
    ));
    let source_epoch = seg.source_graph_commit_epoch;
    let documents_digest = seg.documents_digest;
    drop(reader);

    let mut bytes = fs::read(&lexical_artifact).unwrap();
    assert!(bytes.len() > 64);
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    fs::write(&lexical_artifact, &bytes).unwrap();

    // Strict open rejects the corrupted lexical artifact immediately.
    let strict_err = crate::lexical_projection::LexicalProjectionReader::load_manifest_bytes(
        &path,
        &lexical_manifest_bytes,
        source_epoch,
        crate::lexical_projection::analyzer_digest(&SearchAnalyzerLexicon::default()),
        documents_digest,
        crate::lexical_projection::LexicalProjectionConfig::default(),
    )
    .unwrap_err();
    assert!(
        strict_err.to_string().contains("checksum mismatch"),
        "unexpected strict error: {strict_err}"
    );

    // Lazy OutOfCore open succeeds (header+length only), and the first query
    // touching the corrupted lexical block fails closed with a checksum error.
    let lazy_reader =
        SearchOutOfCoreReader::open(&path).expect("lazy OutOfCore open skips full lexical digest");
    let query_err = lazy_reader
        .search_with_options("graph", None, SearchMode::Text, options(1, None))
        .unwrap_err();
    assert!(
        query_err.to_string().contains("checksum"),
        "unexpected query error: {query_err}"
    );
    assert_eq!(lazy_reader.posting_cache.snapshot().used_bytes, 0);
    drop(lazy_reader);
    fs::remove_dir_all(path).unwrap();
}

#[cfg(feature = "full-text-search")]
#[test]
fn shared_posting_cache_zero_open_io_reuses_across_queries_and_resets_on_refresh() {
    let path = test_dir("shared_posting_cache_refresh");
    let mut index = SearchIndex::open(&path).unwrap();
    for i in 0..12 {
        index.upsert(document(i, "graph cache doc")).unwrap();
    }
    index.checkpoint().unwrap();

    let mut reader = SearchOutOfCoreReader::open(&path).unwrap();
    // Zero population during cold open().
    let open_snap = reader.posting_cache.snapshot();
    assert_eq!(open_snap.entry_count, 0);
    assert_eq!(open_snap.used_bytes, 0);
    assert_eq!(open_snap.hits, 0);
    assert_eq!(open_snap.misses, 0);
    assert!(
        open_snap.limit_bytes > 0 && open_snap.limit_bytes <= DEFAULT_SHARED_POSTING_CACHE_BYTES
    );

    // Query 1 populates the shared cache.
    let q1 = reader
        .search_with_options("graph", None, SearchMode::Text, options(5, None))
        .unwrap();
    assert!(!q1.result.hits.is_empty());
    let after_q1 = reader.posting_cache.snapshot();
    assert!(after_q1.entry_count > 0);
    assert!(after_q1.used_bytes > 0 && after_q1.used_bytes <= after_q1.limit_bytes);
    assert!(after_q1.misses > 0);

    // Query 2 reuses verified posting/dictionary blocks across queries.
    let q2 = reader
        .search_with_options("graph", None, SearchMode::Text, options(5, None))
        .unwrap();
    assert_eq!(
        q1.result.hits.iter().map(|h| &h.id).collect::<Vec<_>>(),
        q2.result.hits.iter().map(|h| &h.id).collect::<Vec<_>>()
    );
    let after_q2 = reader.posting_cache.snapshot();
    assert!(
        after_q2.hits > after_q1.hits,
        "expected shared cache hit on second query: before={after_q1:?}, after={after_q2:?}"
    );

    // Publishing a new generation and refreshing resets the generation-scoped cache.
    index.upsert(document(12, "graph cache refreshed")).unwrap();
    index.upsert(document(13, "graph cache refreshed")).unwrap();
    index.checkpoint().unwrap();
    let refresh = reader.refresh().unwrap();
    assert!(refresh.generation_changed);
    let after_refresh = reader.posting_cache.snapshot();
    assert_eq!(after_refresh.entry_count, 0);
    assert_eq!(after_refresh.used_bytes, 0);
    assert_eq!(after_refresh.hits, 0);
    assert_eq!(after_refresh.misses, 0);

    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn descriptor_segment_for_document_handles_boundaries_and_gaps() {
    let segments: Vec<SearchSegmentDescriptorEntry> = (0..64_u64)
        .map(|i| {
            let start = i * 10;
            let end = start + 8;
            SearchSegmentDescriptorEntry {
                segment_id: i,
                first_document_id: format!("doc-{start:06}"),
                last_document_id: format!("doc-{end:06}"),
                document_count: 9,
                payload_range: None,
                metadata: BTreeMap::new(),
                has_typed_synopsis: false,
                typed_synopsis: BTreeMap::new(),
            }
        })
        .collect();
    for i in 0..64_u64 {
        let base = i * 10;
        assert_eq!(
            descriptor_segment_for_document(&segments, &format!("doc-{base:06}"))
                .map(|s| s.segment_id),
            Some(i)
        );
        assert_eq!(
            descriptor_segment_for_document(&segments, &format!("doc-{:06}", base + 4))
                .map(|s| s.segment_id),
            Some(i)
        );
        assert_eq!(
            descriptor_segment_for_document(&segments, &format!("doc-{:06}", base + 8))
                .map(|s| s.segment_id),
            Some(i)
        );
        assert!(
            descriptor_segment_for_document(&segments, &format!("doc-{:06}", base + 9)).is_none()
        );
    }
    assert!(descriptor_segment_for_document(&segments, "aaa").is_none());
    assert!(descriptor_segment_for_document(&segments, "zzz").is_none());
    assert!(descriptor_segment_for_document(&[], "doc-000000").is_none());
}
