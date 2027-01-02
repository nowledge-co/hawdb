// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Binary vector sidecars serve exact, graph, compressed, filtered and hybrid
//! queries with the stored `f32` bits, and old text-sidecar layouts fail closed.

use super::*;
use crate::SearchEmbeddingManifest;

const DIMENSION: usize = 8;

fn embedding(number: usize) -> Vec<f32> {
    let mut state = (number as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (0..DIMENSION)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 40) as f32 / (1u64 << 23) as f32 - 0.6
        })
        .collect()
}

fn corpus(count: usize) -> Vec<SearchDocument> {
    (0..count)
        .map(|number| SearchDocument {
            id: format!("memory:{number:04}"),
            title: format!("graph note {number}"),
            content: if number.is_multiple_of(4) {
                "storage vectors".into()
            } else {
                "other words".into()
            },
            embedding: (number % 17 != 5).then(|| embedding(number)),
            metadata: BTreeMap::from([
                ("kind".to_string(), "memory".to_string()),
                ("external_id".to_string(), number.to_string()),
                (
                    "space_id".to_string(),
                    if number.is_multiple_of(3) { "a" } else { "b" }.to_string(),
                ),
            ]),
        })
        .collect()
}

fn build(name: &str, documents: &[SearchDocument], backend: Option<bool>) -> PathBuf {
    build_with(name, documents, backend, None)
}

/// One graph per `content_documents` documents.
#[cfg(feature = "vector-search")]
fn build_graphs(name: &str, documents: &[SearchDocument], content_documents: usize) -> PathBuf {
    build_content(name, documents, Some(true), None, content_documents)
}

/// One graph per `content_documents` documents under `distance`.
#[cfg(feature = "vector-search")]
fn build_graphs_with_metric(
    name: &str,
    documents: &[SearchDocument],
    content_documents: usize,
    distance: hawdb_core::VectorDistance,
) -> PathBuf {
    build_content(
        name,
        documents,
        Some(true),
        Some(distance),
        content_documents,
    )
}

/// Three text-adjacent graphs with a last-graph neighborhood for the bounded
/// segment controls.
#[cfg(feature = "vector-search")]
fn result_bound_documents(rows: usize) -> Vec<SearchDocument> {
    corpus(3 * rows)
        .into_iter()
        .enumerate()
        .map(|(number, document)| SearchDocument {
            embedding: Some({
                let mut vector = embedding(number);
                if number >= 3 * rows - 400 {
                    vector[0] += 4.0;
                }
                vector
            }),
            ..document
        })
        .collect()
}

fn build_with(
    name: &str,
    documents: &[SearchDocument],
    backend: Option<bool>,
    distance: Option<hawdb_core::VectorDistance>,
) -> PathBuf {
    build_content(name, documents, backend, distance, 8192)
}

fn build_content(
    name: &str,
    documents: &[SearchDocument],
    backend: Option<bool>,
    distance: Option<hawdb_core::VectorDistance>,
    content_documents: usize,
) -> PathBuf {
    let path = test_dir(name);
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &path,
        SearchOutOfCoreGenerationBuildOptions {
            embedding_manifest: Some(SearchEmbeddingManifest {
                model: "binary-vector-test".into(),
                version: Some("v1".into()),
                dimension: documents
                    .iter()
                    .find_map(|document| document.embedding.as_ref())
                    .map_or(DIMENSION, Vec::len),
            }),
            // Some(true): default graph; Some(false): RaBitQ; None: no projection.
            vector_backend: match backend {
                Some(true) => Some(Default::default()),
                _ => None,
            },
            max_content_documents: NonZeroUsize::new(content_documents).unwrap(),
            source_graph_commit_epoch: distance.map(|_| 1),
            vector_index_descriptor: distance.map(|distance| {
                hawdb_core::VectorIndexDescriptor::new(
                    "vectors.embedding".into(),
                    hawdb_core::VectorIndexTarget::Relational {
                        table: "vectors".into(),
                        column: "embedding".into(),
                        column_ordinal: 1,
                    },
                    hawdb_core::VectorDimension::new(DIMENSION as u32).unwrap(),
                    distance,
                    hawdb_core::VectorIndexBackend::default(),
                    [7; 32],
                )
                .unwrap()
            }),
            ..Default::default()
        },
    )
    .unwrap();
    for document in documents {
        writer.push(document.clone()).unwrap();
    }
    writer.finish().unwrap();
    path
}

/// Brute-force cosine ranking over the original input vectors.
#[cfg(feature = "vector-search")]
fn reference(
    documents: &[SearchDocument],
    query: &[f32],
    keep: impl Fn(&SearchDocument) -> bool,
    limit: usize,
) -> Vec<(String, u64)> {
    reference_with(
        hawdb_core::VectorDistance::Cosine,
        documents,
        query,
        keep,
        limit,
    )
}

/// Brute-force facade relevance (positive cosine or `1 / (1 + l2)`).
#[cfg(feature = "vector-search")]
fn reference_with(
    metric: hawdb_core::VectorDistance,
    documents: &[SearchDocument],
    query: &[f32],
    keep: impl Fn(&SearchDocument) -> bool,
    limit: usize,
) -> Vec<(String, u64)> {
    let scorer = crate::VectorRelevanceQuery::new(query, metric);
    let mut scores = documents
        .iter()
        .filter(|document| keep(document))
        .filter_map(|document| {
            let score = scorer.score(document.embedding.as_deref()?)?;
            (score > 0.0).then(|| (document.id.clone(), score))
        })
        .collect::<Vec<_>>();
    scores.sort_by(|left, right| right.1.total_cmp(&left.1).then(left.0.cmp(&right.0)));
    scores
        .into_iter()
        .take(limit)
        .map(|(id, score)| (id, score.to_bits()))
        .collect()
}

#[cfg(feature = "vector-search")]
fn hits(output: &SearchOutOfCoreOutput) -> Vec<(String, u64)> {
    output
        .result
        .hits
        .iter()
        .map(|hit| (hit.id.clone(), hit.vector_score.to_bits()))
        .collect()
}

#[test]
fn stored_vectors_keep_input_bits_and_current_layout() {
    let documents = corpus(300);
    let path = build("binary-vector-bits", &documents, None);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let mut stored = Vec::new();
    for artifact in &reader.segments {
        assert_eq!(artifact.layout.format, "HAWDB_SEARCH_OUT_OF_CORE_LAYOUT_V4");
        for segment in &artifact.descriptor.segments {
            let mut metrics = SearchOutOfCoreMetrics::default();
            for document in reader
                .read_vector_segment(artifact, segment, &mut metrics)
                .unwrap()
            {
                stored.push((
                    document.id,
                    document
                        .embedding
                        .iter()
                        .map(|value| value.to_bits())
                        .collect::<Vec<_>>(),
                ));
            }
        }
    }
    let expected = documents
        .iter()
        .filter_map(|document| {
            Some((
                document.id.clone(),
                document
                    .embedding
                    .as_ref()?
                    .iter()
                    .map(|value| value.to_bits())
                    .collect::<Vec<_>>(),
            ))
        })
        .collect::<Vec<_>>();
    assert_eq!(stored, expected);
    fs::remove_dir_all(path).unwrap();
}

#[cfg(feature = "vector-search")]
#[test]
fn exact_and_filtered_scans_match_brute_force_bits() {
    let documents = corpus(300);
    let path = build("binary-vector-exact", &documents, None);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    for number in [1usize, 77, 150, 299] {
        let query = embedding(number + 1000);
        let exact = reader
            .search_with_options_exact("", Some(&query), SearchMode::Vector, options(10, None))
            .unwrap();
        assert_eq!(hits(&exact), reference(&documents, &query, |_| true, 10));
        let mut filtered = options(10, None);
        filtered
            .metadata_filters
            .insert("space_id".into(), "a".into());
        let filtered = reader
            .search_with_options_exact("", Some(&query), SearchMode::Vector, filtered)
            .unwrap();
        assert_eq!(
            hits(&filtered),
            reference(
                &documents,
                &query,
                |document| document.metadata["space_id"] == "a",
                10
            )
        );
    }
    fs::remove_dir_all(path).unwrap();
}

#[cfg(feature = "vector-search")]
#[test]
fn graph_compressed_and_hybrid_serving_match_brute_force_bits() {
    let documents = corpus(300);
    let graph = build("binary-vector-graph", &documents, Some(true));
    let rabitq = build("binary-vector-rabitq", &documents, Some(false));
    let graph_reader = SearchOutOfCoreReader::open(&graph).unwrap();
    let rabitq_reader = SearchOutOfCoreReader::open_with_config(
        &rabitq,
        SearchOutOfCoreConfig {
            max_vector_candidates: NonZeroUsize::new(300).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    for number in [3usize, 64, 200] {
        let query = embedding(number + 2000);
        let expected = reference(&documents, &query, |_| true, 10);
        // A rank window covering the corpus makes graph candidates exhaustive.
        let graph_output = graph_reader
            .search_with_options("", Some(&query), SearchMode::Vector, options(10, Some(300)))
            .unwrap();
        assert_eq!(hits(&graph_output), expected);
        let vector = graph_output
            .result
            .retrievers
            .iter()
            .find(|report| report.name == "vector")
            .unwrap();
        assert_eq!(vector.backend, "hawdb_diskann_out_of_core_candidate_graph");
        let compressed = rabitq_reader
            .search_with_options_compressed_vector_projection_mode(
                "",
                Some(&query),
                SearchMode::Vector,
                options(10, None),
                crate::CompressedVectorSearchMode::Required,
            )
            .unwrap();
        assert_eq!(hits(&compressed), expected);

        let mut filtered = options(10, Some(300));
        filtered
            .metadata_filters
            .insert("space_id".into(), "b".into());
        let filtered = graph_reader
            .search_with_options("", Some(&query), SearchMode::Vector, filtered)
            .unwrap();
        assert_eq!(
            hits(&filtered),
            reference(
                &documents,
                &query,
                |document| document.metadata["space_id"] == "b",
                10
            )
        );

        #[cfg(feature = "full-text-search")]
        {
            let hybrid = graph_reader
                .search_with_options(
                    "storage",
                    Some(&query),
                    SearchMode::Hybrid,
                    options(20, Some(300)),
                )
                .unwrap();
            assert!(!hybrid.result.hits.is_empty());
            let scorer =
                crate::VectorRelevanceQuery::new(&query, hawdb_core::VectorDistance::Cosine);
            for hit in &hybrid.result.hits {
                let document = documents
                    .iter()
                    .find(|document| document.id == hit.id)
                    .unwrap();
                let expected = document
                    .embedding
                    .as_deref()
                    .and_then(|embedding| scorer.score(embedding))
                    .filter(|score| *score > 0.0)
                    .unwrap_or(0.0);
                assert_eq!(hit.vector_score.to_bits(), expected.to_bits(), "{}", hit.id);
            }
        }
    }
    drop((graph_reader, rabitq_reader));
    fs::remove_dir_all(graph).unwrap();
    fs::remove_dir_all(rabitq).unwrap();
}

#[cfg(feature = "vector-search")]
#[test]
fn euclidean_graph_and_exact_serving_match_brute_force_l2_bits() {
    let documents = corpus(300);
    let path = build_with(
        "binary-vector-l2",
        &documents,
        Some(true),
        Some(hawdb_core::VectorDistance::Euclidean),
    );
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    for number in [5usize, 120, 260] {
        let query = embedding(number + 3000);
        let expected = reference_with(
            hawdb_core::VectorDistance::Euclidean,
            &documents,
            &query,
            |_| true,
            10,
        );
        let graph = reader
            .search_with_options("", Some(&query), SearchMode::Vector, options(10, Some(300)))
            .unwrap();
        assert_eq!(hits(&graph), expected);
        let exact = reader
            .search_with_options_exact("", Some(&query), SearchMode::Vector, options(10, None))
            .unwrap();
        assert_eq!(hits(&exact), expected);
    }
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn superseded_text_vector_layouts_fail_closed_with_a_rebuild_path() {
    let documents = corpus(20);
    let path = build("binary-vector-old-layout", &documents, None);
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let artifact = &reader.segments[0];
    let mut layout = artifact.layout.clone();
    layout
        .validate(
            &reader.manifest.segments[0],
            &artifact.descriptor,
            reader.config.max_compressed_segment_bytes.get(),
        )
        .unwrap();
    layout.format = "HAWDB_SEARCH_OUT_OF_CORE_LAYOUT_V1".into();
    let error = layout
        .validate(
            &reader.manifest.segments[0],
            &artifact.descriptor,
            reader.config.max_compressed_segment_bytes.get(),
        )
        .unwrap_err();
    assert!(
        matches!(&error, HawDBError::Storage(message)
            if message.contains("superseded vector sidecar format")
                && message.contains("rebuild the search projection")),
        "{error:?}"
    );
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
fn required_rerank_preserves_checksum_budget_and_cancellation_guards() {
    let path = test_dir("selected-vector-read-guards");
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &path,
        SearchOutOfCoreGenerationBuildOptions {
            embedding_manifest: Some(SearchEmbeddingManifest {
                model: "selected-vector-test".into(),
                version: Some("v1".into()),
                dimension: 2,
            }),
            vector_backend: None,
            ..Default::default()
        },
    )
    .unwrap();
    for number in 0..8 {
        writer
            .push(SearchDocument {
                id: format!("memory:{number:03}"),
                title: "Selected vector test".into(),
                content: "Synthetic content".into(),
                embedding: Some(vec![number as f32 + 1.0, 16.0 - number as f32]),
                metadata: BTreeMap::new(),
            })
            .unwrap();
    }
    writer.finish().unwrap();
    for candidate_limit in [1, 8] {
        let reader = SearchOutOfCoreReader::open_with_config(
            &path,
            SearchOutOfCoreConfig {
                max_vector_candidates: NonZeroUsize::new(candidate_limit).unwrap(),
                ..Default::default()
            },
        )
        .unwrap();
        let query = |execution| {
            reader.search_with_options_compressed_vector_projection_execution_options(
                "",
                Some(&[1.0, 0.5]),
                SearchMode::Vector,
                options(1, None),
                crate::CompressedVectorSearchMode::Required,
                execution,
            )
        };
        let initial = query(VectorSearchExecutionOptions::default()).unwrap();
        let report = initial
            .result
            .retrievers
            .iter()
            .find(|report| report.name == "vector")
            .unwrap();
        assert_eq!(
            report.backend,
            "hawdb_rabitq_out_of_core_candidate_projection"
        );
        assert_eq!(report.reranked_candidate_count, candidate_limit);
        assert_eq!(initial.result.hits.len(), 1);
        assert_eq!(
            initial.metrics.vector_bytes_read,
            8 * candidate_limit as u64
        );
        assert!(report.fallback_reason_codes.is_empty());

        if candidate_limit == 8 {
            let raw = reader
                .search_with_options_compressed_vector_projection_execution_options(
                    "",
                    Some(&[1.0, 0.5]),
                    SearchMode::Vector,
                    options(1, None),
                    crate::CompressedVectorSearchMode::Disabled,
                    VectorSearchExecutionOptions::default(),
                )
                .unwrap();
            assert_eq!(raw.result.hits[0].id, initial.result.hits[0].id);
            assert_eq!(
                raw.result.hits[0].vector_score.to_bits(),
                initial.result.hits[0].vector_score.to_bits()
            );
        }

        let error = query(VectorSearchExecutionOptions::bounded(
            NonZeroUsize::MIN,
            1,
            None,
        ))
        .unwrap_err();
        assert!(
            matches!(&error, HawDBError::ResourceBudgetExceeded(cause)
                if cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
                    && cause.scope == hawdb_core::ResourceBudgetScope::Operator
                    && cause.owner == "RaBitQ candidate scan"
                    && cause.used == 0
                    && cause.budget == 1
                    && cause.requested > cause.budget
                    // The 1-byte per-query admission binds, not the reader cap (#1767).
                    && cause.budget_option
                        == hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes),
            "{error:?}"
        );

        let cancellation = crate::RuntimeCancellationToken::new();
        let task_context = crate::RuntimeTaskContext::without_deadline(cancellation.clone());
        assert!(cancellation.cancel());
        let error = query(VectorSearchExecutionOptions::bounded(
            NonZeroUsize::MIN,
            4 * 1024 * 1024,
            Some(&task_context),
        ))
        .unwrap_err();
        assert!(error.to_string().contains("cancelled"), "{error}");
        let repeated = query(VectorSearchExecutionOptions::default()).unwrap();
        assert_eq!(repeated.result.hits[0].id, initial.result.hits[0].id);
        assert_eq!(
            repeated.result.hits[0].vector_score.to_bits(),
            initial.result.hits[0].vector_score.to_bits()
        );

        assert_eq!(reader.segments.len(), 1);
        let artifact = &reader.segments[0];
        assert!(artifact.descriptor.segments.len() > 1);
        let hit_id = initial.result.hits[0].id.as_str();
        let (layout, segment) = artifact
            .layout
            .segments
            .iter()
            .zip(&artifact.descriptor.segments)
            .find(|(_, segment)| {
                segment.first_document_id.as_str() <= hit_id
                    && hit_id <= segment.last_document_id.as_str()
            })
            .unwrap();
        let range = layout.vectors;
        assert!(range.offset > 0);
        let payload = path.join(&reader.manifest.segments[0].vector_payload_file);
        let original_payload = fs::read(&payload).unwrap();
        // Rows are fixed-stride 8-byte records at the end of the segment.
        let number = |id: &str| id["memory:".len()..].parse::<u64>().unwrap();
        let index = number(hit_id) - number(&segment.first_document_id);
        let row = range.offset + range.length - (range.entry_count as u64 - index) * 8;
        for (position, expected) in [
            (row, "row checksum mismatch"),
            (range.offset + 30, "vector sidecar"),
        ] {
            let mut file = OpenOptions::new().write(true).open(&payload).unwrap();
            file.seek(SeekFrom::Start(position)).unwrap();
            file.write_all(&[original_payload[usize::try_from(position).unwrap()] ^ 0x40])
                .unwrap();
            file.sync_all().unwrap();
            drop(file);
            let error = query(VectorSearchExecutionOptions::default()).unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            fs::write(&payload, &original_payload).unwrap();
        }
        drop(reader);
    }
    fs::remove_dir_all(path).unwrap();
}

#[cfg(feature = "vector-search")]
fn vector_report(output: &SearchOutOfCoreOutput) -> &crate::SearchRetrieverReport {
    output
        .result
        .retrievers
        .iter()
        .find(|report| report.name == "vector")
        .unwrap()
}

/// Per-query navigation beam and candidate window (#1470): explicit defaults
/// agree, a smaller beam or window does less graph work, the beam never
/// drops below the result count, and the window stays within the reader's
/// `max_vector_candidates`.
#[cfg(feature = "vector-search")]
#[test]
fn graph_navigation_beam_and_candidate_window_are_per_query() {
    let documents = corpus(300);
    let graph = build("vector-query-options", &documents, Some(true));
    let reader = SearchOutOfCoreReader::open(&graph).unwrap();
    let query = embedding(2064);
    let search = |execution: VectorSearchExecutionOptions<'_>, limit: usize| {
        reader.search_with_options_compressed_vector_projection_execution_options(
            "",
            Some(&query),
            SearchMode::Vector,
            options(limit, None),
            crate::CompressedVectorSearchMode::Disabled,
            execution,
        )
    };
    let default = search(VectorSearchExecutionOptions::default(), 10).unwrap();
    let explicit_default = search(
        VectorSearchExecutionOptions::default()
            .with_navigation_beam(NonZeroUsize::new(256).unwrap())
            .with_candidate_window(NonZeroUsize::new(128).unwrap()),
        10,
    )
    .unwrap();
    assert_eq!(hits(&explicit_default), hits(&default));
    assert_eq!(
        vector_report(&explicit_default).candidate_scan_payload_bytes_read,
        vector_report(&default).candidate_scan_payload_bytes_read
    );
    assert_eq!(vector_report(&default).generated_candidate_count, 128);

    // A narrow beam and window read less of the graph and still return the
    // limit. A wider beam on this small store scores every vector (#1970).
    let narrow = search(
        VectorSearchExecutionOptions::default()
            .with_navigation_beam(NonZeroUsize::new(16).unwrap())
            .with_candidate_window(NonZeroUsize::new(16).unwrap()),
        10,
    )
    .unwrap();
    assert_eq!(narrow.result.hits.len(), 10);
    assert!(
        vector_report(&narrow).candidate_scan_payload_bytes_read
            < vector_report(&default).candidate_scan_payload_bytes_read
    );
    // A beam below the candidate count is raised to it: beam 1 equals beam
    // equal to the window.
    let one = search(
        VectorSearchExecutionOptions::default()
            .with_navigation_beam(NonZeroUsize::MIN)
            .with_candidate_window(NonZeroUsize::new(16).unwrap()),
        10,
    )
    .unwrap();
    let sixteen = search(
        VectorSearchExecutionOptions::default()
            .with_navigation_beam(NonZeroUsize::new(16).unwrap())
            .with_candidate_window(NonZeroUsize::new(16).unwrap()),
        10,
    )
    .unwrap();
    assert_eq!(hits(&one), hits(&sixteen));
    assert_eq!(
        vector_report(&one).candidate_scan_payload_bytes_read,
        vector_report(&sixteen).candidate_scan_payload_bytes_read
    );

    // The window sets the generated candidates, never below the limit.
    assert_eq!(vector_report(&sixteen).generated_candidate_count, 16);
    let below_limit = search(
        VectorSearchExecutionOptions::default()
            .with_candidate_window(NonZeroUsize::new(4).unwrap()),
        10,
    )
    .unwrap();
    assert_eq!(below_limit.result.hits.len(), 10);
    assert_eq!(vector_report(&below_limit).generated_candidate_count, 10);
    // A window covering the corpus is exhaustive and matches brute force,
    // once the reader admits that many candidates.
    let wide_reader = SearchOutOfCoreReader::open_with_config(
        &graph,
        SearchOutOfCoreConfig {
            max_vector_candidates: NonZeroUsize::new(300).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    let wide = wide_reader
        .search_with_options_compressed_vector_projection_execution_options(
            "",
            Some(&query),
            SearchMode::Vector,
            options(10, None),
            crate::CompressedVectorSearchMode::Disabled,
            VectorSearchExecutionOptions::default()
                .with_candidate_window(NonZeroUsize::new(300).unwrap()),
        )
        .unwrap();
    assert_eq!(hits(&wide), reference(&documents, &query, |_| true, 10));
    // Above the reader's candidate limit the query is refused, not truncated.
    let error = search(
        VectorSearchExecutionOptions::default()
            .with_candidate_window(NonZeroUsize::new(5_000).unwrap()),
        10,
    )
    .map(|_| ())
    .unwrap_err()
    .to_string();
    assert!(error.contains("max_vector_candidates"), "{error}");
    drop((reader, wide_reader));
    fs::remove_dir_all(graph).unwrap();
}

/// The reader's `default_navigation_beam` (#1614) applies to queries that set
/// no beam, exactly as if each query set it, and a per-query beam still wins.
#[cfg(feature = "vector-search")]
#[test]
fn configured_default_navigation_beam_applies_unless_a_query_sets_one() {
    let documents = corpus(300);
    let graph = build("vector-default-beam", &documents, Some(true));
    let query = embedding(2064);
    // The window is below the beam, so the configured beam is the one in effect.
    let search = |reader: &SearchOutOfCoreReader, execution: VectorSearchExecutionOptions<'_>| {
        reader
            .search_with_options_compressed_vector_projection_execution_options(
                "",
                Some(&query),
                SearchMode::Vector,
                options(10, None),
                crate::CompressedVectorSearchMode::Disabled,
                execution.with_candidate_window(NonZeroUsize::new(16).unwrap()),
            )
            .unwrap()
    };
    let default_reader = SearchOutOfCoreReader::open(&graph).unwrap();
    assert_eq!(
        default_reader.config.default_navigation_beam.get(),
        crate::DEFAULT_OUT_OF_CORE_NAVIGATION_BEAM
    );
    let narrow_reader = SearchOutOfCoreReader::open_with_config(
        &graph,
        SearchOutOfCoreConfig {
            default_navigation_beam: NonZeroUsize::new(16).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    let configured = search(&narrow_reader, VectorSearchExecutionOptions::default());
    let explicit = search(
        &default_reader,
        VectorSearchExecutionOptions::default()
            .with_navigation_beam(NonZeroUsize::new(16).unwrap()),
    );
    assert_eq!(hits(&configured), hits(&explicit));
    assert_eq!(
        vector_report(&configured).candidate_scan_adaptive_exact_scan_count,
        0
    );
    assert_eq!(
        vector_report(&configured).candidate_scan_payload_bytes_read,
        vector_report(&explicit).candidate_scan_payload_bytes_read
    );
    let wide = search(&default_reader, VectorSearchExecutionOptions::default());
    assert!(
        vector_report(&configured).candidate_scan_payload_bytes_read
            < vector_report(&wide).candidate_scan_payload_bytes_read
    );
    // A per-query beam overrides the configured default.
    let overridden = search(
        &narrow_reader,
        VectorSearchExecutionOptions::default().with_navigation_beam(
            NonZeroUsize::new(crate::DEFAULT_OUT_OF_CORE_NAVIGATION_BEAM).unwrap(),
        ),
    );
    assert_eq!(hits(&overridden), hits(&wide));
    assert_eq!(
        vector_report(&overridden).candidate_scan_payload_bytes_read,
        vector_report(&wide).candidate_scan_payload_bytes_read
    );
    drop((default_reader, narrow_reader));
    fs::remove_dir_all(graph).unwrap();
}

/// The default navigation budget (#1614) must execute the 256-wide graph
/// search, while callers can still request the former 1024-wide search.
#[cfg(feature = "vector-search")]
#[test]
fn default_navigation_beam_bounds_graph_work_and_preserves_explicit_wide_search() {
    // More vectors than the small-domain scan covers at the default beam.
    let documents = corpus(4400);
    let graph = build("vector-default-bounded-beam", &documents, Some(true));
    let reader = SearchOutOfCoreReader::open(&graph).unwrap();
    let query = embedding(2064);
    let search = |execution| {
        reader
            .search_with_options_compressed_vector_projection_execution_options(
                "",
                Some(&query),
                SearchMode::Vector,
                options(10, None),
                crate::CompressedVectorSearchMode::Disabled,
                execution,
            )
            .unwrap()
    };
    let default = search(VectorSearchExecutionOptions::default());
    let bounded = search(
        VectorSearchExecutionOptions::default()
            .with_navigation_beam(NonZeroUsize::new(256).unwrap()),
    );
    let wide = search(
        VectorSearchExecutionOptions::default()
            .with_navigation_beam(NonZeroUsize::new(1024).unwrap()),
    );
    assert_eq!(hits(&default), hits(&bounded));
    assert_eq!(
        vector_report(&default).candidate_scan_payload_bytes_read,
        vector_report(&bounded).candidate_scan_payload_bytes_read,
        "default queries must use the bounded beam"
    );
    assert_eq!(
        vector_report(&default).candidate_scan_adaptive_exact_scan_count,
        0
    );
    assert!(
        vector_report(&default).candidate_scan_payload_bytes_read
            < vector_report(&wide).candidate_scan_payload_bytes_read,
        "the explicit wide search must remain available and do more graph work"
    );
    assert_eq!(
        hits(&default),
        reference(&documents, &query, |_| true, 10),
        "the fixed regression fixture must retain its exact top ten"
    );
    assert_eq!(hits(&wide), hits(&default));
    drop(reader);
    fs::remove_dir_all(graph).unwrap();
}

/// A default query whose traversal spreads over a small cosine store returns the
/// exact top ten even when the nearest vector has almost no in-links (#1970). The former
/// traversal at the default beam loses this fixture's rank-1 document.
#[cfg(feature = "vector-search")]
#[test]
fn small_store_default_query_finds_a_hard_to_reach_cosine_neighbor() {
    const COUNT: usize = 900;
    const DIMENSION: usize = 32;
    let mut random = 0x1234_5678_9abc_def0u64;
    let mut noise = || {
        (0..4).fold(0.0f64, |sum, _| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            sum + (random % 10_000) as f64 / 5000.0 - 1.0
        })
    };
    let template = corpus(COUNT);
    let documents: Vec<_> = template
        .into_iter()
        .enumerate()
        .map(|(ordinal, document)| {
            let mut vector: Vec<f64> = (0..DIMENSION).map(|_| noise()).collect();
            if ordinal == COUNT - 1 {
                vector[1] += 14.0;
                vector[0] = vector[1..]
                    .iter()
                    .map(|value| value * value)
                    .sum::<f64>()
                    .sqrt();
            } else {
                vector[1] = -3.0;
                vector[0] = if ordinal < 400 { 2.5 } else { -1.0 };
            }
            SearchDocument {
                embedding: Some(vector.into_iter().map(|value| value as f32).collect()),
                ..document
            }
        })
        .collect();
    let mut query = vec![0.0f32; DIMENSION];
    query[0] = 1.0;
    let root = build("vector-hard-to-reach", &documents, Some(true));
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let search = |execution| {
        reader
            .search_with_options_compressed_vector_projection_execution_options(
                "",
                Some(&query),
                SearchMode::Vector,
                options(10, None),
                crate::CompressedVectorSearchMode::Disabled,
                execution,
            )
            .unwrap()
    };
    let default = search(VectorSearchExecutionOptions::default());
    let expected = reference(&documents, &query, |_| true, 10);
    assert_eq!(expected[0].0, documents[COUNT - 1].id);
    assert_eq!(hits(&default), expected);
    let report = vector_report(&default);
    assert_eq!(report.backend, "hawdb_diskann_out_of_core_candidate_graph");
    assert_eq!(report.candidate_scan_adaptive_exact_scan_count, 1);
    assert_eq!(report.candidate_scan_scored_document_count, COUNT);
    // Identical to the explicit exact path, scores included.
    let exact = reader
        .search_with_options_exact("", Some(&query), SearchMode::Vector, options(10, None))
        .unwrap();
    assert_eq!(hits(&default), hits(&exact));
    // Negative control: the fixture stays hard for the graph itself.
    let narrow = search(
        VectorSearchExecutionOptions::default()
            .with_navigation_beam(NonZeroUsize::new(48).unwrap())
            .with_candidate_window(NonZeroUsize::new(48).unwrap()),
    );
    assert_eq!(
        vector_report(&narrow).candidate_scan_adaptive_exact_scan_count,
        0
    );
    assert!(hits(&narrow).iter().all(|hit| hit.0 != expected[0].0));
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// Later graphs of a segmented store stop early once earlier graphs hold the
/// results (#1918): the exact top ten stays, with fewer vectors scored. A result
/// as wide as the candidate window gives no useful bound and is the control.
#[cfg(feature = "vector-search")]
#[test]
fn segmented_graphs_share_a_result_bound_without_losing_results() {
    // Three graphs above the small-domain scan limit of the default beam, with
    // the last one alone holding the neighbors of the final queries.
    const ROWS: usize = 2950;
    let documents = result_bound_documents(ROWS);
    let root = build_graphs("vector-result-bound", &documents, ROWS);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let search = |query: &[f32], limit, space: Option<&str>| {
        let mut query_options = options(limit, None);
        query_options
            .metadata_filters
            .extend(space.map(|space| ("space_id".to_string(), space.to_string())));
        reader
            .search_with_options_compressed_vector_projection_execution_options(
                "",
                Some(query),
                SearchMode::Vector,
                query_options,
                crate::CompressedVectorSearchMode::Disabled,
                VectorSearchExecutionOptions::default(),
            )
            .unwrap()
    };
    let (mut bounded, mut unbounded) = (0, 0);
    for number in 0..24 {
        let mut query = embedding(20_000 + number);
        if number >= 20 {
            query[0] += 4.0;
        }
        let narrow = search(&query, 10, None);
        assert_eq!(hits(&narrow), reference(&documents, &query, |_| true, 10));
        let report = vector_report(&narrow);
        assert_eq!(report.candidate_scan_segment_count, 3);
        assert_eq!(report.candidate_scan_adaptive_exact_scan_count, 0);
        // The candidate window is still filled from every graph.
        assert_eq!(report.reranked_candidate_count, 128);
        let again = search(&query, 10, None);
        assert_eq!(hits(&again), hits(&narrow));
        assert_eq!(
            vector_report(&again).candidate_scan_scored_document_count,
            report.candidate_scan_scored_document_count
        );
        let wide = search(&query, 128, None);
        assert_eq!(hits(&wide)[..10], hits(&narrow));
        assert!(
            report.candidate_scan_scored_document_count
                <= vector_report(&wide).candidate_scan_scored_document_count
        );
        bounded += report.candidate_scan_scored_document_count;
        unbounded += vector_report(&wide).candidate_scan_scored_document_count;
        // A filter keeps its own traversal.
        let keep = |document: &SearchDocument| document.metadata["space_id"] == "b";
        assert_eq!(
            hits(&search(&query, 10, Some("b"))),
            reference(&documents, &query, keep, 10)
        );
    }
    assert!(bounded * 20 < unbounded * 19, "{bounded} {unbounded}");
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// The shared bound also follows Euclidean raw distances. The projection score
/// encoding is metric-specific, so this control compares a three-graph L2 store
/// with brute force and records that the later layer receives a bound.
#[cfg(feature = "vector-search")]
#[test]
fn segmented_graphs_share_an_euclidean_result_bound_without_losing_results() {
    const ROWS: usize = 2950;
    let documents = result_bound_documents(ROWS);
    let root = build_graphs_with_metric(
        "vector-result-bound-l2",
        &documents,
        ROWS,
        hawdb_core::VectorDistance::Euclidean,
    );
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let search = |query: &[f32], limit| {
        reader
            .search_with_options_compressed_vector_projection_execution_options(
                "",
                Some(query),
                SearchMode::Vector,
                options(limit, None),
                crate::CompressedVectorSearchMode::Disabled,
                VectorSearchExecutionOptions::default(),
            )
            .unwrap()
    };
    let (mut bounded, mut unbounded) = (0, 0);
    for number in 0..8 {
        let mut query = embedding(20_000 + number);
        if number >= 6 {
            query[0] += 4.0;
        }
        crate::out_of_core::vector_serving::RESULT_BOUNDS.with_borrow_mut(Vec::clear);
        let narrow = search(&query, 10);
        if number == 0 {
            let bounds = crate::out_of_core::vector_serving::RESULT_BOUNDS.take();
            assert_eq!(
                bounds.iter().map(|bound| bound.0).collect::<Vec<_>>(),
                [0, 1, 2]
            );
            assert!(
                bounds[2].1.is_some(),
                "the earlier L2 graphs fill the retained page"
            );
        }
        assert_eq!(
            hits(&narrow),
            reference_with(
                hawdb_core::VectorDistance::Euclidean,
                &documents,
                &query,
                |_| true,
                10,
            )
        );
        let report = vector_report(&narrow);
        assert_eq!(report.candidate_scan_segment_count, 3);
        let wide = search(&query, 128);
        assert_eq!(hits(&wide)[..10], hits(&narrow));
        assert!(
            report.candidate_scan_scored_document_count
                <= vector_report(&wide).candidate_scan_scored_document_count
        );
        bounded += report.candidate_scan_scored_document_count;
        unbounded += vector_report(&wide).candidate_scan_scored_document_count;
    }
    assert!(bounded <= unbounded, "{bounded} {unbounded}");
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "vector-search")]
#[test]
fn diskann_out_of_core_reuses_visibility_ids_and_skips_vector_sidecar_hydration() {
    let documents: Vec<SearchDocument> = corpus(180);
    let root = build_graphs("vector-diskann-visibility-no-rescore", &documents, 180);
    let base_reader = SearchOutOfCoreReader::open(&root).unwrap();
    // Append a delta generation updating a subset of documents so visibility is non-empty.
    let mut delta_rows = Vec::new();
    let mut expected_map: BTreeMap<String, SearchDocument> = documents
        .into_iter()
        .map(|doc| (doc.id.clone(), doc))
        .collect();
    for number in (0..180).step_by(9) {
        let row = crate::SearchProjectionRow {
            kind: crate::SearchProjectionKind::Memory,
            external_id: format!("{number:04}"),
            title: format!("graph note {number}"),
            body: "updated delta body".into(),
            embedding: Some(embedding(number + 5_000)),
            source_id: None,
            metadata: BTreeMap::from([
                ("kind".to_string(), "memory".to_string()),
                ("external_id".to_string(), format!("{number:04}")),
                ("space_id".to_string(), "a".to_string()),
            ]),
        };
        let doc = row.clone().into_document();
        expected_map.insert(doc.id.clone(), doc);
        delta_rows.push(row);
    }
    let update = SearchOutOfCoreGenerationWriter::prepare_delta(
        &base_reader,
        crate::SearchProjectionDelta {
            upserts: delta_rows,
            ..Default::default()
        },
        SearchOutOfCoreGenerationBuildOptions {
            embedding_manifest: Some(SearchEmbeddingManifest {
                model: "binary-vector-test".into(),
                version: Some("v1".into()),
                dimension: DIMENSION,
            }),
            vector_backend: Some(hawdb_core::VectorIndexBackend::default()),
            ..Default::default()
        },
    )
    .unwrap();
    update.finish().unwrap();
    drop(base_reader);

    let expected_docs: Vec<SearchDocument> = expected_map.into_values().collect();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(
        !reader.visibility.is_empty(),
        "delta generation must activate non-empty visibility"
    );

    let query = embedding(4242);
    let expected = reference(&expected_docs, &query, |_| true, 10);
    let opts = options(10, Some(200));
    let scores_only = reader
        .search_with_hydration(
            "",
            Some(&query),
            SearchMode::Vector,
            opts.clone(),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::ScoresOnly,
        )
        .unwrap();
    let documents_out = reader
        .search_with_hydration(
            "",
            Some(&query),
            SearchMode::Vector,
            opts,
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Documents,
        )
        .unwrap();
    assert_eq!(hits(&scores_only), expected);
    assert_eq!(hits(&documents_out), expected);
    // Hydrating Documents for SearchMode::Vector must reuse candidate.vector_score
    // without reading any raw vector sidecar rows again (#2209).
    assert_eq!(
        documents_out.metrics.vector_bytes_read,
        scores_only.metrics.vector_bytes_read
    );
    assert_eq!(
        vector_report(&documents_out).backend,
        "hawdb_diskann_out_of_core_candidate_graph"
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}
