// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn hydration_byte_refusal_preserves_the_complete_operation_budget() {
    let root = super::super::super::tests::test_dir("hydration-byte-budget");
    let mut documents = (0..4).map(document).collect::<Vec<_>>();
    for (number, source) in documents.iter_mut().enumerate() {
        source.content = "body ".repeat(10 * (number + 1));
    }
    documents[1].content = "unselected ".repeat(4096);
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default())
        .unwrap()
        .with_storage_format(crate::out_of_core::SearchOutOfCoreStorageFormat::Compatible);
    for source in &documents {
        writer.push(source.clone()).unwrap();
    }
    writer.finish().unwrap();

    // The requested order differs from physical traversal. The last refusal
    // must include both an earlier segment and an earlier selected row here.
    let expected = vec![
        documents[3].clone(),
        documents[0].clone(),
        documents[2].clone(),
    ];
    let ids = expected
        .iter()
        .map(|source| source.id.clone())
        .collect::<Vec<_>>();
    let required = expected.iter().map(search_document_bytes).sum::<u64>();
    assert!(search_document_bytes(&documents[1]) > required);
    let reference = SearchOutOfCoreReader::open(&root).unwrap();
    let segment_ids = documents
        .iter()
        .map(|source| {
            reference
                .segment_for_document(&source.id)
                .unwrap()
                .unwrap()
                .segment
                .segment_id
        })
        .collect::<Vec<_>>();
    assert_eq!(segment_ids, vec![0, 0, 1, 1]);
    assert_eq!(
        reference.hydrate_documents(&ids).unwrap().documents,
        expected
    );

    let config = SearchOutOfCoreConfig {
        max_hydrated_bytes: NonZeroU64::new(required - 1).unwrap(),
        ..Default::default()
    };
    let reader = SearchOutOfCoreReader::open_with_config(&root, config).unwrap();
    let previous_segment = search_document_bytes(&documents[0]);
    let previous_document = search_document_bytes(&documents[2]);
    let requested = search_document_bytes(&documents[3]);
    let remaining = required - 1 - previous_segment;
    let expected_error = HawDBError::from(ResourceBudgetError {
        resource: ResourceBudgetKind::MemoryBytes,
        scope: ResourceBudgetScope::Operator,
        owner: "search hydration".to_string(),
        memory_class: None,
        requested,
        used: previous_segment + previous_document,
        budget: required - 1,
        budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedBytes,
        message: format!(
            "search hydration requires {} bytes, exceeding {remaining}",
            previous_document + requested
        ),
        retryable: false,
    });
    for _ in 0..2 {
        assert_eq!(reader.hydrate_documents(&ids).unwrap_err(), expected_error);
        let output = reader
            .hydrate_documents(std::slice::from_ref(&documents[0].id))
            .unwrap();
        assert_eq!(output.documents, vec![documents[0].clone()]);
        assert_eq!(output.metrics.hydrated_bytes, previous_segment);
    }

    let exact = SearchOutOfCoreReader::open_with_config(
        &root,
        SearchOutOfCoreConfig {
            max_hydrated_bytes: NonZeroU64::new(required).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    let output = exact.hydrate_documents(&ids).unwrap();
    assert_eq!(output.documents, expected);
    assert_eq!(output.metrics.hydrated_documents, ids.len());
    assert_eq!(output.metrics.hydrated_bytes, required);
    assert_eq!(output.metrics.content_index_reads, 2);

    let count_limited = SearchOutOfCoreReader::open_with_config(
        &root,
        SearchOutOfCoreConfig {
            max_hydrated_documents: NonZeroUsize::new(2).unwrap(),
            max_hydrated_bytes: NonZeroU64::new(1).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    // Too many requested ids is a typed budget refusal, not a storage fault,
    // for hydration by id and for mutation-target loading (#1754).
    let assert_count_refusal = |error: HawDBError, owner: &str| match error {
        HawDBError::ResourceBudgetExceeded(details) => {
            assert_eq!(details.resource, ResourceBudgetKind::MetadataEntries);
            assert_eq!(details.scope, ResourceBudgetScope::Operator);
            assert_eq!(details.owner, owner, "{details:?}");
            assert_eq!(details.requested, 3, "{details:?}");
            assert_eq!(details.budget, 2, "{details:?}");
            assert_eq!(
                details.budget_option,
                hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedDocuments,
                "{details:?}"
            );
        }
        other => panic!("{other:?}"),
    };
    // Each caller reports itself as the budget owner (#1767).
    assert_count_refusal(
        count_limited.hydrate_documents(&ids).unwrap_err(),
        "search hydration by id",
    );
    assert_count_refusal(
        count_limited
            .resolve_mutation_targets(&ids.iter().cloned().collect())
            .unwrap_err(),
        "search mutation target resolution",
    );
    drop((reference, reader, exact, count_limited));
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn hydration_integrity_checks_precede_byte_refusals_after_draining() {
    let mut sources = vec![document(0), document(1)];
    sources[0].content = "first".to_string();
    let (text, segment) = fixture(&sources);
    assert!(text.len() > INPUT_BYTES);
    let ids = BTreeSet::from([sources[0].id.clone()]);
    let payload = compressed(text.as_bytes());
    let valid = envelope(&payload, text.len(), checksum_bytes(text.as_bytes()));
    let invalid = envelope(&payload, text.len(), checksum_bytes(text.as_bytes()) ^ 1);
    for (bytes, checksum, expected_integrity_error) in [
        (&valid, checksum_bytes(&valid), None),
        (
            &invalid,
            checksum_bytes(&invalid),
            Some("uncompressed checksum mismatch"),
        ),
        (
            &valid,
            checksum_bytes(&valid) ^ 1,
            Some("payload checksum mismatch"),
        ),
    ] {
        let mut input = Cursor::new(bytes);
        INFLATED_BYTES.set(None);
        let error = read_selected(
            &mut input,
            bytes.len() as u64,
            checksum,
            &segment,
            Wanted {
                ids: &ids,
                embeddings: true,
            },
            u64::MAX,
            HydrationBudget {
                limit: 20,
                used: 19,
            },
        )
        .unwrap_err();
        assert_eq!(input.position(), bytes.len() as u64);
        assert_eq!(INFLATED_BYTES.get(), Some(text.len() as u64));
        match expected_integrity_error {
            Some(message) => assert_eq!(error, super::super::invalid(message)),
            None => assert!(matches!(
                error,
                HawDBError::ResourceBudgetExceeded(details)
                    if details.requested == search_document_bytes(&sources[0])
                        && details.used == 19 && details.budget == 20
            )),
        }
    }
}

/// Text-only hits are charged the bytes they hold, one count from selection
/// through the cross-segment check and the metric, so two hits fit or are
/// refused alike whether they share a segment or not (#1917 review).
/// Text hits need lexical retrieval, so this needs full-text search.
#[cfg(feature = "full-text-search")]
#[test]
fn text_hit_budget_is_the_same_within_and_across_segments() {
    let root = super::super::super::tests::test_dir("hydration-text-budget");
    let contents = ["alpha gamma", "alpha delta", "delta gamma", "omega sigma"];
    let documents = contents
        .iter()
        .enumerate()
        .map(|(number, content)| SearchDocument {
            id: format!("document:{number:04}"),
            title: "same title".into(),
            content: content.to_string(),
            embedding: Some(vec![number as f32 + 1.0; 32]),
            metadata: BTreeMap::from([("kind".to_string(), "memory".to_string())]),
        })
        .collect::<Vec<_>>();
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &root,
        SearchOutOfCoreGenerationBuildOptions {
            embedding_manifest: Some(crate::SearchEmbeddingManifest {
                model: "text-budget".into(),
                version: Some("v1".into()),
                dimension: 32,
            }),
            ..Default::default()
        },
    )
    .unwrap();
    for source in &documents {
        writer.push(source.clone()).unwrap();
    }
    writer.finish().unwrap();
    let reference = SearchOutOfCoreReader::open(&root).unwrap();
    let segment = |number: usize| {
        reference
            .segment_for_document(&documents[number].id)
            .unwrap()
            .unwrap()
            .segment
            .segment_id
    };
    // "alpha" hits share segment 0; "delta" hits are split over 0 and 1.
    assert_eq!(segment(0), segment(1));
    assert_ne!(segment(1), segment(2));
    let mut held = documents[0].clone();
    held.embedding = None;
    let hit = search_document_bytes(&held);
    let vector = 32 * 4;
    let options = SearchQueryOptions {
        limit: 10,
        offset: 0,
        rank_window: None,
        fusion_weights: Default::default(),
        metadata_filters: BTreeMap::new(),
        policy_epoch: None,
    };
    let governor = hawdb_qos::RuntimeGovernor::new(
        hawdb_qos::RuntimeGovernorConfig::shared_host(),
        hawdb_qos::RuntimeResourceSnapshot::from_parts(
            hawdb_qos::RuntimeResourceBudget::from_limits(
                NonZeroUsize::new(2).unwrap(),
                None,
                None,
            ),
            hawdb_qos::RuntimeMemorySnapshot::from_limits(
                Some(4 << 30),
                Some(4 << 30),
                None,
                None,
                None,
            ),
        ),
        hawdb_qos::IoConcurrencyBudget::new(2, 1),
    );
    // Each request through the plain and the admitted (query-funded) path.
    let run = |reader: &SearchOutOfCoreReader, query: &str| {
        let plain = reader.search_with_options(query, None, SearchMode::Text, options.clone());
        let permit = governor
            .try_admit(
                hawdb_qos::RuntimeWorkRequest::foreground_query(64 << 20, 1 << 20)
                    .with_io_slots(1)
                    .with_blocking(true),
            )
            .unwrap();
        let task = permit.bind_task_context(Default::default());
        let admitted = reader.search_with_options_admitted(
            query,
            None,
            SearchMode::Text,
            options.clone(),
            SearchOutOfCoreExecutionContext {
                access_control: None,
                compressed_vector_search_mode: CompressedVectorSearchMode::Disabled,
                vector_execution_options: VectorSearchExecutionOptions::admitted(64 << 20, &task),
            },
            &permit,
        );
        [plain, admitted]
    };
    // Between one and two hits, including where the split layout used to
    // fit (two held hits plus one vector), both layouts are refused.
    for budget in [hit + 1, 2 * hit - 1] {
        let reader = SearchOutOfCoreReader::open_with_config(
            &root,
            SearchOutOfCoreConfig {
                max_hydrated_bytes: NonZeroU64::new(budget).unwrap(),
                ..Default::default()
            },
        )
        .unwrap();
        for query in ["alpha", "delta"] {
            for result in run(&reader, query) {
                assert!(
                    matches!(&result, Err(HawDBError::ResourceBudgetExceeded(details))
                        if details.budget_option == hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedBytes
                            && details.budget == budget),
                    "{query} {budget}: {result:?}"
                );
            }
        }
    }
    // Exactly two held hits fit in both layouts, and the metric is that count.
    for budget in [2 * hit, 2 * hit + vector] {
        let reader = SearchOutOfCoreReader::open_with_config(
            &root,
            SearchOutOfCoreConfig {
                max_hydrated_bytes: NonZeroU64::new(budget).unwrap(),
                ..Default::default()
            },
        )
        .unwrap();
        for query in ["alpha", "delta"] {
            for result in run(&reader, query) {
                let output = result.unwrap_or_else(|error| panic!("{query} {budget}: {error}"));
                assert_eq!(output.result.hits.len(), 2, "{query}");
                assert_eq!(output.metrics.hydrated_bytes, 2 * hit, "{query} {budget}");
            }
        }
    }
    drop(reference);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn admitted_two_segment_small_blocks_sidecar_hydration_does_not_overreserve_payload_lease() {
    use crate::lexical_projection::QueryContext;
    use crate::out_of_core::metadata_blocks::{MetadataEncoding, BLOCK_TARGET_BYTES};
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};

    let root = super::super::super::tests::test_dir("sidecar-two-seg-tight-budget");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    let mut docs = Vec::new();
    for number in 0..4 {
        let mut doc = document(number);
        // Long document IDs make the `MetadataIndex` tail substantial inside
        // `layout.metadata.length` while keeping both segments `<= BLOCK_TARGET_BYTES`.
        doc.id = format!("doc-{number:02}-{}", "k".repeat(400));
        if number == 1 {
            doc.content = "unselected ".repeat(4096);
        }
        doc.metadata
            .insert("kind".to_string(), "memory".to_string());
        doc.metadata
            .insert("source_id".to_string(), format!("src-{number}"));
        doc.metadata
            .insert("pad".to_string(), format!("p{number}-{}", "z".repeat(400)));
        docs.push(doc.clone());
        writer.push(doc).unwrap();
    }
    writer.finish().unwrap();

    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.segments.len(), 1);
    let artifact = &reader.segments[0];
    assert_eq!(artifact.metadata_encoding, MetadataEncoding::Blocks1);
    assert_eq!(artifact.descriptor.segments.len(), 2);
    let range0 = SearchOutOfCoreReader::artifact_layout_range(artifact, 0)
        .unwrap()
        .metadata
        .length;
    let range1 = SearchOutOfCoreReader::artifact_layout_range(artifact, 1)
        .unwrap()
        .metadata
        .length;
    assert!(range0 <= BLOCK_TARGET_BYTES as u64);
    assert!(range1 <= BLOCK_TARGET_BYTES as u64);

    let make_candidate = |index: usize| SearchScoredCandidate {
        id: docs[index].id.clone(),
        score: 1.0,
        vector_score: 0.0,
        text_score: 1.0,
        rrf_score: 0.0,
        vector_rrf_score: 0.0,
        text_rrf_score: 0.0,
        vector_rank: None,
        text_rank: Some(index + 1),
    };
    let candidates = vec![make_candidate(0), make_candidate(2)];

    let governor = hawdb_qos::RuntimeGovernor::new(
        hawdb_qos::RuntimeGovernorConfig::shared_host(),
        hawdb_qos::RuntimeResourceSnapshot::from_parts(
            hawdb_qos::RuntimeResourceBudget::from_limits(
                NonZeroUsize::new(2).unwrap(),
                None,
                None,
            ),
            hawdb_qos::RuntimeMemorySnapshot::from_limits(
                Some(4 << 30),
                Some(4 << 30),
                None,
                None,
                None,
            ),
        ),
        hawdb_qos::IoConcurrencyBudget::new(2, 1),
    );
    let permit = governor
        .try_admit(
            hawdb_qos::RuntimeWorkRequest::foreground_query(64 << 20, 1 << 20)
                .with_io_slots(1)
                .with_blocking(true),
        )
        .unwrap();
    let task = permit.bind_task_context(Default::default());
    let measure_peak = |batch: &[SearchScoredCandidate]| -> usize {
        let budget = NonZeroUsize::new(128 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "sidecar measure", budget);
        let mut metrics = SearchOutOfCoreMetrics::default();
        let mut loaded = super::super::sidecar::load(
            &reader,
            batch,
            &mut metrics,
            Some(QueryContext {
                memory: &account,
                task: &task,
                execution: Some(&permit),
                io_scope: None,
            }),
            SearchMode::Text,
        )
        .unwrap();
        for candidate in batch {
            assert!(loaded.remove(&candidate.id).is_some());
        }
        let peak = ledger.snapshot().peak_bytes;
        drop(loaded);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        peak
    };

    let single_seg0_peak = measure_peak(&candidates[..1]);
    let single_seg1_peak = measure_peak(&candidates[1..]);
    let peak_bytes = measure_peak(&candidates);

    // Hydrating two `<= 16 KiB` segments under admission skips speculative
    // `layout.metadata.length - HEADER_BYTES` preallocation so peak stays
    // strictly below independent two-query peak and succeeds at exact budget.
    assert!(
        peak_bytes > 0 && peak_bytes < single_seg0_peak + single_seg1_peak,
        "peak_bytes={peak_bytes} vs seg0={single_seg0_peak}, seg1={single_seg1_peak}, ranges {range0}/{range1}"
    );
    let tight_budget = NonZeroUsize::new(peak_bytes).unwrap();
    let tight_ledger = QueryMemoryLedger::new(tight_budget);
    let tight_account = tight_ledger.account(
        QueryMemoryClass::ExternalRead,
        "sidecar hydration tight",
        tight_budget,
    );
    let mut tight_metrics = SearchOutOfCoreMetrics::default();
    let mut tight_loaded = super::super::sidecar::load(
        &reader,
        &candidates,
        &mut tight_metrics,
        Some(QueryContext {
            memory: &tight_account,
            task: &task,
            execution: Some(&permit),
            io_scope: None,
        }),
        SearchMode::Text,
    )
    .unwrap();
    assert!(tight_loaded.remove(&docs[0].id).is_some());
    assert!(tight_loaded.remove(&docs[2].id).is_some());
    assert_eq!(tight_ledger.snapshot().peak_bytes, peak_bytes);
    drop(tight_loaded);
    assert_eq!(tight_ledger.snapshot().used_bytes, 0);

    let under_budget = NonZeroUsize::new(peak_bytes - 1).unwrap();
    let under_ledger = QueryMemoryLedger::new(under_budget);
    let under_account = under_ledger.account(
        QueryMemoryClass::ExternalRead,
        "sidecar hydration under",
        under_budget,
    );
    let mut under_metrics = SearchOutOfCoreMetrics::default();
    let under_result = super::super::sidecar::load(
        &reader,
        &candidates,
        &mut under_metrics,
        Some(QueryContext {
            memory: &under_account,
            task: &task,
            execution: Some(&permit),
            io_scope: None,
        }),
        SearchMode::Text,
    );
    assert!(matches!(
        under_result,
        Err(HawDBError::ResourceBudgetExceeded(_))
    ));
    assert_eq!(under_ledger.snapshot().used_bytes, 0);

    drop(reader);
    fs::remove_dir_all(root).unwrap();
}
