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

fn sources() -> Vec<SearchDocument> {
    (0..4)
        .map(|number| {
            let mut source = document(number);
            source.content = (0..256)
                .map(|word| format!("word{number:02}x{word:04} "))
                .collect();
            source
        })
        .collect()
}

#[test]
fn initial_artifact_admission_splits_oversized_candidates_without_recapturing_bodies() {
    let documents = sources();
    let mut single_content_bytes = 0;
    for source in &documents {
        let root = test_dir("initial_single_content_reference");
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        writer.push(source.clone()).unwrap();
        let report = writer.finish().unwrap();
        single_content_bytes =
            single_content_bytes.max(report.generation_bytes - report.manifest_bytes);
        fs::remove_dir_all(root).unwrap();
    }
    let mut pair_content_bytes = u64::MAX;
    for pair in documents.chunks(2) {
        let root = test_dir("initial_pair_content_reference");
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        for source in pair {
            writer.push(source.clone()).unwrap();
        }
        let report = writer.finish().unwrap();
        pair_content_bytes =
            pair_content_bytes.min(report.generation_bytes - report.manifest_bytes);
        fs::remove_dir_all(root).unwrap();
    }
    assert!(pair_content_bytes > single_content_bytes);
    // Bound between measured single and paired closures. This permits the small
    // JSON length differences in their checksums while requiring every pair to split.
    let limit = single_content_bytes + (pair_content_bytes - single_content_bytes) / 2;
    // The unchanged compression workspace alone needs 8 MiB plus 32 KiB.
    // Keep the insufficient budget as a real rejection case, then admit it
    // alongside both writers' state for the adaptive publication case.
    for budget in [8 * 1024 * 1024, 16 * 1024 * 1024] {
        let root = test_dir("initial_adaptive_content");
        let task = RuntimeTaskContext::default()
            .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(budget, 0));
        let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
            &root,
            SearchOutOfCoreGenerationBuildOptions {
                max_content_documents: NonZeroUsize::new(documents.len()).unwrap(),
                max_content_artifact_bytes: NonZeroU64::new(limit).unwrap(),
                ..Default::default()
            },
            task,
        )
        .unwrap();
        for source in &documents {
            writer.push(source.clone()).unwrap();
        }
        let captured_bytes = writer.spool_bytes;
        let memory = writer.memory.clone();
        let result = writer.finish();
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        assert!(memory.ledger.snapshot().peak_bytes <= budget as usize);
        if budget == 8 * 1024 * 1024 {
            let error = result.unwrap_err();
            assert!(
                error.to_string().contains("query memory account"),
                "{error}"
            );
            assert!(!root.join(OUT_OF_CORE_MANIFEST_FILE).exists());
            assert_eq!(stage_directories(&root), 0);
            fs::remove_dir_all(root).unwrap();
            continue;
        }
        let report = result.unwrap();
        assert_eq!(report.published_content_segments, documents.len());
        assert_eq!(report.spool_bytes, captured_bytes);
        assert!(!report.cleanup_retry_required);
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        assert!(memory.ledger.snapshot().peak_bytes <= budget as usize);
        let reader = super::super::super::SearchOutOfCoreReader::open(&root).unwrap();
        assert_eq!(reader.document_count(), documents.len());
        assert_eq!(
            reader
                .hydrate_documents(
                    &documents
                        .iter()
                        .map(|source| source.id.clone())
                        .collect::<Vec<_>>()
                )
                .unwrap()
                .documents,
            documents
        );
        for (manifest, content) in reader.manifest.segments.iter().zip(&reader.segments) {
            let bytes = manifest.descriptor_len
                + manifest.payload_len
                + manifest.metadata_payload_len
                + manifest.vector_payload_len
                + manifest.layout_len
                + manifest.lexical_manifest_len
                + manifest.rabitq_artifact_len.unwrap_or_default()
                + content.lexical_projection.artifact_len();
            assert!(bytes <= limit);
        }
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn initial_prefixes_never_replace_the_active_selector_on_injected_publication_failure() {
    let mut covered_replaces = 0;
    for failure in 1..128 {
        let root = test_dir("initial_prefix_failure");
        let previous = document(99);
        let mut initial =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        initial.push(previous.clone()).unwrap();
        initial.finish().unwrap();
        let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &root,
            SearchOutOfCoreGenerationBuildOptions {
                max_content_documents: NonZeroUsize::new(2).unwrap(),
                ..Default::default()
            },
        )
        .unwrap();
        let documents: Vec<_> = (0..5).map(document).collect();
        for source in &documents {
            writer.push(source.clone()).unwrap();
        }
        super::super::io::fail_replace_at(failure);
        let result = writer.finish();
        super::super::io::fail_replace_at(0);
        let reader = super::super::super::SearchOutOfCoreReader::open(&root).unwrap();
        let success = match result {
            Err(error) => {
                assert!(
                    error
                        .to_string()
                        .contains("injected publication replace failure"),
                    "{error}"
                );
                assert_eq!(
                    fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
                    before
                );
                assert_eq!(reader.document_count(), 1);
                assert_eq!(
                    reader
                        .hydrate_documents(std::slice::from_ref(&previous.id))
                        .unwrap()
                        .documents,
                    vec![previous]
                );
                covered_replaces += 1;
                false
            }
            Ok(report) => {
                assert_eq!(report.published_content_segments, 3);
                assert_eq!(reader.document_count(), documents.len());
                assert_eq!(
                    reader
                        .hydrate_documents(
                            &documents
                                .iter()
                                .map(|source| source.id.clone())
                                .collect::<Vec<_>>()
                        )
                        .unwrap()
                        .documents,
                    documents
                );
                true
            }
        };
        assert_eq!(stage_directories(&root), 0);
        drop(reader);
        fs::remove_dir_all(root).unwrap();
        if success {
            break;
        }
    }
    assert!(
        covered_replaces > 3 && covered_replaces < 127,
        "must execute every replacement boundary and then complete"
    );
}

#[test]
fn initial_total_publication_budget_keeps_the_previous_complete_dataset() {
    let root = test_dir("initial_complete_budget");
    let previous = document(99);
    let legacy = SearchOutOfCoreGenerationBuildOptions {
        vector_backend: None,
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, legacy.clone()).unwrap();
    writer.push(previous.clone()).unwrap();
    let reference = writer.finish().unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &root,
        SearchOutOfCoreGenerationBuildOptions {
            max_content_documents: NonZeroUsize::new(1).unwrap(),
            max_generation_bytes: NonZeroU64::new(2 * reference.generation_bytes).unwrap(),
            ..legacy
        },
    )
    .unwrap();
    for number in 0..4 {
        writer.push(document(number)).unwrap();
    }
    let error = writer.finish().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("complete initial generation exceeds publication admission"),
        "{error}"
    );
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    let reader = super::super::super::SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(
        reader
            .hydrate_documents(std::slice::from_ref(&previous.id))
            .unwrap()
            .documents,
        vec![previous]
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn initial_cancellation_and_admission_failure_after_a_private_prefix_preserve_the_old_dataset() {
    use crate::generation_cleanup::once::evidence::{self, Point};
    use std::cell::RefCell;
    use std::rc::Rc;
    for cancelled in [false, true] {
        let root = test_dir("initial_prefix_interruption");
        let previous = document(99);
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        writer.push(previous.clone()).unwrap();
        writer.finish().unwrap();
        let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
        let budget = 16 * 1024 * 1024;
        let task = RuntimeTaskContext::default()
            .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(budget, 0));
        let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
            &root,
            SearchOutOfCoreGenerationBuildOptions {
                max_content_documents: NonZeroUsize::new(2).unwrap(),
                ..Default::default()
            },
            task.clone(),
        )
        .unwrap();
        for number in 0..5 {
            writer.push(document(number)).unwrap();
        }
        let memory = writer.memory.clone();
        let private = writer.stage.path.to_path_buf();
        let private_was_complete = Rc::new(RefCell::new(false));
        let observed = Rc::clone(&private_was_complete);
        let held = Rc::new(RefCell::new(None));
        let retained = Rc::clone(&held);
        let _gate = evidence::at(Point::AfterInitialPartition, move |memory| {
            // Single-pass final manifest assembly (#3079) installs the first
            // partition's content artifacts into `private` without rewriting a
            // prefix manifest on every partition.
            let installed_files: Vec<_> = fs::read_dir(&private)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            assert!(
                installed_files
                    .iter()
                    .any(|name| name.starts_with("search_projection_segments.")),
                "first partition artifacts must be installed in private stage: {installed_files:?}"
            );
            assert!(
                !private.join(OUT_OF_CORE_MANIFEST_FILE).exists(),
                "private manifest must be assembled once after all partitions finish"
            );
            *observed.borrow_mut() = true;
            if cancelled {
                task.cancellation().cancel();
            } else {
                let available = budget as usize - memory.ledger.snapshot().used_bytes;
                *retained.borrow_mut() = Some(memory.retained.reserve(available).unwrap());
            }
        });
        let error = writer.finish().unwrap_err();
        assert!(*private_was_complete.borrow());
        let message = error.to_string().to_ascii_lowercase();
        assert!(
            if cancelled {
                message.contains("cancel")
            } else {
                message.contains("memory")
            },
            "{error}"
        );
        assert_eq!(
            fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
            before
        );
        assert_eq!(stage_directories(&root), 0);
        held.borrow_mut().take();
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        let reader = super::super::super::SearchOutOfCoreReader::open(&root).unwrap();
        assert_eq!(reader.document_count(), 1);
        assert_eq!(
            reader
                .hydrate_documents(std::slice::from_ref(&previous.id))
                .unwrap()
                .documents,
            vec![previous]
        );
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
#[cfg(feature = "full-text-search")]
fn initial_partition_queries_and_sparse_metadata_match_one_content_segment() {
    use crate::{SearchMode, SearchQueryOptions};
    let roots = [
        test_dir("initial_partition_query"),
        test_dir("initial_single_query"),
    ];
    let mut documents: Vec<_> = (0..6).map(document).collect();
    documents[4]
        .metadata
        .insert("rare".into(), "selected".into());
    documents[2].embedding = None;
    for (index, root) in roots.iter().enumerate() {
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            root,
            SearchOutOfCoreGenerationBuildOptions {
                max_content_documents: NonZeroUsize::new(if index == 0 { 2 } else { 8192 })
                    .unwrap(),
                vector_backend: None,
                ..Default::default()
            },
        )
        .unwrap();
        for source in &documents {
            writer.push(source.clone()).unwrap();
        }
        writer.finish().unwrap();
    }
    let candidate = super::super::super::SearchOutOfCoreReader::open(&roots[0]).unwrap();
    let reference = super::super::super::SearchOutOfCoreReader::open(&roots[1]).unwrap();
    assert_eq!(candidate.manifest.segments.len(), 3);
    assert_eq!(reference.manifest.segments.len(), 1);
    let modes = [
        SearchMode::Text,
        #[cfg(feature = "vector-search")]
        SearchMode::Vector,
        #[cfg(feature = "vector-search")]
        SearchMode::Hybrid,
    ];
    for mode in modes {
        for filtered in [false, true] {
            let mut options = SearchQueryOptions {
                limit: 10,
                offset: 0,
                rank_window: None,
                fusion_weights: Default::default(),
                metadata_filters: Default::default(),
                policy_epoch: None,
            };
            if filtered {
                options
                    .metadata_filters
                    .insert("rare".into(), "selected".into());
            }
            let expected = reference
                .search_with_options("graph storage", Some(&[1.0, 0.5]), mode, options.clone())
                .unwrap();
            let actual = candidate
                .search_with_options("graph storage", Some(&[1.0, 0.5]), mode, options.clone())
                .unwrap();
            assert_eq!(actual.result.hits, expected.result.hits);
            assert_eq!(actual.result.total_hits, expected.result.total_hits);
            #[cfg(feature = "vector-search")]
            if mode != SearchMode::Text {
                let compressed = candidate
                    .search_with_options_compressed_vector_projection_mode(
                        "graph storage",
                        Some(&[1.0, 0.5]),
                        mode,
                        options.clone(),
                        crate::CompressedVectorSearchMode::Required,
                    )
                    .unwrap();
                let merged = reference
                    .search_with_options_compressed_vector_projection_mode(
                        "graph storage",
                        Some(&[1.0, 0.5]),
                        mode,
                        options,
                        crate::CompressedVectorSearchMode::Required,
                    )
                    .unwrap();
                assert!(compressed.metrics.rabitq_payload_bytes_read > 0);
                assert_eq!(compressed.result.hits, merged.result.hits);
                assert_eq!(compressed.result.total_hits, merged.result.total_hits);
                assert_eq!(compressed.result.hits, expected.result.hits);
            }
        }
    }
    drop(candidate);
    drop(reference);
    for root in roots {
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn initial_partition_cleanup_debt_is_retriable_from_the_real_root() {
    use crate::generation_cleanup::once::evidence::{self, Point};
    use std::cell::RefCell;
    use std::rc::Rc;
    const CHILD: &str = "HAWDB_INITIAL_STAGE_CLEANUP_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Isolate the existing process-wide unlink fault from other tests.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                concat!(
                    module_path!(),
                    "::initial_partition_cleanup_debt_is_retriable_from_the_real_root"
                )
                .strip_prefix("hawdb_search::")
                .unwrap(),
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let root = test_dir("initial_partition_cleanup_retry");
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &root,
        SearchOutOfCoreGenerationBuildOptions {
            max_content_documents: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    for number in 0..5 {
        writer.push(document(number)).unwrap();
    }
    let memory = writer.memory.clone();
    let private = writer.stage.path.to_path_buf();
    let root_for_hook = fs::canonicalize(&root).unwrap();
    let fault = Rc::new(RefCell::new(None));
    let keep_fault = Rc::clone(&fault);
    let _gate = evidence::at(Point::AfterInitialPartition, move |_| {
        let mut stages = Vec::new();
        for parent in [&root_for_hook, &private] {
            for entry in fs::read_dir(parent).unwrap() {
                let path = entry.unwrap().path();
                if path != private
                    && path
                        .extension()
                        .is_some_and(|extension| extension == "stage")
                {
                    stages.push(path);
                }
            }
        }
        assert_eq!(stages.len(), 1);
        *keep_fault.borrow_mut() = Some(super::super::spool::fail_unlink(
            &stages[0].join("documents.spool.hawdb"),
        ));
    });
    let report = writer.finish().unwrap();
    assert!(fault.borrow().as_ref().unwrap().attempts() > 0);
    assert!(report.cleanup_retry_required);
    let reader = super::super::super::SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.document_count(), 5);
    drop(reader);
    assert_eq!(stage_directories(&root), 1);
    assert!(memory.ledger.snapshot().used_bytes > 0);
    fault.borrow_mut().take();
    let retry = SearchOutOfCoreGenerationWriter::retry_staging_cleanup(&root, 32).unwrap();
    assert_eq!(
        retry.pending_stages, 0,
        "the real root must own every deferred partition stage"
    );
    assert_eq!(stage_directories(&root), 0);
    assert_eq!(memory.ledger.snapshot().used_bytes, 0);
    fs::remove_dir_all(root).unwrap();
}

fn cjk_and_vector_documents(count: usize) -> Vec<SearchDocument> {
    (0..count)
        .map(|number| {
            let mut doc = document(number);
            doc.title = format!("文档标题-{number:04}-topic-{}", number % 7);
            doc.content = format!(
                "知识图谱语义检索系统并行分区构建测试 文档编号 {number:04} 主题标签 topic_{} alpha_{number:04} beta_{}",
                number % 5,
                number % 11
            );
            doc.embedding = Some(
                (0..16)
                    .map(|dim| (((number * 7 + dim * 13) % 97) as f32 + 1.0) / 100.0)
                    .collect(),
            );
            doc
        })
        .collect()
}

#[test]
fn parallel_initial_and_unordered_replacement_match_serial_determinism() {
    let documents = cjk_and_vector_documents(48);
    let options = SearchOutOfCoreGenerationBuildOptions {
        max_content_documents: NonZeroUsize::new(4).unwrap(),
        source_graph_commit_epoch: Some(7),
        ..Default::default()
    };

    let run_ordered = |parallelism: usize| {
        let root = test_dir(&format!("parallel_initial_ordered_p{parallelism}"));
        let task = RuntimeTaskContext::default()
            .with_admitted_parallelism(NonZeroUsize::new(parallelism).unwrap());
        let mut writer =
            SearchOutOfCoreGenerationWriter::create_with_context(&root, options.clone(), task)
                .unwrap();
        let memory = writer.memory.clone();
        for doc in &documents {
            writer.push(doc.clone()).unwrap();
        }
        let report = writer.finish().unwrap();
        assert_eq!(stage_directories(&root), 0);
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        (root, report)
    };

    let (root_p1, report_p1) = run_ordered(1);
    let (root_p4, report_p4) = run_ordered(4);
    let (root_p8, report_p8) = run_ordered(8);

    // Also test SearchOutOfCoreUnorderedReplacementWriter::prepare_publication()
    // with reverse-ordered inputs across admitted_parallelism = 1 and 8.
    let run_unordered = |parallelism: usize| {
        let root = test_dir(&format!("parallel_initial_unordered_p{parallelism}"));
        let task = RuntimeTaskContext::default()
            .with_admitted_parallelism(NonZeroUsize::new(parallelism).unwrap());
        let reader_config = crate::SearchOutOfCoreConfig::default();
        let mut writer =
            SearchOutOfCoreGenerationWriter::create_unordered_replacement_with_context(
                &root,
                options.clone(),
                &reader_config,
                SearchUnorderedMutationLimits::default(),
                task,
            )
            .unwrap();
        for doc in documents.iter().rev() {
            writer.queue_upsert(doc.clone()).unwrap();
            while !writer.ready_for_input() {
                let _ = writer
                    .advance_ordering(SearchMutationSortStepLimits::default())
                    .unwrap();
            }
        }
        writer.finish_input().unwrap();
        while !writer.ordering_complete() {
            let _ = writer
                .advance_ordering(SearchMutationSortStepLimits::default())
                .unwrap();
        }
        let (_, prepared) = writer.prepare_publication().unwrap();
        let report = prepared.publish().unwrap();
        assert_eq!(stage_directories(&root), 0);
        (root, report)
    };
    let (root_u1, report_u1) = run_unordered(1);
    let (root_u8, report_u8) = run_unordered(8);

    assert_eq!(report_p1.published_content_segments, 12);
    for (label, report) in [
        ("ordered p4", &report_p4),
        ("ordered p8", &report_p8),
        ("unordered p1", &report_u1),
        ("unordered p8", &report_u8),
    ] {
        assert_eq!(report.document_count, report_p1.document_count, "{label}");
        assert_eq!(
            report.documents_digest, report_p1.documents_digest,
            "{label}"
        );
        assert_eq!(
            report.vector_document_count, report_p1.vector_document_count,
            "{label}"
        );
        assert_eq!(
            report.logical_document_bytes, report_p1.logical_document_bytes,
            "{label}"
        );
        assert_eq!(
            report.published_content_segments, report_p1.published_content_segments,
            "{label}"
        );
        assert_eq!(report.generation, report_p1.generation, "{label}");
    }

    let reader_p1 = super::super::super::SearchOutOfCoreReader::open(&root_p1).unwrap();
    let expected_ids: Vec<_> = documents.iter().map(|doc| doc.id.clone()).collect();
    let query_opts = SearchQueryOptions {
        limit: 10,
        offset: 0,
        rank_window: None,
        fusion_weights: Default::default(),
        metadata_filters: Default::default(),
        policy_epoch: None,
    };
    let query_vec = documents[17].embedding.as_ref().unwrap();
    #[cfg(feature = "full-text-search")]
    let baseline_lex = {
        let out = reader_p1
            .search_with_options(
                "知识图谱 alpha_0017",
                Some(query_vec),
                SearchMode::Text,
                query_opts.clone(),
            )
            .unwrap();
        assert!(!out.result.hits.is_empty());
        out
    };
    #[cfg(not(feature = "full-text-search"))]
    assert!(matches!(
        reader_p1.search_with_options(
            "知识图谱 alpha_0017",
            Some(query_vec),
            SearchMode::Text,
            query_opts.clone(),
        ),
        Err(HawDBError::CapabilityUnavailable {
            capability: hawdb_core::RuntimeCapability::FullTextSearch,
        })
    ));
    #[cfg(feature = "vector-search")]
    let baseline_vec = reader_p1
        .search_with_options(
            "知识图谱 alpha_0017",
            Some(query_vec),
            SearchMode::Vector,
            query_opts.clone(),
        )
        .unwrap();
    #[cfg(feature = "vector-search")]
    assert!(!baseline_vec.result.hits.is_empty());

    for (label, root) in [
        ("ordered p4", &root_p4),
        ("ordered p8", &root_p8),
        ("unordered p1", &root_u1),
        ("unordered p8", &root_u8),
    ] {
        let reader = super::super::super::SearchOutOfCoreReader::open(root).unwrap();
        assert_eq!(reader.document_count(), documents.len(), "{label}");
        let seg_ids: Vec<_> = reader
            .manifest
            .segments
            .iter()
            .map(|seg| seg.segment_id)
            .collect();
        assert_eq!(seg_ids, (0..12u64).collect::<Vec<_>>(), "{label}");
        assert_eq!(
            reader.hydrate_documents(&expected_ids).unwrap().documents,
            documents,
            "{label}"
        );
        #[cfg(feature = "full-text-search")]
        {
            let lex = reader
                .search_with_options(
                    "知识图谱 alpha_0017",
                    Some(query_vec),
                    SearchMode::Text,
                    query_opts.clone(),
                )
                .unwrap();
            assert_eq!(lex.result.hits, baseline_lex.result.hits, "{label}");
            assert_eq!(
                lex.result.total_hits, baseline_lex.result.total_hits,
                "{label}"
            );
        }
        #[cfg(not(feature = "full-text-search"))]
        assert!(
            matches!(
                reader.search_with_options(
                    "知识图谱 alpha_0017",
                    Some(query_vec),
                    SearchMode::Text,
                    query_opts.clone(),
                ),
                Err(HawDBError::CapabilityUnavailable {
                    capability: hawdb_core::RuntimeCapability::FullTextSearch,
                })
            ),
            "{label}"
        );
        #[cfg(feature = "vector-search")]
        {
            let vec_out = reader
                .search_with_options(
                    "知识图谱 alpha_0017",
                    Some(query_vec),
                    SearchMode::Vector,
                    query_opts.clone(),
                )
                .unwrap();
            assert_eq!(vec_out.result.hits, baseline_vec.result.hits, "{label}");
        }
    }

    drop(reader_p1);
    for root in [root_p1, root_p4, root_p8, root_u1, root_u8] {
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn parallel_initial_handles_dynamic_bisect_cancellation_and_tight_memory() {
    let documents = sources();
    let mut single_content_bytes = 0;
    for source in &documents {
        let root = test_dir("parallel_bisect_single_ref");
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        writer.push(source.clone()).unwrap();
        let report = writer.finish().unwrap();
        single_content_bytes =
            single_content_bytes.max(report.generation_bytes - report.manifest_bytes);
        fs::remove_dir_all(root).unwrap();
    }
    let mut pair_content_bytes = u64::MAX;
    for pair in documents.chunks(2) {
        let root = test_dir("parallel_bisect_pair_ref");
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        for source in pair {
            writer.push(source.clone()).unwrap();
        }
        let report = writer.finish().unwrap();
        pair_content_bytes =
            pair_content_bytes.min(report.generation_bytes - report.manifest_bytes);
        fs::remove_dir_all(root).unwrap();
    }
    let limit = single_content_bytes + (pair_content_bytes - single_content_bytes) / 2;

    // Expand to 16 distinct documents across 4 initial partitions (4 docs each),
    // each requiring 2 levels of dynamic bisect under 4 concurrent workers.
    let many_docs: Vec<SearchDocument> = (0..16)
        .map(|number| {
            let mut source = document(number);
            source.content = (0..256)
                .map(|word| format!("word{number:02}x{word:04} "))
                .collect();
            source
        })
        .collect();

    let run_bisect = |parallelism: usize| {
        let root = test_dir(&format!("parallel_bisect_p{parallelism}"));
        let task = RuntimeTaskContext::default()
            .with_admitted_parallelism(NonZeroUsize::new(parallelism).unwrap());
        let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
            &root,
            SearchOutOfCoreGenerationBuildOptions {
                max_content_documents: NonZeroUsize::new(4).unwrap(),
                max_content_artifact_bytes: NonZeroU64::new(limit).unwrap(),
                ..Default::default()
            },
            task,
        )
        .unwrap();
        let memory = writer.memory.clone();
        for doc in &many_docs {
            writer.push(doc.clone()).unwrap();
        }
        let report = writer.finish().unwrap();
        assert_eq!(stage_directories(&root), 0);
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        (root, report)
    };

    let (root_b1, report_b1) = run_bisect(1);
    let (root_b4, report_b4) = run_bisect(4);
    assert_eq!(report_b1.published_content_segments, 16);
    assert_eq!(report_b4.published_content_segments, 16);
    assert_eq!(report_b4.document_count, report_b1.document_count);
    assert_eq!(report_b4.documents_digest, report_b1.documents_digest);
    let reader_b4 = super::super::super::SearchOutOfCoreReader::open(&root_b4).unwrap();
    let expected_ids: Vec<_> = many_docs.iter().map(|doc| doc.id.clone()).collect();
    assert_eq!(
        reader_b4
            .hydrate_documents(&expected_ids)
            .unwrap()
            .documents,
        many_docs
    );
    for (manifest, content) in reader_b4.manifest.segments.iter().zip(&reader_b4.segments) {
        let bytes = manifest.descriptor_len
            + manifest.payload_len
            + manifest.metadata_payload_len
            + manifest.vector_payload_len
            + manifest.layout_len
            + manifest.lexical_manifest_len
            + manifest.rabitq_artifact_len.unwrap_or_default()
            + content.lexical_projection.artifact_len();
        assert!(bytes <= limit);
    }
    drop(reader_b4);
    fs::remove_dir_all(root_b1).unwrap();
    fs::remove_dir_all(root_b4).unwrap();

    // Tight working memory (16 MiB) with admitted_parallelism = 8 must
    // throttle workers to fit inside the memory reservation rather than
    // spuriously failing with ResourceBudgetExceeded.
    let tight_root = test_dir("parallel_tight_memory_p8");
    let tight_budget = 16 * 1024 * 1024;
    let tight_task = RuntimeTaskContext::default()
        .with_admitted_parallelism(NonZeroUsize::new(8).unwrap())
        .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(tight_budget, 0));
    let mut tight_writer = SearchOutOfCoreGenerationWriter::create_with_context(
        &tight_root,
        SearchOutOfCoreGenerationBuildOptions {
            max_content_documents: NonZeroUsize::new(4).unwrap(),
            ..Default::default()
        },
        tight_task,
    )
    .unwrap();
    let tight_memory = tight_writer.memory.clone();
    for doc in &many_docs {
        tight_writer.push(doc.clone()).unwrap();
    }
    let tight_report = tight_writer.finish().unwrap();
    assert_eq!(tight_report.document_count, many_docs.len());
    assert_eq!(tight_memory.ledger.snapshot().used_bytes, 0);
    assert!(tight_memory.ledger.snapshot().peak_bytes <= tight_budget as usize);
    assert_eq!(stage_directories(&tight_root), 0);
    fs::remove_dir_all(tight_root).unwrap();

    // Mid-flight cancellation under admitted_parallelism = 4 returns typed
    // RuntimeTaskStopped, cleans all stages, and preserves the prior dataset.
    let cancel_root = test_dir("parallel_cancel_p4");
    let previous = document(99);
    let mut seed =
        SearchOutOfCoreGenerationWriter::create(&cancel_root, Default::default()).unwrap();
    seed.push(previous.clone()).unwrap();
    seed.finish().unwrap();
    let before = fs::read(cancel_root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    let cancel_task =
        RuntimeTaskContext::default().with_admitted_parallelism(NonZeroUsize::new(4).unwrap());
    let mut cancel_writer = SearchOutOfCoreGenerationWriter::create_with_context(
        &cancel_root,
        SearchOutOfCoreGenerationBuildOptions {
            max_content_documents: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        },
        cancel_task.clone(),
    )
    .unwrap();
    let cancel_memory = cancel_writer.memory.clone();
    for doc in &many_docs {
        cancel_writer.push(doc.clone()).unwrap();
    }
    cancel_task.cancellation().cancel();
    let cancel_err = cancel_writer.finish().unwrap_err();
    assert!(
        matches!(cancel_err, HawDBError::RuntimeTaskStopped(_)),
        "expected RuntimeTaskStopped, got: {cancel_err}"
    );
    assert_eq!(
        fs::read(cancel_root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&cancel_root), 0);
    assert_eq!(cancel_memory.ledger.snapshot().used_bytes, 0);
    let reader = super::super::super::SearchOutOfCoreReader::open(&cancel_root).unwrap();
    assert_eq!(reader.document_count(), 1);
    drop(reader);
    fs::remove_dir_all(cancel_root).unwrap();
}

#[test]
fn parallel_initial_partition_panic_terminates_cleanly_and_preserves_old_selector() {
    use std::sync::mpsc;
    use std::time::Duration;

    let root = test_dir("parallel_panic_unwind_p2");
    let previous = document(99);
    let mut seed = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    seed.push(previous.clone()).unwrap();
    seed.finish().unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    let (done_tx, done_rx) = mpsc::channel();
    let worker_root = root.clone();
    let handle = std::thread::spawn(move || {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _panic_guard =
                super::super::initial::inject_partition_panic_at(worker_root.clone(), 0);
            let task = RuntimeTaskContext::default()
                .with_admitted_parallelism(NonZeroUsize::new(2).unwrap());
            let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
                &worker_root,
                SearchOutOfCoreGenerationBuildOptions {
                    max_content_documents: NonZeroUsize::new(2).unwrap(),
                    ..Default::default()
                },
                task,
            )
            .unwrap();
            for number in 0..4 {
                writer.push(document(number)).unwrap();
            }
            let _ = writer.finish();
        }));
        let _ = done_tx.send(outcome.is_err());
    });

    let panicked = done_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("two-worker parallel build must terminate cleanly instead of hanging on panic");
    handle.join().unwrap();
    assert!(panicked, "injected partition panic must propagate");
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before,
        "old active selector must remain untouched after worker panic"
    );
    assert_eq!(stage_directories(&root), 0);
    let reader = super::super::super::SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.document_count(), 1);
    assert_eq!(
        reader
            .hydrate_documents(std::slice::from_ref(&previous.id))
            .unwrap()
            .documents,
        vec![previous]
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn initial_partition_bookkeeping_enforces_build_memory_before_growth() {
    // Tight-budget many-small-partition regression test: partition task queue
    // (`collect_tasks`) and completed-partition bookkeeping (`ParallelCoordinator`
    // + owned `SearchOutOfCoreSegmentManifest` filename strings + assembly
    // `segments` vector) must be admitted against `BuildMemory` BEFORE growth,
    // keeping peak memory within the reservation and preserving the prior
    // active selector on admission refusal across both p=1 and p=4.
    let previous = document(99);
    for parallelism in [1usize, 4usize] {
        let root = test_dir(&format!(
            "initial_partition_bookkeeping_refusal_p{parallelism}"
        ));
        let mut seed = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        seed.push(previous.clone()).unwrap();
        seed.finish().unwrap();
        let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

        // 3 MiB is enough to open the writer and stream 8,192 tiny documents
        // through the spool, while staying strictly below the 8,192-partition
        // bookkeeping vectors (`PartitionTask` + `BuiltPartition` slots > 3 MiB)
        // so `finish()` must refuse memory admission BEFORE growth.
        let tight_budget: u64 = 3 * 1024 * 1024;
        let task = RuntimeTaskContext::default()
            .with_admitted_parallelism(NonZeroUsize::new(parallelism).unwrap())
            .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(tight_budget, 0));
        let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
            &root,
            SearchOutOfCoreGenerationBuildOptions {
                max_content_documents: NonZeroUsize::MIN,
                ..Default::default()
            },
            task,
        )
        .unwrap();
        let memory = writer.memory.clone();
        for number in 0..8192 {
            let mut doc = document(number);
            doc.title = format!("t{number}");
            doc.content = format!("c{number}");
            doc.embedding = None;
            doc.metadata.clear();
            writer.push(doc).unwrap();
        }
        let error = writer.finish().unwrap_err();
        assert!(
            matches!(error, HawDBError::ResourceBudgetExceeded(_)),
            "p={parallelism}: expected ResourceBudgetExceeded, got: {error}"
        );
        let snapshot = memory.ledger.snapshot();
        assert!(
            snapshot.peak_bytes <= tight_budget as usize,
            "p={parallelism}: peak {} exceeded tight budget {}",
            snapshot.peak_bytes,
            tight_budget
        );
        assert_eq!(snapshot.used_bytes, 0, "p={parallelism}");
        assert_eq!(stage_directories(&root), 0, "p={parallelism}");
        assert_eq!(
            fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
            before,
            "p={parallelism}: old active selector must remain untouched"
        );
        let reader = super::super::super::SearchOutOfCoreReader::open(&root).unwrap();
        assert_eq!(reader.document_count(), 1, "p={parallelism}");
        assert_eq!(
            reader
                .hydrate_documents(std::slice::from_ref(&previous.id))
                .unwrap()
                .documents,
            vec![previous.clone()],
            "p={parallelism}"
        );
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    // Passing finite-budget many-small-partition runs across both throttled
    // (16 MiB) and multi-worker (64 MiB) budgets verify that bookkeeping
    // headroom prevents parent-ledger exhaustion while workers hold slices,
    // keeps peak memory <= budget, and drains used_bytes to zero.
    let small_docs: Vec<SearchDocument> = (0..32)
        .map(|number| {
            let mut doc = document(number);
            doc.title = format!("small-{number:03}");
            doc.content = format!("partition bookkeeping doc {number:03}");
            doc.embedding = None;
            doc
        })
        .collect();
    let expected_ids: Vec<_> = small_docs.iter().map(|doc| doc.id.clone()).collect();
    for budget in [16 * 1024 * 1024u64, 64 * 1024 * 1024u64] {
        let root = test_dir(&format!("initial_partition_bookkeeping_ok_{budget}"));
        let task = RuntimeTaskContext::default()
            .with_admitted_parallelism(NonZeroUsize::new(4).unwrap())
            .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(budget, 0));
        let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
            &root,
            SearchOutOfCoreGenerationBuildOptions {
                max_content_documents: NonZeroUsize::MIN,
                ..Default::default()
            },
            task,
        )
        .unwrap();
        let memory = writer.memory.clone();
        for doc in &small_docs {
            writer.push(doc.clone()).unwrap();
        }
        let report = writer.finish().unwrap();
        assert_eq!(report.published_content_segments, small_docs.len());
        assert_eq!(report.document_count, small_docs.len());
        let snapshot = memory.ledger.snapshot();
        assert!(
            snapshot.peak_bytes <= budget as usize,
            "budget={budget}: peak {} exceeded budget",
            snapshot.peak_bytes
        );
        assert_eq!(snapshot.used_bytes, 0, "budget={budget}");
        assert_eq!(stage_directories(&root), 0, "budget={budget}");
        let reader = super::super::super::SearchOutOfCoreReader::open(&root).unwrap();
        assert_eq!(reader.document_count(), small_docs.len());
        assert_eq!(
            reader.hydrate_documents(&expected_ids).unwrap().documents,
            small_docs
        );
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
#[ignore = "manual release benchmark comparing admitted_parallelism=1, 4, 8 for #3079"]
fn parallel_initial_release_benchmark() {
    use std::time::Instant;

    const DOCS: usize = 163_840; // 20 full 8,192-doc default partitions
    const VEC_DIM: usize = 128;
    let options = SearchOutOfCoreGenerationBuildOptions {
        source_graph_commit_epoch: Some(1),
        ..Default::default()
    };
    let reader_config = crate::SearchOutOfCoreConfig::default();

    let run = |parallelism: usize| {
        let root = test_dir(&format!("bench_3079_p{parallelism}"));
        let task = RuntimeTaskContext::default()
            .with_admitted_parallelism(NonZeroUsize::new(parallelism).unwrap());
        let mut writer =
            SearchOutOfCoreGenerationWriter::create_unordered_replacement_with_context(
                &root,
                options.clone(),
                &reader_config,
                SearchUnorderedMutationLimits::default(),
                task,
            )
            .unwrap();
        let t_ingest = Instant::now();
        for i in 0..DOCS {
            let mut doc = document(i);
            doc.title = format!("记忆笔记-{i:06}-topic-{}", i % 97);
            doc.content = format!(
                "知识图谱语义检索与离线批量导入性能评测 文档编号 {i:06} 段落一：系统在处理大规模混合中英文语料时需要并行构建倒排索引与向量近邻图，并保证确定性摘要与有界内存开销。\n\
                 Paragraph two for document {i:06}: Nowledge Mem offline migration embeds HawDB out-of-core search projections with category_{} cluster_{} shard_{} token_{}.\n\
                 段落三：重复验证分段大小、读取延迟、压缩率以及严格重开一致性，确保并发分区构建不会增加查询扇出或改变磁盘格式。",
                i % 31,
                i % 113,
                i % 19,
                i % 997
            );
            // ~14% vector density matching Mem's 148,568 / 1,057,304 ratio.
            doc.embedding = if i % 7 == 0 {
                Some(
                    (0..VEC_DIM)
                        .map(|d| (((i * 17 + d * 31) % 251) as f32 + 1.0) / 256.0)
                        .collect(),
                )
            } else {
                None
            };
            writer.queue_upsert(doc).unwrap();
            while !writer.ready_for_input() {
                let _ = writer
                    .advance_ordering(SearchMutationSortStepLimits::default())
                    .unwrap();
            }
        }
        writer.finish_input().unwrap();
        while !writer.ordering_complete() {
            let _ = writer
                .advance_ordering(SearchMutationSortStepLimits::default())
                .unwrap();
        }
        let ingest_s = t_ingest.elapsed().as_secs_f64();

        let t_prepare = Instant::now();
        let (_, prepared) = writer.prepare_publication().unwrap();
        let prepare_s = t_prepare.elapsed().as_secs_f64();

        let t_publish = Instant::now();
        let report = prepared.publish().unwrap();
        let publish_s = t_publish.elapsed().as_secs_f64();

        // Measure query latency on the published root to confirm zero read regression.
        let reader = super::super::super::SearchOutOfCoreReader::open(&root).unwrap();
        #[cfg(any(feature = "full-text-search", feature = "vector-search"))]
        let query_opts = SearchQueryOptions {
            limit: 10,
            offset: 0,
            rank_window: None,
            fusion_weights: Default::default(),
            metadata_filters: Default::default(),
            policy_epoch: None,
        };
        #[cfg(feature = "full-text-search")]
        let lex_ms = {
            let t_lex = Instant::now();
            for q in 0..30usize {
                let query = format!("知识图谱 category_{} cluster_{}", q % 31, (q * 7) % 113);
                let out = reader
                    .search_with_options(&query, None, SearchMode::Text, query_opts.clone())
                    .unwrap();
                assert!(!out.result.hits.is_empty());
            }
            t_lex.elapsed().as_secs_f64() * 1000.0 / 30.0
        };
        #[cfg(not(feature = "full-text-search"))]
        let lex_ms = 0.0;

        #[cfg(feature = "vector-search")]
        let vec_ms = {
            let qv: Vec<f32> = (0..VEC_DIM)
                .map(|d| (((d * 31) % 251) as f32 + 1.0) / 256.0)
                .collect();
            let t_vec = Instant::now();
            for _ in 0..30 {
                let out = reader
                    .search_with_options("", Some(&qv), SearchMode::Vector, query_opts.clone())
                    .unwrap();
                assert!(!out.result.hits.is_empty());
            }
            t_vec.elapsed().as_secs_f64() * 1000.0 / 30.0
        };
        #[cfg(not(feature = "vector-search"))]
        let vec_ms = 0.0;

        eprintln!(
            "[#3079 bench] p={parallelism}: docs={} vecs={} segs={} digest={:#x} | ingest+sort={ingest_s:.2}s prepare={prepare_s:.2}s publish={publish_s:.2}s | avg_lex={lex_ms:.2}ms avg_vec={vec_ms:.2}ms",
            report.document_count,
            report.vector_document_count,
            report.published_content_segments,
            report.documents_digest,
        );
        drop(reader);
        fs::remove_dir_all(root).unwrap();
        (report, prepare_s)
    };

    let (r1, t1) = run(1);
    let (r4, t4) = run(4);
    let (r8, t8) = run(8);
    assert_eq!(r4.documents_digest, r1.documents_digest);
    assert_eq!(r8.documents_digest, r1.documents_digest);
    assert_eq!(r4.published_content_segments, r1.published_content_segments);
    assert_eq!(r8.published_content_segments, r1.published_content_segments);
    eprintln!(
        "[#3079 speedup] p1={t1:.2}s -> p4={t4:.2}s ({:.2}x) -> p8={t8:.2}s ({:.2}x)",
        t1 / t4,
        t1 / t8,
    );
}
