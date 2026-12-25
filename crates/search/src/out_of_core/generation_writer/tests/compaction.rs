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
#[cfg(feature = "full-text-search")]
use crate::{SearchMode, SearchQueryOptions};
use crate::{
    SearchOutOfCoreReader, SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow,
};
use hawdb_core::{
    RuntimeCancellationToken, RuntimeCapabilities, RuntimeCapability, RuntimeTaskContext,
};
use hawdb_qos::{BackgroundWorkHint, LocalQosPolicy, LocalQosScheduler, WorkClass};
#[cfg(feature = "background-maintenance")]
use hawdb_qos::{QosAdmissionCode, WorkRequest};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::Path;

fn appended_row(number: usize) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("{number:06}"),
        title: format!("compaction {number}"),
        body: "immutable append compaction coverage".to_string(),
        embedding: Some(vec![1.0, number as f32]),
        source_id: None,
        metadata: Default::default(),
    }
}

fn append(root: &Path, number: usize) {
    let reader = SearchOutOfCoreReader::open(root).unwrap();
    let update = SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            upserts: vec![appended_row(number)],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    update.finish().unwrap();
}

fn append_only_root(name: &str, documents: usize) -> PathBuf {
    assert!(documents >= 1);
    let root = test_dir(name);
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    writer.push(document(0)).unwrap();
    writer.finish().unwrap();
    for number in 1..documents {
        append(&root, number);
    }
    root
}

/// Pairwise merges: these cases pin selection order, promotion and the
/// rewritten closure of one exact pair. Wider merges (#2116) are covered by
/// `segment_growth` and by the default-policy cases below.
fn policy(bytes: u64) -> SearchOutOfCoreSegmentCompactionPolicy {
    SearchOutOfCoreSegmentCompactionPolicy::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroU64::new(bytes).unwrap(),
    )
    .unwrap()
    .with_max_merge_segments(NonZeroUsize::new(2).unwrap())
    .unwrap()
}

fn mixed_level_root(name: &str) -> PathBuf {
    let root = append_only_root(name, 3);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
    )
    .unwrap()
    .unwrap();
    root
}

fn partial_mutation_root(name: &str) -> PathBuf {
    let root = append_only_root(name, 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            upserts: (2..12).map(appended_row).collect(),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    for deleted in [vec![0, 2, 3, 4, 5, 6], vec![7, 8, 9, 10, 11]] {
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            SearchProjectionDelta {
                deletes: deleted
                    .into_iter()
                    .map(|number| format!("memory:{number:06}"))
                    .collect(),
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
    }
    root
}

#[test]
fn initial_content_ownership_allows_bounded_target_reclamation() {
    let root = test_dir("initial_content_target_reclamation");
    let options = SearchOutOfCoreGenerationBuildOptions {
        max_segment_uncompressed_bytes: NonZeroU64::new(4096).unwrap(),
        max_record_bytes: NonZeroU64::new(4096).unwrap(),
        max_content_documents: NonZeroUsize::new(2).unwrap(),
        max_content_artifact_bytes: NonZeroU64::new(64 * 1024).unwrap(),
        ..Default::default()
    };
    let documents: Vec<_> = (0..20)
        .map(|number| {
            let mut source = document(number);
            source.content = "initial content ownership ".repeat(24);
            source
        })
        .collect();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, options.clone()).unwrap();
    for source in &documents {
        writer.push(source.clone()).unwrap();
    }
    writer.finish().unwrap();
    let pinned = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(
        pinned.manifest.segments.len() > 1,
        "bounded payload ranges must have independent lexical/vector content ownership"
    );
    let original_target = pinned.manifest.segments[0].segment_id;
    let replacement = SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: "000000".into(),
        title: "replacement of initial document".into(),
        body: "bounded target reclamation changed content".into(),
        embedding: Some(vec![0.0, 1.0]),
        source_id: None,
        metadata: documents[0].metadata.clone(),
    };
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &pinned,
        SearchProjectionDelta {
            upserts: vec![replacement],
            ..Default::default()
        },
        options.clone(),
    )
    .unwrap()
    .finish()
    .unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let initial_content_bytes = 64 * 1024;
    let merged = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(initial_content_bytes),
        options,
    )
    .unwrap()
    .expect("initial owners must be eligible within bounded input bytes");
    assert_eq!(merged.source_segment_count(), 2);
    assert!(merged.source_bytes() <= initial_content_bytes);
    let reopened = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reopened.document_count(), documents.len());
    assert!(reopened
        .manifest
        .segments
        .iter()
        .all(|segment| segment.segment_id != original_target));
    assert!(reopened
        .visibility
        .retractions()
        .all(|entry| entry.target_segment_id != original_target));
    let changed = reopened
        .hydrate_documents(std::slice::from_ref(&documents[0].id))
        .unwrap();
    assert_eq!(changed.documents.len(), 1);
    assert_eq!(
        changed.documents[0].title,
        "replacement of initial document"
    );
    assert_eq!(
        pinned
            .hydrate_documents(std::slice::from_ref(&documents[0].id))
            .unwrap()
            .documents,
        vec![documents[0].clone()]
    );
    drop(reopened);
    drop(reader);
    drop(pinned);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compaction_admission_counts_the_complete_lexical_artifacts() {
    let root = append_only_root("compaction_complete_lexical_bytes", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let lexical_bytes: u64 = reader
        .segments
        .iter()
        .map(|segment| segment.lexical_projection.artifact_len())
        .sum();
    assert!(lexical_bytes > 0);
    let complete_bytes = reader.projection_payload_bytes() + lexical_bytes;
    let before = super::published_files(&root);
    assert!(
        SearchOutOfCoreGenerationWriter::segment_compaction_work_plan(
            &reader,
            policy(complete_bytes - 1),
            BackgroundWorkHint::default(),
        )
        .unwrap()
        .is_none()
    );
    assert!(SearchOutOfCoreGenerationWriter::prepare_segment_compaction(
        &reader,
        policy(complete_bytes - 1),
        Default::default(),
    )
    .unwrap()
    .is_none());
    assert_eq!(super::published_files(&root), before);
    let report = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(complete_bytes),
        Default::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(report.source_bytes(), complete_bytes);
    assert_eq!(report.source_segment_count(), 2);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn mutation_compaction_planning_does_not_copy_retained_runs() {
    let _serial = crate::test_allocation::serial();
    let root = partial_mutation_root("mutation_compaction_planning");
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.manifest.mutation_runs.len(), 2);
    let retained_bytes: usize = reader
        .visibility
        .retractions()
        .filter(|entry| entry.target_segment_id == 2)
        .map(|entry| {
            std::mem::size_of_val(entry)
                + entry.document_id.len()
                + entry.retraction.unique_terms.len() * std::mem::size_of::<String>()
                + entry
                    .retraction
                    .unique_terms
                    .to_vec()
                    .iter()
                    .map(String::len)
                    .sum::<usize>()
        })
        .sum();
    let (plan, peak) = crate::test_allocation::measure(|| {
        SearchOutOfCoreGenerationWriter::segment_compaction_work_plan(
            &reader,
            policy(256 * 1024 * 1024),
            BackgroundWorkHint::default(),
        )
        .unwrap()
    });
    assert!(plan.is_some());
    assert!(
        peak < retained_bytes,
        "peak={peak}, retained={retained_bytes}"
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compaction_admission_counts_rewritten_mutation_run_artifacts() {
    let root = partial_mutation_root("compaction_complete_mutation_bytes");
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let lexical_bytes: u64 = reader
        .segments
        .iter()
        .map(|segment| segment.lexical_projection.artifact_len())
        .sum();
    let run_bytes: u64 = reader
        .manifest
        .mutation_runs
        .iter()
        .map(|run| run.len)
        .sum();
    assert!(run_bytes > 0);
    let complete_bytes = reader.projection_payload_bytes() + lexical_bytes + run_bytes;
    let selected_policy = |bytes| {
        SearchOutOfCoreSegmentCompactionPolicy::new(
            NonZeroUsize::new(3).unwrap(),
            NonZeroU64::new(bytes).unwrap(),
        )
        .unwrap()
    };
    assert!(
        SearchOutOfCoreGenerationWriter::segment_compaction_work_plan(
            &reader,
            selected_policy(complete_bytes - 1),
            BackgroundWorkHint::default(),
        )
        .unwrap()
        .is_none()
    );
    let report = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        selected_policy(complete_bytes),
        Default::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(report.source_bytes(), complete_bytes);
    let reopened = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reopened.document_count(), 1);
    assert!(reopened.manifest.mutation_runs.is_empty());
    assert_eq!(
        reopened
            .hydrate_documents(&[document(1).id])
            .unwrap()
            .documents
            .len(),
        1
    );
    drop(reopened);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn mutation_compaction_rejects_a_rewrite_that_cannot_reopen_with_its_budget() {
    let root = partial_mutation_root("mutation_compaction_reopen_budget");
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    // Find the bounded-header admission for the existing closure.
    let mut low = 1;
    let mut high = reader.config.max_mutation_working_bytes.get();
    while low < high {
        let middle = low + (high - low) / 2;
        if reader
            .visibility
            .publication_budget(middle, reader.manifest.segments.len(), false)
            .is_ok()
        {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    let config = super::super::super::SearchOutOfCoreConfig {
        max_mutation_working_bytes: NonZeroU64::new(low).unwrap(),
        ..Default::default()
    };
    let mut reader = SearchOutOfCoreReader::open_with_config(&root, config.clone()).unwrap();
    reader.config.max_mutation_working_bytes = NonZeroU64::MIN;
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let error = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("mutation-run working set"),
        "{error}"
    );
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    let reopened = SearchOutOfCoreReader::open_with_config(&root, config).unwrap();
    assert_eq!(reopened.document_count(), 1);
    assert_eq!(reopened.manifest.mutation_runs.len(), 2);
    // The original bounded budget also admits the combined streamed run.
    let reader = reopened;
    SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
    )
    .unwrap()
    .unwrap();
    let reopened = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reopened.document_count(), 1);
    assert_eq!(reopened.manifest.mutation_runs.len(), 1);
    assert_eq!(reopened.manifest.mutation_runs[0].entry_count, 10);
    fs::remove_dir_all(root).unwrap();
}

fn ids(documents: usize) -> Vec<String> {
    (0..documents)
        .map(|number| format!("memory:{number:06}"))
        .collect()
}

#[test]
fn compaction_rewrites_a_bounded_append_range_without_changing_reader_results() {
    let root = append_only_root("compaction_equivalence", 4);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.manifest.segments.len(), 4);
    let ids = ids(4);
    let before = reader.hydrate_documents(&ids).unwrap().documents;
    let before_digest = reader.manifest.documents_digest;
    let work = SearchOutOfCoreGenerationWriter::segment_compaction_work_plan(
        &reader,
        policy(256 * 1024 * 1024),
        BackgroundWorkHint::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(work.request.class, WorkClass::Projection);
    assert_eq!(work.request.estimated_operations, 2);
    let report = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(report.source_segment_count(), 2);
    assert!(report.source_bytes() > 0);
    assert_eq!(report.source_read_metrics().hydrated_documents, 0);
    assert_eq!(report.source_read_metrics().streamed_documents, 2);
    assert_eq!(report.build().document_count, 4);
    assert_eq!(report.build().documents_digest, before_digest);

    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.segments.len(), 3);
    assert_eq!(compacted.manifest.segments[0].level, 1);
    assert_eq!(
        compacted
            .manifest
            .segments
            .iter()
            .skip(1)
            .map(|segment| segment.level)
            .collect::<Vec<_>>(),
        vec![0, 0]
    );
    assert_eq!(compacted.manifest.documents_digest, before_digest);
    assert_eq!(compacted.hydrate_documents(&ids).unwrap().documents, before);
    assert_eq!(reader.hydrate_documents(&ids).unwrap().documents, before);
    drop(compacted);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// #2140: the live segment counts come from the manifest. Every append
/// publishes one level-0 segment; a merge replaces its inputs with one
/// segment at the next level and keeps the document count.
#[test]
fn segment_counts_follow_appends_and_compaction() {
    let root = append_only_root("compaction_segment_counts", 4);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let counts = reader.segment_counts();
    assert_eq!(counts.generation(), reader.generation());
    assert_eq!(counts.segment_count(), 4);
    assert_eq!(
        counts.segments_by_level().iter().collect::<Vec<_>>(),
        vec![(&0, &4)]
    );
    assert_eq!(counts.document_count(), 4);
    // Every artifact of every live segment, including the lexical
    // projection artifact that `projection_payload_bytes` omits.
    let lexical = reader
        .segments
        .iter()
        .map(|segment| segment.lexical_projection.artifact_len())
        .sum::<u64>();
    assert!(lexical > 0);
    assert_eq!(
        counts.total_bytes(),
        reader.projection_payload_bytes() + lexical
    );

    SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
    )
    .unwrap()
    .unwrap();
    // The pinned reader keeps describing its own generation.
    assert_eq!(reader.segment_counts(), counts);
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    let after = compacted.segment_counts();
    assert!(after.generation() > counts.generation());
    assert_eq!(after.segment_count(), 3);
    assert_eq!(
        after.segments_by_level().iter().collect::<Vec<_>>(),
        vec![(&0, &2), (&1, &1)]
    );
    assert_eq!(after.document_count(), 4);
    assert!(after.total_bytes() > 0);
    drop((reader, compacted));
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn overlapping_compaction_preserves_exact_scores_and_pinned_readers() {
    let root = test_dir("overlapping_compaction");
    let reference_root = test_dir("overlapping_compaction_reference");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for number in [0, 2, 4, 6] {
        writer.push(appended_row(number).into_document()).unwrap();
    }
    writer.finish().unwrap();
    append(&root, 1);
    append(&root, 3);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let mut replacement = appended_row(2);
    replacement.body = "replacement compaction exact corpus statistics".into();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            upserts: vec![replacement.clone()],
            deletes: vec![appended_row(4).into_document().id],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let mut reference =
        SearchOutOfCoreGenerationWriter::create(&reference_root, Default::default()).unwrap();
    for number in [0, 1, 2, 3, 6] {
        reference
            .push(
                if number == 2 {
                    replacement.clone()
                } else {
                    appended_row(number)
                }
                .into_document(),
            )
            .unwrap();
    }
    reference.finish().unwrap();
    let reference = SearchOutOfCoreReader::open(&reference_root).unwrap();
    let compare = |candidate: &SearchOutOfCoreReader| {
        let modes = [
            SearchMode::Text,
            #[cfg(feature = "vector-search")]
            SearchMode::Vector,
            #[cfg(feature = "vector-search")]
            SearchMode::Hybrid,
        ];
        for mode in modes {
            let options = SearchQueryOptions {
                limit: 10,
                offset: 0,
                rank_window: None,
                fusion_weights: Default::default(),
                metadata_filters: Default::default(),
                policy_epoch: None,
            };
            let expected = reference
                .search_with_options(
                    "compaction replacement",
                    Some(&[1.0, 2.5]),
                    mode,
                    options.clone(),
                )
                .unwrap();
            let actual = candidate
                .search_with_options("compaction replacement", Some(&[1.0, 2.5]), mode, options)
                .unwrap();
            assert_eq!(actual.result.hits, expected.result.hits);
            assert_eq!(actual.result.total_hits, expected.result.total_hits);
        }
    };
    compare(&reader);
    for expected_segments in [3, 2, 1] {
        let current = SearchOutOfCoreReader::open(&root).unwrap();
        let report = SearchOutOfCoreGenerationWriter::compact_segments(
            &current,
            policy(256 * 1024 * 1024),
            Default::default(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(report.source_read_metrics().hydrated_documents, 0);
        let after = SearchOutOfCoreReader::open(&root).unwrap();
        assert_eq!(after.manifest.segments.len(), expected_segments);
        compare(&after);
        compare(&reader);
    }
    let after = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(after.manifest.mutation_runs.is_empty());
    drop(reader);
    drop(reference);
    fs::remove_dir_all(root).unwrap();
    fs::remove_dir_all(reference_root).unwrap();
}

#[test]
fn overlapping_compaction_spool_budget_failure_preserves_the_manifest() {
    let root = test_dir("overlapping_compaction_spool_budget");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for number in [0, 2] {
        writer.push(appended_row(number).into_document()).unwrap();
    }
    writer.finish().unwrap();
    append(&root, 1);
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let error = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(256 * 1024 * 1024),
        SearchOutOfCoreGenerationBuildOptions {
            max_spool_bytes: NonZeroU64::new(8).unwrap(),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(
        matches!(
            &error,
            HawDBError::ResourceBudgetExceeded(budget)
                if !budget.retryable
                    && budget.resource == hawdb_core::ResourceBudgetKind::SpillBytes
                    && budget.budget_option == hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxSpoolBytes
                    && budget.message == "compaction input spool exceeds admission"
        ),
        "expected typed ResourceBudgetExceeded, got {error:?}"
    );
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    assert_eq!(
        SearchOutOfCoreReader::open(&root).unwrap().document_count(),
        3
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn overlapping_compaction_streams_a_body_larger_than_its_memory_reservation() {
    use crate::{SearchDocumentBody, SearchDocumentHeader, SearchLexicalSourcePolicy};
    use hawdb_core::RuntimeMemoryReservation;
    use std::io::Read;

    let root = test_dir("overlapping_compaction_large_body");
    let body_bytes = 32 * 1024 * 1024;
    let options = SearchOutOfCoreGenerationBuildOptions {
        max_record_bytes: NonZeroU64::new(128 * 1024 * 1024).unwrap(),
        lexical_max_document_source_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, options.clone()).unwrap();
    writer
        .push_reader(
            SearchDocumentHeader {
                id: "memory:000000".into(),
                title: "large source".into(),
                embedding: None,
                metadata: Default::default(),
            },
            std::io::Cursor::new(b"bounded content ")
                .chain(std::io::repeat(b' ').take(body_bytes - 16)),
            SearchDocumentBody {
                bytes: body_bytes,
                expected_checksum: None,
            },
        )
        .unwrap();
    let mut last = appended_row(2);
    last.embedding = None;
    writer.push(last.into_document()).unwrap();
    writer.finish().unwrap();
    let mut reader = SearchOutOfCoreReader::open(&root).unwrap();
    reader.set_lexical_source_policy(
        SearchLexicalSourcePolicy::new(options.lexical_max_document_source_bytes).unwrap(),
    );
    let mut inserted = appended_row(1);
    inserted.embedding = None;
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            upserts: vec![inserted],
            ..Default::default()
        },
        options.clone(),
    )
    .unwrap()
    .finish()
    .unwrap();
    let mut reader = SearchOutOfCoreReader::open(&root).unwrap();
    reader.set_lexical_source_policy(
        SearchLexicalSourcePolicy::new(options.lexical_max_document_source_bytes).unwrap(),
    );
    let task = RuntimeTaskContext::default()
        .with_memory_reservation(RuntimeMemoryReservation::new(16 * 1024 * 1024, 0));
    let report = SearchOutOfCoreGenerationWriter::compact_segments_with_context(
        &reader,
        policy(256 * 1024 * 1024),
        options,
        task,
    )
    .unwrap()
    .unwrap();
    assert_eq!(report.source_read_metrics().hydrated_documents, 0);
    assert_eq!(report.source_read_metrics().streamed_documents, 3);
    assert!(report.source_read_metrics().streamed_body_bytes >= body_bytes);
    assert_eq!(
        SearchOutOfCoreReader::open(&root)
            .unwrap()
            .manifest
            .segments
            .len(),
        1
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compaction_promotes_only_complete_same_level_runs() {
    let root = append_only_root("compaction_levels", 4);
    for expected_levels in [vec![1, 0, 0], vec![1, 1], vec![2]] {
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        let report = SearchOutOfCoreGenerationWriter::compact_segments(
            &reader,
            policy(256 * 1024 * 1024),
            Default::default(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(report.source_segment_count(), 2);
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        assert_eq!(
            reader
                .manifest
                .segments
                .iter()
                .map(|segment| segment.level)
                .collect::<Vec<_>>(),
            expected_levels
        );
    }
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
    )
    .unwrap()
    .is_none());
    drop(reader);
    fs::remove_dir_all(root).unwrap();

    // The default policy folds the whole same-level run at once (#2116).
    let root = append_only_root("compaction_levels_wide", 4);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let report = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        SearchOutOfCoreSegmentCompactionPolicy::default(),
        Default::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(report.source_segment_count(), 4);
    drop(reader);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(
        reader
            .manifest
            .segments
            .iter()
            .map(|segment| segment.level)
            .collect::<Vec<_>>(),
        [1]
    );
    assert_eq!(reader.manifest.document_count, 4);
    assert!(SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        SearchOutOfCoreSegmentCompactionPolicy::default(),
        Default::default(),
    )
    .unwrap()
    .is_none());
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// Level-0 segments holding `vectors[i]` 2-d vectors each, oldest first.
#[cfg(feature = "vector-search")]
fn vector_segments_root(name: &str, vectors: &[usize]) -> PathBuf {
    let root = test_dir(name);
    let mut next = 0;
    {
        let mut writer =
            SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
        for _ in 0..vectors[0] {
            writer.push(document(next)).unwrap();
            next += 1;
        }
        writer.finish().unwrap();
    }
    for &count in &vectors[1..] {
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            SearchProjectionDelta {
                upserts: (next..next + count).map(appended_row).collect(),
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
        next += count;
    }
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.manifest.segments.len(), vectors.len());
    root
}

/// The DiskANN build bound of `vectors` 2-d vectors with the default backend.
#[cfg(feature = "vector-search")]
fn diskann_bound(vectors: usize) -> usize {
    let backend = SearchOutOfCoreGenerationBuildOptions::default()
        .vector_backend
        .unwrap();
    let config = crate::vector_index::diskann_build_config(backend, usize::MAX)
        .expect("the default backend is DiskANN");
    let bound = |count| {
        hawdb_vector_projection::diskann::DiskAnnIndex::build_memory_bound(count, 2, config)
            .unwrap()
    };
    assert!(bound(vectors + 1) > bound(vectors));
    bound(vectors)
}

/// Default build options whose DiskANN budget admits exactly `vectors`
/// 2-d vectors.
#[cfg(feature = "vector-search")]
fn diskann_budget_options(vectors: usize) -> SearchOutOfCoreGenerationBuildOptions {
    SearchOutOfCoreGenerationBuildOptions {
        rabitq_build_memory_bytes: NonZeroUsize::new(diskann_bound(vectors)).unwrap(),
        ..Default::default()
    }
}

#[cfg(feature = "vector-search")]
fn segment_ids(root: &Path) -> Vec<u64> {
    let reader = SearchOutOfCoreReader::open(root).unwrap();
    reader
        .manifest
        .segments
        .iter()
        .map(|segment| segment.segment_id)
        .collect()
}

#[cfg(feature = "vector-search")]
/// Merges of exactly `fan_in` segments (or a vector-bound prefix).
fn fan_in(fan_in: usize) -> SearchOutOfCoreSegmentCompactionPolicy {
    SearchOutOfCoreSegmentCompactionPolicy::new(
        NonZeroUsize::new(fan_in).unwrap(),
        NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap()
    .with_max_merge_segments(NonZeroUsize::new(fan_in).unwrap())
    .unwrap()
}

/// #2098: selection only picks a merge whose vectors fit the DiskANN build
/// bound. A pair that fits is chosen, a pair that does not is skipped, a wider
/// run shrinks to its fitting prefix, and when nothing fits no merge is
/// selected (rather than one the build would refuse). Each shrunk or skipped
/// run is counted.
#[test]
#[cfg(feature = "vector-search")]
fn compaction_selects_only_merges_that_fit_the_diskann_build_bound() {
    let unbounded = RuntimeTaskContext::default();
    let selected = |root: &Path,
                    policy,
                    options: &SearchOutOfCoreGenerationBuildOptions,
                    task: &RuntimeTaskContext| {
        let reader = SearchOutOfCoreReader::open(root).unwrap();
        super::super::compaction::selected_segment_ids(&reader, policy, options, task).unwrap()
    };
    let fits_three = diskann_budget_options(3);

    // Vectors per segment: 1, 6, 1, 1.
    let root = vector_segments_root("compaction_diskann_pairs", &[1, 6, 1, 1]);
    let ids = segment_ids(&root);
    // Unlimited by the bound (128 MiB default), the first pair is chosen.
    assert_eq!(
        selected(&root, fan_in(2), &Default::default(), &unbounded),
        (Some((ids[0], ids[1])), 0)
    );
    // Folding whole runs (the default), the run takes all four segments.
    let wide = SearchOutOfCoreSegmentCompactionPolicy::default();
    assert_eq!(
        selected(&root, wide, &Default::default(), &unbounded),
        (Some((ids[0], ids[3])), 0)
    );
    // Within three vectors the windows stop at the 6-vector segment, and
    // the fitting tail pair is chosen.
    assert_eq!(
        selected(&root, wide, &fits_three, &unbounded),
        (Some((ids[2], ids[3])), 2)
    );
    // With room for three vectors, both pairs touching the 6-vector segment
    // are skipped and the fitting pair is chosen.
    assert_eq!(
        selected(&root, fan_in(2), &fits_three, &unbounded),
        (Some((ids[2], ids[3])), 2)
    );
    // The default 128 MiB budget is capped by the build ledger: a reservation
    // leaving room for three vectors beside the lexical build memory selects
    // exactly as the three-vector budget does.
    let defaults = SearchOutOfCoreGenerationBuildOptions::default();
    let reserved = RuntimeTaskContext::default().with_memory_reservation(
        hawdb_core::RuntimeMemoryReservation::new(
            defaults.lexical_build_memory_bytes.get() + diskann_bound(3) as u64,
            0,
        ),
    );
    assert_eq!(
        selected(&root, fan_in(2), &defaults, &reserved),
        (Some((ids[2], ids[3])), 2)
    );
    // Neither three-segment run has a fitting prefix: no merge.
    assert_eq!(
        selected(&root, fan_in(3), &fits_three, &unbounded),
        (None, 2)
    );
    // The work plan agrees with the compaction it describes.
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(
        SearchOutOfCoreGenerationWriter::segment_compaction_work_plan_with_options(
            &reader,
            fan_in(3),
            &fits_three,
            BackgroundWorkHint::default(),
        )
        .unwrap()
        .is_none()
    );
    assert!(SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        fan_in(3),
        fits_three.clone()
    )
    .unwrap()
    .is_none());
    // The selected pair builds within the bound; afterwards the remaining
    // runs either exceed it or mix levels, so selection stops cleanly.
    let report =
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, fan_in(2), fits_three.clone())
            .unwrap()
            .expect("the fitting pair compacts");
    assert_eq!(report.source_segment_count(), 2);
    assert_eq!(report.build().vector_document_count, 2);
    drop(reader);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.manifest.segments.len(), 3);
    assert!(SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        fan_in(2),
        fits_three.clone()
    )
    .unwrap()
    .is_none());
    drop(reader);
    fs::remove_dir_all(root).unwrap();

    // Vectors per segment: 1, 1, 6. The three-segment run shrinks to the
    // fitting pair at its start, which promotes like any merge.
    let root = vector_segments_root("compaction_diskann_shrink", &[1, 1, 6]);
    let ids = segment_ids(&root);
    assert_eq!(
        selected(&root, fan_in(3), &Default::default(), &unbounded),
        (Some((ids[0], ids[2])), 0)
    );
    assert_eq!(
        selected(&root, fan_in(3), &fits_three, &unbounded),
        (Some((ids[0], ids[1])), 1)
    );
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let report = SearchOutOfCoreGenerationWriter::compact_segments(&reader, fan_in(3), fits_three)
        .unwrap()
        .expect("the shrunk run compacts");
    assert_eq!(report.source_segment_count(), 2);
    drop(reader);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(
        reader
            .manifest
            .segments
            .iter()
            .map(|segment| segment.level)
            .collect::<Vec<_>>(),
        [1, 0]
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// #2098: the scheduled report tells "nothing to merge" from "blocked by the
/// vector build budget".
#[test]
#[cfg(all(feature = "vector-search", feature = "background-maintenance"))]
fn scheduled_compaction_reports_runs_skipped_for_the_vector_budget() {
    let scheduled = |root: &Path,
                     policy: SearchOutOfCoreSegmentCompactionPolicy,
                     options: SearchOutOfCoreGenerationBuildOptions| {
        let reader = SearchOutOfCoreReader::open(root).unwrap();
        SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
            &reader,
            &LocalQosScheduler::new(LocalQosPolicy::default()),
            policy,
            BackgroundWorkHint::default(),
            options,
        )
        .unwrap()
    };
    // Vectors per segment: 2, 2. A pair needs 4.
    let root = vector_segments_root("compaction_diskann_skip_report", &[2, 2]);
    // A merge blocked by the vector budget is an unfinished round.
    for expected in 1..=2 {
        let blocked = scheduled(&root, fan_in(2), diskann_budget_options(3));
        assert_eq!(
            blocked.stop_reason(),
            SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments
        );
        assert!(blocked.compaction().is_none());
        assert_eq!(blocked.skipped_for_vector_budget(), 1);
        assert_eq!(blocked.consecutive_unfinished_rounds(), expected);
        assert_eq!(
            SearchOutOfCoreGenerationWriter::consecutive_unfinished_compaction_rounds(&root),
            expected
        );
    }
    // Nothing to merge (two segments below a fan-in of three, whose vectors
    // fit the budget) resets it.
    let nothing = scheduled(&root, fan_in(3), diskann_budget_options(4));
    assert_eq!(
        nothing.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments
    );
    assert_eq!(nothing.skipped_for_vector_budget(), 0);
    assert_eq!(nothing.consecutive_unfinished_rounds(), 0);
    assert_eq!(
        SearchOutOfCoreGenerationWriter::consecutive_unfinished_compaction_rounds(&root),
        0
    );
    let blocked = scheduled(&root, fan_in(2), diskann_budget_options(3));
    assert_eq!(blocked.consecutive_unfinished_rounds(), 1);
    let merged = scheduled(&root, fan_in(2), diskann_budget_options(4));
    assert_eq!(
        merged.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert_eq!(merged.skipped_for_vector_budget(), 0);
    assert_eq!(merged.consecutive_unfinished_rounds(), 0);
    // A single segment has nothing to merge.
    let idle = scheduled(&root, fan_in(2), diskann_budget_options(4));
    assert_eq!(
        idle.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::NoEligibleSegments
    );
    assert_eq!(idle.skipped_for_vector_budget(), 0);
    assert_eq!(idle.consecutive_unfinished_rounds(), 0);
    assert_eq!(
        SearchOutOfCoreGenerationWriter::consecutive_unfinished_compaction_rounds(&root),
        0
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compaction_defers_when_the_selected_artifacts_exceed_its_byte_budget() {
    let root = append_only_root("compaction_budget", 2);
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(1),
        Default::default(),
    )
    .unwrap()
    .is_none());
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn tier_configuration_bounds_normal_merges_without_starting_background_work() {
    let root = append_only_root("compaction_tier_limit", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let policy = policy(256 * 1024 * 1024)
        .with_level_zero_target_bytes(NonZeroU64::new(1).unwrap())
        .unwrap()
        .with_level_size_ratio(NonZeroU64::new(4).unwrap())
        .unwrap()
        .with_level_count(NonZeroU32::new(3).unwrap())
        .with_crisis_segment_count(NonZeroUsize::new(8).unwrap());
    assert_eq!(policy.level_count().get(), 3);
    assert_eq!(policy.level_zero_target_bytes().get(), 1);
    assert_eq!(policy.level_size_ratio().get(), 4);
    assert_eq!(policy.crisis_segment_count().get(), 8);
    assert!(
        SearchOutOfCoreGenerationWriter::segment_compaction_work_plan(
            &reader,
            policy,
            BackgroundWorkHint::default(),
        )
        .unwrap()
        .is_none()
    );
    assert!(
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default(),)
            .unwrap()
            .is_none()
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn crisis_merge_uses_a_bounded_pair_and_does_not_exceed_the_top_level() {
    let root = append_only_root("compaction_crisis", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let policy = SearchOutOfCoreSegmentCompactionPolicy::new(
        NonZeroUsize::new(3).unwrap(),
        NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap()
    .with_level_count(NonZeroU32::new(1).unwrap())
    .with_crisis_segment_count(NonZeroUsize::new(2).unwrap());
    let report =
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
            .unwrap()
            .unwrap();
    assert_eq!(report.source_segment_count(), 2);
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.segments.len(), 1);
    assert_eq!(compacted.manifest.segments[0].level, 0);
    drop(compacted);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn crisis_merge_reduces_mixed_levels_and_preserves_mutations_and_pins() {
    let root = mixed_level_root("compaction_mixed_level_crisis");
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            deletes: vec!["memory:000000".into()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(reader);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(
        reader
            .manifest
            .segments
            .iter()
            .map(|s| s.level)
            .collect::<Vec<_>>(),
        vec![1, 0]
    );
    assert!(!reader.manifest.mutation_runs.is_empty());
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let queried_ids = ids(3).into_iter().skip(1).collect::<Vec<_>>();
    let documents = reader.hydrate_documents(&queried_ids).unwrap().documents;
    assert_eq!(documents.len(), 2);
    let policy = policy(256 * 1024 * 1024)
        .with_level_count(NonZeroU32::new(2).unwrap())
        .with_crisis_segment_count(NonZeroUsize::new(2).unwrap());
    for blocked_policy in [
        policy.with_crisis_segment_count(NonZeroUsize::new(3).unwrap()),
        SearchOutOfCoreSegmentCompactionPolicy::new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(1).unwrap(),
        )
        .unwrap()
        .with_crisis_segment_count(NonZeroUsize::new(2).unwrap()),
    ] {
        assert!(
            SearchOutOfCoreGenerationWriter::segment_compaction_work_plan(
                &reader,
                blocked_policy,
                BackgroundWorkHint::default(),
            )
            .unwrap()
            .is_none()
        );
        assert!(SearchOutOfCoreGenerationWriter::compact_segments(
            &reader,
            blocked_policy,
            Default::default(),
        )
        .unwrap()
        .is_none());
        assert_eq!(
            fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
            before
        );
        assert_eq!(stage_directories(&root), 0);
    }
    #[cfg(feature = "full-text-search")]
    let search = |candidate: &SearchOutOfCoreReader| {
        [
            SearchMode::Text,
            #[cfg(feature = "vector-search")]
            SearchMode::Vector,
            #[cfg(feature = "vector-search")]
            SearchMode::Hybrid,
        ]
        .into_iter()
        .map(|mode| {
            let result = candidate
                .search_with_options(
                    "compaction",
                    Some(&[1.0, 2.5]),
                    mode,
                    SearchQueryOptions {
                        limit: 10,
                        offset: 0,
                        rank_window: None,
                        fusion_weights: Default::default(),
                        metadata_filters: Default::default(),
                        policy_epoch: None,
                    },
                )
                .unwrap()
                .result;
            (result.hits, result.total_hits)
        })
        .collect::<Vec<_>>()
    };
    #[cfg(feature = "full-text-search")]
    let results = search(&reader);
    let error = SearchOutOfCoreGenerationWriter::compact_segments_with_context(
        &reader,
        policy,
        Default::default(),
        RuntimeTaskContext::default()
            .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(1, 0)),
    )
    .unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    let report =
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
            .unwrap()
            .unwrap();
    assert_eq!(report.source_segment_count(), 2);
    assert!(report.source_bytes() <= policy.max_input_bytes().get());
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.segments.len(), 1);
    assert_eq!(compacted.manifest.segments[0].level, 1);
    assert!(compacted.manifest.mutation_runs.is_empty());
    assert_eq!(
        compacted.manifest.documents_digest,
        reader.manifest.documents_digest
    );
    assert_eq!(
        compacted.hydrate_documents(&queried_ids).unwrap().documents,
        documents
    );
    assert_eq!(
        reader.hydrate_documents(&queried_ids).unwrap().documents,
        documents
    );
    #[cfg(feature = "full-text-search")]
    {
        assert_eq!(search(&compacted), results);
        assert_eq!(search(&reader), results);
    }
    drop((compacted, reader));
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn crisis_merge_chooses_the_smallest_pair_before_a_mixed_level_pair() {
    let root = mixed_level_root("compaction_smallest_crisis_pair");
    append(&root, 3);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let before = reader.hydrate_documents(&ids(4)).unwrap().documents;
    let policy = SearchOutOfCoreSegmentCompactionPolicy::new(
        NonZeroUsize::new(4).unwrap(),
        NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap()
    .with_crisis_segment_count(NonZeroUsize::new(3).unwrap());
    let report =
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, policy, Default::default())
            .unwrap()
            .unwrap();
    assert_eq!(report.source_segment_count(), 2);
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.segments[0], reader.manifest.segments[0]);
    assert_eq!(compacted.manifest.segments.len(), 2);
    assert_eq!(compacted.manifest.segments[1].level, 1);
    assert_eq!(
        compacted.hydrate_documents(&ids(4)).unwrap().documents,
        before
    );
    drop((reader, compacted));
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_mixed_level_crisis_defers_before_staging_and_releases_its_permit() {
    let root = mixed_level_root("scheduled_mixed_level_crisis");
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let policy = policy(256 * 1024 * 1024).with_crisis_segment_count(NonZeroUsize::new(2).unwrap());
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(3),
        max_total_background_operations: Some(3),
        ..Default::default()
    });
    let running = scheduler
        .try_start(WorkRequest::background(WorkClass::Analytics, 1))
        .unwrap();
    let report = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
        &reader,
        &scheduler,
        policy,
        BackgroundWorkHint::default(),
        Default::default(),
    )
    .unwrap();
    assert!(matches!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Deferred(_)
    ));
    assert!(report.compaction().is_none());
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    running.finish();
    let report = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
        &reader,
        &scheduler,
        policy,
        BackgroundWorkHint::default(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert_eq!(report.compaction().unwrap().source_segment_count(), 2);
    assert_eq!(scheduler.state().running_background_operations, 0);
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.segments.len(), 1);
    assert_eq!(
        reader.hydrate_documents(&ids(3)).unwrap().documents,
        compacted.hydrate_documents(&ids(3)).unwrap().documents
    );
    drop((reader, compacted));
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_tracks_and_releases_the_qos_budget() {
    let root = append_only_root("scheduled_compaction", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(2),
        max_total_background_operations: Some(2),
        ..LocalQosPolicy::default()
    });

    let report = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
        &reader,
        &scheduler,
        policy(256 * 1024 * 1024),
        BackgroundWorkHint::default(),
        Default::default(),
    )
    .unwrap();

    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert_eq!(report.compaction().unwrap().source_segment_count(), 2);
    assert_eq!(scheduler.state().running_background_operations, 0);
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.segments.len(), 1);
    drop(compacted);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_defers_without_staging_when_the_qos_budget_is_full() {
    let root = append_only_root("scheduled_compaction_deferred", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(2),
        max_total_background_operations: Some(2),
        ..LocalQosPolicy::default()
    });
    let running = scheduler
        .try_start(WorkRequest::background(WorkClass::Analytics, 1))
        .unwrap();

    let report = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
        &reader,
        &scheduler,
        policy(256 * 1024 * 1024),
        BackgroundWorkHint::default(),
        Default::default(),
    )
    .unwrap();

    assert!(matches!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Deferred(_)
    ));
    assert!(report.compaction().is_none());
    assert_eq!(scheduler.state().running_background_operations, 1);
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);

    running.finish();
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_honors_tenant_budget_before_acquiring_a_qos_permit() {
    let root = append_only_root("scheduled_compaction_tenant_budget", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy::default());

    let report = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
        &reader,
        &scheduler,
        policy(256 * 1024 * 1024),
        BackgroundWorkHint {
            tenant_budget_remaining_operations: Some(1),
            ..BackgroundWorkHint::default()
        },
        Default::default(),
    )
    .unwrap();

    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Deferred(
            QosAdmissionCode::TenantBudgetExceeded
        )
    );
    assert!(report.compaction().is_none());
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// A root whose segments, in manifest order, hold the given document numbers.
#[cfg(feature = "background-maintenance")]
fn segments_root(name: &str, segments: &[Vec<usize>]) -> PathBuf {
    let root = test_dir(name);
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for &number in &segments[0] {
        writer.push(appended_row(number).into_document()).unwrap();
    }
    writer.finish().unwrap();
    for numbers in &segments[1..] {
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            SearchProjectionDelta {
                upserts: numbers.iter().copied().map(appended_row).collect(),
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap()
        .finish()
        .unwrap();
    }
    root
}

/// Two segments of four documents each: ordered ranges, or interleaved ones
/// that take the overlapping merge path.
#[cfg(feature = "background-maintenance")]
fn eight_document_root(name: &str, interleaved: bool) -> PathBuf {
    let segments = if interleaved {
        [vec![0, 2, 4, 6], vec![1, 3, 5, 7]]
    } else {
        [vec![0, 1, 2, 3], vec![4, 5, 6, 7]]
    };
    segments_root(name, &segments)
}

/// Per-work and total limits of three operations: below the eight documents
/// of `eight_document_root`.
#[cfg(feature = "background-maintenance")]
fn three_operation_scheduler() -> LocalQosScheduler {
    LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(3),
        max_total_background_operations: Some(3),
        ..LocalQosPolicy::default()
    })
}

/// #2155: the per-work operation limit bounds each admitted slice of a merge,
/// not the merge. A run holding more documents than the limit, with nothing
/// else running and no writes, completes on the first scheduled attempt.
#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_admits_a_merge_larger_than_the_per_work_limit_in_slices() {
    let root = eight_document_root("scheduled_compaction_slices", false);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.manifest.segments.len(), 2);
    let before = reader.hydrate_documents(&ids(8)).unwrap().documents;
    assert_eq!(before.len(), 8);
    let policy = policy(256 * 1024 * 1024);
    let plan = SearchOutOfCoreGenerationWriter::segment_compaction_work_plan(
        &reader,
        policy,
        BackgroundWorkHint::default(),
    )
    .unwrap()
    .unwrap();
    // Work plans still describe the whole merge.
    assert_eq!(plan.request.estimated_operations, 8);
    let scheduler = three_operation_scheduler();

    let report = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
        &reader,
        &scheduler,
        policy,
        BackgroundWorkHint::default(),
        Default::default(),
    )
    .unwrap();

    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert_eq!(report.compaction().unwrap().source_segment_count(), 2);
    assert_eq!(
        report
            .compaction()
            .unwrap()
            .source_read_metrics()
            .streamed_documents,
        8
    );
    assert_eq!(scheduler.state().running_background_operations, 0);
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.segments.len(), 1);
    assert_eq!(
        compacted.hydrate_documents(&ids(8)).unwrap().documents,
        before
    );
    drop((reader, compacted));
    fs::remove_dir_all(root).unwrap();
}

/// Each slice holds the per-work limit and releases it before the next one is
/// admitted, on both the ordered and the overlapping copy path.
#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_slices_never_hold_more_than_the_per_work_limit() {
    use super::super::compaction::slice_hook::{self, Event};
    use std::cell::RefCell;
    use std::rc::Rc;

    for interleaved in [false, true] {
        let root = eight_document_root("scheduled_compaction_slice_bound", interleaved);
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        let before = reader.hydrate_documents(&ids(8)).unwrap().documents;
        let scheduler = three_operation_scheduler();
        let observed = Rc::new(RefCell::new(Vec::new()));
        let record = Rc::clone(&observed);
        slice_hook::arm(move |scheduler, event| {
            record
                .borrow_mut()
                .push((event, scheduler.state().running_background_operations));
        });
        let report = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
            &reader,
            &scheduler,
            policy(256 * 1024 * 1024),
            BackgroundWorkHint::default(),
            Default::default(),
        );
        slice_hook::disarm();
        let report = report.unwrap();

        assert_eq!(
            report.stop_reason(),
            SearchOutOfCoreSegmentCompactionStopReason::Completed
        );
        assert_eq!(report.consecutive_unfinished_rounds(), 0);
        let observed = observed.borrow();
        let copies = observed
            .iter()
            .filter(|(event, _)| *event == Event::Copy)
            .count();
        assert_eq!(copies, 8, "interleaved {interleaved}");
        // Eight documents in slices of three: two exchanges, each after the
        // previous slice released its whole permit.
        assert_eq!(
            observed
                .iter()
                .filter(|(event, _)| *event == Event::Yield)
                .map(|(_, running)| *running)
                .collect::<Vec<_>>(),
            vec![0, 0],
            "interleaved {interleaved}"
        );
        // Slices of three, the last one only the two documents left.
        assert_eq!(
            observed
                .iter()
                .filter(|(event, _)| *event == Event::Copy)
                .map(|(_, running)| *running)
                .collect::<Vec<_>>(),
            vec![3, 3, 3, 3, 3, 3, 2, 2],
            "interleaved {interleaved}"
        );
        assert_eq!(scheduler.state().running_background_operations, 0);
        let compacted = SearchOutOfCoreReader::open(&root).unwrap();
        assert_eq!(compacted.manifest.segments.len(), 1);
        assert_eq!(
            compacted.hydrate_documents(&ids(8)).unwrap().documents,
            before
        );
        drop((reader, compacted));
        fs::remove_dir_all(root).unwrap();
    }
}

/// A merge waiting for its next slice still stops with its task, drops its
/// stage and holds no budget.
#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_waiting_for_a_slice_stops_with_its_task() {
    use super::super::compaction::slice_hook::{self, Event};
    use std::cell::RefCell;
    use std::rc::Rc;

    let root = eight_document_root("scheduled_compaction_slice_cancel", false);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let scheduler = three_operation_scheduler();
    let token = RuntimeCancellationToken::new();
    let occupier = Rc::new(RefCell::new(None));
    let canceller = Rc::new(RefCell::new(None));
    {
        let occupier = Rc::clone(&occupier);
        let canceller = Rc::clone(&canceller);
        let token = token.clone();
        slice_hook::arm(move |scheduler, event| {
            if event != Event::Yield || occupier.borrow().is_some() {
                return;
            }
            // Other background work takes the whole budget between slices, so
            // the next slice is deferred until the task is cancelled.
            *occupier.borrow_mut() = Some(
                scheduler
                    .try_start(WorkRequest::background(WorkClass::Analytics, 3))
                    .unwrap(),
            );
            let token = token.clone();
            *canceller.borrow_mut() = Some(std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(20));
                token.cancel();
            }));
        });
    }
    let result =
        SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments_with_context(
            &reader,
            &scheduler,
            policy(256 * 1024 * 1024),
            BackgroundWorkHint::default(),
            Default::default(),
            RuntimeTaskContext::without_deadline(token),
        );
    slice_hook::disarm();
    canceller.borrow_mut().take().unwrap().join().unwrap();

    let error = result.unwrap_err();
    assert!(
        matches!(error, HawDBError::RuntimeTaskStopped(_)),
        "{error:?}"
    );
    assert_eq!(scheduler.state().running_background_operations, 3);
    occupier.borrow_mut().take().unwrap().finish();
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// Arms the slice hook so that other background work takes `operations`
/// once the first slice of a merge released its permit, and bounds the wait
/// for the next slice to 20 ms. The permit lands in the returned cell.
#[cfg(feature = "background-maintenance")]
fn occupy_after_the_first_slice(
    operations: usize,
) -> std::rc::Rc<std::cell::RefCell<Option<hawdb_qos::LocalQosPermit>>> {
    use super::super::compaction::slice_hook::{self, Event};
    let occupier = std::rc::Rc::new(std::cell::RefCell::new(None));
    let cell = std::rc::Rc::clone(&occupier);
    slice_hook::arm(move |scheduler, event| {
        if event == Event::Yield && cell.borrow().is_none() {
            *cell.borrow_mut() = Some(
                scheduler
                    .try_start(WorkRequest::background(WorkClass::Analytics, operations))
                    .unwrap(),
            );
        }
    });
    slice_hook::set_max_slice_wait(std::time::Duration::from_millis(20));
    occupier
}

#[cfg(feature = "background-maintenance")]
fn unfinished_rounds(root: &Path) -> u64 {
    SearchOutOfCoreGenerationWriter::consecutive_unfinished_compaction_rounds(root)
}

/// Contention between slices is bounded: a slice deferred past the wait bound
/// fails the merge with a retryable typed refusal and drops its stage. As a
/// deadline stop, it halves the next selection's input, and a later round
/// finishes the merge.
#[test]
#[cfg(feature = "background-maintenance")]
fn sliced_merge_refused_mid_way_finishes_in_a_later_round() {
    use super::super::compaction::{slice_hook, window_cap_for_tests};

    let root = eight_document_root("sliced_merge_refused_mid_way", false);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let documents = reader.hydrate_documents(&ids(8)).unwrap().documents;
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    assert_eq!(window_cap_for_tests(&root), u64::MAX);
    let scheduler = three_operation_scheduler();
    let schedule = || {
        SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
            &reader,
            &scheduler,
            policy(256 * 1024 * 1024),
            BackgroundWorkHint::default(),
            Default::default(),
        )
    };
    let occupier = occupy_after_the_first_slice(3);
    let started = std::time::Instant::now();
    let result = schedule();
    let elapsed = started.elapsed();
    slice_hook::disarm();

    let error = result.unwrap_err();
    assert!(
        matches!(&error, HawDBError::RuntimeAdmissionRefused(_)),
        "{error:?}"
    );
    assert!(error.is_retryable(), "{error:?}");
    assert!(
        elapsed >= std::time::Duration::from_millis(20),
        "{elapsed:?}"
    );
    assert_eq!(unfinished_rounds(&root), 1);
    assert!(window_cap_for_tests(&root) < u64::MAX);
    assert_eq!(scheduler.state().running_background_operations, 3);
    occupier.borrow_mut().take().unwrap().finish();
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);

    // The halved cap admits no window of two; the uncapped fallback pair
    // still merges.
    let report = schedule().unwrap();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert_eq!(report.consecutive_unfinished_rounds(), 0);
    assert_eq!(unfinished_rounds(&root), 0);
    assert_eq!(scheduler.state().running_background_operations, 0);
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.segments.len(), 1);
    assert_eq!(
        compacted.hydrate_documents(&ids(8)).unwrap().documents,
        documents
    );
    drop((reader, compacted));
    fs::remove_dir_all(root).unwrap();
}

/// A round deadline that stops a sliced merge in its second slice leaves
/// nothing behind, and the next round finishes the merge.
#[test]
#[cfg(feature = "background-maintenance")]
fn sliced_merge_stopped_by_its_deadline_finishes_in_a_later_round() {
    use super::super::compaction::{stop_after, window_cap_for_tests};

    let root = eight_document_root("sliced_merge_stopped", false);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let documents = reader.hydrate_documents(&ids(8)).unwrap().documents;
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let scheduler = three_operation_scheduler();
    let token = RuntimeCancellationToken::new();
    // Cancelled at the fifth copied document: in the second slice of three.
    stop_after::arm(4, token.clone());
    let result =
        SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments_with_context(
            &reader,
            &scheduler,
            policy(256 * 1024 * 1024),
            BackgroundWorkHint::default(),
            Default::default(),
            RuntimeTaskContext::without_deadline(token),
        );
    stop_after::disarm();

    let error = result.unwrap_err();
    assert!(
        matches!(error, HawDBError::RuntimeTaskStopped(_)),
        "{error:?}"
    );
    assert_eq!(unfinished_rounds(&root), 1);
    assert!(window_cap_for_tests(&root) < u64::MAX);
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);

    let report = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
        &reader,
        &scheduler,
        policy(256 * 1024 * 1024),
        BackgroundWorkHint::default(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert_eq!(report.consecutive_unfinished_rounds(), 0);
    assert_eq!(unfinished_rounds(&root), 0);
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.segments.len(), 1);
    assert_eq!(
        compacted.hydrate_documents(&ids(8)).unwrap().documents,
        documents
    );
    drop((reader, compacted));
    fs::remove_dir_all(root).unwrap();
}

/// Every round that does not complete a merge counts, per root, even as
/// failed rounds shrink the selection; only a completed merge or an empty
/// selection resets the count.
#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_counts_consecutive_unfinished_rounds() {
    use super::super::compaction::{slice_hook, stop_after, window_cap_for_tests};

    let root = append_only_root("scheduled_compaction_unfinished_rounds", 8);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let documents = reader.hydrate_documents(&ids(8)).unwrap().documents;
    let policy = SearchOutOfCoreSegmentCompactionPolicy::default();
    // One operation per slice: every merge of two or more documents yields.
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..LocalQosPolicy::default()
    });
    let schedule = |task: RuntimeTaskContext| {
        SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments_with_context(
            &reader,
            &scheduler,
            policy,
            BackgroundWorkHint::default(),
            Default::default(),
            task,
        )
    };
    let planned = || {
        SearchOutOfCoreGenerationWriter::segment_compaction_work_plan(
            &reader,
            policy,
            BackgroundWorkHint::default(),
        )
        .unwrap()
        .unwrap()
        .request
        .estimated_operations
    };
    assert_eq!(unfinished_rounds(&root), 0);

    // 1: deferred before staging; the selection is unchanged.
    let running = scheduler
        .try_start(WorkRequest::background(WorkClass::Analytics, 1))
        .unwrap();
    let report = schedule(RuntimeTaskContext::default()).unwrap();
    running.finish();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Deferred(
            QosAdmissionCode::TotalBackgroundLimitExceeded
        )
    );
    assert_eq!(report.consecutive_unfinished_rounds(), 1);
    assert_eq!(unfinished_rounds(&root), 1);
    assert_eq!(window_cap_for_tests(&root), u64::MAX);

    // 2 and 3: refused mid-way; each shrinks the next selection.
    let mut selected = planned();
    assert_eq!(selected, 8);
    let mut cap = window_cap_for_tests(&root);
    for expected in 2..=3 {
        let occupier = occupy_after_the_first_slice(1);
        let error = schedule(RuntimeTaskContext::default()).unwrap_err();
        slice_hook::disarm();
        occupier.borrow_mut().take().unwrap().finish();
        assert!(
            matches!(&error, HawDBError::RuntimeAdmissionRefused(_)) && error.is_retryable(),
            "{error:?}"
        );
        assert_eq!(unfinished_rounds(&root), expected);
        assert!(window_cap_for_tests(&root) < cap);
        cap = window_cap_for_tests(&root);
        let next = planned();
        assert!(next < selected, "{next} after {selected}");
        selected = next;
    }

    // 4: stopped by the task.
    let token = RuntimeCancellationToken::new();
    stop_after::arm(0, token.clone());
    let error = schedule(RuntimeTaskContext::without_deadline(token)).unwrap_err();
    stop_after::disarm();
    assert!(
        matches!(error, HawDBError::RuntimeTaskStopped(_)),
        "{error:?}"
    );
    assert_eq!(unfinished_rounds(&root), 4);
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(stage_directories(&root), 0);

    // A completed merge resets it.
    let report = schedule(RuntimeTaskContext::default()).unwrap();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert_eq!(report.consecutive_unfinished_rounds(), 0);
    assert_eq!(unfinished_rounds(&root), 0);
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(compacted.manifest.segments.len() < 8);
    assert_eq!(
        compacted.hydrate_documents(&ids(8)).unwrap().documents,
        documents
    );
    drop((reader, compacted));
    fs::remove_dir_all(root).unwrap();

    // A zero limit admits no background work: the merge is not sliced into
    // nothing, and the count keeps growing until a round finds nothing.
    let root = append_only_root("scheduled_compaction_unfinished_rounds_zero", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy {
        max_total_background_operations: Some(0),
        ..LocalQosPolicy::default()
    });
    for expected in 1..=3 {
        let report = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
            &reader,
            &scheduler,
            policy,
            BackgroundWorkHint::default(),
            Default::default(),
        )
        .unwrap();
        assert_eq!(
            report.stop_reason(),
            SearchOutOfCoreSegmentCompactionStopReason::Deferred(
                QosAdmissionCode::TotalBackgroundLimitExceeded
            )
        );
        assert_eq!(report.consecutive_unfinished_rounds(), expected);
    }
    assert_eq!(stage_directories(&root), 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// The tenant budget is what the tenant has left for the whole merge: a merge
/// larger than it is deferred before staging even though one slice fits.
#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_checks_the_tenant_budget_against_the_whole_merge() {
    let root = eight_document_root("scheduled_compaction_tenant_whole_merge", false);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let scheduler = three_operation_scheduler();
    let schedule = |remaining| {
        SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
            &reader,
            &scheduler,
            policy(256 * 1024 * 1024),
            BackgroundWorkHint {
                tenant_budget_remaining_operations: Some(remaining),
                ..BackgroundWorkHint::default()
            },
            Default::default(),
        )
        .unwrap()
    };

    // Five operations left: more than a slice of three, fewer than eight.
    let report = schedule(5);
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Deferred(
            QosAdmissionCode::TenantBudgetExceeded
        )
    );
    assert!(report.compaction().is_none());
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);

    let report = schedule(8);
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    assert_eq!(scheduler.state().running_background_operations, 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_releases_its_qos_budget_on_execution_error() {
    let root = append_only_root("scheduled_compaction_error", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy::default());
    let options = SearchOutOfCoreGenerationBuildOptions {
        max_generation_bytes: NonZeroU64::new(1).unwrap(),
        ..Default::default()
    };

    let error = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
        &reader,
        &scheduler,
        policy(256 * 1024 * 1024),
        BackgroundWorkHint::default(),
        options,
    )
    .unwrap_err();

    assert!(error.to_string().contains("generation"), "{error}");
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "background-maintenance")]
fn scheduled_compaction_observes_cancellation_before_qos_admission() {
    let root = append_only_root("scheduled_compaction_cancel", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy::default());
    let cancellation = RuntimeCancellationToken::new();
    assert!(cancellation.cancel());

    let error =
        SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments_with_context(
            &reader,
            &scheduler,
            policy(256 * 1024 * 1024),
            BackgroundWorkHint::default(),
            Default::default(),
            RuntimeTaskContext::without_deadline(cancellation),
        )
        .unwrap_err();

    assert!(error.to_string().contains("cancel"), "{error}");
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn scheduled_compaction_requires_background_maintenance_capability() {
    let root = append_only_root("scheduled_compaction_capability", 2);
    let mut reader = SearchOutOfCoreReader::open(&root).unwrap();
    reader.set_runtime_capabilities(
        RuntimeCapabilities::shared_host().with(RuntimeCapability::BackgroundMaintenance, false),
    );
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy::default());

    let error = SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments(
        &reader,
        &scheduler,
        policy(256 * 1024 * 1024),
        BackgroundWorkHint::default(),
        Default::default(),
    )
    .unwrap_err();

    assert!(
        error.to_string().contains("background_maintenance"),
        "{error}"
    );
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn cancelled_compaction_preserves_the_active_manifest() {
    let root = append_only_root("compaction_cancel", 2);
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let cancellation = RuntimeCancellationToken::new();
    assert!(cancellation.cancel());
    let error = SearchOutOfCoreGenerationWriter::compact_segments_with_context(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
        RuntimeTaskContext::without_deadline(cancellation),
    )
    .unwrap_err();
    assert!(error.to_string().contains("cancel"), "{error}");
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    assert_eq!(stage_directories(&root), 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn staged_compaction_rejects_a_newer_active_generation() {
    let root = append_only_root("compaction_stale", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let staged = SearchOutOfCoreGenerationWriter::prepare_segment_compaction(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
    )
    .unwrap()
    .unwrap();

    let mut replacement =
        SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    replacement.push(document(50)).unwrap();
    replacement.finish().unwrap();
    let active = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    let error = staged.finish().unwrap_err();
    assert!(matches!(&error, HawDBError::TransactionConflict { .. }));
    assert!(error.to_string().contains("base changed"), "{error}");
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        active
    );
    assert_eq!(stage_directories(&root), 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compaction_replace_faults_never_publish_a_partial_closure() {
    // The publication order has eight artifact replacements plus the active
    // manifest on vector-enabled builds. Exercise every replacement boundary;
    // a failure at any one of them must leave the old selector authoritative.
    let mut completed_at = None;
    for replace_number in 1..=10 {
        let root = append_only_root(&format!("compaction_replace_fault_{replace_number}"), 2);
        let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
        let reader = SearchOutOfCoreReader::open(&root).unwrap();
        super::super::io::fail_replace_at(replace_number);
        let result = SearchOutOfCoreGenerationWriter::compact_segments(
            &reader,
            policy(256 * 1024 * 1024),
            Default::default(),
        );
        super::super::io::fail_replace_at(0);
        match result {
            Err(error) => {
                assert!(error
                    .to_string()
                    .contains("injected publication replace failure"));
                assert_eq!(
                    fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
                    before
                );
                drop(reader);
                let reopened = SearchOutOfCoreReader::open(&root).unwrap();
                assert_eq!(reopened.document_count(), 2);
                assert_eq!(stage_directories(&root), 0);
                drop(reopened);
            }
            Ok(_) => {
                // The exact count is target-dependent when RaBitQ is disabled.
                completed_at = Some(replace_number);
                drop(reader);
                fs::remove_dir_all(root).unwrap();
                break;
            }
        }
        fs::remove_dir_all(root).unwrap();
    }
    assert!(
        completed_at.is_some(),
        "all injected replace boundaries failed"
    );
}

#[test]
fn compaction_process_abort_never_publishes_a_partial_closure() {
    let root = append_only_root("compaction_process_abort", 2);
    let before = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let executable = std::env::current_exe().unwrap();
    let child = std::process::Command::new(executable)
        .arg("--exact")
        .arg("out_of_core::generation_writer::tests::compaction::compaction_process_abort_worker")
        .arg("--nocapture")
        .env("HAWDB_TEST_ABORT_REPLACE_AT", "1")
        .env("HAWDB_TEST_COMPACTION_ROOT", &root)
        .env("RUST_TEST_THREADS", "1")
        .status()
        .unwrap();
    assert!(!child.success(), "the worker must be terminated at publish");
    assert_eq!(
        fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before
    );
    let reopened = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reopened.document_count(), 2);
    drop(reopened);
    // A real process crash cannot run Drop; recovery ignores this orphaned
    // stage and later maintenance removes it. The active closure is still
    // complete and authoritative.
    assert_eq!(stage_directories(&root), 1);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compaction_process_abort_worker() {
    let Ok(root) = std::env::var("HAWDB_TEST_COMPACTION_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let _ = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
    );
}

/// A scheduled merge that fails (here: cancelled) is not retried from scratch
/// on every tick: the next rounds back off, do no work, and say why; the delay
/// doubles with each consecutive failure and a completed merge clears it.
#[test]
#[cfg(feature = "background-maintenance")]
fn failed_scheduled_merge_backs_off_instead_of_restarting_every_tick() {
    use super::super::compaction::slices_for_tests::backoff;
    use hawdb_core::time::Duration;

    let root = append_only_root("scheduled_compaction_backoff", 4);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy::default());
    let run = |task: RuntimeTaskContext| {
        SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments_with_context(
            &reader,
            &scheduler,
            policy(256 * 1024 * 1024),
            BackgroundWorkHint::default(),
            Default::default(),
            task,
        )
    };
    // Large base so the first failure's window is visible; tests default to zero.
    backoff::set_base_for_test(Some(Duration::from_secs(3600)));
    let cancelled = || {
        let token = RuntimeCancellationToken::new();
        assert!(token.cancel());
        RuntimeTaskContext::without_deadline(token)
    };
    assert!(run(cancelled()).is_err(), "first attempt fails");
    // Inside the window: no merge work, no error, an explicit reason.
    for expected_failures in [1u64, 1] {
        let report = run(RuntimeTaskContext::default()).unwrap();
        match report.stop_reason() {
            SearchOutOfCoreSegmentCompactionStopReason::BackedOff {
                failures,
                retry_after,
            } => {
                assert_eq!(failures, expected_failures);
                assert!(retry_after > Duration::from_secs(3000), "{retry_after:?}");
            }
            other => panic!("expected BackedOff, got {other:?}"),
        }
        assert!(report.compaction().is_none());
    }
    // The delay doubles with consecutive failures and is capped at four hours.
    backoff::set_base_for_test(Some(Duration::ZERO));
    assert!(run(cancelled()).is_err());
    assert!(run(cancelled()).is_err());
    backoff::set_base_for_test(Some(Duration::from_secs(3600)));
    match run(RuntimeTaskContext::default()).unwrap().stop_reason() {
        SearchOutOfCoreSegmentCompactionStopReason::BackedOff {
            failures,
            retry_after,
        } => {
            assert_eq!(failures, 3);
            // 3600 s * 2^2 = 4 h = the cap.
            assert!(
                retry_after > Duration::from_secs(3 * 3600),
                "{retry_after:?}"
            );
            assert!(retry_after <= Duration::from_secs(4 * 3600));
        }
        other => panic!("expected BackedOff, got {other:?}"),
    }
    // Once the window has passed, the next round runs and a completed merge
    // clears the backoff.
    backoff::set_base_for_test(Some(Duration::ZERO));
    let report = run(RuntimeTaskContext::default()).unwrap();
    assert_eq!(
        report.stop_reason(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    backoff::set_base_for_test(Some(Duration::from_secs(3600)));
    assert!(backoff::remaining(&root).is_none());
    backoff::set_base_for_test(Some(Duration::ZERO));
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// The production rule: a failed round that did no real work (here a
/// pre-cancelled task) never starts a backoff, so it is retried at once.
#[test]
#[cfg(feature = "background-maintenance")]
fn fast_failures_do_not_back_off_under_the_production_rule() {
    use super::super::compaction::slices_for_tests::backoff;

    let root = append_only_root("scheduled_compaction_fast_failure", 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let scheduler = LocalQosScheduler::new(LocalQosPolicy::default());
    // `None` restores the real base and the real five-second minimum.
    backoff::set_base_for_test(None);
    for _ in 0..3 {
        let token = RuntimeCancellationToken::new();
        assert!(token.cancel());
        assert!(
            SearchOutOfCoreGenerationWriter::compact_scheduled_background_segments_with_context(
                &reader,
                &scheduler,
                policy(256 * 1024 * 1024),
                BackgroundWorkHint::default(),
                Default::default(),
                RuntimeTaskContext::without_deadline(token),
            )
            .is_err()
        );
        assert!(backoff::remaining(&root).is_none());
    }
    backoff::set_base_for_test(Some(hawdb_core::time::Duration::ZERO));
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compaction_rebases_cleanly_over_concurrent_append_and_epoch_advance() {
    let root = test_dir("compaction_rebase_append_epoch");
    let mut index = crate::SearchIndex::open(&root).unwrap();
    index
        .apply_projection_delta(SearchProjectionDelta {
            upserts: vec![appended_row(0)],
            source_graph_commit_epoch: Some(10),
            ..Default::default()
        })
        .unwrap();
    index.checkpoint().unwrap();
    drop(index);
    for number in 1..4 {
        append(&root, number);
    }
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.source_graph_commit_epoch(), Some(10));

    let compaction = super::super::compaction::prepare(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
        RuntimeTaskContext::default(),
        None,
        None,
    )
    .unwrap()
    .expect("two level-0 segments qualify for merge");
    let prepared = compaction.into_prepared().unwrap();

    // While compaction's build is already prepared with its stage generation,
    // append a trailing segment and advance epoch so commit rebases above both.
    append(&root, 4);
    let mid = SearchOutOfCoreReader::open(&root).unwrap();
    mid.advance_source_graph_commit_epoch(11).unwrap();
    let active_after = SearchOutOfCoreReader::open(&root).unwrap().generation();
    drop(mid);

    let report = prepared.publish().unwrap();
    assert_eq!(report.generation, active_after + 1);
    assert!(report.lexical_generation < report.generation);
    assert_eq!(report.source_graph_commit_epoch, Some(11));

    // Reopen and verify recovery + cleanup both work cleanly when
    // manifest.generation > segment.generation.
    let reopened = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reopened.generation(), active_after + 1);
    assert!(reopened.manifest.segments[0].generation < reopened.generation());
    assert_eq!(reopened.source_graph_commit_epoch(), Some(11));
    assert_eq!(reopened.document_count(), 5);
    assert_eq!(
        reopened.manifest.segments.len(),
        4,
        "compacted pair + 2 unmerged + 1 concurrent append"
    );
    for id in [
        "memory:000000".to_string(),
        "memory:000001".to_string(),
        "memory:000002".to_string(),
        "memory:000003".to_string(),
        "memory:000004".to_string(),
    ] {
        assert_eq!(
            reopened
                .hydrate_documents(std::slice::from_ref(&id))
                .unwrap()
                .documents
                .len(),
            1,
            "missing document {id} after rebased compaction"
        );
    }
    drop(reopened);
    drop(reader);
    let recovered =
        crate::out_of_core::recovery::recover_out_of_core_projection(&root, Default::default())
            .unwrap();
    assert!(
        matches!(
            recovered,
            crate::out_of_core::recovery::ProjectionRecovery::Healthy { .. }
        ),
        "{recovered:?}"
    );
    let _reclaim =
        crate::out_of_core::recovery::verify_current_and_reclaim_previous(&root).unwrap();
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compaction_conflicts_without_resurrection_on_concurrent_update_and_delete_of_selected_docs() {
    let root = append_only_root("compaction_conflict_update_delete", 4);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let compaction = super::super::compaction::prepare(
        &reader,
        policy(256 * 1024 * 1024),
        Default::default(),
        RuntimeTaskContext::default(),
        None,
        None,
    )
    .unwrap()
    .expect("first pair of level-0 segments qualifies");

    // Concurrently update `000001` and delete `document(0)` (both in [start..end]).
    let mut updated = appended_row(1);
    updated.title = "updated after prepare".into();
    updated.body = "uniquesentineldeltaone".into();
    let delta = SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            upserts: vec![updated.clone()],
            deletes: vec![document(0).id.clone()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    delta.finish().unwrap();

    // Compaction MUST return TransactionConflict rather than rebasing and
    // resurrecting deleted `document(0)` or stale `000001`.
    let conflict = compaction.finish().unwrap_err();
    assert!(
        matches!(conflict, HawDBError::TransactionConflict { .. }),
        "expected TransactionConflict on concurrent mutation in compacted range, got {conflict:?}"
    );

    let after_conflict = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(after_conflict.document_count(), 3);
    let deleted_err = after_conflict
        .hydrate_documents(std::slice::from_ref(&document(0).id))
        .unwrap_err();
    assert!(
        matches!(deleted_err, HawDBError::Semantic(_)),
        "expected Semantic missing-doc error for deleted document, got {deleted_err:?}"
    );
    let hydrated = after_conflict
        .hydrate_documents(&["memory:000001".to_string()])
        .unwrap();
    assert_eq!(hydrated.documents.len(), 1);
    assert_eq!(hydrated.documents[0].content, "uniquesentineldeltaone");

    // Subsequent compaction on the updated manifest completes cleanly without resurrection.
    let followup = SearchOutOfCoreGenerationWriter::compact_segments(
        &after_conflict,
        policy(256 * 1024 * 1024),
        Default::default(),
    )
    .unwrap()
    .expect("follow-up compaction succeeds");
    assert!(followup.source_segment_count() >= 2);
    let final_reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(final_reader.document_count(), 3);
    let deleted_final_err = final_reader
        .hydrate_documents(std::slice::from_ref(&document(0).id))
        .unwrap_err();
    assert!(
        matches!(deleted_final_err, HawDBError::Semantic(_)),
        "deleted document resurrected: {deleted_final_err:?}"
    );
    let final_updated = final_reader
        .hydrate_documents(&["memory:000001".to_string()])
        .unwrap();
    assert_eq!(final_updated.documents[0].content, "uniquesentineldeltaone");
    #[cfg(feature = "full-text-search")]
    {
        let fresh = final_reader
            .search_with_options(
                "uniquesentineldeltaone",
                None,
                SearchMode::Text,
                SearchQueryOptions {
                    limit: 10,
                    offset: 0,
                    rank_window: None,
                    fusion_weights: Default::default(),
                    metadata_filters: Default::default(),
                    policy_epoch: None,
                },
            )
            .unwrap();
        assert_eq!(fresh.result.hits.len(), 1);
        assert_eq!(fresh.result.hits[0].id, "memory:000001");
    }
    drop(final_reader);
    drop(after_conflict);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn allocation_initializes_above_residual_stage_generation_on_restart() {
    let root = append_only_root("compaction_residual_stage_gen", 2);
    let stage = root.join(".search-generation.999999.1.stage");
    fs::create_dir_all(&stage).unwrap();
    fs::write(stage.join("search_lexical.77.hawdb"), b"residual").unwrap();

    append(&root, 2);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert!(
        reader.generation() >= 78,
        "expected generation >= 78 above residual stage artifact, got {}",
        reader.generation()
    );
    assert!(
        reader.manifest.segments.last().unwrap().generation >= 78,
        "expected segment generation >= 78"
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn off_lease_cleanup_preserves_live_reader_pin_and_synced_selector_closure() {
    let root = append_only_root("off_lease_cleanup_pins", 4);
    let pinned_reader = SearchOutOfCoreReader::open(&root).unwrap();
    let pinned_files: Vec<String> = pinned_reader
        .manifest
        .segments
        .iter()
        .map(|segment| segment.payload_file.clone())
        .collect();
    // Plant a SYNCED_SELECTOR_FILE pointing at the older pre-compaction closure (#2393).
    let active_bytes = fs::read(root.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    fs::write(
        root.join(crate::out_of_core::recovery::SYNCED_SELECTOR_FILE),
        &active_bytes,
    )
    .unwrap();

    let report = SearchOutOfCoreGenerationWriter::compact_segments(
        &pinned_reader,
        policy(256 * 1024 * 1024),
        Default::default(),
    )
    .unwrap()
    .expect("compaction succeeds");
    assert_eq!(report.source_segment_count(), 2);
    for file in &pinned_files {
        assert!(
            root.join(file).exists(),
            "off-lease cleanup deleted pinned/synced segment file {file}"
        );
    }
    drop(pinned_reader);
    fs::remove_file(root.join(crate::out_of_core::recovery::SYNCED_SELECTOR_FILE)).unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let retry = reader.retry_projection_cleanup(Default::default());
    assert!(!retry.closure_unverified);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn tiered_size_ratio_cross_level_window_len_ge_3_publishes_cleanly() {
    // Regression test for hawdb#2587: #2577 added choose_tiered_size_ratio_run
    // which can select contiguous cross-level windows with len >= 3, while
    // publication.rs still rejected cross-level selections whenever
    // segment_count != 2.
    let root = append_only_root("tiered_cross_level_pub_2587", 3);
    let compact_fan3 = |root: &Path| {
        let reader = SearchOutOfCoreReader::open(root).unwrap();
        let p = SearchOutOfCoreSegmentCompactionPolicy::new(
            NonZeroUsize::new(3).unwrap(),
            NonZeroU64::new(256 * 1024 * 1024).unwrap(),
        )
        .unwrap()
        .with_max_merge_segments(NonZeroUsize::new(3).unwrap())
        .unwrap()
        .with_crisis_segment_count(NonZeroUsize::new(64).unwrap());
        SearchOutOfCoreGenerationWriter::compact_segments(&reader, p, Default::default())
            .unwrap()
            .unwrap();
    };
    let mut next_doc = 3usize;
    let append_n = |next_doc: &mut usize, n: usize| {
        for _ in 0..n {
            append(&root, *next_doc);
            *next_doc += 1;
        }
    };
    // Build [L2, L1, L1, L0, L0, L0] using only real appends and fan-in-3 merges.
    compact_fan3(&root); // [L1]
    append_n(&mut next_doc, 3);
    compact_fan3(&root); // [L1, L1]
    append_n(&mut next_doc, 3);
    compact_fan3(&root); // [L1, L1, L1]
    compact_fan3(&root); // [L2]
    append_n(&mut next_doc, 3);
    compact_fan3(&root); // [L2, L1]
    append_n(&mut next_doc, 3);
    compact_fan3(&root); // [L2, L1, L1]
    append_n(&mut next_doc, 3); // [L2, L1, L1, L0, L0, L0]

    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let levels: Vec<u32> = reader.manifest.segments.iter().map(|s| s.level).collect();
    assert_eq!(levels, vec![2, 1, 1, 0, 0, 0]);
    let before = reader.hydrate_documents(&ids(next_doc)).unwrap().documents;
    let before_digest = reader.manifest.documents_digest;

    // level_fan_in=4 ensures choose_run finds no run; tiered_trigger=6 matches.
    let tiered_policy = SearchOutOfCoreSegmentCompactionPolicy::new(
        NonZeroUsize::new(4).unwrap(),
        NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap()
    .with_level_size_ratio(NonZeroU64::new(2).unwrap())
    .unwrap()
    .with_crisis_segment_count(NonZeroUsize::new(8).unwrap());
    let report = SearchOutOfCoreGenerationWriter::compact_segments(
        &reader,
        tiered_policy,
        Default::default(),
    )
    .unwrap()
    .expect("tiered cross-level window should be selected");
    assert!(
        report.source_segment_count() >= 3,
        "expected cross-level window len >= 3, got {}",
        report.source_segment_count()
    );
    let compacted = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(compacted.manifest.documents_digest, before_digest);
    assert_eq!(
        compacted
            .hydrate_documents(&ids(next_doc))
            .unwrap()
            .documents,
        before
    );
    assert_eq!(compacted.manifest.segments.len(), 1);
    assert_eq!(compacted.manifest.segments[0].level, 3);
    drop((reader, compacted));
    fs::remove_dir_all(root).unwrap();
}
