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
use crate::{SearchProjectionKind, SearchProjectionRow};

fn budget() -> SearchProjectionScanBudget {
    SearchProjectionScanBudget {
        max_rows: 16,
        max_payload_bytes: 16384,
        max_encoded_record_bytes: 4096,
    }
}

fn row(id: &str, body: &str) -> SearchProjectionRow {
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: id.into(),
        title: "title".into(),
        body: body.into(),
        embedding: Some(vec![1.0, -0.0]),
        source_id: None,
        metadata: BTreeMap::from([("space_id".into(), "team".into())]),
    }
}

fn collect(
    reader: &SearchOutOfCoreReader,
) -> (SearchProjectionScanReport, BTreeMap<String, SearchDocument>) {
    let mut documents = BTreeMap::new();
    let report = reader
        .visit_projection_documents(budget(), &RuntimeTaskContext::default(), &mut |document| {
            assert!(documents
                .insert(document.id.clone(), document.clone())
                .is_none());
            Ok(())
        })
        .unwrap();
    (report, documents)
}

#[test]
#[cfg(feature = "full-text-search")]
fn projection_scan_retains_pin_and_exhausts_replacements_deletes_and_reopen() {
    let path = super::super::tests::test_dir("projection-scan-visibility");
    let initial = [row("a", "old a"), row("b", "old b")];
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    for row in &initial {
        writer.push(row.clone().into_document()).unwrap();
    }
    writer.finish().unwrap();
    let pinned = SearchOutOfCoreReader::open(&path).unwrap();
    let before = collect(&pinned);
    let replacement = row("a", "new a");
    let extra = row("c", "new c");
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &pinned,
        crate::SearchProjectionDelta {
            upserts: vec![replacement.clone(), extra.clone()],
            deletes: vec!["memory:b".into()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    let current = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(collect(&pinned), before);
    let actual = collect(&current);
    let expected = [replacement, extra]
        .into_iter()
        .map(|row| {
            let document = row.into_document();
            (document.id.clone(), document)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(actual.1, expected);
    for (id, document) in &expected {
        let bits = |document: &SearchDocument| {
            document
                .embedding
                .as_ref()
                .unwrap()
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>()
        };
        assert_eq!(bits(&actual.1[id]), bits(document));
    }
    assert_eq!(actual.0.document_count, 2);
    assert_eq!(
        actual.0.payload_bytes,
        expected
            .values()
            .map(|document| payload_bytes(document).unwrap())
            .sum::<usize>()
    );
    assert_eq!(actual.0.artifact_generation, Some(current.generation()));
    assert_ne!(actual.0.artifact_generation, before.0.artifact_generation);
    crate::SearchOutOfCoreGenerationWriter::prepare_delta(
        &current,
        crate::SearchProjectionDelta {
            deletes: expected.keys().cloned().collect(),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    let empty = SearchOutOfCoreReader::open(&path).unwrap();
    let empty_scan = collect(&empty);
    assert_eq!(empty_scan.0.document_count, 0);
    assert_eq!(empty_scan.0.payload_bytes, 0);
    assert!(empty_scan.1.is_empty());
    drop(empty);
    // The retained reader still owns the preceding live generation.
    assert_eq!(collect(&current), actual);
    drop(current);
    assert_eq!(
        collect(&SearchOutOfCoreReader::open(&path).unwrap())
            .0
            .document_count,
        0
    );
    drop(pinned);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn projection_scan_preflights_budgets_and_corruption_before_callback() {
    use std::io::{Seek, SeekFrom, Write};
    let path = super::super::tests::test_dir("projection-scan-refusal");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    writer
        .push(row("a", "complete body").into_document())
        .unwrap();
    writer
        .push(row("b", "another complete body").into_document())
        .unwrap();
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let report = collect(&reader).0;
    let cancellation = hawdb_core::RuntimeCancellationToken::new();
    cancellation.cancel();
    let cancelled = RuntimeTaskContext::without_deadline(cancellation);
    let tiny_memory = RuntimeTaskContext::default()
        .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(1, 16384));
    for task in [&cancelled, &tiny_memory] {
        let mut calls = 0;
        assert!(reader
            .visit_projection_documents(budget(), task, &mut |_| {
                calls += 1;
                Ok(())
            })
            .is_err());
        assert_eq!(calls, 0);
    }
    for limited in [
        SearchProjectionScanBudget {
            max_rows: 1,
            ..budget()
        },
        SearchProjectionScanBudget {
            max_payload_bytes: report.payload_bytes - 1,
            ..budget()
        },
        SearchProjectionScanBudget {
            max_encoded_record_bytes: 16,
            ..budget()
        },
    ] {
        let mut calls = 0;
        assert!(reader
            .visit_projection_documents(limited, &RuntimeTaskContext::default(), &mut |_| {
                calls += 1;
                Ok(())
            })
            .is_err());
        assert_eq!(calls, 0);
    }
    let range = reader.segments[0].descriptor.segments[0]
        .payload_range
        .unwrap();
    let mut file = fs::OpenOptions::new()
        .write(true)
        .open(path.join(&reader.manifest.segments[0].payload_file))
        .unwrap();
    file.seek(SeekFrom::Start(range.offset)).unwrap();
    file.write_all(&[0]).unwrap();
    file.sync_all().unwrap();
    let mut calls = 0;
    assert!(reader
        .visit_projection_documents(budget(), &RuntimeTaskContext::default(), &mut |_| {
            calls += 1;
            Ok(())
        })
        .is_err());
    assert_eq!(calls, 0);
    drop(file);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn projection_scan_huge_record_cap_grows_only_for_actual_records() {
    let path = super::super::tests::test_dir("projection-scan-incremental-scratch");
    let document = row("a", "small body").into_document();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    writer.push(document.clone()).unwrap();
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let admitted = RuntimeTaskContext::default().with_memory_reservation(
        hawdb_core::RuntimeMemoryReservation::new(8 * 1024 * 1024, 8 * 1024 * 1024),
    );
    for task in [&RuntimeTaskContext::default(), &admitted] {
        let mut calls = 0;
        reader
            .visit_projection_documents(
                SearchProjectionScanBudget {
                    max_encoded_record_bytes: usize::MAX,
                    ..budget()
                },
                task,
                &mut |actual| {
                    assert_eq!(actual, &document);
                    calls += 1;
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(calls, 1);
    }
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn projection_scan_exact_limits_span_multiple_descriptor_segments() {
    let path = super::super::tests::test_dir("projection-scan-descriptor-boundaries");
    let expected = (0..4)
        .map(|index| row(&format!("{index}"), &"body".repeat(80)).into_document())
        .collect::<Vec<_>>();
    let options = SearchOutOfCoreGenerationBuildOptions {
        max_record_bytes: std::num::NonZeroU64::new(1024).unwrap(),
        max_segment_uncompressed_bytes: std::num::NonZeroU64::new(1024).unwrap(),
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, options).unwrap();
    for document in &expected {
        writer.push(document.clone()).unwrap();
    }
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    assert_eq!(reader.segments.len(), 1);
    assert!(reader.segments[0].descriptor.segments.len() > 1);
    let exact = SearchProjectionScanBudget {
        max_rows: expected.len(),
        max_payload_bytes: expected
            .iter()
            .map(|document| payload_bytes(document).unwrap())
            .sum(),
        max_encoded_record_bytes: expected
            .iter()
            .map(|document| crate::encode_search_document_line(document).len())
            .max()
            .unwrap(),
    };
    let mut actual = Vec::new();
    let report = reader
        .visit_projection_documents(exact, &RuntimeTaskContext::default(), &mut |document| {
            actual.push(document.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(report.document_count, exact.max_rows);
    assert_eq!(report.payload_bytes, exact.max_payload_bytes);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn projection_scan_cancellation_deadline_error_and_unwind_refuse_completion() {
    let path = super::super::tests::test_dir("projection-scan-terminal-failures");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    writer.push(row("a", "body").into_document()).unwrap();
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let cancellation = hawdb_core::RuntimeCancellationToken::new();
    let task = RuntimeTaskContext::without_deadline(cancellation.clone());
    let mut calls = 0;
    assert!(reader
        .visit_projection_documents(budget(), &task, &mut |_| {
            calls += 1;
            cancellation.cancel();
            Ok(())
        })
        .is_err());
    assert_eq!(calls, 1);
    let task = RuntimeTaskContext::new(
        hawdb_core::RuntimeCancellationToken::new(),
        Some(hawdb_core::time::Instant::now() + std::time::Duration::from_secs(1)),
    );
    calls = 0;
    assert!(reader
        .visit_projection_documents(budget(), &task, &mut |_| {
            calls += 1;
            std::thread::sleep(std::time::Duration::from_millis(1100));
            Ok(())
        })
        .is_err());
    assert_eq!(calls, 1);
    let error = reader
        .visit_projection_documents(budget(), &RuntimeTaskContext::default(), &mut |_| {
            Err(HawDBError::Execution("visitor refused".into()))
        })
        .unwrap_err();
    assert!(error.to_string().contains("visitor refused"));
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        reader.visit_projection_documents(budget(), &RuntimeTaskContext::default(), &mut |_| {
            panic!("visitor unwound")
        })
    }));
    assert!(unwind.is_err());
    assert_eq!(collect(&reader).0.document_count, 1);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn projection_scan_missing_artifact_refuses_reopen_and_preserves_existing_pin() {
    let path = super::super::tests::test_dir("projection-scan-missing-artifact");
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, Default::default()).unwrap();
    writer.push(row("a", "body").into_document()).unwrap();
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let before = collect(&reader);
    fs::remove_file(path.join(&reader.manifest.segments[0].payload_file)).unwrap();
    assert!(SearchOutOfCoreReader::open(&path).is_err());
    // Existing open file handles retain the admitted immutable payload on Unix.
    assert_eq!(collect(&reader), before);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[cfg(feature = "full-text-search")]
fn dense_row(id: &str, dim: usize, seed: usize) -> SearchProjectionRow {
    let embedding: Vec<f32> = (0..dim)
        .map(|i| ((seed * 31 + i * 17) % 1000) as f32 / 1000.0)
        .collect();
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: id.into(),
        title: format!("title {id}"),
        body: format!("document body for {id} with searchable tokens alpha beta gamma"),
        embedding: Some(embedding),
        source_id: None,
        metadata: BTreeMap::from([("space_id".into(), "team".into())]),
    }
}

#[test]
#[cfg(feature = "full-text-search")]
fn projection_scan_multi_segment_overwrites_tombstones_and_deduplicated_vectors() {
    let path = super::super::tests::test_dir("projection-scan-multi-seg-dedup");
    let options = SearchOutOfCoreGenerationBuildOptions::default();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, options.clone())
        .unwrap()
        .with_storage_format(SearchOutOfCoreStorageFormat::CompactDeduplicated);
    let mut expected = BTreeMap::new();
    for i in 0..48usize {
        let r = dense_row(&format!("doc-{i:04}"), 32, i);
        expected.insert(format!("memory:doc-{i:04}"), r.clone().into_document());
        writer.push(r.into_document()).unwrap();
    }
    writer.finish().unwrap();
    let base = SearchOutOfCoreReader::open(&path).unwrap();

    // Apply delta overwriting even IDs in range 0..24, deleting 1..=9 odd IDs,
    // and inserting new IDs overlapping the base range (`doc-0010b`..).
    let mut upserts = Vec::new();
    for i in (0..24usize).step_by(2) {
        let r = dense_row(&format!("doc-{i:04}"), 32, 1000 + i);
        expected.insert(format!("memory:doc-{i:04}"), r.clone().into_document());
        upserts.push(r);
    }
    for i in 0..12usize {
        let r = dense_row(&format!("doc-{i:04}b"), 32, 2000 + i);
        expected.insert(format!("memory:doc-{i:04}b"), r.clone().into_document());
        upserts.push(r);
    }
    let deletes: Vec<String> = (1..10usize)
        .step_by(2)
        .map(|i| {
            let id = format!("memory:doc-{i:04}");
            expected.remove(&id);
            id
        })
        .collect();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &base,
        crate::SearchProjectionDelta {
            upserts,
            deletes,
            ..Default::default()
        },
        options.clone(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(base);

    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    assert!(
        reader
            .segments
            .iter()
            .any(|s| s.vector_storage.is_deduplicated()),
        "expected CompactDeduplicated external vector storage"
    );
    assert!(
        reader.segments.len() >= 2,
        "expected multi-segment reader, got {}",
        reader.segments.len()
    );
    let scan_budget = SearchProjectionScanBudget {
        max_rows: expected.len(),
        max_payload_bytes: expected
            .values()
            .map(|document| payload_bytes(document).unwrap())
            .sum(),
        max_encoded_record_bytes: 16 * 1024,
    };
    let mut actual = BTreeMap::new();
    let report = reader
        .visit_projection_documents(
            scan_budget,
            &RuntimeTaskContext::default(),
            &mut |document| {
                assert!(actual
                    .insert(document.id.clone(), document.clone())
                    .is_none());
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(report.document_count, scan_budget.max_rows);
    assert_eq!(report.payload_bytes, scan_budget.max_payload_bytes);
    assert_eq!(actual, expected);
    // One byte under exact payload budget must fail before any callback.
    let mut calls = 0;
    assert!(reader
        .visit_projection_documents(
            SearchProjectionScanBudget {
                max_payload_bytes: scan_budget.max_payload_bytes - 1,
                ..scan_budget
            },
            &RuntimeTaskContext::default(),
            &mut |_| {
                calls += 1;
                Ok(())
            },
        )
        .is_err());
    assert_eq!(calls, 0);

    // Also verify delta overlay superseding an external-vector live document.
    let mut overlay = SearchOutOfCoreDeltaOverlay::default();
    let override_row = dense_row("doc-0002", 32, 9999);
    let override_doc = override_row.clone().into_document();
    expected.insert(override_doc.id.clone(), override_doc);
    overlay
        .validate_and_apply(
            crate::SearchProjectionDelta {
                upserts: vec![override_row],
                ..Default::default()
            },
            &reader,
            &options,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    let overlay_budget = SearchProjectionScanBudget {
        max_rows: expected.len(),
        max_payload_bytes: expected
            .values()
            .map(|document| payload_bytes(document).unwrap())
            .sum(),
        max_encoded_record_bytes: 16 * 1024,
    };
    let mut overlay_actual = BTreeMap::new();
    let overlay_report = reader
        .visit_projection_documents_with_overlay(
            Some(&overlay),
            overlay_budget,
            &RuntimeTaskContext::default(),
            &mut |document| {
                assert!(overlay_actual
                    .insert(document.id.clone(), document.clone())
                    .is_none());
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(overlay_report.document_count, overlay_budget.max_rows);
    assert_eq!(
        overlay_report.payload_bytes,
        overlay_budget.max_payload_bytes
    );
    assert_eq!(overlay_actual, expected);

    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[cfg(all(test, target_os = "linux", feature = "full-text-search"))]
fn proc_io_rchar_syscr() -> (u64, u64) {
    let text = fs::read_to_string("/proc/self/io").unwrap_or_default();
    let mut rchar = 0u64;
    let mut syscr = 0u64;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("rchar: ") {
            rchar = rest.trim().parse().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("syscr: ") {
            syscr = rest.trim().parse().unwrap_or(0);
        }
    }
    (rchar, syscr)
}

#[test]
#[cfg(all(target_os = "linux", feature = "full-text-search"))]
#[ignore = "measurement fixture for #2607; run explicitly in release"]
fn measure_projection_scan_pass1_overhead() {
    use std::time::Instant;

    let path = super::super::tests::test_dir("projection-scan-bench-2607");
    let options = SearchOutOfCoreGenerationBuildOptions::default();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&path, options.clone())
        .unwrap()
        .with_storage_format(SearchOutOfCoreStorageFormat::CompactDeduplicated);
    for i in 0..2000usize {
        writer
            .push(dense_row(&format!("doc-{i:05}"), 128, i).into_document())
            .unwrap();
    }
    writer.finish().unwrap();
    let base = SearchOutOfCoreReader::open(&path).unwrap();
    let mut upserts = Vec::new();
    for i in (0..800usize).step_by(2) {
        upserts.push(dense_row(&format!("doc-{i:05}"), 128, 5000 + i));
    }
    let deletes: Vec<String> = (1..400usize)
        .step_by(2)
        .map(|i| format!("memory:doc-{i:05}"))
        .collect();
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &base,
        crate::SearchProjectionDelta {
            upserts,
            deletes,
            ..Default::default()
        },
        options.clone(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(base);

    let reader = SearchOutOfCoreReader::open(&path).unwrap();
    let scan_budget = SearchProjectionScanBudget {
        max_rows: 10_000,
        max_payload_bytes: 64 * 1024 * 1024,
        max_encoded_record_bytes: 64 * 1024,
    };
    let task = RuntimeTaskContext::default();
    let mut samples = Vec::new();
    let mut last_report = None;
    for _ in 0..3 {
        let (r0, s0) = proc_io_rchar_syscr();
        let t0 = Instant::now();
        let mut count = 0usize;
        let report = reader
            .visit_projection_documents(scan_budget, &task, &mut |_| {
                count += 1;
                Ok(())
            })
            .unwrap();
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let (r1, s1) = proc_io_rchar_syscr();
        assert_eq!(count, report.document_count);
        samples.push((ms, r1 - r0, s1 - s0));
        last_report = Some(report);
    }
    let report = last_report.unwrap();
    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    let med = samples[1];
    eprintln!(
        "[#2607] segments={} docs={} payload_bytes={} median_ms={:.2} rchar={} syscr={}",
        reader.segments.len(),
        report.document_count,
        report.payload_bytes,
        med.0,
        med.1,
        med.2,
    );
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}
