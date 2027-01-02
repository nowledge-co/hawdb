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
use crate::build_memory::read::tests::governor;
use crate::build_memory::BuildMemory;
use crate::test_allocation as allocation;
use crate::{SearchSegmentDescriptorEntry, SearchSegmentFieldSummary};
use hawdb_core::RuntimeTaskContext;
use hawdb_qos::RuntimeWorkRequest;
use std::collections::{BTreeMap, BTreeSet};

fn encoded(fields: usize, values: usize) -> String {
    let descriptor = SearchSegmentDescriptor {
        target_documents: 256,
        document_count: 1,
        segments: vec![SearchSegmentDescriptorEntry {
            segment_id: 0,
            first_document_id: "a".into(),
            last_document_id: "z".into(),
            document_count: 1,
            payload_range: None,
            has_typed_synopsis: false,
            typed_synopsis: BTreeMap::new(),
            metadata: (0..fields)
                .map(|field| {
                    (
                        format!("field-{field}"),
                        SearchSegmentFieldSummary {
                            present_count: 1,
                            values: (0..values)
                                .map(|value| format!("value-{value}"))
                                .collect::<BTreeSet<_>>(),
                            ..Default::default()
                        },
                    )
                })
                .collect::<BTreeMap<_, _>>(),
        }],
    };
    let mut bytes = Vec::new();
    crate::document_encoding::DescriptorEncoding::new(&descriptor, u64::MAX)
        .unwrap()
        .write_to(&mut bytes)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn warm(memory: &BuildMemory) {
    for account in [&memory.input, &memory.spool, &memory.retained] {
        drop(account.reserve(1).unwrap());
    }
}

#[test]
fn descriptor_memory_survives_producer_without_holding_execution() {
    let _serial = allocation::serial();
    assert_eq!(allocation::live(), 0);
    let text = encoded(4, 512);
    let governor = governor();
    let request = RuntimeWorkRequest::background_maintenance(16 << 20).with_io_wave_slots(1);
    let permit = governor.try_admit(request).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let memory = BuildMemory::new(&task).unwrap();
    assert!(memory.host_admission.is_none());
    warm(&memory);
    let (descriptor, peak) = allocation::measure(|| {
        DecodedDescriptor::decode(
            &text,
            Some(&ReadAdmission {
                memory: &memory,
                task: &task,
                permit: crate::build_memory::read::ReadPermit::Governed(&permit),
            }),
        )
        .unwrap()
    });
    assert_eq!(descriptor.segments[0].metadata.len(), 4);
    assert!(peak <= memory.ledger.snapshot().peak_bytes);
    assert!(allocation::live() > 0);
    drop(memory);
    drop(task);
    drop(permit);
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.active_cpu_slots, 0);
    assert_eq!(snapshot.active_background_tasks, 0);
    assert_eq!(snapshot.active_background_io_slots, 0);
    assert!(snapshot.admitted_memory_bytes >= allocation::live() as u64);
    drop(governor.try_admit(request).unwrap());
    drop(descriptor);
    assert_eq!(allocation::live(), 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn descriptor_refuses_map_expansion_before_owned_metadata_allocation() {
    let _serial = allocation::serial();
    assert_eq!(allocation::live(), 0);
    let text = encoded(8192, 1);
    assert!(text.len() < 2 << 20);
    let (legacy, peak) =
        allocation::measure(|| crate::decode_search_segment_descriptor_text(&text).unwrap());
    assert!(
        peak > 2 << 20,
        "fixture must exceed the native working budget: {peak}"
    );
    drop(legacy);
    assert_eq!(allocation::live(), 0);
    let governor = governor();
    let request = RuntimeWorkRequest::background_maintenance(2 << 20).with_io_wave_slots(1);
    let permit = governor.try_admit(request).unwrap();
    let task = permit.bind_task_context(Default::default());
    let memory = BuildMemory::new(&task).unwrap();
    warm(&memory);
    // A refusal first locks the reclaimer list. On macOS the mutex allocates
    // its backing storage lazily and keeps it for the ledger's lifetime.
    assert!(matches!(
        memory.retained.reserve((2 << 20) + 1),
        Err(HawDBError::ResourceBudgetExceeded(_))
    ));
    let baseline = memory.ledger.snapshot().used_bytes;
    let host = governor.snapshot().admitted_memory_bytes;
    let (_, peak) = allocation::measure(|| {
        let result = DecodedDescriptor::decode(
            &text,
            Some(&ReadAdmission {
                memory: &memory,
                task: &task,
                permit: crate::build_memory::read::ReadPermit::Governed(&permit),
            }),
        );
        assert!(
            matches!(result, Err(HawDBError::ResourceBudgetExceeded(ref cause))
            if cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
                && cause.budget == (2 << 20)
                && cause.requested > cause.budget.saturating_sub(cause.used))
        );
    });
    assert!(
        peak < 16 << 10,
        "denial must precede map/set allocation: {peak}"
    );
    assert_eq!(allocation::live(), 0);
    assert_eq!(memory.ledger.snapshot().used_bytes, baseline);
    assert_eq!(governor.snapshot().admitted_memory_bytes, host);
    drop(memory);
    drop(task);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn cancelled_descriptor_preflight_keeps_both_ledgers_unchanged() {
    let _serial = allocation::serial();
    let text = encoded(2, 2);
    let governor = governor();
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(2 << 20))
        .unwrap();
    let task = permit.bind_task_context(Default::default());
    let memory = BuildMemory::new(&task).unwrap();
    warm(&memory);
    task.cancellation().cancel();
    let baseline = memory.ledger.snapshot().used_bytes;
    let host = governor.snapshot().admitted_memory_bytes;
    let result = DecodedDescriptor::decode(
        &text,
        Some(&ReadAdmission {
            memory: &memory,
            task: &task,
            permit: crate::build_memory::read::ReadPermit::Governed(&permit),
        }),
    );
    assert!(result.unwrap_err().to_string().contains("cancel"));
    assert_eq!(memory.ledger.snapshot().used_bytes, baseline);
    assert_eq!(governor.snapshot().admitted_memory_bytes, host);
}

/// A descriptor as written before #1746: every document body is a distinct
/// value of the `content` field, beside a short per-document `title`.
fn body_descriptor(documents: usize, body_bytes: usize) -> String {
    let body = |document: usize| {
        let mut body = format!("body {document:05} ");
        body.extend(std::iter::repeat_n('x', body_bytes - body.len()));
        body
    };
    let descriptor = SearchSegmentDescriptor {
        target_documents: 128,
        document_count: documents,
        segments: vec![SearchSegmentDescriptorEntry {
            segment_id: 0,
            first_document_id: "a".into(),
            last_document_id: "z".into(),
            document_count: documents,
            payload_range: None,
            has_typed_synopsis: false,
            typed_synopsis: BTreeMap::new(),
            metadata: BTreeMap::from([
                (
                    "content".to_string(),
                    SearchSegmentFieldSummary {
                        present_count: documents,
                        values: (0..documents).map(body).collect(),
                        ..Default::default()
                    },
                ),
                (
                    "title".to_string(),
                    SearchSegmentFieldSummary {
                        present_count: documents,
                        values: (0..documents)
                            .map(|index| format!("title {index}"))
                            .collect(),
                        ..Default::default()
                    },
                ),
            ]),
        }],
    };
    let mut bytes = Vec::new();
    crate::document_encoding::DescriptorEncoding::new(&descriptor, u64::MAX)
        .unwrap()
        .write_to(&mut bytes)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

/// Live bytes and admitted reader memory retained by one bounded decode.
fn retained_by_decode(text: &str) -> (usize, usize, DecodedDescriptor) {
    let governor = governor();
    let request = RuntimeWorkRequest::background_maintenance(16 << 20).with_io_wave_slots(1);
    let permit = governor.try_admit(request).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let memory = BuildMemory::new(&task).unwrap();
    warm(&memory);
    let (descriptor, live) = allocation::measure(|| {
        let before = allocation::live();
        let descriptor = DecodedDescriptor::decode(
            text,
            Some(&ReadAdmission {
                memory: &memory,
                task: &task,
                permit: crate::build_memory::read::ReadPermit::Governed(&permit),
            }),
        )
        .unwrap();
        (descriptor, allocation::live() - before)
    })
    .0;
    let admitted = memory.ledger.snapshot().used_bytes;
    (live, admitted, descriptor)
}

#[test]
fn legacy_descriptor_bodies_are_not_retained_by_the_reader() {
    let _serial = allocation::serial();
    assert_eq!(allocation::live(), 0);
    let mut retained = Vec::new();
    for body_bytes in [512, 4096] {
        let text = body_descriptor(128, body_bytes);
        assert!(text.len() > 2 * 128 * body_bytes);
        // The unbounded decode still returns every body.
        let legacy = crate::decode_search_segment_descriptor_text(&text).unwrap();
        assert_eq!(legacy.segments[0].metadata["content"].values.len(), 128);
        assert!(!legacy.segments[0].metadata["content"].values_omitted);
        drop(legacy);

        let (live, admitted, descriptor) = retained_by_decode(&text);
        let content = &descriptor.segments[0].metadata["content"];
        assert!(content.values_omitted);
        assert!(content.values.is_empty());
        assert_eq!(content.present_count, 128);
        let title = &descriptor.segments[0].metadata["title"];
        assert!(!title.values_omitted);
        assert_eq!(title.values.len(), 128);
        // Neither the heap nor the admitted reader memory holds the bodies:
        // what remains is the 128 short titles and their set entries.
        assert!(
            live > 0 && live < 128 * 128,
            "body_bytes={body_bytes} live={live}"
        );
        assert!(
            admitted < 128 * (crate::build_memory::SET_ENTRY_BYTES + 64) + (16 << 10),
            "body_bytes={body_bytes} admitted={admitted}"
        );
        retained.push((live, admitted));
        drop(descriptor);
        assert_eq!(allocation::live(), 0);
    }
    // Retained memory does not grow with the body length. Admission differs
    // only by the decimal width of the descriptor checksum.
    assert_eq!(retained[0].0, retained[1].0);
    assert!(retained[0].1.abs_diff(retained[1].1) <= 32, "{retained:?}");
}

#[test]
fn bounded_decode_keeps_value_sets_at_the_exact_bounds() {
    let field = |values: BTreeSet<String>| {
        let descriptor = SearchSegmentDescriptor {
            target_documents: 128,
            document_count: 1,
            segments: vec![SearchSegmentDescriptorEntry {
                segment_id: 0,
                first_document_id: "a".into(),
                last_document_id: "z".into(),
                document_count: 1,
                payload_range: None,
                has_typed_synopsis: false,
                typed_synopsis: BTreeMap::new(),
                metadata: BTreeMap::from([(
                    "note".to_string(),
                    SearchSegmentFieldSummary {
                        present_count: 1,
                        values,
                        ..Default::default()
                    },
                )]),
            }],
        };
        let mut bytes = Vec::new();
        crate::document_encoding::DescriptorEncoding::new(&descriptor, u64::MAX)
            .unwrap()
            .write_to(&mut bytes)
            .unwrap();
        let text = String::from_utf8(bytes).unwrap();
        let decoded = DecodedDescriptor::decode(&text, None).unwrap();
        decoded.segments[0].metadata["note"].clone()
    };
    let max_value = crate::SEARCH_SEGMENT_VALUE_SUMMARY_MAX_VALUE_BYTES;
    let max_field = crate::SEARCH_SEGMENT_VALUE_SUMMARY_MAX_FIELD_BYTES;
    // One value at the value bound is kept, one byte more is omitted.
    let kept = field(BTreeSet::from(["a".repeat(max_value)]));
    assert!(!kept.values_omitted);
    assert_eq!(kept.values, BTreeSet::from(["a".repeat(max_value)]));
    let omitted = field(BTreeSet::from(["a".repeat(max_value + 1)]));
    assert!(omitted.values_omitted && omitted.values.is_empty());
    // Distinct values summing to the field bound are kept, one byte more is
    // omitted.
    let at_bound = (0..max_field / max_value)
        .map(|index| format!("{index:03}{}", "v".repeat(max_value - 3)))
        .collect::<BTreeSet<_>>();
    assert_eq!(at_bound.iter().map(String::len).sum::<usize>(), max_field);
    assert!(!field(at_bound.clone()).values_omitted);
    let mut over = at_bound;
    over.insert("x".into());
    let over = field(over);
    assert!(over.values_omitted && over.values.is_empty());
}

#[test]
fn streaming_descriptor_validation_succeeds_under_tight_budget_and_rejects_corruption() {
    let _serial = allocation::serial();
    assert_eq!(allocation::live(), 0);
    // 128 fields * 128 value set entries exceed 1 MiB under full metadata Plan::inspect,
    // while streaming validation without metadata stays well within a 1 MiB budget.
    let text = encoded(128, 128);
    let raw_bytes = text.as_bytes();
    let checksum = crate::checksum_bytes(raw_bytes);
    let dir = crate::test_temp_dir().join(format!(
        "hawdb-stream-desc-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("search_projection_segments.1.hawdb");
    std::fs::write(&path, raw_bytes).unwrap();

    let governor = governor();
    let request = RuntimeWorkRequest::background_maintenance(1 << 20).with_io_wave_slots(1);
    let permit = governor.try_admit(request).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let memory = BuildMemory::new(&task).unwrap();
    warm(&memory);
    let admission = ReadAdmission {
        memory: &memory,
        task: &task,
        permit: crate::build_memory::read::ReadPermit::Governed(&permit),
    };
    // Full metadata decode refuses under 1 MiB budget.
    assert!(DecodedDescriptor::decode(&text, Some(&admission)).is_err());

    let file = hawdb_storage::file_io::File::open(&path).unwrap();
    let (decoded, header_version) = DecodedDescriptor::decode_admitted_file_without_metadata(
        &file,
        raw_bytes.len() as u64,
        checksum,
        64 << 20,
        &admission,
    )
    .unwrap();
    assert_eq!(header_version, crate::DescriptorHeaderVersion::Legacy);
    assert_eq!(decoded.document_count, 1);
    assert_eq!(decoded.segments.len(), 1);
    assert!(decoded.segments[0].metadata.is_empty());
    drop(decoded);
    drop(file);

    // Checksum mismatch fails closed.
    let file = hawdb_storage::file_io::File::open(&path).unwrap();
    assert!(DecodedDescriptor::decode_admitted_file_without_metadata(
        &file,
        raw_bytes.len() as u64,
        checksum ^ 1,
        64 << 20,
        &admission,
    )
    .is_err());
    drop(file);

    // Corrupt body line fails closed.
    let corrupt_path = dir.join("search_projection_segments.2.hawdb");
    let mut bad = raw_bytes.to_vec();
    bad[0] ^= 0xff;
    std::fs::write(&corrupt_path, &bad).unwrap();
    let bad_crc = crate::checksum_bytes(&bad);
    let bad_file = hawdb_storage::file_io::File::open(&corrupt_path).unwrap();
    assert!(DecodedDescriptor::decode_admitted_file_without_metadata(
        &bad_file,
        bad.len() as u64,
        bad_crc,
        64 << 20,
        &admission,
    )
    .is_err());
    drop(bad_file);

    drop(memory);
    drop(task);
    drop(permit);
    assert_eq!(allocation::live(), 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn streaming_v5_charges_duplicate_tracking_only_for_the_current_segment() {
    use std::fmt::Write as _;
    let _serial = allocation::serial();
    let governor = governor();
    let request = RuntimeWorkRequest::background_maintenance(1 << 20).with_io_wave_slots(1);
    let permit = governor.try_admit(request).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let memory = BuildMemory::new(&task).unwrap();
    warm(&memory);
    let admission = ReadAdmission {
        memory: &memory,
        task: &task,
        permit: crate::build_memory::read::ReadPermit::Governed(&permit),
    };
    let path =
        crate::test_temp_dir().join(format!("v5-{}", hawdb_core::generate_uuidv7().unwrap()));
    let decode = |counts: &[usize]| {
        let mut body = format!(
            "HAWDB_SEARCH_SEGMENTS_V5\ntarget_documents\t1\ndocument_count\t{}\n",
            counts.len()
        );
        for (id, count) in counts.iter().enumerate() {
            let key = crate::encode_string(&id.to_string());
            writeln!(body, "segment\t{id}\t{key}\t{key}\t1\t0\t0\t0\t0").unwrap();
            for field in 0..*count {
                let name = crate::encode_string(&format!("field-{field}"));
                for kind in ["I", "T"] {
                    writeln!(body, "typed\t{name}\t{kind}\t1\t0\t0\t1\t1\t1").unwrap();
                }
            }
        }
        let checksum = crate::checksum_bytes(body.as_bytes());
        writeln!(body, "checksum\t{checksum}").unwrap();
        std::fs::write(&path, &body).unwrap();
        let file = hawdb_storage::file_io::File::open(&path).unwrap();
        DecodedDescriptor::decode_admitted_file_without_metadata(
            &file,
            body.len() as u64,
            crate::checksum_bytes(body.as_bytes()),
            64 << 20,
            &admission,
        )
    };
    let baseline = memory.ledger.snapshot().used_bytes;
    // A later empty segment must not hide an oversized earlier map.
    let result = decode(&[520, 0]);
    assert!(
        matches!(result, Err(HawDBError::ResourceBudgetExceeded(ref cause))
        if cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes)
    );
    assert_eq!(memory.ledger.snapshot().used_bytes, baseline);
    // Both kinds share a key and consecutive segments reuse scratch.
    let (decoded, header) = decode(&[300, 300, 300]).unwrap();
    assert_eq!(header, crate::DescriptorHeaderVersion::V5);
    assert_eq!(decoded.segments.len(), 3);
    drop(decoded);
    assert_eq!(memory.ledger.snapshot().used_bytes, baseline);
    std::fs::remove_file(path).unwrap();
}

/// One segment shape of [`shaped_descriptor`].
struct Shape {
    name: &'static str,
    segments: usize,
    rows: usize,
    fields: usize,
    /// Distinct values of each of the first `filled` fields; the rest are empty.
    values: usize,
    filled: usize,
    id_bytes: usize,
}

fn shaped_descriptor(shape: &Shape) -> String {
    let id = |row: usize| format!("{row:0width$}", width = shape.id_bytes);
    let descriptor = SearchSegmentDescriptor {
        target_documents: 128,
        document_count: shape.segments * shape.rows,
        segments: (0..shape.segments)
            .map(|segment| SearchSegmentDescriptorEntry {
                segment_id: segment as u64,
                first_document_id: id(segment * shape.rows),
                last_document_id: id(segment * shape.rows + shape.rows - 1),
                document_count: shape.rows,
                payload_range: None,
                has_typed_synopsis: false,
                typed_synopsis: BTreeMap::new(),
                metadata: (0..shape.fields)
                    .map(|field| {
                        let values = if field < shape.filled {
                            shape.values
                        } else {
                            0
                        };
                        (
                            format!("field-{field}"),
                            SearchSegmentFieldSummary {
                                present_count: values.min(shape.rows),
                                values: (0..values).map(|v| id(segment * values + v)).collect(),
                                ..Default::default()
                            },
                        )
                    })
                    .collect(),
            })
            .collect(),
    };
    let mut bytes = Vec::new();
    crate::document_encoding::DescriptorEncoding::new(&descriptor, u64::MAX)
        .unwrap()
        .write_to(&mut bytes)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

#[test]
fn descriptor_charge_covers_the_live_allocation_of_each_shape() {
    let _serial = allocation::serial();
    assert_eq!(allocation::live(), 0);
    let shape = |name, segments, rows, fields, values, filled, id_bytes| Shape {
        name,
        segments,
        rows,
        fields,
        values,
        filled,
        id_bytes,
    };
    let shapes = [
        shape("vector index", 32, 128, 24, 128, 1, 18),
        shape("many fields", 2, 1, 512, 1, 512, 8),
        shape("empty columns", 64, 128, 64, 0, 0, 18),
        shape("long string keys", 8, 32, 4, 32, 1, 250),
        shape("many distinct values", 4, 512, 4, 512, 4, 12),
        shape("one row per segment", 512, 1, 24, 1, 1, 18),
        shape("sparse after deletes", 128, 3, 24, 3, 1, 18),
        shape("one value per set", 128, 1, 24, 1, 24, 1),
        // Just past one leaf node, where occupancy per node is lowest.
        shape("split nodes", 64, 12, 12, 12, 12, 4),
    ];
    let governor = governor();
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(64 << 20).with_io_wave_slots(1))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let memory = BuildMemory::new(&task).unwrap();
    warm(&memory);
    for shape in shapes {
        let text = shaped_descriptor(&shape);
        let charged = Plan::inspect(
            &text,
            &ReadAdmission {
                memory: &memory,
                task: &task,
                permit: crate::build_memory::read::ReadPermit::Governed(&permit),
            },
        )
        .unwrap()
        .retained;
        let ((value, live), _) = allocation::measure(|| {
            let before = allocation::live();
            let value =
                crate::decode_search_segment_descriptor_with_context(&text, None, true).unwrap();
            let live = allocation::live() - before;
            (value, live)
        });
        drop(value);
        assert!(
            live <= charged,
            "{}: live={live} charged={charged}",
            shape.name
        );
    }
}
