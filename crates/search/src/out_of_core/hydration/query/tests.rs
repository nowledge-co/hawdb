// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::RuntimeTaskContext;
use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
use std::io::Cursor;

fn document(id: String, content: String) -> SearchDocument {
    SearchDocument {
        id,
        title: "graph".into(),
        content,
        embedding: Some(vec![1.0, 2.0]),
        metadata: BTreeMap::from([("kind".into(), "Memory".into())]),
    }
}
fn descriptor(documents: &[SearchDocument]) -> SearchSegmentDescriptorEntry {
    SearchSegmentDescriptorEntry::from_documents(
        0,
        &documents.iter().collect::<Vec<_>>(),
        &BTreeSet::new(),
    )
}

#[test]
fn query_hydration_streams_and_removed_documents_keep_their_funding() {
    let documents = (0..1024)
        .map(|i| document(format!("doc:{i:04}"), "x".repeat(2048)))
        .collect::<Vec<_>>();
    let segment = descriptor(&documents);
    let mut text = String::from("HAWDB_SEARCH_SEGMENT_V1\n");
    for document in &documents {
        text.push_str(&crate::encode_search_document_line(document));
    }
    assert!(text.len() > 4 << 20);
    let encoded = crate::encode_search_snapshot_text(&text).unwrap();
    let ids = BTreeSet::from([documents[0].id.clone(), documents[1023].id.clone()]);
    for (bytes, succeeds) in [(64 << 10, false), (1 << 20, false), (3 << 20, true)] {
        let grant = NonZeroUsize::new(bytes).unwrap();
        let ledger = QueryMemoryLedger::new(grant);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "hydration query", grant);
        let task = RuntimeTaskContext::default();
        let query = QueryContext {
            memory: &account,
            task: &task,
            execution: None,
            io_scope: None,
        };
        let result = read_validated_with_account(
            Cursor::new(&encoded),
            encoded.len() as u64,
            checksum_bytes(&encoded),
            text.len() as u64,
            Some(DecodeAdmission {
                memory: &account,
                task: &task,
                max_header_bytes: 4096,
            }),
            |text| {
                select_records(
                    text,
                    Bounds::of(&segment),
                    &ids,
                    HydrationBudget {
                        limit: 16384,
                        used: 7,
                    },
                    16384,
                    query,
                    true,
                )
            },
        );
        if succeeds {
            let Selection {
                documents: selected,
                _memory,
                ..
            } = result.unwrap();
            assert_eq!(selected.len(), 2);
            let mut values = Documents {
                values: BTreeMap::new(),
                _memory: account.reserve(0).unwrap(),
            };
            for row in selected {
                values._memory.grow(MAP_ENTRY_BYTES + row.id.len()).unwrap();
                values.values.insert(row.id.clone(), row);
            }
            drop(_memory);
            let mut loaded = Loaded {
                storage: Storage::Query(values),
            };
            let row = loaded.remove(&documents[0].id).unwrap();
            assert_eq!(row.document, documents[0]);
            drop(loaded);
            assert_eq!(
                ledger.snapshot().used_bytes,
                row._memory.as_ref().unwrap().bytes()
            );
            drop(row);
        } else {
            assert!(matches!(result, Err(HawDBError::ResourceBudgetExceeded(_))));
        }
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}

#[test]
fn query_hydration_preserves_wire_grammar_budgets_and_unselected_integrity() {
    let documents = [
        document("a".into(), "内容".into()),
        document("b".into(), "tail".into()),
    ];
    let segment = descriptor(&documents);
    let ids = BTreeSet::from(["a".into()]);
    let grant = NonZeroUsize::new(4 << 20).unwrap();
    let ledger = QueryMemoryLedger::new(grant);
    let account = ledger.account(QueryMemoryClass::ExternalRead, "hydration grammar", grant);
    let task = RuntimeTaskContext::default();
    let query = QueryContext {
        memory: &account,
        task: &task,
        execution: None,
        io_scope: None,
    };
    let first = crate::encode_search_document_line(&documents[0]);
    let second = crate::encode_search_document_line(&documents[1]);
    let second = second.strip_suffix('\n').unwrap();
    let variants = [
        second.to_owned(),
        format!("{second}\n"),
        format!("{second}\r\n"),
        format!("{second}\r\r\n"),
        "doc\t62\t\t\tNaN\t6b=76;6b=77".into(),
        "doc\t62\t\t\tbad\t".into(),
        "doc\t62\t\tff\t\t".into(),
        "doc\t62\t\t0\t\t".into(),
        "doc\t62\t\tGG\t\t".into(),
        "doc\t61\t\t\t\t".into(),
        "doc\t7a\t\t\t\t".into(),
        "doc\t62\t\t\t\tbroken".into(),
    ];
    for tail in variants {
        let text = format!("HAWDB_SEARCH_SEGMENT_V1\n{first}{tail}");
        for budget in [
            HydrationBudget {
                limit: 16384,
                used: 0,
            },
            HydrationBudget { limit: 1, used: 0 },
        ] {
            let expected = select_documents(
                &mut Cursor::new(&text),
                Bounds::of(&segment),
                Wanted {
                    ids: &ids,
                    embeddings: true,
                },
                budget,
            );
            let actual = select_records(
                &mut Cursor::new(&text),
                Bounds::of(&segment),
                &ids,
                budget,
                16384,
                query,
                true,
            );
            assert_eq!(actual.is_ok(), expected.is_ok(), "{tail:?}");
            if let (Ok(actual), Ok(expected)) = (actual, expected) {
                let rows = actual
                    .documents
                    .iter()
                    .map(|row| crate::encode_search_document_line(row))
                    .collect::<Vec<_>>();
                let expected = expected
                    .documents
                    .iter()
                    .map(crate::encode_search_document_line)
                    .collect::<Vec<_>>();
                assert_eq!(rows, expected);
            }
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }
    let text = format!("HAWDB_SEARCH_SEGMENT_V1\n{first}{second}\n");
    let encoded = crate::encode_search_snapshot_text(&text).unwrap();
    let result = read_validated_with_account(
        Cursor::new(&encoded),
        encoded.len() as u64,
        checksum_bytes(&encoded) ^ 1,
        text.len() as u64,
        Some(DecodeAdmission {
            memory: &account,
            task: &task,
            max_header_bytes: 4096,
        }),
        |text| {
            select_records(
                text,
                Bounds::of(&segment),
                &ids,
                HydrationBudget {
                    limit: 16384,
                    used: 0,
                },
                16384,
                query,
                true,
            )
        },
    );
    assert!(matches!(
        result,
        Err(HawDBError::SearchProjectionIntegrity { .. })
    ));
    assert_eq!(ledger.snapshot().used_bytes, 0);
    let blocker = account.reserve(grant.get() - 1).unwrap();
    assert!(matches!(
        decode_record(first.trim_end(), query, true),
        Err(HawDBError::ResourceBudgetExceeded(_))
    ));
    assert_eq!(ledger.snapshot().used_bytes, blocker.bytes());
    drop(blocker);
    task.cancellation().cancel();
    assert!(select_records(
        &mut Cursor::new(""),
        Bounds::of(&segment),
        &ids,
        HydrationBudget {
            limit: 16384,
            used: 0
        },
        16384,
        query,
        true
    )
    .is_err());
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

/// A decoder whose context is admitted but whose frame window is not fails
/// mid-stream, inside `begin_frame`. Hydration of a streamed block, a
/// whole-segment read and deep verification all return that typed memory
/// refusal, not a storage fault (#1917 review).
#[test]
fn a_refused_frame_window_after_an_admitted_decoder_stays_typed() {
    use crate::out_of_core::content_blocks::MAX_BUFFERED_BLOCK_BYTES;
    let root =
        crate::test_temp_dir().join(format!("hawdb-frame-window-refusal-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let mut documents = (0..3)
        .map(|number| document(format!("doc:{number}"), "small words ".repeat(40)))
        .collect::<Vec<_>>();
    // Long words keep the large record within the lexical token limit.
    let mut content = String::new();
    while content.len() <= MAX_BUFFERED_BLOCK_BYTES as usize {
        content.push_str(&format!("{}{} ", "w".repeat(60), content.len() % 977));
    }
    documents[1].content = content;
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for document in &documents {
        writer.push(document.clone()).unwrap();
    }
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let route = reader.segment_for_document("doc:1").unwrap().unwrap();
    let artifact = &reader.segments[route.artifact_index];
    let range = route.segment.payload_range.unwrap();
    // The refusal is the frame window (over 1 MiB), not the decoder context
    // (256 KiB), which was admitted.
    let window_refused = |result: Result<()>| match result {
        Err(HawDBError::ResourceBudgetExceeded(ref error))
            if error.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
                && error.requested > MAX_BUFFERED_BLOCK_BYTES => {}
        other => panic!("{other:?}"),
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
    let grant = NonZeroUsize::new(768 << 10).unwrap();
    let permit = governor
        .try_admit(
            hawdb_qos::RuntimeWorkRequest::background_maintenance(1 << 20).with_io_wave_slots(1),
        )
        .unwrap();
    let task = permit.bind_task_context(Default::default());

    // Hydration streams the large block.
    let ledger = QueryMemoryLedger::new(grant);
    let account = ledger.account(QueryMemoryClass::ExternalRead, "hydration query", grant);
    let scope = crate::build_memory::read::QueryIoScope::acquire(&task).unwrap();
    let query = QueryContext {
        memory: &account,
        task: &task,
        execution: Some(&permit),
        io_scope: Some(&scope),
    };
    window_refused(
        read_selected(
            &reader,
            artifact,
            route.segment,
            &BTreeSet::from(["doc:1".to_string()]),
            0,
            &mut SearchOutOfCoreMetrics::default(),
            Scan {
                query,
                embeddings: false,
            },
        )
        .map(drop),
    );

    // A whole-segment read admits the first block's frame, then is refused
    // the large one.
    let mut segment = vec![0; range.length as usize];
    read_search_range(&artifact.payload, range.offset, &mut segment).unwrap();
    window_refused(read_validated_with_account(
        Cursor::new(&segment),
        range.length,
        range.checksum,
        reader.config.max_uncompressed_segment_bytes.get(),
        Some(DecodeAdmission {
            memory: &account,
            task: &task,
            max_header_bytes: 4096,
        }),
        |_| Ok(()),
    ));
    drop((scope, account));
    assert_eq!(ledger.snapshot().used_bytes, 0);
    drop((task, permit));

    // Deep verification holds a buffered-block decoder and the streaming
    // decoder's context, but not the large block's window.
    let permit = governor
        .try_admit(hawdb_qos::RuntimeWorkRequest::background_maintenance(
            1 << 20,
        ))
        .unwrap();
    let task = permit.bind_task_context(Default::default());
    window_refused(reader.verify_content_segments(&task).map(drop));
    drop((task, permit, reader));
    fs::remove_dir_all(root).unwrap();
}

/// Admission limits are refusals, not evidence of damage: they keep the
/// original (non-integrity) error type, so a host never rebuilds because of
/// them. A checksum mismatch stays the typed integrity error.
#[test]
fn envelope_admission_limits_are_not_projection_integrity() {
    let documents = (0..4)
        .map(|i| document(format!("doc:{i:04}"), "x".repeat(64)))
        .collect::<Vec<_>>();
    let mut text = String::from("HAWDB_SEARCH_SEGMENT_V1\n");
    for document in &documents {
        text.push_str(&crate::encode_search_document_line(document));
    }
    let segment = descriptor(&documents);
    let encoded = crate::encode_search_snapshot_text(&text).unwrap();
    let ids = BTreeSet::from([documents[0].id.clone()]);
    let grant = NonZeroUsize::new(16 << 20).unwrap();
    let ledger = QueryMemoryLedger::new(grant);
    let account = ledger.account(QueryMemoryClass::ExternalRead, "hydration query", grant);
    let task = RuntimeTaskContext::default();
    let query = QueryContext {
        memory: &account,
        task: &task,
        execution: None,
        io_scope: None,
    };
    let run = |max_uncompressed: u64, max_header: usize, checksum: u64| {
        read_validated_with_account(
            Cursor::new(&encoded),
            encoded.len() as u64,
            checksum,
            max_uncompressed,
            Some(DecodeAdmission {
                memory: &account,
                task: &task,
                max_header_bytes: max_header,
            }),
            |text| {
                select_records(
                    text,
                    Bounds::of(&segment),
                    &ids,
                    HydrationBudget {
                        limit: 16384,
                        used: 0,
                    },
                    16384,
                    query,
                    true,
                )
            },
        )
        .map(drop)
    };
    let good = checksum_bytes(&encoded);
    run(text.len() as u64, 4096, good).unwrap();
    for (label, error) in [
        ("uncompressed limit", run(1, 4096, good).unwrap_err()),
        ("header limit", run(text.len() as u64, 1, good).unwrap_err()),
    ] {
        assert_eq!(error.code(), "storage", "{label}: {error:?}");
        assert!(!error.is_retryable(), "{label}: {error:?}");
    }
    let damage = run(text.len() as u64, 4096, good ^ 1).unwrap_err();
    assert_eq!(damage.code(), "search_projection_integrity", "{damage:?}");
}
