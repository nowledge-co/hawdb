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

use super::super::*;
use super::*;
use std::io::Cursor;

mod budgets;
#[cfg(any(feature = "full-text-search", feature = "vector-search"))]
mod levels;

const UNLIMITED_HYDRATION: HydrationBudget = HydrationBudget {
    limit: u64::MAX,
    used: 0,
};

thread_local! {
    static INFLATED_BYTES: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

pub(super) fn record_inflated_bytes(bytes: u64) {
    INFLATED_BYTES.set(Some(bytes));
}

fn test_dir() -> PathBuf {
    let sequence = CANDIDATE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let root = crate::test_temp_dir().join(format!(
        "hawdb-streamed-hydration-{}-{sequence}",
        std::process::id()
    ));
    fs::create_dir(&root).unwrap();
    root
}

fn document(number: usize) -> SearchDocument {
    SearchDocument {
        id: format!("document:{number:04}"),
        title: "title".to_string(),
        content: " ".repeat(16 * 1024),
        embedding: Some(vec![1.0, 2.0]),
        metadata: BTreeMap::from([("key".to_string(), "value".to_string())]),
    }
}

#[test]
fn hydration_retains_one_decoded_document_instead_of_the_segment() {
    let root = test_dir();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for number in 0..16 {
        writer.push(document(number)).unwrap();
    }
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let expected = document(7);
    assert!(
        reader
            .segment_for_document(&expected.id)
            .unwrap()
            .unwrap()
            .segment
            .document_count
            > 1
    );
    let output = reader
        .hydrate_documents(std::slice::from_ref(&expected.id))
        .unwrap();
    assert_eq!(output.documents, vec![expected.clone()]);
    assert_eq!(
        output.metrics.hydrated_bytes,
        search_document_bytes(&expected)
    );
    assert_eq!(
        output.metrics.peak_segment_document_bytes,
        search_document_bytes(&expected)
    );
    assert_eq!(output.metrics.lexical_document_block_reads, 1);
    assert!(output.metrics.lexical_document_bytes_read > 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

pub(super) fn fixture(documents: &[SearchDocument]) -> (String, SearchSegmentDescriptorEntry) {
    let mut text = String::from("HAWDB_SEARCH_SEGMENT_V1\n");
    for document in documents {
        text.push_str(&crate::encode_search_document_line(document));
    }
    let descriptor = SearchSegmentDescriptorEntry::from_documents(
        0,
        &documents.iter().collect::<Vec<_>>(),
        &BTreeSet::new(),
    );
    (text, descriptor)
}

pub(super) fn envelope(payload: &[u8], declared_len: usize, checksum: u64) -> Vec<u8> {
    let mut bytes = format!(
        "{}\ncodec\tzstd\nuncompressed_checksum\t{checksum}\ncompressed_checksum\t{}\nuncompressed_len\t{declared_len}\ncompressed_len\t{}\n\n",
        crate::SEARCH_COMPRESSION_HEADER, checksum_bytes(payload), payload.len(),
    ).into_bytes();
    bytes.extend_from_slice(payload);
    bytes
}

pub(super) fn compressed(text: &[u8]) -> Vec<u8> {
    zstd::stream::encode_all(text, 1).unwrap()
}

struct FussyReader<'a> {
    bytes: &'a [u8],
    position: usize,
    chunk: usize,
    reads: usize,
    fail_at: Option<usize>,
}

impl Read for FussyReader<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        assert!(output.len() <= INPUT_BYTES, "unbounded range read");
        self.reads += 1;
        if self.reads.is_multiple_of(5) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        if self.fail_at == Some(self.position) {
            return Err(io::Error::other("injected hydration read failure"));
        }
        let count = output
            .len()
            .min(self.chunk)
            .min(self.bytes.len() - self.position)
            .min(self.fail_at.unwrap_or(usize::MAX) - self.position);
        output[..count].copy_from_slice(&self.bytes[self.position..self.position + count]);
        self.position += count;
        Ok(count)
    }
}

fn streamed(
    bytes: &[u8],
    segment: &SearchSegmentDescriptorEntry,
    ids: &BTreeSet<String>,
    max_bytes: u64,
    output_bytes: u64,
    chunk: usize,
) -> Result<Selection> {
    let mut reader = FussyReader {
        bytes,
        position: 0,
        chunk,
        reads: 0,
        fail_at: None,
    };
    let result = read_selected(
        &mut reader,
        bytes.len() as u64,
        checksum_bytes(bytes),
        segment,
        Wanted {
            ids,
            embeddings: true,
        },
        max_bytes,
        HydrationBudget {
            limit: output_bytes,
            used: 0,
        },
    );
    assert_eq!(
        reader.position,
        bytes.len(),
        "the whole range must be consumed exactly once"
    );
    result
}

#[test]
fn streamed_hydration_preserves_legacy_grammar_and_admission() {
    let sources = (0..4)
        .map(|number| {
            let mut source = document(number);
            source.content = "text\t\n\0\u{e9}\u{4e2d}\u{1f980}".repeat(32);
            source
        })
        .collect::<Vec<_>>();
    let (text, segment) = fixture(&sources);
    let ids = [sources[0].id.clone(), sources[3].id.clone()]
        .into_iter()
        .collect::<BTreeSet<_>>();
    for text in [
        text.clone(),
        text.replace('\n', "\r\n"),
        text.trim_end_matches('\n').to_string(),
        format!("\n{text}\nHAWDB_SEARCH_SEGMENT_V1\n"),
    ] {
        let bytes = encode_search_snapshot_text(&text).unwrap();
        let reference = decode_search_segment_documents_bounded(&bytes, text.len() as u64).unwrap();
        validate_search_segment_documents(&segment, &reference).unwrap();
        let expected = reference
            .into_iter()
            .filter(|doc| ids.contains(&doc.id))
            .collect::<Vec<_>>();
        let required = expected.iter().map(search_document_bytes).sum::<u64>();
        for chunk in [1, 3, 17, INPUT_BYTES] {
            let selected =
                streamed(&bytes, &segment, &ids, text.len() as u64, required, chunk).unwrap();
            assert_eq!(selected.documents, expected);
            assert_eq!(selected.bytes, required);
            assert!(selected.peak_document_bytes <= required + search_document_bytes(&sources[0]));
            assert!(streamed(
                &bytes,
                &segment,
                &ids,
                text.len() as u64,
                required - 1,
                chunk
            )
            .is_err());
            assert!(streamed(
                &bytes,
                &segment,
                &ids,
                text.len() as u64 - 1,
                required,
                chunk
            )
            .is_err());
        }
    }
}

#[test]
fn unrequested_tail_corruption_and_descriptor_damage_fail_closed() {
    let sources = (0..3).map(document).collect::<Vec<_>>();
    let (text, segment) = fixture(&sources);
    let ids = BTreeSet::from([sources[0].id.clone()]);
    let mut invalid_texts = vec![format!("{text}not a document\n").into_bytes()];
    let mut bad_utf8 = text.as_bytes().to_vec();
    bad_utf8.extend_from_slice(&[0xff, b'\n']);
    invalid_texts.push(bad_utf8);
    let mut reversed = sources.clone();
    reversed.swap(1, 2);
    invalid_texts.push(fixture(&reversed).0.into_bytes());
    let mut duplicate = sources.clone();
    duplicate[2] = sources[1].clone();
    invalid_texts.push(fixture(&duplicate).0.into_bytes());
    let mut bad_last = crate::encode_search_document_line(&sources[2]);
    bad_last = bad_last.replacen("doc\t", "doc\tgg", 1);
    invalid_texts.push(format!("{}{}", fixture(&sources[..2]).0, bad_last).into_bytes());
    for text in invalid_texts {
        let bytes = envelope(&compressed(&text), text.len(), checksum_bytes(&text));
        for requested in [&ids, &BTreeSet::new()] {
            assert!(streamed(&bytes, &segment, requested, u64::MAX, u64::MAX, 13).is_err());
        }
    }
    let bytes = encode_search_snapshot_text(&text).unwrap();
    for case in 0..4 {
        let mut wrong = segment.clone();
        match case {
            0 => wrong.document_count += 1,
            1 => wrong.document_count -= 1,
            2 => wrong.first_document_id.push('x'),
            _ => wrong.last_document_id.push('x'),
        }
        assert!(streamed(&bytes, &wrong, &ids, u64::MAX, u64::MAX, 7).is_err());
    }
}

#[test]
fn complete_integrity_covers_frames_lengths_and_every_fault_prefix() {
    let mut source = document(0);
    source.content = "small".to_string();
    let (text, segment) = fixture(&[source.clone()]);
    let ids = BTreeSet::from([source.id]);
    let payload = compressed(text.as_bytes());
    let bytes = envelope(&payload, text.len(), checksum_bytes(text.as_bytes()));
    for offset in 0..bytes.len() {
        let mut input = FussyReader {
            bytes: &bytes,
            position: 0,
            chunk: 5,
            reads: 0,
            fail_at: Some(offset),
        };
        let result = read_selected(
            &mut input,
            bytes.len() as u64,
            checksum_bytes(&bytes),
            &segment,
            Wanted {
                ids: &ids,
                embeddings: true,
            },
            u64::MAX,
            UNLIMITED_HYDRATION,
        );
        assert!(result.is_err(), "read failure at {offset}");
        assert!(read_selected(
            Cursor::new(&bytes[..offset]),
            bytes.len() as u64,
            checksum_bytes(&bytes),
            &segment,
            Wanted {
                ids: &ids,
                embeddings: true,
            },
            u64::MAX,
            UNLIMITED_HYDRATION
        )
        .is_err());
    }
    for declared in [0, 1, text.len() - 1, text.len() + 1] {
        let bytes = envelope(&payload, declared, checksum_bytes(text.as_bytes()));
        assert!(streamed(&bytes, &segment, &ids, u64::MAX, u64::MAX, 11).is_err());
    }
    let bad = envelope(&payload, text.len(), checksum_bytes(text.as_bytes()) ^ 1);
    assert!(streamed(&bad, &segment, &ids, u64::MAX, u64::MAX, 11).is_err());
    assert!(read_selected(
        Cursor::new(&bytes),
        bytes.len() as u64,
        checksum_bytes(&bytes) ^ 1,
        &segment,
        Wanted {
            ids: &ids,
            embeddings: true,
        },
        u64::MAX,
        UNLIMITED_HYDRATION
    )
    .is_err());
    let mut bad = bytes.clone();
    *bad.last_mut().unwrap() ^= 1;
    assert!(streamed(&bad, &segment, &ids, u64::MAX, u64::MAX, 11).is_err());

    let split = text.len() / 2;
    let mut frames = compressed(&text.as_bytes()[..split]);
    frames.extend_from_slice(&compressed(&text.as_bytes()[split..]));
    let bytes = envelope(&frames, text.len(), checksum_bytes(text.as_bytes()));
    assert!(streamed(&bytes, &segment, &ids, u64::MAX, u64::MAX, 7).is_ok());
    for tail in [vec![0xff], compressed(b"garbage")] {
        let mut damaged = frames.clone();
        damaged.extend_from_slice(&tail);
        let bytes = envelope(&damaged, text.len(), checksum_bytes(text.as_bytes()));
        assert!(streamed(&bytes, &segment, &ids, u64::MAX, u64::MAX, 7).is_err());
    }
}

#[test]
fn public_hydration_preserves_order_budgets_and_old_reader() {
    let root = test_dir();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for number in 0..8 {
        writer.push(document(number)).unwrap();
    }
    writer.finish().unwrap();
    let expected = vec![document(7), document(0), document(3)];
    let ids = expected
        .iter()
        .map(|doc| doc.id.clone())
        .collect::<Vec<_>>();
    let required = expected.iter().map(search_document_bytes).sum::<u64>();
    let config = SearchOutOfCoreConfig {
        max_hydrated_bytes: NonZeroU64::new(required).unwrap(),
        ..Default::default()
    };
    let reader = SearchOutOfCoreReader::open_with_config(&root, config.clone()).unwrap();
    let output = reader.hydrate_documents(&ids).unwrap();
    assert_eq!(output.documents, expected);
    assert_eq!(output.metrics.hydrated_bytes, required);
    assert_eq!(output.metrics.hydrated_documents, 3);
    // One verified index and one block per segment (#1917).
    assert_eq!(output.metrics.content_index_reads, 3);
    assert_eq!(output.metrics.content_blocks_read, 3);
    assert_eq!(
        output.metrics.segment_bytes_read,
        output.metrics.hydration_segment_bytes_read
    );
    // A repeated id is a caller mistake, not a storage fault (#1754).
    let duplicate = reader
        .hydrate_documents(&[ids[0].clone(), ids[0].clone()])
        .unwrap_err();
    assert!(
        matches!(duplicate, HawDBError::Semantic(_)),
        "{duplicate:?}"
    );
    // An id the projection does not contain is the caller's mistake when the
    // caller named it, alone or beside ids that exist (#1767).
    for request in [
        vec!["missing".to_string()],
        vec![ids[0].clone(), "missing".to_string()],
    ] {
        let missing = reader.hydrate_documents(&request).unwrap_err();
        assert!(matches!(missing, HawDBError::Semantic(_)), "{missing:?}");
    }
    // The same id reaching hit hydration came from the reader's own index,
    // so its absence is index damage and stays a storage error.
    let damaged = reader
        .load_documents(
            &BTreeSet::from(["missing".to_string()]),
            &mut SearchOutOfCoreMetrics::default(),
            true,
        )
        .unwrap_err();
    assert!(matches!(damaged, HawDBError::Storage(_)), "{damaged:?}");
    assert!(reader.hydrate_documents(&[]).unwrap().documents.is_empty());
    let short = SearchOutOfCoreReader::open_with_config(
        &root,
        SearchOutOfCoreConfig {
            max_hydrated_bytes: NonZeroU64::new(required - 1).unwrap(),
            ..config
        },
    )
    .unwrap();
    assert!(short.hydrate_documents(&ids).is_err());
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    writer.push(document(9)).unwrap();
    writer.finish().unwrap();
    assert_eq!(reader.hydrate_documents(&ids).unwrap().documents, expected);
    drop(reader);
    drop(short);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn understated_output_never_inflates_to_the_larger_reader_limit() {
    let mut source = document(0);
    source.content = " ".repeat(2 * 1024 * 1024);
    let (text, segment) = fixture(&[source]);
    let payload = compressed(text.as_bytes());
    for declared in [0, 1, 17, INPUT_BYTES, INPUT_BYTES + 1] {
        let bytes = envelope(&payload, declared, checksum_bytes(text.as_bytes()));
        INFLATED_BYTES.set(None);
        assert!(streamed(&bytes, &segment, &BTreeSet::new(), u64::MAX, u64::MAX, 31).is_err());
        assert_eq!(INFLATED_BYTES.get(), Some(declared as u64 + 1));
    }
    let bytes = envelope(&payload, text.len(), checksum_bytes(text.as_bytes()));
    INFLATED_BYTES.set(None);
    assert!(streamed(
        &bytes,
        &segment,
        &BTreeSet::new(),
        text.len() as u64 - 1,
        u64::MAX,
        31
    )
    .is_err());
    assert_eq!(INFLATED_BYTES.get(), None);
}

#[test]
fn public_hydration_rejects_damaged_tail_without_writing_artifacts() {
    let root = test_dir();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    writer.push(document(0)).unwrap();
    writer.push(document(1)).unwrap();
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.primary_segment().descriptor.segments.len(), 1);
    let path = root.join(
        &reader
            .manifest
            .segments
            .first()
            .expect("manifest has a segment")
            .payload_file,
    );
    let valid = fs::read(&path).unwrap();
    let mut damaged = valid.clone();
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(&path, &damaged).unwrap();
    // The damaged tail is document 1's block. Document 0's block is intact
    // and is not verified by a request for it alone (#1917).
    assert_eq!(
        reader
            .hydrate_documents(&[document(0).id])
            .unwrap()
            .documents,
        vec![document(0)]
    );
    let error = reader.hydrate_documents(&[document(1).id]).unwrap_err();
    assert!(error.to_string().contains("checksum mismatch"), "{error}");
    assert!(reader
        .verify_content_segments(&hawdb_core::RuntimeTaskContext::default())
        .is_err());
    assert_eq!(fs::read(&path).unwrap(), damaged);
    fs::write(&path, &valid).unwrap();
    assert_eq!(
        reader
            .hydrate_documents(&[document(0).id])
            .unwrap()
            .documents,
        vec![document(0)]
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// Lookup by id reports absent ids instead of refusing them, and keeps the
/// request, budget and damage refusals of hydration by id (#1786).
#[test]
fn public_lookup_reports_missing_ids_and_keeps_damage_a_storage_error() {
    let root = test_dir();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for number in 0..4 {
        writer.push(document(number)).unwrap();
    }
    writer.finish().unwrap();
    // Without a content cache, so damage below is read from disk (#1917).
    let reader = SearchOutOfCoreReader::open_with_config(
        &root,
        SearchOutOfCoreConfig {
            content_cache_bytes: 0,
            ..Default::default()
        },
    )
    .unwrap();
    // Present and never-published ids, interleaved, come back in request
    // order on their own side of the result.
    let request = vec![
        document(3).id,
        "document:missing-a".to_string(),
        document(0).id,
        "document:missing-b".to_string(),
    ];
    let lookup = reader.lookup_documents(&request).unwrap();
    assert_eq!(lookup.documents, vec![document(3), document(0)]);
    assert_eq!(
        lookup.missing_document_ids,
        vec!["document:missing-a", "document:missing-b"]
    );
    assert_eq!(lookup.metrics.hydrated_documents, 2);
    assert_eq!(
        lookup.metrics.hydrated_bytes,
        search_document_bytes(&document(3)) + search_document_bytes(&document(0))
    );
    let absent = reader
        .lookup_documents(&["document:missing-a".to_string()])
        .unwrap();
    assert!(absent.documents.is_empty());
    assert_eq!(absent.missing_document_ids, vec!["document:missing-a"]);
    assert_eq!(absent.metrics.segment_range_reads, 0);
    let empty = reader.lookup_documents(&[]).unwrap();
    assert!(empty.documents.is_empty() && empty.missing_document_ids.is_empty());

    // A repeated id is malformed whether or not it exists.
    for id in [document(0).id, "document:missing-a".to_string()] {
        let duplicate = reader.lookup_documents(&[id.clone(), id]).unwrap_err();
        assert!(
            matches!(duplicate, HawDBError::Semantic(_)),
            "{duplicate:?}"
        );
    }

    // The count cap applies to the request, present or not.
    let limited = SearchOutOfCoreReader::open_with_config(
        &root,
        SearchOutOfCoreConfig {
            max_hydrated_documents: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    match limited
        .lookup_documents(&[
            document(0).id,
            "document:missing-a".to_string(),
            "document:missing-b".to_string(),
        ])
        .unwrap_err()
    {
        HawDBError::ResourceBudgetExceeded(details) => {
            assert_eq!(details.resource, ResourceBudgetKind::MetadataEntries);
            assert_eq!(details.owner, "search lookup by id", "{details:?}");
            assert_eq!(details.requested, 3, "{details:?}");
            assert_eq!(details.budget, 2, "{details:?}");
            assert_eq!(
                details.budget_option,
                hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedDocuments,
                "{details:?}"
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(
        limited
            .lookup_documents(&[document(1).id, "document:missing-a".to_string()])
            .unwrap()
            .documents,
        vec![document(1)]
    );

    // A listed id whose document cannot be verified is damage, not absence.
    // The damaged tail belongs to the last segment, which holds document 3.
    let path = root.join(&reader.manifest.segments[0].payload_file);
    let valid = fs::read(&path).unwrap();
    let mut damaged = valid.clone();
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(&path, &damaged).unwrap();
    for request in [
        vec![document(3).id],
        vec!["document:missing-a".to_string(), document(3).id],
    ] {
        let error = reader.lookup_documents(&request).unwrap_err();
        assert!(
            matches!(error, HawDBError::SearchProjectionIntegrity { .. }),
            "{error:?}"
        );
        assert!(error.to_string().contains("checksum mismatch"), "{error}");
    }
    // Absence is decided by the published routes, which are intact.
    assert_eq!(
        reader
            .lookup_documents(&["document:missing-a".to_string()])
            .unwrap()
            .missing_document_ids,
        vec!["document:missing-a"]
    );
    fs::write(&path, &valid).unwrap();
    drop(reader);
    drop(limited);
    fs::remove_dir_all(root).unwrap();
}

fn differential_cases(cases: usize) {
    let analyzer = SearchAnalyzerLexicon::default();
    let mut state = 0x392_409_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for case in 0..cases {
        let count = (next() % 12 + 1) as usize;
        let documents = (0..count)
            .map(|number| {
                let mut source = document(number);
                source.content = format!("{}\t\n\0\u{e9}\u{4e2d}\u{1f980}", next())
                    .repeat((next() % 24) as usize);
                source.title = format!("title:{}", next());
                if next() & 1 == 0 {
                    source.embedding = None;
                }
                source.metadata.insert(
                    format!("key:{}", next()),
                    "\n\t=;\u{4e2d}".repeat((next() % 4) as usize),
                );
                source
            })
            .collect::<Vec<_>>();
        let (text, segment) = fixture(&documents);
        let ids = documents
            .iter()
            .filter(|_| next() & 1 == 0)
            .map(|doc| doc.id.clone())
            .collect::<BTreeSet<_>>();
        let bytes = encode_search_snapshot_text(&text).unwrap();
        let legacy = decode_search_segment_documents_bounded(&bytes, text.len() as u64).unwrap();
        validate_search_segment_documents(&segment, &legacy).unwrap();
        let expected = legacy
            .into_iter()
            .filter(|doc| ids.contains(&doc.id))
            .collect::<Vec<_>>();
        let required = expected.iter().map(search_document_bytes).sum::<u64>();
        let selected = streamed(
            &bytes,
            &segment,
            &ids,
            text.len() as u64,
            required,
            (next() % 127 + 1) as usize,
        )
        .unwrap();
        assert_eq!(selected.documents, expected, "case {case}");
        assert_eq!(selected.bytes, required);
        if required != 0 {
            let error =
                streamed(&bytes, &segment, &ids, text.len() as u64, required - 1, 31).unwrap_err();
            let requested = search_document_bytes(expected.last().unwrap());
            assert!(
                matches!(
                    error,
                    HawDBError::ResourceBudgetExceeded(details)
                        if details.requested == requested
                            && details.used == required - requested
                            && details.budget == required - 1
                            && details.budget_option == hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedBytes
                ),
                "case {case}"
            );
        }
        let query_terms = crate::document_tokens(&documents[0], &analyzer)
            .into_iter()
            .collect::<BTreeSet<_>>();
        let spans = crate::matched_query_spans(&query_terms, &documents[0], &analyzer);
        let span_bytes = spans.iter().map(matched_span_bytes_for).sum::<u64>();
        let previous_hits = case as u64 * 17;
        assert_eq!(
            crate::query_matches_bounded(
                &query_terms,
                &documents[0],
                &analyzer,
                usize::MAX,
                previous_hits + span_bytes,
                previous_hits,
            )
            .unwrap()
            .1,
            spans,
        );
        let requested = matched_span_bytes_for(spans.last().expect("the title must match"));
        let limit = previous_hits + span_bytes - 1;
        let error = crate::query_matches_bounded(
            &query_terms,
            &documents[0],
            &analyzer,
            usize::MAX,
            limit,
            previous_hits,
        )
        .unwrap_err();
        assert!(
            matches!(
                error,
                HawDBError::ResourceBudgetExceeded(details)
                    if details.requested == requested
                        && details.used == previous_hits + span_bytes - requested
                        && details.budget == limit
                        && details.budget_option == hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxMatchedSpanBytes
            ),
            "span case {case}"
        );
        let mut damaged = text.into_bytes();
        damaged.push(0xff);
        let bytes = envelope(
            &compressed(&damaged),
            damaged.len(),
            checksum_bytes(&damaged),
        );
        assert!(streamed(&bytes, &segment, &ids, u64::MAX, u64::MAX, 29).is_err());
    }
}

#[test]
fn hydration_differential_smoke() {
    differential_cases(32);
}

#[test]
#[ignore = "explicit local hydration differential campaign"]
fn hydration_differential_campaign() {
    differential_cases(512);
}

#[cfg(feature = "full-text-search")]
fn assert_candidate_parity(
    reader: &SearchOutOfCoreReader,
    mode: SearchMode,
    access_control: Option<&SearchAccessControlContext>,
) {
    let options = SearchQueryOptions {
        limit: 3,
        offset: 1,
        rank_window: Some(8),
        metadata_filters: BTreeMap::from([("space_id".into(), "team".into())]),
        fusion_weights: Default::default(),
        policy_epoch: None,
    };
    let embedding = [1.0, 2.0];
    let execution = SearchOutOfCoreExecutionContext {
        access_control,
        ..Default::default()
    };
    let full = reader
        .search_with_options_internal("graph", Some(&embedding), mode, options.clone(), execution)
        .unwrap();
    let candidates = reader
        .search_candidates_with_context("graph", Some(&embedding), mode, options, execution)
        .unwrap();
    assert_eq!(candidates.result.total_hits, full.result.total_hits);
    assert_eq!(
        candidates.result.filtered_document_count,
        full.result.filtered_document_count
    );
    assert_eq!(candidates.result.candidate_set, full.result.candidate_set);
    let mut candidate_retrievers = candidates.result.retrievers.clone();
    let mut full_retrievers = full.result.retrievers.clone();
    for (candidate_r, full_r) in candidate_retrievers.iter_mut().zip(&mut full_retrievers) {
        // Shared posting block cache turns repeat lexical reads into 0-byte hits.
        assert!(candidate_r.posting_bytes_read <= full_r.posting_bytes_read);
        candidate_r.posting_bytes_read = 0;
        full_r.posting_bytes_read = 0;
    }
    assert_eq!(candidate_retrievers, full_retrievers);
    assert_eq!(candidates.result.truncated, full.result.truncated);
    assert_eq!(
        candidates.result.truncation_reasons,
        full.result.truncation_reasons
    );
    assert_eq!(
        candidates.result.empty_reason_codes,
        full.result.empty_reason_codes
    );
    assert_eq!(
        candidates.result.projection_freshness,
        full.result.projection_freshness
    );
    assert_eq!(candidates.result.hits.len(), full.result.hits.len());
    assert_eq!(candidates.metrics.hydrated_bytes, 0);
    assert_eq!(candidates.metrics.hydrated_documents, 0);
    assert_eq!(candidates.metrics.hydration_segment_bytes_read, 0);
    for (candidate, full) in candidates.result.hits.iter().zip(&full.result.hits) {
        assert_eq!(
            candidate.scores,
            SearchScoredCandidate {
                id: full.id.clone(),
                score: full.score,
                vector_score: full.vector_score,
                text_score: full.text_score,
                rrf_score: full.rrf_score,
                vector_rrf_score: full.vector_rrf_score,
                text_rrf_score: full.text_rrf_score,
                vector_rank: full.vector_rank,
                text_rank: full.text_rank,
            }
        );
        assert_eq!(candidate.generation, reader.manifest.generation);
        assert_eq!(
            Some(candidate.content_segment_id),
            reader.resolve_mutation_segment(&full.id).unwrap()
        );
    }
}

#[test]
#[cfg(feature = "full-text-search")]
fn candidate_modes_share_ranking_filters_ties_and_version_visibility() {
    let root = test_dir();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for number in 0..8 {
        let mut source = document(number);
        source.id = format!("memory:{number:04}");
        source.title = "graph".into();
        source.metadata.insert(
            "space_id".into(),
            if number == 7 { "private" } else { "team" }.into(),
        );
        writer.push(source).unwrap();
    }
    writer.finish().unwrap();
    let old = SearchOutOfCoreReader::open(&root).unwrap();
    let modes = [
        SearchMode::Text,
        #[cfg(feature = "vector-search")]
        SearchMode::Vector,
        #[cfg(feature = "vector-search")]
        SearchMode::Hybrid,
    ];
    let check = |reader: &SearchOutOfCoreReader| {
        for mode in modes {
            assert_candidate_parity(reader, mode, None);
            #[cfg(feature = "acl")]
            assert_candidate_parity(
                reader,
                mode,
                Some(&SearchAccessControlContext::visibility_scopes(
                    1,
                    "space_id",
                    ["team"],
                )),
            );
        }
    };
    check(&old);
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &old,
        crate::SearchProjectionDelta {
            upserts: vec![crate::SearchProjectionRow {
                kind: crate::SearchProjectionKind::Memory,
                external_id: "0001".into(),
                title: "graph replacement".into(),
                body: "graph storage".into(),
                embedding: Some(vec![2.0, 1.0]),
                source_id: None,
                metadata: BTreeMap::from([("space_id".into(), "team".into())]),
            }],
            deletes: vec!["memory:0002".into()],
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .finish()
    .unwrap();
    let current = SearchOutOfCoreReader::open(&root).unwrap();
    check(&current);
    check(&old);
    drop(current);
    drop(old);
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn candidates_succeed_when_owned_output_is_not_admitted() {
    let root = test_dir();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    let mut source = document(0);
    source.title = "graph".into();
    writer.push(source).unwrap();
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open_with_config(
        &root,
        SearchOutOfCoreConfig {
            max_hydrated_bytes: NonZeroU64::new(1).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    let options = SearchQueryOptions {
        limit: 1,
        offset: 0,
        rank_window: None,
        fusion_weights: Default::default(),
        metadata_filters: BTreeMap::new(),
        policy_epoch: None,
    };
    assert!(reader
        .search_with_options("graph", None, SearchMode::Text, options.clone())
        .is_err());
    let candidates = reader
        .search_candidates_with_options("graph", None, SearchMode::Text, options)
        .unwrap();
    assert_eq!(candidates.result.total_hits, 1);
    assert_eq!(candidates.result.hits[0].scores.id, document(0).id);
    assert_eq!(candidates.metrics.hydration_segment_bytes_read, 0);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

/// Hydration decodes only selected lines (#1611); the summary of every other
/// line must give its id and exactly the bytes its decoded document would
/// count, so the reported peak stays the same.
#[test]
fn document_line_summary_matches_the_decoded_document() {
    type Case<'a> = (
        &'a str,
        &'a str,
        &'a str,
        &'a [f32],
        &'a [(&'a str, &'a str)],
    );
    let cases: [Case<'_>; 4] = [
        ("a", "", "", &[], &[]),
        (
            "doc-1",
            "Title",
            "Body text",
            &[0.5, -1.25, 3.0],
            &[("kind", "memory")],
        ),
        (
            "文档",
            "标题",
            "多字节内容",
            &[1.0],
            &[("k", "v"), ("other", "值")],
        ),
        ("z", "t", "c", &[0.1; 1024], &[]),
    ];
    for (id, title, content, embedding, metadata) in cases {
        let metadata = metadata
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect::<BTreeMap<_, _>>();
        let line = format!(
            "doc\t{}\t{}\t{}\t{}\t{}",
            crate::encode_string(id),
            crate::encode_string(title),
            crate::encode_string(content),
            embedding
                .iter()
                .map(|value| value.to_string())
                .collect::<Vec<_>>()
                .join(","),
            crate::encode_metadata(&metadata),
        );
        let document = crate::decode_search_document_line(&line).unwrap();
        assert_eq!(
            summarize_document_line(&line).unwrap(),
            (
                id.to_string(),
                search_document_bytes(&document),
                document
                    .embedding
                    .as_ref()
                    .map_or(0, |vector| 4 * vector.len() as u64)
            ),
            "{id}"
        );
    }
    assert!(summarize_document_line("doc\tzz").is_err());
    assert!(summarize_document_line("doc\t6\t\t\t\t").is_err());
}

/// A candidate with no visible route is a caller or routing fault, not stored
/// damage: it keeps the original error type (no integrity fallback).
#[test]
fn a_candidate_without_a_visible_route_is_not_projection_integrity() {
    let root = test_dir();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, Default::default()).unwrap();
    for number in 0..4 {
        writer.push(document(number)).unwrap();
    }
    writer.finish().unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let candidates = [SearchScoredCandidate {
        id: "document:absent".to_string(),
        score: 0.0,
        vector_score: 0.0,
        text_score: 0.0,
        rrf_score: 0.0,
        vector_rrf_score: 0.0,
        text_rrf_score: 0.0,
        vector_rank: None,
        text_rank: None,
    }];
    let error = route_candidates(
        &reader,
        &candidates,
        None,
        &mut SearchOutOfCoreMetrics::default(),
        |_, _, _| Ok(()),
    )
    .unwrap_err();
    assert_eq!(error.code(), "storage", "{error:?}");
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}
