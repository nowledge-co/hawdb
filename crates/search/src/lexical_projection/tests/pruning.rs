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

#[test]
fn block_max_inherited_floor_prunes_before_the_local_window_fills() {
    let root = projection_root("inherited-floor");
    fs::create_dir_all(&root).unwrap();
    let config = pruning_config(4);
    let reader = pruning_corpus_reader(&root, config);
    let terms = BTreeSet::from(["rare".to_owned(), "storage".to_owned()]);
    let statistics = reader
        .query_statistics(&terms, config.max_term_bytes)
        .unwrap();
    let baseline = reader
        .score_with_global_statistics_and_pruning(
            &terms,
            config.max_term_bytes,
            Some(4),
            &statistics,
            false,
            |_| Ok(true),
        )
        .unwrap();
    let floor = baseline
        .scores
        .values()
        .copied()
        .min_by(f64::total_cmp)
        .unwrap();
    for prune in [false, true] {
        let output = reader
            .score_terms_with_stable_filter_and_floor(
                &terms,
                ScoringInputs {
                    posting_cache: None,
                    delta: &LexicalMiniDelta::default(),
                    max_term_bytes: config.max_term_bytes,
                    retained_score_limit: Some(512),
                    complete_candidate_limit: None,
                    global_statistics: Some(&statistics),
                    prune_blocks: prune,
                    context: None,
                },
                Some(floor),
                |_| Ok(true),
            )
            .unwrap();
        let mut scores = output.report.scores.into_iter().collect::<Vec<_>>();
        scores.sort_unstable_by(|(a, av), (b, bv)| bv.total_cmp(av).then_with(|| a.cmp(b)));
        assert_eq!(
            scores.into_iter().take(4).collect::<BTreeMap<_, _>>(),
            baseline.scores
        );
        if prune {
            assert!(output.report.blocks_skipped > 0);
            assert!(output.report.postings_visited < baseline.postings_visited);
        } else {
            assert_eq!(output.report.matching_document_count, 512);
            assert_eq!(output.report.blocks_skipped, 0);
        }
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn block_max_randomized_filtered_overlay_matches_exhaustive_and_rebuilt() {
    let vocabulary = ["graph", "memory", "index", "query", "checkpoint", "wal"];
    let queries = [
        vec!["rare", "storage"],
        vec!["graph", "storage"],
        vec!["memory", "rare", "wal"],
        vec!["index", "query"],
        vec!["\u{6570}\u{636e}", "storage"],
        vocabulary.to_vec(),
    ];
    let config = pruning_config(4);
    let analyzer = SearchAnalyzerLexicon::default();
    let mut pruned_cases = 0;
    for seed in [292_u64, 7, 0x5eed, 0x1234, 0xc0ffee] {
        let root = projection_root(&format!("random-pruning-{seed}"));
        let rebuilt_root = projection_root(&format!("random-pruning-rebuilt-{seed}"));
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&rebuilt_root).unwrap();
        let mut random = seed;
        let mut next = || {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random
        };
        let documents = (0..512)
            .map(|index| {
                let mut content = "storage ".repeat((next() % 9 + 1) as usize);
                for term in vocabulary {
                    let frequency = (next() % 9) as usize;
                    content.push_str(&format!("{term} ").repeat(frequency));
                }
                if index % 64 == 0 {
                    content.push_str(&"rare ".repeat((next() % 12 + 1) as usize));
                }
                if next() % 3 == 0 {
                    content
                        .push_str(&"\u{6570}\u{636e}\u{5e93} ".repeat((next() % 4 + 1) as usize));
                }
                document(&format!("doc-{index:04}"), "title", &content)
            })
            .collect::<Vec<_>>();
        let reader = LexicalProjectionWriter::new(config)
            .write(&root, 1, Some(7), 11, 13, documents.iter(), &analyzer)
            .unwrap();
        assert!(reader.posting_blocks("storage").count() > 2);
        let mut live = documents
            .iter()
            .map(|document| (document.id.clone(), document.clone()))
            .collect::<BTreeMap<_, _>>();
        let empty = LexicalMiniDelta::default();
        let mut delta = Arc::new(LexicalMiniDelta::default());
        for step in 0..12 {
            let id = format!("doc-{:04}", next() % 512);
            let previous = live.get(&id);
            if step % 3 == 0 {
                assert!(delta.delete(&id, previous, &analyzer, config).unwrap());
                live.remove(&id);
            } else {
                let replacement = document(
                    &id,
                    "title",
                    &format!(
                        "{}{}",
                        "rare ".repeat((next() % 40 + 1) as usize),
                        "graph memory storage \u{6570}\u{636e}\u{5e93} "
                            .repeat((next() % 8 + 1) as usize),
                    ),
                );
                delta
                    .upsert(&replacement, previous, &analyzer, config)
                    .unwrap();
                live.insert(id, replacement);
            }
        }
        for index in 0..2 {
            let inserted = document(
                &format!("added-{index:04}"),
                "title",
                "rare rare graph storage \u{6570}\u{636e}\u{5e93}",
            );
            delta.upsert(&inserted, None, &analyzer, config).unwrap();
            live.insert(inserted.id.clone(), inserted);
        }
        let rebuilt = LexicalProjectionWriter::new(config)
            .write(&rebuilt_root, 1, Some(7), 11, 13, live.values(), &analyzer)
            .unwrap();
        for overlay in [false, true] {
            let (changes, reference) = if overlay {
                (delta.as_ref(), rebuilt.as_ref())
            } else {
                (&empty, reader.as_ref())
            };
            for query in &queries {
                let terms = query.iter().map(|term| (*term).to_string()).collect();
                for rank_window in [1, 4, 16] {
                    for filtered in [false, true] {
                        let allowed =
                            |id: &str| {
                                Ok(!filtered
                                    || !id.as_bytes().last().is_some_and(|last| last % 3 == 0))
                            };
                        let exhaustive = reader
                            .score_with_term_limit_and_statistics(
                                &terms,
                                ScoreTestOptions {
                                    delta: changes,
                                    max_term_bytes: config.max_term_bytes,
                                    retained_score_limit: Some(rank_window),
                                    global_statistics: None,
                                    prune_blocks: false,
                                },
                                allowed,
                            )
                            .unwrap();
                        let pruned = reader
                            .score_with_term_limit_and_statistics(
                                &terms,
                                ScoreTestOptions {
                                    delta: changes,
                                    max_term_bytes: config.max_term_bytes,
                                    retained_score_limit: Some(rank_window),
                                    global_statistics: None,
                                    prune_blocks: true,
                                },
                                allowed,
                            )
                            .unwrap();
                        let rebuilt = reference
                            .score(&terms, &empty, Some(rank_window), allowed)
                            .unwrap();
                        let bits = |report: &LexicalQueryReport| {
                            report
                                .scores
                                .iter()
                                .map(|(id, score)| (id.clone(), score.to_bits()))
                                .collect::<BTreeMap<_, _>>()
                        };
                        assert_eq!(
                            bits(&pruned), bits(&exhaustive),
                            "seed={seed} query={query:?} k={rank_window} filtered={filtered} overlay={overlay}"
                        );
                        assert_eq!(
                            bits(&pruned), bits(&rebuilt),
                            "rebuilt seed={seed} query={query:?} k={rank_window} filtered={filtered} overlay={overlay}"
                        );
                        pruned_cases += usize::from(pruned.blocks_skipped > 0);
                    }
                }
            }
        }
        drop(reader);
        drop(rebuilt);
        fs::remove_dir_all(root).unwrap();
        fs::remove_dir_all(rebuilt_root).unwrap();
    }
    assert!(pruned_cases > 0, "the campaign must exercise block pruning");
}

#[test]
fn block_max_stream_seek_skips_intermediate_payloads() {
    let root = projection_root("pruning-stream-seek");
    fs::create_dir_all(&root).unwrap();
    let config = pruning_config(4);
    let reader = pruning_corpus_reader(&root, config);
    let exhaustive_buffer = RefCell::new(PostingReadBuffer::default());
    let pruned_buffer = RefCell::new(PostingReadBuffer::default());
    let mut exhaustive = TermPostingStream::new(&reader, "storage", &exhaustive_buffer);
    let mut pruned = TermPostingStream::new(&reader, "storage", &pruned_buffer);
    assert_eq!(pruned.peek_ordinal().unwrap(), Some(0));
    pruned.skip_to(400).unwrap();
    while exhaustive
        .peek_ordinal()
        .unwrap()
        .is_some_and(|ordinal| ordinal < 400)
    {
        exhaustive.take();
    }
    assert_eq!(
        pruned.peek_ordinal().unwrap(),
        exhaustive.peek_ordinal().unwrap()
    );
    assert!(pruned.blocks_skipped > 0);
    assert!(pruned.postings_visited < exhaustive.postings_visited);
    pruned.skip_to(512).unwrap();
    assert_eq!(pruned.peek_ordinal().unwrap(), None);
    drop(pruned);
    drop(exhaustive);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn intra_block_frame_wand_prunes_128_posting_frames_within_one_posting_block() {
    let root = projection_root("intra-block-frame-wand");
    fs::create_dir_all(&root).unwrap();
    // Keep all 4,096 documents in a single 1 MiB posting block (32 LXP1 frames).
    let config = LexicalProjectionConfig {
        target_block_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
        max_block_bytes: NonZeroU64::new(2 * 1024 * 1024).unwrap(),
        pruning_min_postings: 128,
        ..Default::default()
    };
    let documents: Vec<SearchDocument> = (0..4_096)
        .map(|index| {
            let body = if index < 20 {
                // High-TF matches in frame 0 raise the Top-10 WAND floor early.
                "alpha alpha alpha alpha alpha beta beta beta beta beta gamma gamma gamma gamma"
                    .to_string()
            } else if index % 64 == 0 {
                // Sparse secondary matches later in the block.
                "alpha beta filler words extra padding".to_string()
            } else {
                // Low-TF single-term noise across remaining 128-posting frames.
                "alpha common filler padding text body words".to_string()
            };
            document(&format!("doc-{index:05}"), "", &body)
        })
        .collect();
    let reader = LexicalProjectionWriter::new(config)
        .write(
            &root,
            1,
            None,
            11,
            13,
            documents.iter(),
            &SearchAnalyzerLexicon::empty(),
        )
        .unwrap();
    let posting_blocks = reader
        .manifest
        .blocks
        .iter()
        .filter(|block| block.kind == BlockKind::Postings)
        .count();
    assert!(posting_blocks > 0);

    let terms = BTreeSet::from(["alpha".to_string(), "beta".to_string(), "gamma".to_string()]);
    let delta = LexicalMiniDelta::default();
    let exhaustive = reader
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reader.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: None,
                prune_blocks: false,
                context: None,
                posting_cache: None,
            },
            |_| Ok(true),
        )
        .unwrap();
    let pruned = reader
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reader.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: None,
                prune_blocks: true,
                context: None,
                posting_cache: None,
            },
            |_| Ok(true),
        )
        .unwrap();
    assert_eq!(pruned.report.scores, exhaustive.report.scores);
    assert!(
        pruned.report.blocks_skipped > 0,
        "WAND pruning must skip undecoded frames/blocks"
    );
    assert!(
        pruned.report.postings_visited < exhaustive.report.postings_visited,
        "pruned={} exhaustive={}",
        pruned.report.postings_visited,
        exhaustive.report.postings_visited
    );

    // Direct multi-frame LXP1 span validation test: 4 frames x 128 postings = 512 postings
    // in a single payload; decode_term_frames_with_spans validates all frames up-front and
    // records per-frame bounds so seeking to ordinal 400 skips frames 0..3.
    let mut multi_frame_payload = Vec::new();
    for frame_idx in 0..4u64 {
        let base = frame_idx * 128;
        let frame_postings: Vec<posting_codec::Posting> = (0..128u64)
            .map(|offset| posting_codec::Posting {
                ordinal: base + offset,
                tf: (frame_idx as u32) + 1,
            })
            .collect();
        multi_frame_payload.extend_from_slice(&posting_codec::encode(&frame_postings).unwrap());
    }
    let mut decoded = Vec::new();
    let mut spans = Vec::new();
    decode_term_frames_with_spans(
        &multi_frame_payload,
        0,
        512,
        4_096,
        &mut decoded,
        &mut spans,
    )
    .unwrap();
    assert_eq!(decoded.len(), 512);
    assert_eq!(spans.len(), 4);
    assert_eq!(
        spans[3].bounds,
        PostingBlockBounds {
            last: 511,
            max_tf: 4,
        }
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn pruned_query_fails_closed_on_corrupt_later_or_skipped_frame_with_valid_block_checksum() {
    use std::io::{Seek, SeekFrom, Write};

    let root = projection_root("corrupt-later-frame-valid-checksum");
    fs::create_dir_all(&root).unwrap();
    let config = LexicalProjectionConfig {
        target_block_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
        max_block_bytes: NonZeroU64::new(2 * 1024 * 1024).unwrap(),
        pruning_min_postings: 128,
        ..Default::default()
    };
    let documents: Vec<SearchDocument> = (0..512)
        .map(|index| {
            let body = if index < 20 {
                "alpha alpha alpha alpha alpha beta beta beta beta beta gamma gamma gamma gamma"
                    .to_string()
            } else {
                "alpha common filler padding text body words".to_string()
            };
            document(&format!("doc-{index:05}"), "", &body)
        })
        .collect();
    let mut reader = LexicalProjectionWriter::new(config)
        .write(
            &root,
            1,
            None,
            11,
            13,
            documents.iter(),
            &SearchAnalyzerLexicon::empty(),
        )
        .unwrap();

    // Build a single multi-frame physical posting block (4 concatenated 128-posting
    // LXP1 frames for "alpha", plus 1 frame each for "beta" and "gamma") so WAND
    // pruning and skip_to exercise intra-block frame skipping over one physical block.
    let mut alpha_frame_offsets = Vec::new();
    let mut frames_payload = Vec::new();
    let alpha_offset = frames_payload.len();
    for frame_idx in 0..4u64 {
        let base = frame_idx * 128;
        let frame_postings: Vec<posting_codec::Posting> = (0..128u64)
            .map(|i| {
                let ordinal = base + i;
                posting_codec::Posting {
                    ordinal,
                    tf: if ordinal < 20 { 5 } else { 1 },
                }
            })
            .collect();
        let encoded_frame = posting_codec::encode(&frame_postings).unwrap();
        alpha_frame_offsets.push((frames_payload.len(), encoded_frame.len()));
        frames_payload.extend_from_slice(&encoded_frame);
    }
    let beta_offset = frames_payload.len();
    let beta_postings: Vec<posting_codec::Posting> = (0..20u64)
        .map(|ordinal| posting_codec::Posting { ordinal, tf: 5 })
        .collect();
    frames_payload.extend_from_slice(&posting_codec::encode(&beta_postings).unwrap());
    let gamma_offset = frames_payload.len();
    let gamma_postings: Vec<posting_codec::Posting> = (0..20u64)
        .map(|ordinal| posting_codec::Posting { ordinal, tf: 4 })
        .collect();
    frames_payload.extend_from_slice(&posting_codec::encode(&gamma_postings).unwrap());

    let mut dict_builder = fst::MapBuilder::memory();
    dict_builder
        .insert("alpha", ((alpha_offset as u64) << 32) | 512u64)
        .unwrap();
    dict_builder
        .insert("beta", ((beta_offset as u64) << 32) | 20u64)
        .unwrap();
    dict_builder
        .insert("gamma", ((gamma_offset as u64) << 32) | 20u64)
        .unwrap();
    let dict_bytes = dict_builder.into_inner().unwrap();

    let total_entries = 512 + 20 + 20;
    let block_id = reader
        .manifest
        .blocks
        .iter()
        .map(|b| b.block_id)
        .max()
        .unwrap_or(0)
        + 1;
    let mut original = Vec::new();
    encode_block_header(
        &mut original,
        reader.manifest.generation,
        block_id,
        BlockKind::Postings,
        total_entries,
    )
    .unwrap();
    original.extend_from_slice(&(dict_bytes.len() as u32).to_le_bytes());
    original.extend_from_slice(&dict_bytes);
    let payload_start = original.len();
    original.extend_from_slice(&frames_payload);

    let artifact_path = root.join(&reader.manifest.artifact_file);
    let block_offset = fs::metadata(&artifact_path).unwrap().len();
    {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .open(&artifact_path)
            .unwrap();
        file.seek(SeekFrom::Start(block_offset)).unwrap();
        file.write_all(&original).unwrap();
        file.sync_data().unwrap();
    }
    let descriptor = BlockDescriptor {
        block_id,
        kind: BlockKind::Postings,
        offset: block_offset,
        length: original.len() as u64,
        checksum: checksum(&original),
        entry_count: total_entries as u32,
        min_key: "alpha".to_string(),
        max_key: "gamma".to_string(),
        ordinal_start: 0,
    };
    {
        let reader_mut = Arc::get_mut(&mut reader).unwrap();
        reader_mut
            .manifest
            .blocks
            .retain(|b| b.kind != BlockKind::Postings);
        reader_mut.manifest.blocks.push(descriptor);
    }
    let block_idx = reader.manifest.blocks.len() - 1;

    // Sanity check: on the clean multi-frame block, pruned WAND skips frames 1..3
    // and matches exhaustive scores, and skip_to(400) skips frames 0..3.
    let terms = BTreeSet::from(["alpha".to_string(), "beta".to_string(), "gamma".to_string()]);
    let delta = LexicalMiniDelta::default();
    let exhaustive = reader
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reader.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: None,
                prune_blocks: false,
                context: None,
                posting_cache: None,
            },
            |_| Ok(true),
        )
        .unwrap();
    let clean = reader
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reader.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: None,
                prune_blocks: true,
                context: None,
                posting_cache: None,
            },
            |_| Ok(true),
        )
        .unwrap();
    assert_eq!(clean.report.scores, exhaustive.report.scores);
    assert!(
        clean.report.blocks_skipped > 0,
        "fixture must prune later frames under WAND"
    );
    {
        let encoded = RefCell::new(PostingReadBuffer::default());
        let mut stream = TermPostingStream::new(&reader, "alpha", &encoded);
        stream.skip_to(400).unwrap();
        assert_eq!(stream.peek_ordinal().unwrap(), Some(400));
        assert_eq!(stream.blocks_skipped, 3);
        assert_eq!(stream.postings_visited, 128);
    }

    let write_mutated_block = |corrupt_frame_index: usize, reader: &mut LexicalProjectionReader| {
        let mut mutated = original.clone();
        let (frame_rel, frame_len) = alpha_frame_offsets[corrupt_frame_index];
        assert!(frame_len > 32, "target frame must have a non-empty payload");
        // Corrupt only the frame's packed payload (byte 32+), leaving the 32-byte
        // LXP1 header intact, and recompute the outer physical block checksum.
        mutated[payload_start + frame_rel + 32] ^= 0xff;
        reader.manifest.blocks[block_idx].checksum = checksum(&mutated);
        let mut file = fs::OpenOptions::new()
            .write(true)
            .open(&artifact_path)
            .unwrap();
        file.seek(SeekFrom::Start(block_offset)).unwrap();
        file.write_all(&mutated).unwrap();
        file.sync_data().unwrap();
    };

    // Case 1: corrupt frame 3 (a later frame skipped by WAND pruning) with a valid
    // outer physical block checksum. The pruned Top-10 query must fail closed rather
    // than returning partial top-k results.
    write_mutated_block(3, Arc::get_mut(&mut reader).unwrap());
    let pruned_err = reader
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reader.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: None,
                prune_blocks: true,
                context: None,
                posting_cache: None,
            },
            |_| Ok(true),
        )
        .err()
        .expect("pruned query must fail closed on corrupt later frame");
    assert!(
        pruned_err
            .to_string()
            .contains("invalid lexical posting frame"),
        "unexpected error: {pruned_err}"
    );

    // Case 2: corrupt frame 1 (a leading frame that skip_to(400) jumps past) with a
    // valid outer physical block checksum. Seeking past frame 1 into the block must
    // still fail closed.
    write_mutated_block(1, Arc::get_mut(&mut reader).unwrap());
    let encoded = RefCell::new(PostingReadBuffer::default());
    let mut stream = TermPostingStream::new(&reader, "alpha", &encoded);
    let seek_err = stream
        .skip_to(400)
        .expect_err("skip_to must fail closed when a skipped leading frame is corrupt");
    assert!(
        seek_err
            .to_string()
            .contains("invalid lexical posting frame"),
        "unexpected error: {seek_err}"
    );

    drop(stream);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}
