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

#[test]
fn wand_pruning_matches_exhaustive_across_multi_block_multi_frame_corpus() {
    let root = projection_root("wand-multi-block-multi-frame");
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let config = LexicalProjectionConfig {
        target_block_bytes: NonZeroU64::new(32 * 1024).unwrap(),
        max_block_bytes: NonZeroU64::new(64 * 1024).unwrap(),
        pruning_min_postings: 128,
        ..Default::default()
    };
    let documents: Vec<SearchDocument> = (0..1_536)
        .map(|index| {
            let mut body = String::from("common common ");
            if index < 12 {
                body.push_str("alpha alpha alpha alpha alpha beta beta beta beta rare ");
            } else if index % 5 == 0 {
                body.push_str("alpha beta ");
            }
            if index % 97 == 0 {
                body.push_str("rare ");
            }
            // Add distinct terms per doc so the posting stream crosses multiple ~32 KiB blocks.
            body.push_str(&format!("u{:04} v{:04}", index, index * 7));
            document(&format!("doc-{index:05}"), "", &body)
        })
        .collect();
    let analyzer = SearchAnalyzerLexicon::empty();
    let reader = LexicalProjectionWriter::new(config)
        .write(&root, 1, None, 11, 13, documents.iter(), &analyzer)
        .unwrap();
    let posting_blocks: Vec<_> = reader
        .manifest
        .blocks
        .iter()
        .filter(|b| b.kind == BlockKind::Postings)
        .collect();
    assert!(
        posting_blocks.len() > 1,
        "expected >1 posting block, got {}",
        posting_blocks.len()
    );
    assert!(
        posting_blocks.iter().any(|b| b.entry_count > 128),
        "expected multi-frame posting block > 128 entries"
    );
    assert!(posting_blocks
        .iter()
        .all(|b| b.length <= config.max_block_bytes.get()));

    let terms = BTreeSet::from([
        "alpha".to_owned(),
        "beta".to_owned(),
        "common".to_owned(),
        "rare".to_owned(),
    ]);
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
    assert!(pruned.report.blocks_skipped > 0);
    assert!(pruned.report.postings_visited < exhaustive.report.postings_visited);

    let full = reader.score(&terms, &delta, None, |_| Ok(true)).unwrap();
    let corpus = crate::TextCorpusStats::from_documents(documents.iter(), &analyzer);
    for doc in &documents {
        let expected = crate::bm25_score(&terms, doc, &corpus, &analyzer);
        assert_eq!(full.scores[&doc.id].to_bits(), expected.to_bits());
    }

    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn reader_opens_legacy_128_posting_blocks_and_mixed_old_new_blocks_without_version_bump() {
    use std::io::Write;

    let root = projection_root("mixed-old-new-blocks");
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let documents: Vec<SearchDocument> = (0..512)
        .map(|index| {
            let mut body = String::from("beta ");
            if index < 200 {
                body.push_str("alpha alpha ");
            }
            if index < 16 {
                body.push_str("gamma gamma gamma gamma ");
            }
            document(&format!("doc-{index:05}"), "", &body)
        })
        .collect();
    let analyzer = SearchAnalyzerLexicon::empty();
    let reader = LexicalProjectionWriter::new(LexicalProjectionConfig::default())
        .write(&root, 1, None, 11, 13, documents.iter(), &analyzer)
        .unwrap();

    // Decode the valid postings emitted by the writer, then rewrite the posting
    // blocks in search_lexical.1.hawdb so that:
    // - blocks 1 & 2 are legacy <=128-posting blocks (128 postings each)
    // - block 3 is a multi-frame block with df > 128 ("beta" df=512, etc.)
    // while retaining the exact document block and manifest counts/digests.
    let artifact_path = root.join(artifact_file(1));
    let original_artifact = fs::read(&artifact_path).unwrap();
    let mut all_postings = Vec::new();
    for block in reader
        .manifest
        .blocks
        .iter()
        .filter(|b| b.kind == BlockKind::Postings)
    {
        let slice =
            &original_artifact[block.offset as usize..(block.offset + block.length) as usize];
        decode_posting_block(
            slice,
            1,
            block,
            reader.config.max_term_bytes.get(),
            |posting| {
                all_postings.push(posting);
                Ok(())
            },
        )
        .unwrap();
    }
    assert!(all_postings.len() > 512);

    let doc_blocks: Vec<BlockDescriptor> = reader
        .manifest
        .blocks
        .iter()
        .filter(|b| b.kind == BlockKind::Documents)
        .cloned()
        .collect();
    let doc_end = doc_blocks
        .iter()
        .map(|b| (b.offset + b.length) as usize)
        .max()
        .unwrap();
    let mut new_artifact = original_artifact[..doc_end].to_vec();
    let mut new_blocks = doc_blocks;
    let base_block_id = new_blocks.len() as u64;
    let mut offset = doc_end as u64;

    // Block 1 (legacy 128-posting block) + Block 2 (legacy 128-posting block) +
    // Block 3 (new multi-frame block covering remaining postings, including beta df=512).
    let mut posting_bytes = 0u64;
    for (idx, chunk) in [
        &all_postings[..128],
        &all_postings[128..256],
        &all_postings[256..],
    ]
    .into_iter()
    .enumerate()
    {
        let mut block_buf = Vec::new();
        let mut descriptor = block_encoding::write_block(
            &mut block_buf,
            1,
            base_block_id + idx as u64,
            offset,
            u64::MAX,
            block_encoding::Entries::Postings(chunk),
        )
        .unwrap();
        descriptor.checksum = checksum(&block_buf);
        posting_bytes += descriptor.length;
        offset += descriptor.length;
        new_artifact.extend_from_slice(&block_buf);
        new_blocks.push(descriptor);
    }

    let mut file = fs::File::create(&artifact_path).unwrap();
    file.write_all(&new_artifact).unwrap();
    file.sync_all().unwrap();

    let mut manifest = reader.manifest.clone();
    manifest.blocks = new_blocks;
    manifest.artifact_len = new_artifact.len() as u64;
    manifest.artifact_checksum = checksum(&new_artifact);
    manifest.posting_bytes = posting_bytes;
    let manifest_bytes = manifest
        .encode(LexicalProjectionConfig::default().max_manifest_bytes.get())
        .unwrap();
    let manifest_path = root.join(MANIFEST_FILE);
    let mut mfile = fs::File::create(&manifest_path).unwrap();
    mfile.write_all(&manifest_bytes).unwrap();
    mfile.sync_all().unwrap();
    drop(reader);

    // Reopen with default min-reader compatibility (no format/layout change)
    // and intra-block WAND pruning enabled at 128 postings.
    let reopen_config = LexicalProjectionConfig {
        pruning_min_postings: 128,
        ..Default::default()
    };
    let reopened = LexicalProjectionReader::load(&root, None, 11, 13, reopen_config)
        .unwrap()
        .unwrap();
    assert_eq!(reopened.manifest.format, manifest.format);
    assert_eq!(reopened.manifest.layout, manifest.layout);

    let terms = BTreeSet::from(["alpha".to_owned(), "beta".to_owned(), "gamma".to_owned()]);
    let stats = reopened
        .query_statistics(&terms, reopened.config.max_term_bytes)
        .unwrap();
    assert_eq!(stats.document_frequency("alpha"), 200);
    assert_eq!(stats.document_frequency("beta"), 512);
    assert_eq!(stats.document_frequency("gamma"), 16);

    let delta = LexicalMiniDelta::default();
    let exhaustive = reopened
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reopened.config.max_term_bytes,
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
    let pruned = reopened
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reopened.config.max_term_bytes,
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
    assert!(pruned.report.blocks_skipped > 0);

    let full = reopened.score(&terms, &delta, None, |_| Ok(true)).unwrap();
    let corpus = crate::TextCorpusStats::from_documents(documents.iter(), &analyzer);
    for doc in &documents {
        let expected = crate::bm25_score(&terms, doc, &corpus, &analyzer);
        assert_eq!(full.scores[&doc.id].to_bits(), expected.to_bits());
    }

    drop(reopened);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn lazy_frame_decode_skips_pruned_and_skipped_frame_payloads_after_initial_verification() {
    use std::cell::Cell;
    use std::io::{Seek, SeekFrom, Write};

    let root = projection_root("lazy-frame-decode-skip-payloads");
    fs::create_dir_all(&root).unwrap();
    let config = LexicalProjectionConfig {
        target_block_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
        max_block_bytes: NonZeroU64::new(2 * 1024 * 1024).unwrap(),
        pruning_min_postings: 128,
        ..Default::default()
    };
    let doc_count = 2_048usize;
    let documents: Vec<SearchDocument> = (0..doc_count)
        .map(|index| {
            let body = if index < 20 {
                "alpha alpha alpha alpha alpha beta beta beta beta beta gamma gamma gamma gamma"
                    .to_string()
            } else {
                "alpha common filler padding text body words extra terms".to_string()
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

    // All 16 LXP1 frames (2,048 postings) of "alpha" reside in one physical posting block.
    let alpha_range = reader.posting_block_range("alpha");
    assert_eq!(
        alpha_range.len(),
        1,
        "alpha must live in a single multi-frame posting block"
    );
    let block_idx = alpha_range.start;
    let block_offset = reader.manifest.blocks[block_idx].offset;
    let block_len = reader.manifest.blocks[block_idx].length as usize;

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

    // Reopen a fresh reader so `verified_term_runs` starts empty.
    let mut fresh = LexicalProjectionReader::load(&root, None, 11, 13, config)
        .unwrap()
        .unwrap();
    let cache = PostingBlockCache::new(16 * 1024 * 1024);

    // Query 1 (cold): validates all 15 non-active frames on the stack and decodes only active frame 0
    // for "alpha" (+ 1 single-frame decode each for "beta" and "gamma").
    let decodes_before = FRAME_PAYLOAD_DECODES.with(Cell::get);
    let validations_before = FRAME_PAYLOAD_VALIDATIONS.with(Cell::get);
    let cold = fresh
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: fresh.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: None,
                prune_blocks: true,
                context: None,
                posting_cache: Some(&cache),
            },
            |_| Ok(true),
        )
        .unwrap();
    let cold_decodes = FRAME_PAYLOAD_DECODES.with(Cell::get) - decodes_before;
    let cold_validations = FRAME_PAYLOAD_VALIDATIONS.with(Cell::get) - validations_before;
    assert_eq!(cold.report.scores, exhaustive.report.scores);
    assert!(cold.report.blocks_skipped >= 15);
    assert_eq!(
        cold_decodes, 3,
        "cold pruned query should decode only 1 active frame per term (alpha/beta/gamma)"
    );
    assert_eq!(
        cold_validations, 15,
        "cold pruned query must structurally validate all 15 remaining frames of alpha"
    );

    // Query 2 (warm): exact (offset, length, checksum, term_offset, df) is verified;
    // pruned frames 1..15 are neither decoded nor re-validated.
    let decodes_before = FRAME_PAYLOAD_DECODES.with(Cell::get);
    let validations_before = FRAME_PAYLOAD_VALIDATIONS.with(Cell::get);
    let warm = fresh
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: fresh.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: None,
                prune_blocks: true,
                context: None,
                posting_cache: Some(&cache),
            },
            |_| Ok(true),
        )
        .unwrap();
    let warm_decodes = FRAME_PAYLOAD_DECODES.with(Cell::get) - decodes_before;
    let warm_validations = FRAME_PAYLOAD_VALIDATIONS.with(Cell::get) - validations_before;
    assert_eq!(warm.report.scores, exhaustive.report.scores);
    assert_eq!(
        warm_decodes, 3,
        "warm pruned query must decode only 3 frames"
    );
    assert_eq!(
        warm_validations, 0,
        "warm pruned query must skip re-validating already-verified frames"
    );

    // Warm skip_to(1_950) jumps directly over frames 0..14 by header and decodes ONLY frame 15,
    // keeping stream.current capacity strictly O(128) (<= 128 postings).
    {
        let encoded = RefCell::new(PostingReadBuffer::default());
        let mut stream = TermPostingStream::new(&fresh, "alpha", &encoded);
        let decodes_before = FRAME_PAYLOAD_DECODES.with(Cell::get);
        let validations_before = FRAME_PAYLOAD_VALIDATIONS.with(Cell::get);
        stream.skip_to(1_950).unwrap();
        assert_eq!(stream.peek_ordinal().unwrap(), Some(1_950));
        assert_eq!(stream.blocks_skipped, 15);
        assert_eq!(stream.postings_visited, 128);
        assert_eq!(
            FRAME_PAYLOAD_DECODES.with(Cell::get) - decodes_before,
            1,
            "warm skip_to must decode only the target 128-posting frame"
        );
        assert_eq!(
            FRAME_PAYLOAD_VALIDATIONS.with(Cell::get) - validations_before,
            0
        );
        assert!(
            stream.current.capacity() <= posting_codec::BLOCK_LEN,
            "lazy stream buffer must stay bounded to 128 postings, got capacity {}",
            stream.current.capacity()
        );
    }

    // Full multi-frame iteration over all 2,048 postings keeps current buffer O(128).
    {
        let encoded = RefCell::new(PostingReadBuffer::default());
        let mut stream = TermPostingStream::new(&fresh, "alpha", &encoded);
        let mut count = 0u64;
        while let Some(ordinal) = stream.peek_ordinal().unwrap() {
            assert_eq!(ordinal, count);
            stream.take().unwrap();
            count += 1;
        }
        assert_eq!(count, doc_count as u64);
        assert!(
            stream.current.capacity() <= posting_codec::BLOCK_LEN,
            "full multi-frame iteration must keep current buffer <= 128 postings, got {}",
            stream.current.capacity()
        );
    }

    // Tampering with frame 14's payload AFTER warm caching and recomputing the outer block
    // checksum must miss `verified_term_runs` and fail closed on both WAND and skip_to.
    cache.clear();
    let artifact_path = root.join(&fresh.manifest.artifact_file);
    let mut original = vec![0u8; block_len];
    {
        let mut file = fs::File::open(&artifact_path).unwrap();
        file.seek(SeekFrom::Start(block_offset)).unwrap();
        file.read_exact(&mut original).unwrap();
    }
    let split = split_posting_block(
        &original,
        fresh.manifest.generation,
        &fresh.manifest.blocks[block_idx],
    )
    .unwrap();
    let payload_start = original.len() - split.payload.len();
    let mut alpha_frame14_offset = None;
    dictionary_map(split.dictionary, |dict| {
        let (mut pos, df) = unpack_dictionary_value(dict.get("alpha").unwrap()).unwrap();
        let mut seen = 0u32;
        let mut idx = 0usize;
        while seen < df {
            let hdr = posting_codec::parse_header(&split.payload[pos..]).unwrap();
            if idx == 14 {
                alpha_frame14_offset = Some(pos);
                break;
            }
            pos += hdr.length;
            seen += hdr.count as u32;
            idx += 1;
        }
        Ok(())
    })
    .unwrap();
    let frame14_rel = alpha_frame14_offset.expect("alpha must have frame 14");
    let mut mutated = original;
    mutated[payload_start + frame14_rel + 32] ^= 0xff;
    Arc::get_mut(&mut fresh).unwrap().manifest.blocks[block_idx].checksum = checksum(&mutated);
    {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .open(&artifact_path)
            .unwrap();
        file.seek(SeekFrom::Start(block_offset)).unwrap();
        file.write_all(&mutated).unwrap();
        file.sync_data().unwrap();
    }
    let err = fresh
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: fresh.config.max_term_bytes,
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
        .expect(
            "mutated block with recomputed checksum must invalidate warm entry and fail closed",
        );
    assert!(
        err.to_string().contains("invalid lexical posting frame"),
        "unexpected error: {err}"
    );
    {
        let encoded = RefCell::new(PostingReadBuffer::default());
        let mut stream = TermPostingStream::new(&fresh, "alpha", &encoded);
        let err = stream
            .skip_to(1_950)
            .expect_err("skip_to past mutated frame 14 must fail closed");
        assert!(
            err.to_string().contains("invalid lexical posting frame"),
            "unexpected error: {err}"
        );
    }

    drop(fresh);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}
