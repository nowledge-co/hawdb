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
                                changes,
                                config.max_term_bytes,
                                Some(rank_window),
                                None,
                                false,
                                allowed,
                            )
                            .unwrap();
                        let pruned = reader
                            .score_with_term_limit_and_statistics(
                                &terms,
                                changes,
                                config.max_term_bytes,
                                Some(rank_window),
                                None,
                                true,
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

    // Direct multi-frame LXP1 payload test: 4 frames x 128 postings = 512 postings
    // in a single payload; seeking to ordinal 400 skips frames 0..3 by header alone.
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
    let encoded = RefCell::new(PostingReadBuffer::default());
    let mut stream = TermPostingStream::new(&reader, "alpha", &encoded);
    let mut active = ActivePostingBlock {
        block_idx: 0,
        document_frequency: 512,
        decoded_count: 0,
        next_frame_offset: 0,
        previous_ordinal: None,
        shared_dictionary: None,
    };
    assert!(stream
        .decode_next_frame_from_payload(&multi_frame_payload, &mut active, 400)
        .unwrap());
    assert_eq!(stream.blocks_skipped, 3);
    assert_eq!(stream.postings_visited, 128);
    assert_eq!(
        stream.bounds,
        Some(PostingBlockBounds {
            last: 511,
            max_tf: 4,
        })
    );
    drop(stream);
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}
