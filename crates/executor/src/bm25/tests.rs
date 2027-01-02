// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }
}

struct Block {
    postings: Vec<(u64, u64)>,
    bounds: Bm25Block,
}

/// An in-memory posting list split into blocks, counting what it decodes.
struct Cursor<'a> {
    blocks: &'a [Block],
    hint: usize,
    position: Option<u64>,
    exact: Option<(usize, usize)>,
    /// The block whose postings are decoded, as a real cursor caches it.
    loaded: Option<usize>,
    decoded: &'a std::cell::Cell<u64>,
    decoded_postings: &'a std::cell::Cell<u64>,
    block_at_calls: &'a std::cell::Cell<u64>,
    max_threshold_seen: &'a std::cell::Cell<f64>,
}

impl<'a> Cursor<'a> {
    fn new(
        blocks: &'a [Block],
        decoded: &'a std::cell::Cell<u64>,
        decoded_postings: &'a std::cell::Cell<u64>,
        block_at_calls: &'a std::cell::Cell<u64>,
        max_threshold_seen: &'a std::cell::Cell<f64>,
    ) -> Self {
        Self {
            blocks,
            hint: 0,
            position: blocks.first().map(|_| 0),
            exact: None,
            loaded: None,
            decoded,
            decoded_postings,
            block_at_calls,
            max_threshold_seen,
        }
    }

    fn block_index(&mut self, target: u64) -> Option<usize> {
        while self.hint < self.blocks.len() && self.blocks[self.hint].bounds.last < target {
            self.hint += 1;
        }
        (self.hint < self.blocks.len()).then_some(self.hint)
    }
}

impl Bm25PostingCursor for Cursor<'_> {
    fn position(&self) -> Option<u64> {
        self.position
    }

    fn is_exact(&self) -> bool {
        self.exact.is_some()
    }

    fn block_at(&mut self, target: u64) -> Result<Option<Bm25Block>> {
        self.block_at_calls.set(self.block_at_calls.get() + 1);
        Ok(self
            .block_index(target)
            .map(|index| self.blocks[index].bounds))
    }

    fn skip_to(&mut self, target: u64) -> Result<()> {
        let Some(position) = self.position else {
            return Ok(());
        };
        if target <= position {
            return Ok(());
        }
        self.exact = None;
        self.position = self.block_index(target).map(|_| target);
        Ok(())
    }

    fn materialize(&mut self) -> Result<()> {
        let Some(position) = self.position else {
            return Ok(());
        };
        let Some(block) = self.block_index(position) else {
            self.position = None;
            return Ok(());
        };
        if self.loaded != Some(block) {
            self.loaded = Some(block);
            self.decoded.set(self.decoded.get() + 1);
            self.decoded_postings
                .set(self.decoded_postings.get() + self.blocks[block].postings.len() as u64);
        }
        let postings = &self.blocks[block].postings;
        let index = postings.partition_point(|(ordinal, _)| *ordinal < position);
        self.position = Some(postings[index].0);
        self.exact = Some((block, index));
        Ok(())
    }

    fn current(&self) -> Result<(u64, Bm25Block)> {
        let (block, index) = self.exact.expect("materialized");
        Ok((
            self.blocks[block].postings[index].1,
            self.blocks[block].bounds,
        ))
    }

    fn competitive_threshold(&mut self, threshold: f64) {
        if threshold > self.max_threshold_seen.get() {
            self.max_threshold_seen.set(threshold);
        }
    }
}

struct Documents<'a> {
    lengths: &'a [u64],
    keys: &'a [Vec<u8>],
    admitted: isize,
}

impl Bm25Documents for Documents<'_> {
    fn length(&mut self, ordinal: u64) -> Result<u64> {
        Ok(self.lengths[ordinal as usize])
    }

    fn key(&mut self, ordinal: u64) -> Result<&[u8]> {
        Ok(&self.keys[ordinal as usize])
    }

    fn checkpoint(&mut self) -> Result<()> {
        Ok(())
    }

    fn admit(&mut self, bytes: usize) -> Result<()> {
        self.admitted += bytes as isize;
        Ok(())
    }

    fn release(&mut self, bytes: usize) {
        self.admitted -= bytes as isize;
    }
}

struct Corpus {
    lengths: Vec<u64>,
    keys: Vec<Vec<u8>>,
    /// Per term, ordinal-sorted `(ordinal, frequency)`.
    postings: Vec<Vec<(u64, u64)>>,
}

impl Corpus {
    fn blocks(&self, term: usize, size: usize, rng: &mut Rng, loose: bool) -> Vec<Block> {
        self.postings[term]
            .chunks(size.max(1))
            .map(|chunk| {
                let min_length = chunk
                    .iter()
                    .map(|(ordinal, _)| self.lengths[*ordinal as usize])
                    .min()
                    .unwrap();
                Block {
                    postings: chunk.to_vec(),
                    bounds: Bm25Block {
                        last: chunk.last().unwrap().0,
                        max_frequency: chunk.iter().map(|(_, tf)| *tf).max().unwrap(),
                        // Maintenance keeps a conservative minimum length.
                        min_length: if loose {
                            1 + rng.below(min_length)
                        } else {
                            min_length
                        },
                    },
                }
            })
            .collect()
    }

    fn average(&self) -> f64 {
        self.lengths.iter().sum::<u64>() as f64 / self.lengths.len() as f64
    }

    fn idf(&self, term: usize) -> f64 {
        idf(self.lengths.len() as u64, self.postings[term].len() as u64)
    }

    /// Brute force: every document's score summed in query-term order.
    fn oracle(&self, query: &[usize], k: usize) -> Vec<Bm25Hit> {
        let average = self.average();
        let mut scores = std::collections::BTreeMap::<u64, f64>::new();
        for &term in query {
            let idf = self.idf(term);
            for &(ordinal, frequency) in &self.postings[term] {
                let length = self.lengths[ordinal as usize];
                *scores.entry(ordinal).or_insert(0.0) +=
                    term_score(idf, frequency as f64, length as f64, average);
            }
        }
        let mut hits = scores
            .into_iter()
            .map(|(ordinal, score)| Bm25Hit {
                ordinal,
                key: self.keys[ordinal as usize].clone(),
                score,
            })
            .collect::<Vec<_>>();
        hits.sort_by(|left, right| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| left.key.cmp(&right.key))
        });
        hits.truncate(k);
        hits
    }
}

fn random_corpus(rng: &mut Rng, documents: usize, vocabulary: usize) -> Corpus {
    let mut postings = vec![Vec::new(); vocabulary];
    let mut lengths = Vec::with_capacity(documents);
    let mut keys = Vec::with_capacity(documents);
    for ordinal in 0..documents as u64 {
        let mut length = 0;
        // Zipf-like: low term ids are common. A few documents repeat a term.
        for (term, list) in postings.iter_mut().enumerate() {
            if rng.below(term as u64 + 2) == 0 {
                let frequency = if rng.below(8) == 0 {
                    1 + rng.below(9)
                } else {
                    1 + rng.below(2)
                };
                list.push((ordinal, frequency));
                length += frequency;
            }
        }
        lengths.push(length + rng.below(20));
        // Keys are unique, like primary keys, but unrelated to ordinals, so
        // equal scores are ordered by key rather than by ordinal.
        let mut key = rng.below(documents as u64 * 4).to_be_bytes().to_vec();
        key.extend_from_slice(&ordinal.to_be_bytes());
        keys.push(key);
    }
    for length in &mut lengths {
        *length = (*length).max(1);
    }
    Corpus {
        lengths,
        keys,
        postings,
    }
}

fn run_with_metrics(
    corpus: &Corpus,
    query: &[usize],
    k: usize,
    block_size: usize,
    rng: &mut Rng,
    loose: bool,
) -> (Bm25TopK, u64, u64, u64) {
    let blocks = query
        .iter()
        .map(|&term| corpus.blocks(term, block_size, rng, loose))
        .collect::<Vec<_>>();
    let decoded = std::cell::Cell::new(0);
    let postings = std::cell::Cell::new(0);
    let block_at_calls = std::cell::Cell::new(0);
    let max_threshold = std::cell::Cell::new(f64::NEG_INFINITY);
    let average = corpus.average();
    let mut terms = query
        .iter()
        .zip(&blocks)
        .map(|(&term, blocks)| {
            let idf = corpus.idf(term);
            Bm25Term {
                cursor: Cursor::new(blocks, &decoded, &postings, &block_at_calls, &max_threshold),
                idf,
                max_bound: blocks.iter().fold(0.0, |bound: f64, block| {
                    bound.max(term_upper_bound(
                        idf,
                        block.bounds.max_frequency,
                        block.bounds.min_length,
                        average,
                    ))
                }),
            }
        })
        .collect::<Vec<_>>();
    let mut documents = Documents {
        lengths: &corpus.lengths,
        keys: &corpus.keys,
        admitted: 0,
    };
    let top = block_max_wand(&mut terms, average, k, &mut documents).unwrap();
    assert!(documents.admitted >= 0);
    (top, decoded.get(), postings.get(), block_at_calls.get())
}

fn run(
    corpus: &Corpus,
    query: &[usize],
    k: usize,
    block_size: usize,
    rng: &mut Rng,
    loose: bool,
) -> (Bm25TopK, u64, u64) {
    let (top, decoded, postings, _) = run_with_metrics(corpus, query, k, block_size, rng, loose);
    (top, decoded, postings)
}

fn assert_bit_exact(actual: &[Bm25Hit], expected: &[Bm25Hit]) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.ordinal, expected.ordinal);
        assert_eq!(actual.key, expected.key);
        assert_eq!(actual.score.to_bits(), expected.score.to_bits());
    }
}

/// A small fixed corpus: three terms of different densities over 40
/// documents of varying length, with repeated terms and keys unrelated to
/// ordinals (so equal scores order by key).
fn fixed_corpus() -> Corpus {
    let documents = 40u64;
    let mut postings = vec![Vec::new(); 3];
    let mut lengths = Vec::new();
    for ordinal in 0..documents {
        let mut length = 2 + ordinal % 7;
        for (term, list) in postings.iter_mut().enumerate() {
            let every = [1, 3, 7][term];
            if ordinal % every == 0 {
                let frequency = 1 + (ordinal / every) % [1, 3, 4][term];
                list.push((ordinal, frequency));
                length += frequency;
            }
        }
        lengths.push(length);
    }
    Corpus {
        lengths,
        keys: (0..documents)
            .map(|ordinal| [((ordinal * 17) % 41) as u8, ordinal as u8].to_vec())
            .collect(),
        postings,
    }
}

#[test]
fn block_max_wand_returns_nothing_for_empty_input() {
    let corpus = fixed_corpus();
    let mut rng = Rng(1);
    // No query terms, k = 0, and a term without postings.
    assert!(run(&corpus, &[], 5, 4, &mut rng, false).0.hits.is_empty());
    assert!(run(&corpus, &[0, 1], 0, 4, &mut rng, false)
        .0
        .hits
        .is_empty());
    let empty = Corpus {
        postings: vec![Vec::new()],
        ..fixed_corpus()
    };
    assert!(run(&empty, &[0], 5, 4, &mut rng, false).0.hits.is_empty());
}

#[test]
fn block_max_wand_is_exact_at_block_boundaries() {
    // Blocks of one posting, a size that splits each list unevenly, and one
    // block per list; k below, at and beyond a block and the match count.
    let corpus = fixed_corpus();
    let mut rng = Rng(2);
    let mut check = |query: &[usize], k, block_size| {
        let (top, _, _) = run(&corpus, query, k, block_size, &mut rng, false);
        assert_bit_exact(&top.hits, &corpus.oracle(query, k));
    };
    check(&[0], 1, 1);
    check(&[1, 2], 3, 3);
    check(&[0, 1, 2], 8, 7);
    check(&[0, 1, 2], 41, 64);
}

#[test]
fn block_max_wand_is_exact_with_loose_length_bounds() {
    // Maintenance may leave a block's minimum length below its documents'
    // (after deletes or updates): bounds only loosen, results stay exact.
    let corpus = fixed_corpus();
    let mut rng = Rng(3);
    for (query, k) in [(vec![0], 1), (vec![1, 2], 5), (vec![0, 1, 2], 12)] {
        let (top, _, _) = run(&corpus, &query, k, 3, &mut rng, true);
        assert_bit_exact(&top.hits, &corpus.oracle(&query, k));
    }
}

/// One generated case: a random corpus, query, `k` and block size, compared
/// with the brute-force ranking. Every case derives from its own seed, which
/// the failure message names; replay it with `generated_case(seed)`.
fn generated_case(seed: u64) {
    let mut rng = Rng(seed | 1);
    let documents = 1 + rng.below(300) as usize;
    let vocabulary = 1 + rng.below(12) as usize;
    let corpus = random_corpus(&mut rng, documents, vocabulary);
    let mut query = (0..1 + rng.below(5) as usize)
        .map(|_| rng.below(vocabulary as u64) as usize)
        .filter(|&term| !corpus.postings[term].is_empty())
        .collect::<Vec<_>>();
    query.sort_unstable();
    query.dedup();
    let k = 1 + rng.below(documents as u64 + 2) as usize;
    let block_size = 1 + rng.below(9) as usize;
    let loose = rng.below(3) == 0;
    let (top, _, _) = run(&corpus, &query, k, block_size, &mut rng, loose);
    let expected = corpus.oracle(&query, k);
    let context = format!("seed {seed:#x}: query {query:?} k={k} block_size={block_size}");
    assert_eq!(top.hits.len(), expected.len(), "{context}");
    for (actual, expected) in top.hits.iter().zip(&expected) {
        assert_eq!(
            (actual.ordinal, &actual.key, actual.score.to_bits()),
            (expected.ordinal, &expected.key, expected.score.to_bits()),
            "{context}"
        );
    }
}

/// The generated differential campaign. Manual only, not part of ordinary
/// unit runs or CI: `cargo test --locked -p hawdb-executor --lib
/// bm25::tests::block_max_wand_generated_campaign -- --ignored`.
#[test]
#[ignore = "explicit local differential campaign"]
fn block_max_wand_generated_campaign() {
    let mut seeds = Rng(0x9e37_79b9_7f4a_7c15);
    for _ in 0..400 {
        generated_case(seeds.next());
    }
}

#[test]
fn block_max_wand_handles_ties_and_identical_documents_by_key() {
    // Every document is identical: the ranking is the key order alone.
    let documents = 500;
    let corpus = Corpus {
        lengths: vec![3; documents],
        keys: (0..documents as u64)
            .map(|ordinal| ((ordinal * 7919) % 1009).to_be_bytes().to_vec())
            .collect(),
        postings: vec![(0..documents as u64).map(|ordinal| (ordinal, 2)).collect()],
    };
    let mut rng = Rng(7);
    for k in [1, 2, 17, 128, 499, 500, 600] {
        let (top, _, _) = run(&corpus, &[0], k, 16, &mut rng, false);
        assert_bit_exact(&top.hits, &corpus.oracle(&[0], k));
    }
}

#[test]
fn block_max_wand_visits_a_small_fraction_for_one_row_on_a_large_corpus() {
    // 100,000 documents: a term in every document, usually once; a few
    // documents repeat it. Top-1 must not decode the whole posting list.
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let documents = 100_000u64;
    let mut common = Vec::new();
    let mut rare = Vec::new();
    let mut lengths = Vec::new();
    for ordinal in 0..documents {
        let frequency = if rng.below(2_000) == 0 {
            5 + rng.below(20)
        } else {
            1
        };
        common.push((ordinal, frequency));
        if rng.below(50) == 0 {
            rare.push((ordinal, 1 + rng.below(2)));
        }
        lengths.push(20 + rng.below(30) + frequency);
    }
    let corpus = Corpus {
        lengths,
        keys: (0..documents)
            .map(|ordinal| ordinal.to_be_bytes().to_vec())
            .collect(),
        postings: vec![common, rare],
    };
    let total_blocks = documents.div_ceil(128);
    for (query, k) in [
        (vec![0], 1),
        (vec![0], 10),
        (vec![0, 1], 1),
        (vec![0, 1], 10),
    ] {
        let (top, decoded, postings) = run(&corpus, &query, k, 128, &mut rng, false);
        assert_bit_exact(&top.hits, &corpus.oracle(&query, k));
        let total_postings: u64 = query
            .iter()
            .map(|&term| corpus.postings[term].len() as u64)
            .sum();
        eprintln!(
            "MEASURE query {query:?} k={k}: scored {} documents, decoded {postings} of {total_postings} postings, {decoded} of {total_blocks} blocks",
            top.stats.documents_scored
        );
        // The union is every document; only a fraction is scored.
        assert!(
            top.stats.documents_scored * if k == 1 { 20 } else { 4 } < documents,
            "query {query:?} k={k}: scored {} documents",
            top.stats.documents_scored
        );
        if query.len() == 1 {
            // Alone, the dense term's blocks are skipped without decoding.
            assert!(
                postings * if k == 1 { 20 } else { 4 } < total_postings,
                "query {query:?} k={k}: decoded {postings} of {total_postings} postings, {decoded} of {total_blocks} blocks"
            );
        }
        assert!(top.stats.block_skips > 0);
    }
}

#[test]
fn shared_scorer_matches_the_reference_formula() {
    let idf = idf(10, 3);
    assert_eq!(idf.to_bits(), (7.5f64 / 3.5).ln_1p().to_bits());
    let score = term_score(idf, 2.0, 7.0, 5.0);
    let reference =
        idf * (2.0 * (BM25_K1 + 1.0)) / (2.0 + BM25_K1 * (1.0 - BM25_B + BM25_B * 7.0 / 5.0));
    assert_eq!(score.to_bits(), reference.to_bits());
    assert!(term_upper_bound(idf, 2, 7, 5.0) > score);
    assert!(term_upper_bound(idf, 3, 1, 5.0) > term_score(idf, 3.0, 1.0, 5.0));
}

#[test]
fn block_max_wand_reuses_unprunable_window_and_per_term_block_bounds() {
    // 512 identical-scoring documents across 2 terms, 64 docs per block (8
    // blocks per term). Once the k=8 heap fills, every remaining block is
    // unprunable because equal scores tie-break by key; caching must keep
    // block_at calls bounded by one lookup per block per term.
    let documents = 512usize;
    let block_size = 64usize;
    let corpus = Corpus {
        lengths: vec![5; documents],
        keys: (0..documents as u64)
            .map(|ordinal| ((ordinal * 7919) % 1009).to_be_bytes().to_vec())
            .collect(),
        postings: vec![
            (0..documents as u64).map(|ordinal| (ordinal, 2)).collect(),
            (0..documents as u64).map(|ordinal| (ordinal, 2)).collect(),
        ],
    };
    let mut rng = Rng(11);
    let (top, _, _, block_at_calls) =
        run_with_metrics(&corpus, &[0, 1], 8, block_size, &mut rng, false);
    assert_bit_exact(&top.hits, &corpus.oracle(&[0, 1], 8));
    assert_eq!(top.stats.documents_scored, documents as u64);
    let blocks_per_term = (documents / block_size) as u64;
    // Without window/block caching, 504 post-fill documents * 2 terms would
    // make > 1,000 block_at calls. With caching, at most 1 lookup per block
    // per term (16 total).
    assert!(
        block_at_calls <= blocks_per_term * 2,
        "expected <= {} block_at calls across {} documents, got {block_at_calls}",
        blocks_per_term * 2,
        documents
    );
}

#[test]
fn block_max_wand_rechecks_window_when_floor_rises_or_group_shrinks() {
    // Term 0 spans 400 documents (block size 64); term 1 only appears in the
    // first 10 documents with high frequency, raising the k=5 heap floor well
    // above term 0's single-term upper bound. Once term 1 exhausts mid-block
    // (after ordinal 9 inside term 0's first block [0..63]), the pivot group
    // shrinks to {term 0} and must invalidate the cached unprunable window and
    // skip the remaining blocks.
    let documents = 400usize;
    let mut lengths = vec![20u64; documents];
    let term0: Vec<(u64, u64)> = (0..documents as u64)
        .map(|ordinal| {
            let tf = if ordinal < 10 { 2 } else { 1 };
            (ordinal, tf)
        })
        .collect();
    let term1: Vec<(u64, u64)> = (0..10u64).map(|ordinal| (ordinal, 8)).collect();
    lengths[..10].fill(10);
    let corpus = Corpus {
        lengths,
        keys: (0..documents as u64)
            .map(|ordinal| ordinal.to_be_bytes().to_vec())
            .collect(),
        postings: vec![term0, term1],
    };
    let mut rng = Rng(19);
    let (top, decoded, _, _) = run_with_metrics(&corpus, &[0, 1], 5, 64, &mut rng, false);
    assert_bit_exact(&top.hits, &corpus.oracle(&[0, 1], 5));
    assert!(top.stats.block_skips > 0 || top.stats.terminated_early);
    assert!(
        top.stats.documents_scored < 64,
        "shrinking pivot group should prune remaining docs, scored {}",
        top.stats.documents_scored
    );
    assert!(decoded <= 3, "decoded {decoded} blocks");
}

#[test]
fn term_upper_bound_and_accumulated_bounds_stay_strict_under_extreme_floats() {
    // Zero-IDF or zero-frequency stays 0.0 (never bumped to a positive subnormal).
    assert_eq!(term_upper_bound(0.0, 5, 1, 10.0), 0.0);
    assert_eq!(term_upper_bound(1.5, 0, 1, 10.0), 0.0);

    // Tiny positive subnormal scores still get a strictly greater upper bound
    // via .next_up(), where multiplicative margin alone would round back down.
    let subnormal_idf = f64::from_bits(1);
    let subnormal_score = term_score(subnormal_idf, 1.0, 1.0, 1.0);
    assert!(subnormal_score > 0.0);
    assert!(term_upper_bound(subnormal_idf, 1, 1, 1.0) > subnormal_score);

    let min_pos_score = term_score(f64::MIN_POSITIVE, 1.0, 1.0, 1.0);
    assert!(term_upper_bound(f64::MIN_POSITIVE, 1, 1, 1.0) > min_pos_score);

    // Extreme magnitude disparity in add_upper_bound never drops a tiny term.
    let huge = 1e16_f64;
    let tiny = 1e-16_f64;
    assert_eq!(huge + tiny, huge);
    assert!(add_upper_bound(huge, tiny) > huge);

    // Competitive thresholds under extreme IDF disparity must stay conservative
    // (<= floor - sum_other_max_bounds) and preserve bit-exact top-k.
    let blocks_huge = vec![Block {
        postings: (0..20u64).map(|o| (o, 1)).collect(),
        bounds: Bm25Block {
            last: 19,
            max_frequency: 1,
            min_length: 1,
        },
    }];
    let blocks_tiny = vec![Block {
        postings: (0..20u64).map(|o| (o, 1)).collect(),
        bounds: Bm25Block {
            last: 19,
            max_frequency: 1,
            min_length: 1,
        },
    }];
    let idf_huge = 1e6_f64;
    let idf_tiny = 1e-9_f64;
    let average = 5.0;
    let max_huge = term_upper_bound(idf_huge, 1, 1, average);
    let max_tiny = term_upper_bound(idf_tiny, 1, 1, average);

    let decoded = std::cell::Cell::new(0);
    let postings = std::cell::Cell::new(0);
    let block_at_calls = std::cell::Cell::new(0);
    let huge_threshold = std::cell::Cell::new(f64::NEG_INFINITY);
    let tiny_threshold = std::cell::Cell::new(f64::NEG_INFINITY);
    let mut terms = vec![
        Bm25Term {
            cursor: Cursor::new(
                &blocks_huge,
                &decoded,
                &postings,
                &block_at_calls,
                &huge_threshold,
            ),
            idf: idf_huge,
            max_bound: max_huge,
        },
        Bm25Term {
            cursor: Cursor::new(
                &blocks_tiny,
                &decoded,
                &postings,
                &block_at_calls,
                &tiny_threshold,
            ),
            idf: idf_tiny,
            max_bound: max_tiny,
        },
    ];
    let lengths = vec![5u64; 20];
    let keys: Vec<Vec<u8>> = (0..20u64).map(|o| o.to_be_bytes().to_vec()).collect();
    let mut documents = Documents {
        lengths: &lengths,
        keys: &keys,
        admitted: 0,
    };
    let top = block_max_wand(&mut terms, average, 3, &mut documents).unwrap();
    assert_eq!(top.hits.len(), 3);
    assert_eq!(
        top.hits.iter().map(|h| h.ordinal).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    let expected_score =
        term_score(idf_huge, 1.0, 5.0, average) + term_score(idf_tiny, 1.0, 5.0, average);
    for hit in &top.hits {
        assert_eq!(hit.score.to_bits(), expected_score.to_bits());
    }
    // Threshold sent to tiny term must be strictly <= (floor - max_huge).
    assert!(tiny_threshold.get() < expected_score - max_huge);
    // Threshold sent to huge term must be strictly <= (floor - max_tiny).
    assert!(huge_threshold.get() < expected_score - max_tiny);
}

#[test]
fn wide_query_frequent_heap_updates_match_oracle_bit_for_bit() {
    // Exercise both the inline u64 GroupMask path (<= 64 terms) and the wide
    // word-packed GroupMask fallback (> 64 terms) with monotonically rising
    // frequencies across 384 docs forcing frequent top-k heap floor updates.
    let documents = 384usize;
    for term_count in [64usize, 72usize] {
        let mut postings = vec![Vec::new(); term_count];
        for ordinal in 0..documents as u64 {
            let tf = 1 + (ordinal / 16);
            for (term_idx, list) in postings.iter_mut().enumerate() {
                if (ordinal as usize + term_idx).is_multiple_of(3) {
                    list.push((ordinal, tf));
                }
            }
        }
        let corpus = Corpus {
            lengths: vec![32; documents],
            keys: (0..documents as u64)
                .map(|o| o.to_be_bytes().to_vec())
                .collect(),
            postings,
        };
        let query: Vec<usize> = (0..term_count).collect();
        let mut rng = Rng(42 + term_count as u64);
        let (top, _, _, _) = run_with_metrics(&corpus, &query, 10, 32, &mut rng, false);
        assert_bit_exact(&top.hits, &corpus.oracle(&query, 10));
        assert!(
            top.stats.heap_insertions > 40,
            "term_count={term_count}: expected frequent heap floor updates, got {}",
            top.stats.heap_insertions
        );
    }
}

struct FilteredDocuments<'a> {
    inner: Documents<'a>,
    allowed: &'a [u64],
    pos: usize,
}

impl Bm25Documents for FilteredDocuments<'_> {
    fn length(&mut self, ordinal: u64) -> Result<u64> {
        self.inner.length(ordinal)
    }

    fn key(&mut self, ordinal: u64) -> Result<&[u8]> {
        self.inner.key(ordinal)
    }

    fn checkpoint(&mut self) -> Result<()> {
        self.inner.checkpoint()
    }

    fn admit(&mut self, bytes: usize) -> Result<()> {
        self.inner.admit(bytes)
    }

    fn release(&mut self, bytes: usize) {
        self.inner.release(bytes)
    }

    fn next_allowed_ordinal(&mut self, ordinal: u64) -> Result<Option<u64>> {
        let rel = self.allowed[self.pos..].partition_point(|&allowed| allowed < ordinal);
        self.pos += rel;
        Ok(self.allowed.get(self.pos).copied())
    }
}

#[test]
fn block_max_wand_pre_filter_matches_oracle_bit_for_bit_and_skips_unmatched_pivots() {
    let documents = 1024usize;
    let mut postings = vec![Vec::new(); 4];
    for ordinal in 0..documents as u64 {
        let tf = 1 + (ordinal % 5);
        for (term_idx, list) in postings.iter_mut().enumerate() {
            if (ordinal as usize + term_idx).is_multiple_of(term_idx + 1) {
                list.push((ordinal, tf));
            }
        }
    }
    let lengths: Vec<u64> = (0..documents as u64).map(|o| 8 + (o % 32)).collect();
    let keys: Vec<Vec<u8>> = (0..documents as u64)
        .map(|o| o.to_be_bytes().to_vec())
        .collect();
    let corpus = Corpus {
        lengths: lengths.clone(),
        keys: keys.clone(),
        postings,
    };
    let average = corpus.lengths.iter().copied().sum::<u64>() as f64 / corpus.lengths.len() as f64;
    let query = [0usize, 1, 2, 3];
    // Sparse allowed set (~2% selectivity) plus an empty allowed set.
    let sparse_allowed: Vec<u64> = (0..documents as u64).filter(|o| o % 53 == 7).collect();
    for allowed in [sparse_allowed.as_slice(), &[]] {
        let decoded = std::cell::Cell::new(0u64);
        let decoded_postings = std::cell::Cell::new(0u64);
        let block_at_calls = std::cell::Cell::new(0u64);
        let max_threshold = std::cell::Cell::new(f64::NEG_INFINITY);
        let blocks: Vec<Vec<Block>> = query
            .iter()
            .map(|&term| {
                corpus.postings[term]
                    .chunks(32)
                    .map(|chunk| {
                        let min_length = chunk
                            .iter()
                            .map(|&(ordinal, _)| corpus.lengths[ordinal as usize])
                            .min()
                            .unwrap();
                        let max_frequency = chunk.iter().map(|&(_, tf)| tf).max().unwrap();
                        Block {
                            postings: chunk.to_vec(),
                            bounds: Bm25Block {
                                last: chunk.last().unwrap().0,
                                max_frequency,
                                min_length,
                            },
                        }
                    })
                    .collect()
            })
            .collect();
        let mut terms: Vec<Bm25Term<Cursor<'_>>> = query
            .iter()
            .enumerate()
            .map(|(i, &term)| {
                let term_idf = idf(documents as u64, corpus.postings[term].len() as u64);
                let max_bound = blocks[i].iter().fold(0.0f64, |acc, block| {
                    acc.max(term_upper_bound(
                        term_idf,
                        block.bounds.max_frequency,
                        block.bounds.min_length,
                        average,
                    ))
                });
                Bm25Term {
                    cursor: Cursor::new(
                        &blocks[i],
                        &decoded,
                        &decoded_postings,
                        &block_at_calls,
                        &max_threshold,
                    ),
                    idf: term_idf,
                    max_bound,
                }
            })
            .collect();
        let mut docs = FilteredDocuments {
            inner: Documents {
                lengths: &lengths,
                keys: &keys,
                admitted: 0,
            },
            allowed,
            pos: 0,
        };
        let top = block_max_wand(&mut terms, average, 5, &mut docs).unwrap();
        let mut expected: Vec<Bm25Hit> = corpus
            .oracle(&query, documents)
            .into_iter()
            .filter(|hit| allowed.binary_search(&hit.ordinal).is_ok())
            .collect();
        expected.truncate(5);
        assert_bit_exact(&top.hits, &expected);
        if allowed.is_empty() {
            assert_eq!(top.stats.documents_scored, 0);
            assert_eq!(decoded.get(), 0);
            assert!(top.stats.terminated_early);
        } else {
            assert!(top.stats.filter_skips > 0);
            assert!(
                top.stats.documents_scored <= allowed.len() as u64,
                "scored {} > allowed {}",
                top.stats.documents_scored,
                allowed.len()
            );
        }
    }
}
