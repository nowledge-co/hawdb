// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};

fn terms() -> BTreeSet<String> {
    ["rare", "storage", "unique0007", "unique1000", "absent"]
        .into_iter()
        .map(str::to_owned)
        .collect()
}

struct Observation {
    scores: Vec<(String, u64)>,
    matches: usize,
    postings: u64,
    posting_bytes: u64,
    peak: usize,
}

fn observe(reader: &LexicalProjectionReader, enabled: bool, budget: usize) -> Observation {
    let terms = terms();
    let task = RuntimeTaskContext::default();
    let grant = NonZeroUsize::new(budget).unwrap();
    let ledger = QueryMemoryLedger::new(grant);
    let account = ledger.account(QueryMemoryClass::ExternalRead, "posting cache test", grant);
    let context = QueryContext {
        memory: &account,
        task: &task,
        execution: None,
        io_scope: None,
    };
    let cache = PostingBlockCache::new(if enabled { budget } else { 0 });
    let statistics = AccountedCorpusStatistics::aggregate_cached(
        [reader],
        &terms,
        reader.config.max_term_bytes,
        context,
        Some(&cache),
    )
    .unwrap();
    let delta = LexicalMiniDelta::default();
    let report = reader
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reader.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: Some(&statistics.statistics),
                prune_blocks: false,
                context: Some(context),
                posting_cache: Some(&cache),
            },
            |id| Ok(!id.ends_with("0007")),
        )
        .unwrap();
    let observation = Observation {
        scores: report
            .report
            .scores
            .iter()
            .map(|(id, score)| (id.clone(), score.to_bits()))
            .collect(),
        matches: report.report.matching_document_count,
        postings: report.report.postings_visited,
        posting_bytes: report.report.bytes_read - report.report.document_bytes_read,
        peak: ledger.snapshot().peak_bytes,
    };
    drop(report);
    drop(statistics);
    drop(cache);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    observation
}

#[test]
fn statistics_and_scoring_share_verified_blocks_without_changing_hits() {
    let root = projection_root("query-posting-cache");
    fs::create_dir_all(&root).unwrap();
    let reader = super::block_ranges::many_block_reader(&root);
    let baseline = observe(&reader, false, 16 * 1024 * 1024);
    let cached = observe(&reader, true, 16 * 1024 * 1024);
    assert_eq!(cached.scores, baseline.scores);
    assert_eq!(cached.matches, baseline.matches);
    assert_eq!(cached.postings, baseline.postings);
    assert!(baseline.posting_bytes > 0);
    assert_eq!(cached.posting_bytes, 0);
    // Optional cache ownership must yield to the former exact working budget.
    let tight = observe(&reader, true, baseline.peak);
    assert_eq!(tight.scores, baseline.scores);
    assert_eq!(tight.matches, baseline.matches);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn scoring_phase_cache_retains_blocks_within_headroom_for_multi_block_queries() {
    let root = projection_root("query-posting-cache-scoring");
    fs::create_dir_all(&root).unwrap();
    let reader = super::block_ranges::many_block_reader(&root);
    let terms = terms();
    let stats = reader
        .query_statistics(&terms, reader.config.max_term_bytes)
        .unwrap();
    let delta = LexicalMiniDelta::default();
    // Fresh cache (empty before scoring) with headroom > 0 must accept blocks
    // loaded during scoring instead of disabling caching in `prepare_scoring`.
    let cache = PostingBlockCache::new(16 * 1024 * 1024);
    let report = reader
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reader.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: Some(&stats),
                prune_blocks: false,
                context: None,
                posting_cache: Some(&cache),
            },
            |_| Ok(true),
        )
        .unwrap();
    // A second scoring pass reusing the same query-scoped cache hits cached blocks.
    let second = reader
        .score_terms_with_stable_filter(
            &terms,
            ScoringInputs {
                delta: &delta,
                max_term_bytes: reader.config.max_term_bytes,
                retained_score_limit: Some(10),
                complete_candidate_limit: None,
                global_statistics: Some(&stats),
                prune_blocks: false,
                context: None,
                posting_cache: Some(&cache),
            },
            |_| Ok(true),
        )
        .unwrap();
    assert_eq!(second.report.scores, report.report.scores);
    assert_eq!(
        second.report.bytes_read - second.report.document_bytes_read,
        0,
        "blocks retained during scoring must serve subsequent reads with zero posting I/O"
    );
    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn cached_block_identity_binds_reader_and_integrity_and_still_checks_cancellation() {
    let root = projection_root("query-posting-cache-identity");
    fs::create_dir_all(&root).unwrap();
    let reader = super::block_ranges::many_block_reader(&root);
    let cache = PostingBlockCache::new(16 * 1024 * 1024);
    let block = &reader.manifest.blocks[reader.posting_block_range("storage").start];
    let mut first = PostingReadBuffer::default();
    assert_eq!(
        first
            .read_cached(&reader, block, None, Some(&cache), None)
            .unwrap()
            .1,
        block.length
    );
    let mut second = PostingReadBuffer::default();
    assert_eq!(
        second
            .read_cached(&reader, block, None, Some(&cache), None)
            .unwrap()
            .1,
        0
    );
    let mut corrupt = block.clone();
    corrupt.checksum ^= 1;
    assert!(second
        .read_cached(&reader, &corrupt, None, Some(&cache), None)
        .is_err());
    let token = hawdb_core::RuntimeCancellationToken::new();
    let task = RuntimeTaskContext::without_deadline(token.clone());
    token.cancel();
    assert!(second
        .read_cached(&reader, block, Some(&task), Some(&cache), None)
        .is_err());
    let other_root = projection_root("query-posting-cache-other");
    fs::create_dir_all(&other_root).unwrap();
    let other = super::block_ranges::many_block_reader(&other_root);
    assert!(cache.get(&other, block).is_none());
    cache.clear();
    assert!(cache.get(&reader, block).is_none());
    fs::remove_dir_all(root).unwrap();
    fs::remove_dir_all(other_root).unwrap();
}

#[test]
fn reclaim_prefers_unborrowed_blocks_before_yielding_active_borrow() {
    let root = projection_root("query-posting-cache-reclaim-borrow");
    fs::create_dir_all(&root).unwrap();
    let reader = super::block_ranges::many_block_reader(&root);
    let mut posting_blocks = reader
        .manifest
        .blocks
        .iter()
        .filter(|block| block.kind == BlockKind::Postings);
    let block_a = posting_blocks
        .next()
        .expect("fixture must contain a first posting block");
    let block_b = posting_blocks
        .next()
        .expect("fixture must contain a second posting block");

    let budget = 16 * 1024 * 1024;
    let grant = NonZeroUsize::new(budget).unwrap();
    let ledger = QueryMemoryLedger::new(grant);
    let account = ledger.account(QueryMemoryClass::ExternalRead, "reclaim borrow test", grant);
    let task = RuntimeTaskContext::default();
    let context = QueryContext {
        memory: &account,
        task: &task,
        execution: None,
        io_scope: None,
    };
    let cache = PostingBlockCache::new(budget);
    let _reclaimer = cache.register_with_account(&account);

    // Populate two blocks in FIFO order (`block_a` oldest, `block_b` newer),
    // then drop the temporary read buffer so both sit unborrowed in cache.
    let mut reader_buf = PostingReadBuffer::default();
    reader_buf
        .read_cached(&reader, block_a, None, Some(&cache), Some(context))
        .unwrap();
    let used_after_a = ledger.snapshot().used_bytes;
    assert!(used_after_a > 0);
    reader_buf
        .read_cached(&reader, block_b, None, Some(&cache), Some(context))
        .unwrap();
    drop(reader_buf);
    let used_after_ab = ledger.snapshot().used_bytes;
    let block_b_bytes = used_after_ab - used_after_a;
    assert!(block_b_bytes > 0);

    // Hold an external shared borrow of the oldest block (`block_a`).
    let live_a = cache.get(&reader, block_a).expect("block_a cached");
    assert_eq!(Arc::strong_count(&live_a), 2);

    // Trigger a mandatory reservation that needs only `block_b`'s bytes back.
    // Pass 1 must reclaim the unborrowed `block_b` first and keep `block_a`
    // cached and charged.
    let reserve_for_b = budget - used_after_a;
    let lease_one = account.reserve(reserve_for_b).unwrap();
    assert!(
        cache.get(&reader, block_b).is_none(),
        "unborrowed block_b must be evicted first"
    );
    assert!(
        cache.get(&reader, block_a).is_some(),
        "actively borrowed block_a must stay cached when unborrowed entries suffice"
    );
    assert_eq!(Arc::strong_count(&live_a), 2);
    assert_eq!(ledger.snapshot().used_bytes, budget);

    // When mandatory admission needs the remaining bytes (modeling a tight
    // pre-admitted workspace during scoring), pass 2 yields `block_a`'s
    // optional cache lease while `live_a` remains valid until dropped.
    let lease_two = account.reserve(used_after_a).unwrap();
    assert!(cache.get(&reader, block_a).is_none());
    assert_eq!(Arc::strong_count(&live_a), 1);
    assert_eq!(ledger.snapshot().used_bytes, budget);

    drop(lease_two);
    drop(lease_one);
    drop(live_a);
    drop(cache);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn registered_reclaimer_preserves_budget_and_results_across_statistics_and_scoring() {
    let root = projection_root("query-posting-cache-registered-reclaimer");
    fs::create_dir_all(&root).unwrap();
    let reader = super::block_ranges::many_block_reader(&root);
    let baseline = observe(&reader, false, 16 * 1024 * 1024);

    for budget in [baseline.peak, baseline.peak + 512, 16 * 1024 * 1024] {
        let terms = terms();
        let task = RuntimeTaskContext::default();
        let grant = NonZeroUsize::new(budget).unwrap();
        let ledger = QueryMemoryLedger::new(grant);
        let account = ledger.account(
            QueryMemoryClass::ExternalRead,
            "registered reclaimer test",
            grant,
        );
        let context = QueryContext {
            memory: &account,
            task: &task,
            execution: None,
            io_scope: None,
        };
        let cache = PostingBlockCache::new(budget);
        let _reclaimer = cache.register_with_account(&account);

        let statistics = AccountedCorpusStatistics::aggregate_cached(
            [reader.as_ref()],
            &terms,
            reader.config.max_term_bytes,
            context,
            Some(&cache),
        )
        .unwrap();
        let delta = LexicalMiniDelta::default();
        let report = reader
            .score_terms_with_stable_filter(
                &terms,
                ScoringInputs {
                    delta: &delta,
                    max_term_bytes: reader.config.max_term_bytes,
                    retained_score_limit: Some(10),
                    complete_candidate_limit: None,
                    global_statistics: Some(&statistics.statistics),
                    prune_blocks: false,
                    context: Some(context),
                    posting_cache: Some(&cache),
                },
                |id| Ok(!id.ends_with("0007")),
            )
            .unwrap();
        let scores: Vec<(String, u64)> = report
            .report
            .scores
            .iter()
            .map(|(id, score)| (id.clone(), score.to_bits()))
            .collect();
        assert_eq!(scores, baseline.scores);
        assert_eq!(report.report.matching_document_count, baseline.matches);
        assert_eq!(report.report.postings_visited, baseline.postings);
        assert!(
            ledger.snapshot().peak_bytes <= budget,
            "peak {} exceeded budget {budget}",
            ledger.snapshot().peak_bytes
        );

        drop(report);
        drop(statistics);
        drop(_reclaimer);
        drop(cache);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    fs::remove_dir_all(root).unwrap();
}

#[test]
fn cache_limit_scales_up_to_8_mib_within_working_budget_headroom() {
    let small = PostingBlockCache::new(16 * 1024 * 1024);
    assert_eq!(small.limit_bytes(), 2 * 1024 * 1024);

    let medium = PostingBlockCache::new(64 * 1024 * 1024);
    assert_eq!(medium.limit_bytes(), 8 * 1024 * 1024);

    let large = PostingBlockCache::new(128 * 1024 * 1024);
    assert_eq!(large.limit_bytes(), 8 * 1024 * 1024);

    // `prepare_scoring` must clamp the effective limit to remaining headroom.
    large.prepare_scoring(126 * 1024 * 1024, 128 * 1024 * 1024);
    assert_eq!(large.effective_limit_bytes(), 2 * 1024 * 1024);
}

/// Builds a two-block-separated multi-frame fixture where `"alpha"` and
/// `"zeta"` live in distinct physical posting blocks (separated by filler
/// terms) and appear in every document so their ordinals interleave across all
/// `frame_count` 128-posting `LXP1` frames.
fn partial_cache_two_block_reader(root: &Path, frame_count: usize) -> Arc<LexicalProjectionReader> {
    let doc_count = frame_count * posting_codec::BLOCK_LEN;
    let analyzer = SearchAnalyzerLexicon::default();
    let alpha_tag = |prefix: &str, value: usize| -> String {
        let a = (b'a' + ((value / (26 * 26)) % 26) as u8) as char;
        let b = (b'a' + ((value / 26) % 26) as u8) as char;
        let c = (b'a' + (value % 26) as u8) as char;
        format!("{prefix}{a}{b}{c}")
    };
    let documents: Vec<_> = (0..doc_count)
        .map(|index| {
            // Pure-alphabetic filler pools (`m...` between `"alpha"` and
            // `"zeta"`, `zz...` after `"zeta"`) avoid digit-prefixed tokens
            // sorting ahead of `"alpha"` and keep `"alpha"` and `"zeta"` in
            // two distinct single-block runs of comparable compressed size.
            let extra = if index < 200 {
                let mid = (0..18)
                    .map(|slot| alpha_tag("mterm", index * 18 + slot))
                    .collect::<Vec<_>>()
                    .join(" ");
                let tail = if index < 150 {
                    (0..16)
                        .map(|slot| alpha_tag("zzterm", index * 16 + slot))
                        .collect::<Vec<_>>()
                        .join(" ")
                } else {
                    String::new()
                };
                format!(" {mid} {tail}")
            } else {
                String::new()
            };
            document(
                &format!("doc-{index:05}"),
                "",
                &format!("alpha zeta{extra}"),
            )
        })
        .collect();
    let config = LexicalProjectionConfig {
        target_block_bytes: NonZeroU64::new(224 * 1024).unwrap(),
        max_block_bytes: NonZeroU64::new(512 * 1024).unwrap(),
        pruning_min_postings: 128,
        ..Default::default()
    };
    LexicalProjectionWriter::new(config)
        .write(root, 1, None, 11, 13, documents.iter(), &analyzer)
        .unwrap()
}

#[test]
fn partial_cache_residency_bounds_full_block_reads_as_frame_count_grows() {
    let terms = BTreeSet::from(["alpha".to_owned(), "zeta".to_owned()]);
    let delta = LexicalMiniDelta::default();

    for frame_count in [4usize, 16usize] {
        let root = projection_root(&format!("partial-cache-residency-{frame_count}"));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let reader = partial_cache_two_block_reader(&root, frame_count);

        let alpha_blocks: Vec<_> = reader.posting_blocks("alpha").collect();
        let zeta_blocks: Vec<_> = reader.posting_blocks("zeta").collect();
        assert_eq!(
            alpha_blocks.len(),
            1,
            "alpha should stay in one multi-frame block (frames={frame_count})"
        );
        assert_eq!(
            zeta_blocks.len(),
            1,
            "zeta should stay in one multi-frame block (frames={frame_count})"
        );
        let block_a = alpha_blocks[0];
        let block_b = zeta_blocks[0];
        assert_ne!(
            block_a.block_id, block_b.block_id,
            "alpha and zeta must reside in distinct physical blocks"
        );
        let pair_bytes = block_a.length + block_b.length;
        let max_single = block_a.length.max(block_b.length) as usize;
        let sum_both = pair_bytes as usize;
        // Pick a cache limit that fits either block individually (including
        // `MAP_ENTRY_BYTES`) but cannot hold both blocks simultaneously.
        let single_entry_need = max_single + MAP_ENTRY_BYTES + 256;
        assert!(
            single_entry_need < sum_both,
            "fixture blocks must allow partial cache sizing: need={single_entry_need}, sum={sum_both}"
        );
        let partial_limit = (single_entry_need + sum_both) / 2;
        let partial_working = partial_limit * 8;

        // Verify the partial cache actually caches one block and evicts the other.
        let probe_cache = PostingBlockCache::new(partial_working);
        let mut probe_buf = PostingReadBuffer::default();
        let (_, _, shared_a) = probe_buf
            .read_cached_with_sharing(&reader, block_a, None, Some(&probe_cache), None)
            .unwrap();
        assert!(shared_a, "block A must fit in the partial cache");
        assert!(probe_cache.get(&reader, block_a).is_some());
        let (_, _, shared_b) = probe_buf
            .read_cached_with_sharing(&reader, block_b, None, Some(&probe_cache), None)
            .unwrap();
        assert!(shared_b, "block B must fit in the partial cache");
        assert!(
            probe_cache.get(&reader, block_a).is_none(),
            "inserting block B must evict block A under partial cache residency"
        );
        drop(probe_buf);
        drop(probe_cache);

        let stats = reader
            .query_statistics(&terms, reader.config.max_term_bytes)
            .unwrap();

        // 1. Exhaustive scoring (`prune_blocks: false`) under partial cache vs
        //    cache-disabled scoring.
        let uncached_exhaustive = reader
            .score_terms_with_stable_filter(
                &terms,
                ScoringInputs {
                    delta: &delta,
                    max_term_bytes: reader.config.max_term_bytes,
                    retained_score_limit: Some(10),
                    complete_candidate_limit: None,
                    global_statistics: Some(&stats),
                    prune_blocks: false,
                    context: None,
                    posting_cache: None,
                },
                |_| Ok(true),
            )
            .unwrap();
        let partial_cache = PostingBlockCache::new(partial_working);
        let cached_exhaustive = reader
            .score_terms_with_stable_filter(
                &terms,
                ScoringInputs {
                    delta: &delta,
                    max_term_bytes: reader.config.max_term_bytes,
                    retained_score_limit: Some(10),
                    complete_candidate_limit: None,
                    global_statistics: Some(&stats),
                    prune_blocks: false,
                    context: None,
                    posting_cache: Some(&partial_cache),
                },
                |_| Ok(true),
            )
            .unwrap();
        assert_eq!(
            cached_exhaustive.report.scores,
            uncached_exhaustive.report.scores
        );
        assert_eq!(
            cached_exhaustive.report.matching_document_count,
            uncached_exhaustive.report.matching_document_count
        );
        let exhaustive_posting_bytes =
            cached_exhaustive.report.bytes_read - cached_exhaustive.report.document_bytes_read;
        let exhaustive_reads_per_pair = exhaustive_posting_bytes as f64 / pair_bytes as f64;
        assert!(
            exhaustive_posting_bytes <= pair_bytes,
            "partial-cache exhaustive scoring must not re-read blocks (frames={frame_count}, normalized={exhaustive_reads_per_pair:.2})"
        );

        // 2. Pruned scoring (`prune_blocks: true`, where uniform TF visits
        //    every interleaved frame so streams start lazy and hit eviction on
        //    frame 1) must switch the remaining run to eager on the first
        //    reload, keeping normalized full-block reads <= 2.0 regardless of
        //    frame count.
        let uncached_pruned = reader
            .score_terms_with_stable_filter(
                &terms,
                ScoringInputs {
                    delta: &delta,
                    max_term_bytes: reader.config.max_term_bytes,
                    retained_score_limit: Some(10),
                    complete_candidate_limit: None,
                    global_statistics: Some(&stats),
                    prune_blocks: true,
                    context: None,
                    posting_cache: None,
                },
                |_| Ok(true),
            )
            .unwrap();
        let pruned_cache = PostingBlockCache::new(partial_working);
        let cached_pruned = reader
            .score_terms_with_stable_filter(
                &terms,
                ScoringInputs {
                    delta: &delta,
                    max_term_bytes: reader.config.max_term_bytes,
                    retained_score_limit: Some(10),
                    complete_candidate_limit: None,
                    global_statistics: Some(&stats),
                    prune_blocks: true,
                    context: None,
                    posting_cache: Some(&pruned_cache),
                },
                |_| Ok(true),
            )
            .unwrap();
        assert_eq!(cached_pruned.report.scores, uncached_pruned.report.scores);
        assert_eq!(
            cached_pruned.report.matching_document_count,
            uncached_pruned.report.matching_document_count
        );
        let pruned_posting_bytes =
            cached_pruned.report.bytes_read - cached_pruned.report.document_bytes_read;
        let pruned_reads_per_pair = pruned_posting_bytes as f64 / pair_bytes as f64;
        assert!(
            pruned_posting_bytes <= pair_bytes * 2,
            "pruned partial-cache reload must switch to eager after first reload (frames={frame_count}, normalized={pruned_reads_per_pair:.2})"
        );

        // 3. Exhaustive scoring where the cache initially fits both blocks
        //    (so both streams start lazy) and then loses cache residency
        //    mid-query (modeling dynamic reclaimer eviction) must also bound
        //    full-block reads to <= 2.0 per block across all frames.
        let generous_cache = PostingBlockCache::new(16 * 1024 * 1024);
        let evicted_once = std::cell::Cell::new(false);
        let dynamic_eviction = reader
            .score_terms_with_stable_filter(
                &terms,
                ScoringInputs {
                    delta: &delta,
                    max_term_bytes: reader.config.max_term_bytes,
                    retained_score_limit: Some(10),
                    complete_candidate_limit: None,
                    global_statistics: Some(&stats),
                    prune_blocks: false,
                    context: None,
                    posting_cache: Some(&generous_cache),
                },
                |_| {
                    if !evicted_once.replace(true) {
                        generous_cache.clear();
                    }
                    Ok(true)
                },
            )
            .unwrap();
        assert_eq!(
            dynamic_eviction.report.scores,
            uncached_exhaustive.report.scores
        );
        assert_eq!(
            dynamic_eviction.report.matching_document_count,
            uncached_exhaustive.report.matching_document_count
        );
        let dynamic_posting_bytes =
            dynamic_eviction.report.bytes_read - dynamic_eviction.report.document_bytes_read;
        let dynamic_reads_per_pair = dynamic_posting_bytes as f64 / pair_bytes as f64;
        assert!(
            dynamic_posting_bytes <= pair_bytes * 2,
            "mid-query eviction must bound reloads to at most one per block (frames={frame_count}, normalized={dynamic_reads_per_pair:.2})"
        );

        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn shared_posting_cache_reuses_blocks_resists_scans_and_evicts_cold() {
    let root = projection_root("shared-posting-cache-lru");
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let analyzer = SearchAnalyzerLexicon::default();
    let documents: Vec<_> = (0..80usize)
        .map(|doc_id| {
            document(
                &format!("doc-{doc_id:03}"),
                "",
                &format!("tok{doc_id:03} shared"),
            )
        })
        .collect();
    let config = LexicalProjectionConfig {
        target_block_bytes: NonZeroU64::new(256).unwrap(),
        max_block_bytes: NonZeroU64::new(512 * 1024).unwrap(),
        ..Default::default()
    };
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
        posting_blocks.len() >= 3,
        "expected >= 3 posting blocks, got {}",
        posting_blocks.len()
    );
    let b0 = posting_blocks[0];
    let b1 = posting_blocks[1];
    let b2 = posting_blocks[2];

    let shared = SharedPostingBlockCache::new(16 * 1024 * 1024);

    // Query 1 populates b0 and b1.
    let q1 = PostingBlockCache::new_with_shared(16 * 1024 * 1024, Some(shared.clone()));
    let mut buf1 = PostingReadBuffer::default();
    let (_, bytes0, shared0) = buf1
        .read_cached_with_sharing(&reader, b0, None, Some(&q1), None)
        .unwrap();
    assert!(
        bytes0 > 0 && shared0,
        "first read loads from disk and populates shared cache"
    );
    let mut buf1b = PostingReadBuffer::default();
    let (_, bytes1, shared1) = buf1b
        .read_cached_with_sharing(&reader, b1, None, Some(&q1), None)
        .unwrap();
    assert!(
        bytes1 > 0 && shared1,
        "first read loads from disk and populates shared cache"
    );
    drop(q1);

    // Query 2 must hit both b0 and b1 from the shared cache with zero reads.
    let q2 = PostingBlockCache::new_with_shared(16 * 1024 * 1024, Some(shared.clone()));
    let mut buf2 = PostingReadBuffer::default();
    let (_, hit0_bytes, hit0_shared) = buf2
        .read_cached_with_sharing(&reader, b0, None, Some(&q2), None)
        .unwrap();
    assert_eq!(hit0_bytes, 0);
    assert!(hit0_shared);
    let mut buf2b = PostingReadBuffer::default();
    let (_, hit1_bytes, hit1_shared) = buf2b
        .read_cached_with_sharing(&reader, b1, None, Some(&q2), None)
        .unwrap();
    assert_eq!(hit1_bytes, 0);
    assert!(hit1_shared);
    let snap = shared.snapshot();
    assert_eq!(snap.hits, 2);
    assert_eq!(snap.misses, 2);
    assert_eq!(snap.entry_count, 2);
    assert!(snap.used_bytes > 0 && snap.used_bytes <= snap.limit_bytes);

    // Now test strict byte cap + scan-resistant frequency-gated eviction:
    // size cap to hold b0 + b1 but not b2.
    let cap_two = snap.used_bytes;
    let bounded = SharedPostingBlockCache::new(cap_two);
    let q3 = PostingBlockCache::new_with_shared(16 * 1024 * 1024, Some(bounded.clone()));
    let mut tmp = PostingReadBuffer::default();
    tmp.read_cached_with_sharing(&reader, b0, None, Some(&q3), None)
        .unwrap();
    let mut tmp2 = PostingReadBuffer::default();
    tmp2.read_cached_with_sharing(&reader, b1, None, Some(&q3), None)
        .unwrap();
    // Touch b0 so b1 is LRU with lower hit count.
    let mut touch = PostingReadBuffer::default();
    let (_, tb, ts) = touch
        .read_cached_with_sharing(&reader, b0, None, Some(&q3), None)
        .unwrap();
    assert_eq!(tb, 0);
    assert!(ts);
    // First-time miss for b2 (scan noise) must NOT evict resident b0 or b1.
    let mut scan_miss = PostingReadBuffer::default();
    let (_, sm_bytes, sm_shared) = scan_miss
        .read_cached_with_sharing(&reader, b2, None, Some(&q3), None)
        .unwrap();
    assert!(sm_bytes > 0);
    assert!(
        !sm_shared,
        "one-hit scan miss should be rejected instead of thrashing resident blocks"
    );
    assert_eq!(bounded.snapshot().evictions, 0);

    // Repeated misses for b2 promote it above b1 (hits=1) while keeping hotter b0.
    for _ in 0..3 {
        let mut hot = PostingReadBuffer::default();
        hot.read_cached_with_sharing(&reader, b2, None, Some(&q3), None)
            .unwrap();
    }
    let bsnap = bounded.snapshot();
    assert!(bsnap.used_bytes <= bsnap.limit_bytes);
    assert!(bsnap.evictions >= 1);

    let mut verify = PostingReadBuffer::default();
    let (_, b2_after_bytes, b2_after_shared) = verify
        .read_cached_with_sharing(&reader, b2, None, Some(&q3), None)
        .unwrap();
    assert_eq!(b2_after_bytes, 0, "promoted hot b2 should now be cached");
    assert!(b2_after_shared);

    // Disabled (limit=0) cache never retains entries.
    let disabled = SharedPostingBlockCache::new(0);
    let q_off = PostingBlockCache::new_with_shared(16 * 1024 * 1024, Some(disabled.clone()));
    let mut buf_off = PostingReadBuffer::default();
    buf_off
        .read_cached_with_sharing(&reader, b0, None, Some(&q_off), None)
        .unwrap();
    assert_eq!(disabled.snapshot().entry_count, 0);
    assert_eq!(disabled.snapshot().used_bytes, 0);

    drop(reader);
    fs::remove_dir_all(root).unwrap();
}
