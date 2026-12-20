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
