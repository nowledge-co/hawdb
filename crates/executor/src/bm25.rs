// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Okapi BM25 scoring and exact Block-Max WAND top-k retrieval.
//!
//! This is the one BM25 scorer shared by the graph-side lexical projection
//! and the SQL search index access path: the same constants, the same IDF and
//! the same floating-point operations in the same order, so a score computed
//! by either path is bit-identical to a brute-force evaluation that sums
//! per-term contributions in query-term order.
//!
//! [`block_max_wand`] finds the exact top-k of a disjunctive query over
//! posting cursors that expose per-block upper bounds (Ding and Suel, "Faster
//! top-k document retrieval using block-max indexes", SIGIR 2011). The
//! posting format stays behind [`Bm25PostingCursor`]: the kernel never sees
//! storage rows, only ordinals, frequencies and block bounds. Documents are
//! ranked by score descending, ties broken by ascending encoded key, which
//! is a total order; the result is therefore exactly the first `k` entries of
//! a full ranking, whatever was pruned.

use hawdb_core::{HawDBError, Result};
use std::collections::BinaryHeap;

/// Term-frequency saturation.
pub const BM25_K1: f64 = 1.2;
/// Document-length normalization.
pub const BM25_B: f64 = 0.75;

/// Relative margin added to every block upper bound. Bounds and scores are
/// each a handful of correctly rounded operations, so their rounding error is
/// a few units in the last place (about 1e-15 relative); a bound inflated by
/// this margin is never below the score of a document it covers, whatever
/// the summation order. The cost is pruning nothing within 1e-12 of the floor.
pub const BM25_UPPER_BOUND_MARGIN: f64 = 1e-12;

/// Lucene's non-negative IDF, `ln(1 + (N - n + 0.5) / (n + 0.5))`.
pub fn idf(documents: u64, document_frequency: u64) -> f64 {
    ((documents as f64 - document_frequency as f64 + 0.5) / (document_frequency as f64 + 0.5))
        .ln_1p()
}

/// One term's contribution to a document's score.
pub fn term_score(idf: f64, frequency: f64, document_length: f64, average_length: f64) -> f64 {
    let denominator =
        frequency + BM25_K1 * (1.0 - BM25_B + BM25_B * document_length / average_length.max(1.0));
    idf * (frequency * (BM25_K1 + 1.0)) / denominator
}

/// An upper bound on [`term_score`] for every posting with a frequency of at
/// most `max_frequency` in a document of at least `min_length` tokens. BM25
/// grows with frequency and falls with length, so the corner is the bound.
/// Positive finite bounds are bumped by 1 ULP with [`f64::next_up`] in addition
/// to [`BM25_UPPER_BOUND_MARGIN`] so subnormal scores cannot round back down.
pub fn term_upper_bound(idf: f64, max_frequency: u64, min_length: u64, average_length: f64) -> f64 {
    let bound = term_score(idf, max_frequency as f64, min_length as f64, average_length)
        * (1.0 + BM25_UPPER_BOUND_MARGIN);
    if bound > 0.0 && bound.is_finite() {
        bound.next_up()
    } else {
        bound
    }
}

/// Adds a non-negative upper-bound contribution and rounds up by 1 ULP so
/// accumulated bounds never fall below the exact sum regardless of summation
/// order or term count.
#[inline]
fn add_upper_bound(sum: f64, contribution: f64) -> f64 {
    if contribution > 0.0 {
        (sum + contribution).next_up()
    } else {
        sum
    }
}

/// Cached per-term block upper bound covering `[first, last]`.
#[derive(Clone, Copy)]
struct CachedBlockBound {
    first: u64,
    last: u64,
    bound: f64,
}

/// Compact membership set for the active WAND pivot group.
/// Uses an inline `u64` bitmask for up to 64 query terms (zero heap indirection
/// on every pivot check) and falls back to a word-packed bitset for wider queries.
#[derive(PartialEq, Eq)]
enum GroupMask {
    Inline(u64),
    Wide(Vec<u64>),
}

impl GroupMask {
    fn new(term_count: usize) -> Self {
        if term_count <= u64::BITS as usize {
            Self::Inline(0)
        } else {
            Self::Wide(vec![0; term_count.div_ceil(u64::BITS as usize)])
        }
    }

    #[inline]
    fn set_from_order(&mut self, group: &[(u64, usize)]) {
        match self {
            Self::Inline(bits) => {
                let mut mask = 0u64;
                for &(_, term) in group {
                    mask |= 1u64 << term;
                }
                *bits = mask;
            }
            Self::Wide(words) => {
                words.fill(0);
                for &(_, term) in group {
                    words[term / 64] |= 1u64 << (term % 64);
                }
            }
        }
    }

    #[inline]
    fn copy_from(&mut self, other: &Self) {
        match (self, other) {
            (Self::Inline(dst), Self::Inline(src)) => *dst = *src,
            (Self::Wide(dst), Self::Wide(src)) => dst.copy_from_slice(src),
            _ => unreachable!("GroupMask variants always match for a fixed term count"),
        }
    }
}

/// The skip entry of the block that serves a cursor's next posting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bm25Block {
    /// The block's last posting ordinal.
    pub last: u64,
    /// No posting in the block has a higher frequency.
    pub max_frequency: u64,
    /// No document in the block is shorter.
    pub min_length: u64,
}

/// An ordinal-ordered posting list read block by block.
///
/// `position` is a lower bound on the next posting's ordinal; it becomes
/// exact after [`Self::materialize`]. [`Self::skip_to`] and
/// [`Self::block_at`] must not decode blocks: skipping a block whose bound
/// cannot reach the top-k is the point of the algorithm.
pub trait Bm25PostingCursor {
    /// Lower bound on the next posting's ordinal; `None` when exhausted.
    fn position(&self) -> Option<u64>;
    /// Whether `position` is the ordinal of an actual posting.
    fn is_exact(&self) -> bool;
    /// The block holding the first posting at or after `target` (at least
    /// `position`), without decoding it; `None` past the last block.
    fn block_at(&mut self, target: u64) -> Result<Option<Bm25Block>>;
    /// Raises `position` to `target` without decoding.
    fn skip_to(&mut self, target: u64) -> Result<()>;
    /// Decodes as needed so that `position` is the next posting's exact
    /// ordinal (or `None`).
    fn materialize(&mut self) -> Result<()>;
    /// The exact current posting's term frequency and its block's bounds.
    fn current(&self) -> Result<(u64, Bm25Block)>;
    /// A block of this term whose upper bound is below `threshold` cannot
    /// hold a top-k document, whatever the other terms contribute. Cursors
    /// may use it to avoid reading such blocks ahead; it never changes the
    /// result. Called whenever the floor rises.
    fn competitive_threshold(&mut self, _threshold: f64) {}
}

/// One query term: its cursor, IDF and the bound over all its blocks.
pub struct Bm25Term<C> {
    pub cursor: C,
    pub idf: f64,
    /// At least [`term_upper_bound`] of every block of the term.
    pub max_bound: f64,
}

/// Per-document state and the scan's admission hooks.
pub trait Bm25Documents {
    /// The token count of a document that has postings.
    fn length(&mut self, ordinal: u64) -> Result<u64>;
    /// The document's encoded key, borrowed until heap admission succeeds.
    fn key(&mut self, ordinal: u64) -> Result<&[u8]>;
    /// Cancellation and work admission, called once per loop iteration.
    fn checkpoint(&mut self) -> Result<()>;
    /// Admits `bytes` of retained heap state before it is allocated.
    fn admit(&mut self, bytes: usize) -> Result<()>;
    /// Returns bytes of an evicted heap entry.
    fn release(&mut self, bytes: usize);
    /// Returns the smallest allowed document ordinal `>= ordinal`, or `None`
    /// when no remaining document can satisfy an in-index filter.
    /// Default allows every ordinal (zero overhead for unfiltered scans).
    #[inline]
    fn next_allowed_ordinal(&mut self, ordinal: u64) -> Result<Option<u64>> {
        Ok(Some(ordinal))
    }
}

/// One ranked document.
#[derive(Debug, Clone, PartialEq)]
pub struct Bm25Hit {
    pub ordinal: u64,
    pub key: Vec<u8>,
    pub score: f64,
}

impl Bm25Hit {
    /// Retained bytes of a heap entry, admitted before it is allocated.
    pub fn retained_bytes(key_len: usize) -> usize {
        std::mem::size_of::<Self>().saturating_add(key_len)
    }

    fn worse_than(&self, score: f64, key: &[u8]) -> bool {
        self.score
            .total_cmp(&score)
            .then_with(|| key.cmp(&self.key))
            .is_lt()
    }
}

/// Heap order: the worst retained hit (lowest score, then greatest key) on top.
struct Worst(Bm25Hit);

impl PartialEq for Worst {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Worst {}

impl PartialOrd for Worst {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Worst {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .0
            .score
            .total_cmp(&self.0.score)
            .then_with(|| self.0.key.cmp(&other.0.key))
    }
}

/// Work the kernel did, for query reports and EXPLAIN ANALYZE.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Bm25KernelStats {
    /// Documents whose exact score was computed.
    pub documents_scored: u64,
    /// Candidate documents whose block bounds fell below the floor, so the
    /// cursors jumped past the blocks without decoding them.
    pub block_skips: u64,
    /// Pivots skipped ahead by an in-index pre-filter before block decoding.
    pub filter_skips: u64,
    /// Hits that entered the k-sized heap (including later evictions).
    pub heap_insertions: u64,
    /// The scan ended because no remaining document could reach the floor.
    pub terminated_early: bool,
}

/// The exact top-k and the work it took.
#[derive(Debug, Clone, PartialEq)]
pub struct Bm25TopK {
    /// Best first: score descending, then key ascending.
    pub hits: Vec<Bm25Hit>,
    pub stats: Bm25KernelStats,
}

/// Exact top-`k` of the disjunction of `terms` by BM25, with Block-Max WAND
/// pruning once `k` documents are retained. `terms` are in query-term order,
/// which is the order a document's contributions are summed in.
pub fn block_max_wand<C: Bm25PostingCursor, D: Bm25Documents>(
    terms: &mut [Bm25Term<C>],
    average_length: f64,
    k: usize,
    documents: &mut D,
) -> Result<Bm25TopK> {
    let mut stats = Bm25KernelStats::default();
    if k == 0 {
        return Ok(Bm25TopK {
            hits: Vec::new(),
            stats,
        });
    }
    let capacity = k.min(1 << 20);
    documents.admit(capacity.saturating_mul(std::mem::size_of::<Worst>()))?;
    let mut heap = BinaryHeap::<Worst>::with_capacity(capacity);
    let mut order: Vec<(u64, usize)> = Vec::with_capacity(terms.len());
    let mut group_mask = GroupMask::new(terms.len());
    let mut cached_group = GroupMask::new(terms.len());
    let mut term_blocks: Vec<Option<CachedBlockBound>> = vec![None; terms.len()];
    let mut unprunable: Option<(u64, f64)> = None;
    // Conservative sum of all other terms' max bounds, precomputed once in O(n)
    // via prefix + suffix upper-bound sums (zero subtraction/cancellation, and
    // O(n) per heap-floor update instead of O(n^2)).
    let mut other_term_bounds = vec![0.0; terms.len()];
    let mut prefix = 0.0;
    for (slot, term) in other_term_bounds.iter_mut().zip(terms.iter()) {
        *slot = prefix;
        prefix = add_upper_bound(prefix, term.max_bound);
    }
    let mut suffix = 0.0;
    for (slot, term) in other_term_bounds.iter_mut().zip(terms.iter()).rev() {
        *slot = add_upper_bound(*slot, suffix);
        suffix = add_upper_bound(suffix, term.max_bound);
    }
    loop {
        documents.checkpoint()?;
        order.clear();
        for (term, entry) in terms.iter().enumerate() {
            if let Some(pos) = entry.cursor.position() {
                order.push((pos, term));
            }
        }
        if order.is_empty() {
            break;
        }
        order.sort_unstable();
        let floor = (heap.len() >= k).then(|| heap.peek().map(|worst| worst.0.score));
        let floor = floor.flatten();
        // The pivot and its pivot group (every cursor at or before the pivot).
        let (pivot, group_len) = match floor {
            None => {
                let pivot = order[0].0;
                let mut len = 1;
                while len < order.len() && order[len].0 == pivot {
                    len += 1;
                }
                (pivot, len)
            }
            Some(floor) => {
                // WAND pivot: single linear scan over position-sorted cursors.
                // Every document before the pivot scores below the floor; bounds
                // are accumulated with .next_up() so rounding cannot under-estimate
                // reach regardless of summation order.
                let mut sum = 0.0;
                let mut index = 0;
                let mut found = None;
                while index < order.len() {
                    let candidate = order[index].0;
                    while index < order.len() && order[index].0 == candidate {
                        sum = add_upper_bound(sum, terms[order[index].1].max_bound);
                        index += 1;
                    }
                    if sum >= floor {
                        found = Some((candidate, index));
                        break;
                    }
                }
                let Some(pivot_and_group) = found else {
                    stats.terminated_early = true;
                    break;
                };
                pivot_and_group
            }
        };
        match documents.next_allowed_ordinal(pivot)? {
            None => {
                stats.terminated_early = true;
                break;
            }
            Some(allowed) if allowed > pivot => {
                unprunable = None;
                for &(pos, term_idx) in &order {
                    if pos < allowed {
                        terms[term_idx].cursor.skip_to(allowed)?;
                    } else {
                        break;
                    }
                }
                stats.filter_skips = stats.filter_skips.saturating_add(1);
                continue;
            }
            Some(_) => {}
        }
        if let Some(floor) = floor {
            group_mask.set_from_order(&order[..group_len]);
            // Fast path: if the active pivot group, block window and floor are
            // still covered by the cached unprunable window, every term in the
            // group remains in the same block with the same upper bound >= floor.
            let skip_check = unprunable.is_some_and(|(boundary, bound)| {
                pivot < boundary && floor <= bound && group_mask == cached_group
            });
            if !skip_check {
                // Block-max check: the blocks that hold the group's postings at
                // the pivot bound every document from the pivot up to the end of
                // the first of those blocks.
                let mut bound = 0.0;
                let mut boundary = u64::MAX;
                for &(_, term_idx) in &order[..group_len] {
                    let cached = &mut term_blocks[term_idx];
                    if let Some(entry) = *cached
                        && entry.first <= pivot
                        && pivot <= entry.last
                    {
                        bound = add_upper_bound(bound, entry.bound);
                        boundary = boundary.min(entry.last.saturating_add(1));
                        continue;
                    }
                    let term = &mut terms[term_idx];
                    if let Some(block) = term.cursor.block_at(pivot)? {
                        let block_bound = term_upper_bound(
                            term.idf,
                            block.max_frequency,
                            block.min_length,
                            average_length,
                        );
                        if pivot <= block.last {
                            *cached = Some(CachedBlockBound {
                                first: pivot,
                                last: block.last,
                                bound: block_bound,
                            });
                        } else {
                            *cached = None;
                        }
                        bound = add_upper_bound(bound, block_bound);
                        boundary = boundary.min(block.last.saturating_add(1));
                    } else {
                        *cached = None;
                    }
                }
                if bound < floor {
                    unprunable = None;
                    // No document in [pivot, boundary) can reach the floor, nor
                    // any before the next cursor outside the group.
                    let target = order
                        .get(group_len)
                        .map_or(boundary, |&(next_pos, _)| boundary.min(next_pos));
                    if target <= pivot {
                        return Err(HawDBError::StorageIntegrity(
                            "BM25 block bounds do not advance past their pivot".into(),
                        ));
                    }
                    for &(_, term_idx) in &order[..group_len] {
                        terms[term_idx].cursor.skip_to(target)?;
                    }
                    stats.block_skips = stats.block_skips.saturating_add(1);
                    continue;
                }
                if pivot < boundary {
                    unprunable = Some((boundary, bound));
                    cached_group.copy_from(&group_mask);
                } else {
                    unprunable = None;
                }
            }
        }
        if order[0].0 < pivot {
            // Documents before the pivot cannot reach the floor.
            for &(pos, term_idx) in &order[..group_len] {
                if pos < pivot {
                    terms[term_idx].cursor.skip_to(pivot)?;
                }
            }
            continue;
        }
        // Every group cursor is at the pivot; make that exact before scoring.
        let mut moved = false;
        for &(_, term_idx) in &order[..group_len] {
            let cursor = &mut terms[term_idx].cursor;
            if !cursor.is_exact() {
                cursor.materialize()?;
                moved |= cursor.position() != Some(pivot);
            }
        }
        if moved {
            continue;
        }
        let length = documents.length(pivot)?;
        // Every entry in order[..group_len] has position == pivot, and order is
        // sorted by (position, term_idx), so order[..group_len] is already in
        // strictly ascending query-term order (bit-exact summation order).
        debug_assert!(order[..group_len].windows(2).all(|w| w[0].1 < w[1].1));
        let mut score = 0.0;
        for &(_, term_idx) in &order[..group_len] {
            let term = &terms[term_idx];
            let (frequency, block) = term.cursor.current()?;
            if frequency > block.max_frequency || length < block.min_length {
                return Err(HawDBError::StorageIntegrity(
                    "BM25 posting exceeds its block bounds".into(),
                ));
            }
            score += term_score(term.idf, frequency as f64, length as f64, average_length);
        }
        stats.documents_scored = stats.documents_scored.saturating_add(1);
        if !score.is_finite() || score <= 0.0 {
            return Err(HawDBError::StorageIntegrity(
                "BM25 score is not a positive finite number".into(),
            ));
        }
        let full = heap.len() >= k;
        let competitive = match heap.peek() {
            Some(worst) if full => worst.0.score <= score,
            _ => true,
        };
        if competitive {
            let retained_key = {
                let key = documents.key(pivot)?;
                let enters = match heap.peek() {
                    Some(worst) if full => worst.0.worse_than(score, key),
                    _ => true,
                };
                enters.then_some(key.len())
            };
            if let Some(key_len) = retained_key {
                documents.admit(Bm25Hit::retained_bytes(key_len))?;
                let key = documents.key(pivot)?.to_vec();
                if full && let Some(evicted) = heap.pop() {
                    documents.release(Bm25Hit::retained_bytes(evicted.0.key.len()));
                }
                heap.push(Worst(Bm25Hit {
                    ordinal: pivot,
                    key,
                    score,
                }));
                stats.heap_insertions = stats.heap_insertions.saturating_add(1);
                if heap.len() >= k
                    && let Some(worst) = heap.peek()
                {
                    let floor = worst.0.score;
                    for (term, &others) in terms.iter_mut().zip(&other_term_bounds) {
                        let threshold = floor - others;
                        let threshold = if threshold.is_finite() {
                            threshold.next_down()
                        } else {
                            threshold
                        };
                        term.cursor.competitive_threshold(threshold);
                    }
                }
            }
        }
        let next = pivot
            .checked_add(1)
            .ok_or_else(|| HawDBError::StorageIntegrity("BM25 ordinal overflow".into()))?;
        for &(_, term_idx) in &order[..group_len] {
            terms[term_idx].cursor.skip_to(next)?;
        }
    }
    let mut hits = heap.into_iter().map(|worst| worst.0).collect::<Vec<_>>();
    hits.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.key.cmp(&right.key))
    });
    Ok(Bm25TopK { hits, stats })
}

#[cfg(test)]
mod tests;
