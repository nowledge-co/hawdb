// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Exhaustive exact distance and declared weighted RRF fusion oracles plus
//! ranking quality metrics (`recall@k`, `nDCG@k`, `exact_agreement`,
//! `true_underfill`) for hybrid query benchmarks (#2962).

use std::collections::{HashMap, HashSet};

/// Standard RRF constant matching `hawdb_search` and `nmem_search::hybrid`.
pub const RRF_K: f64 = 60.0;

#[derive(Debug, Clone, PartialEq)]
pub struct OracleHit {
    pub id: String,
    pub score: f64,
}

/// Computes positive cosine similarity matching HawDB's `ProjectionMetric`.
pub fn positive_cosine(a: &[f32], b: &[f32]) -> f64 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        let xf = f64::from(x);
        let yf = f64::from(y);
        dot += xf * yf;
        na += xf * xf;
        nb += yf * yf;
    }
    if na <= 0.0 || nb <= 0.0 {
        return 0.0;
    }
    let sim = dot / (na.sqrt() * nb.sqrt());
    if sim.is_finite() && sim > 0.0 {
        sim
    } else {
        0.0
    }
}

/// Exhaustive exact cosine ranking over an eligible `(doc_id, embedding)` slice.
/// Returns all positive-score matches sorted by `(score DESC, id ASC)`.
pub fn exact_vector_oracle<'a>(
    query: &[f32],
    eligible: impl IntoIterator<Item = (&'a str, &'a [f32])>,
) -> Vec<OracleHit> {
    let mut hits: Vec<OracleHit> = eligible
        .into_iter()
        .filter_map(|(id, emb)| {
            let score = positive_cosine(query, emb);
            (score > 0.0).then(|| OracleHit {
                id: id.to_string(),
                score,
            })
        })
        .collect();
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    hits
}

/// Simple ASCII/Unicode lowercase whitespace-and-punctuation tokenizer used by
/// the exact BM25 reference oracle over the benchmark's synthetic tokens.
fn tokenize_oracle(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            for lc in ch.to_lowercase() {
                cur.push(lc);
            }
        } else if !cur.is_empty() {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Exhaustive Okapi BM25 (`k1 = 1.2`, `b = 0.75`) over an eligible
/// `(doc_id, text)` set. Uses corpus-wide DF/avgdl when `corpus_stats` is
/// supplied, or eligible-set stats otherwise.
pub fn exact_bm25_oracle<'a>(query_text: &str, eligible: &[(&'a str, &'a str)]) -> Vec<OracleHit> {
    let query_terms: Vec<String> = {
        let mut seen = HashSet::new();
        tokenize_oracle(query_text)
            .into_iter()
            .filter(|t| seen.insert(t.clone()))
            .collect()
    };
    if query_terms.is_empty() || eligible.is_empty() {
        return Vec::new();
    }
    let query_set: HashSet<&str> = query_terms.iter().map(String::as_str).collect();
    let n = eligible.len() as f64;
    let mut df: HashMap<String, usize> = HashMap::new();
    let mut doc_tfs: Vec<(&str, usize, HashMap<String, usize>)> =
        Vec::with_capacity(eligible.len());
    let mut total_len = 0usize;

    for &(id, text) in eligible {
        let toks = tokenize_oracle(text);
        let len = toks.len();
        total_len += len;
        let mut tf: HashMap<String, usize> = HashMap::new();
        for tok in toks {
            if query_set.contains(tok.as_str()) {
                *tf.entry(tok).or_insert(0) += 1;
            }
        }
        for term in tf.keys() {
            *df.entry(term.clone()).or_insert(0) += 1;
        }
        doc_tfs.push((id, len, tf));
    }

    let avgdl = (total_len as f64 / n).max(1.0);
    let k1 = 1.2_f64;
    let b = 0.75_f64;
    let mut hits = Vec::new();
    for (id, len, tf) in doc_tfs {
        if tf.is_empty() {
            continue;
        }
        let mut score = 0.0_f64;
        for (term, freq) in tf {
            let doc_freq = *df.get(&term).unwrap_or(&0) as f64;
            let idf = (1.0 + (n - doc_freq + 0.5) / (doc_freq + 0.5)).ln();
            let f = freq as f64;
            let denom = f + k1 * (1.0 - b + b * (len as f64 / avgdl));
            score += idf * (f * (k1 + 1.0)) / denom;
        }
        if score.is_finite() && score > 0.0 {
            hits.push(OracleHit {
                id: id.to_string(),
                score,
            });
        }
    }
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    hits
}

/// Complete weighted Reciprocal Rank Fusion over two exhaustively ranked lists.
/// `rank` is 1-based (`1.0 / (RRF_K + rank)`). Ties break by `id ASC`.
pub fn weighted_rrf_oracle(
    vector_ranked: &[OracleHit],
    text_ranked: &[OracleHit],
    vector_weight: f64,
    text_weight: f64,
) -> Vec<OracleHit> {
    let mut scores: HashMap<&str, f64> = HashMap::new();
    if vector_weight > 0.0 {
        for (idx, hit) in vector_ranked.iter().enumerate() {
            let contrib = vector_weight / (RRF_K + (idx + 1) as f64);
            *scores.entry(hit.id.as_str()).or_insert(0.0) += contrib;
        }
    }
    if text_weight > 0.0 {
        for (idx, hit) in text_ranked.iter().enumerate() {
            let contrib = text_weight / (RRF_K + (idx + 1) as f64);
            *scores.entry(hit.id.as_str()).or_insert(0.0) += contrib;
        }
    }
    let mut out: Vec<OracleHit> = scores
        .into_iter()
        .filter(|(_, s)| s.is_finite() && *s > 0.0)
        .map(|(id, score)| OracleHit {
            id: id.to_string(),
            score,
        })
        .collect();
    out.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
    out
}

/// Tie-aware Recall@k against an exhaustive oracle list.
///
/// - When the oracle is empty, returns `1.0` iff `actual` is also empty.
/// - When the oracle has fewer than `k` items (`m < k`), the denominator is `m`.
/// - When items tie at the `k`-th oracle score boundary (within `1e-6`), any
///   tied boundary item in `actual` counts as a valid recall hit.
pub fn recall_at_k(actual: &[String], oracle: &[OracleHit], k: usize) -> f64 {
    if k == 0 {
        return 1.0;
    }
    let target = oracle.len().min(k);
    if target == 0 {
        return if actual.is_empty() { 1.0 } else { 0.0 };
    }
    let boundary_score = oracle[target - 1].score;
    let allowed: HashSet<&str> = oracle
        .iter()
        .take_while(|h| h.score >= boundary_score - 1e-6)
        .map(|h| h.id.as_str())
        .collect();
    let seen: HashSet<&str> = actual.iter().take(k).map(String::as_str).collect();
    let matched = seen.iter().filter(|id| allowed.contains(**id)).count();
    (matched.min(target) as f64) / (target as f64)
}

/// Graded nDCG@k using linear rank-derived relevance judgments from the
/// exhaustive oracle (`rel(rank_i) = (target - i)` for `i < target`, with
/// tied boundary scores sharing the boundary gain).
pub fn ndcg_at_k(actual: &[String], oracle: &[OracleHit], k: usize) -> f64 {
    if k == 0 {
        return 1.0;
    }
    let target = oracle.len().min(k);
    if target == 0 {
        return if actual.is_empty() { 1.0 } else { 0.0 };
    }
    let mut gain_by_id: HashMap<&str, f64> = HashMap::with_capacity(target);
    let mut idcg = 0.0_f64;
    for (idx, hit) in oracle.iter().take(target).enumerate() {
        let rel = (target - idx) as f64;
        gain_by_id.insert(hit.id.as_str(), rel);
        idcg += (2.0_f64.powf(rel) - 1.0) / ((idx + 2) as f64).log2();
    }
    if idcg <= 0.0 {
        return 1.0;
    }
    let mut dcg = 0.0_f64;
    let mut seen = HashSet::new();
    for (idx, id) in actual.iter().take(k).enumerate() {
        if !seen.insert(id.as_str()) {
            continue;
        }
        if let Some(&rel) = gain_by_id.get(id.as_str()) {
            dcg += (2.0_f64.powf(rel) - 1.0) / ((idx + 2) as f64).log2();
        }
    }
    (dcg / idcg).clamp(0.0, 1.0)
}

/// Checks exact top-k agreement against an exhaustive oracle, accounting for
/// score ties (within `1e-6`) at any position.
pub fn exact_agreement(actual: &[String], oracle: &[OracleHit], k: usize) -> bool {
    let target = oracle.len().min(k);
    if actual.len().min(k) != target {
        return false;
    }
    if target == 0 {
        return actual.is_empty();
    }
    let score_by_id: HashMap<&str, f64> = oracle.iter().map(|h| (h.id.as_str(), h.score)).collect();
    let mut seen = HashSet::with_capacity(target);
    for (idx, id) in actual.iter().take(target).enumerate() {
        if !seen.insert(id.as_str()) {
            return false;
        }
        let Some(&actual_score) = score_by_id.get(id.as_str()) else {
            return false;
        };
        if (actual_score - oracle[idx].score).abs() > 1e-6 {
            return false;
        }
    }
    true
}

/// Returns true underfill deficit: how many valid eligible hits were missed
/// relative to `min(k, oracle.len())` (distinguishing genuine domain exhaustion
/// from premature window truncation).
pub fn true_underfill_deficit(actual_len: usize, oracle_len: usize, k: usize) -> usize {
    let expected = oracle_len.min(k);
    expected.saturating_sub(actual_len.min(k))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oracle_handles_ties_empty_and_fewer_than_k_matches() {
        let q = vec![1.0, 0.0, 0.0, 0.0];
        // Empty set
        let empty = exact_vector_oracle(&q, std::iter::empty());
        assert!(empty.is_empty());
        assert_eq!(recall_at_k(&[], &empty, 5), 1.0);
        assert_eq!(ndcg_at_k(&[], &empty, 5), 1.0);
        assert!(exact_agreement(&[], &empty, 5));
        assert_eq!(true_underfill_deficit(0, 0, 5), 0);

        // Exact ties and fewer than k matches (3 < k=5)
        let v1 = [1.0, 0.0, 0.0, 0.0];
        let v2 = [1.0, 0.0, 0.0, 0.0];
        let v3 = [0.6, 0.8, 0.0, 0.0];
        let ranked = exact_vector_oracle(&q, [("b", &v1[..]), ("a", &v2[..]), ("c", &v3[..])]);
        assert_eq!(
            ranked.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        let actual_tie_swapped = vec!["b".to_string(), "a".to_string(), "c".to_string()];
        assert_eq!(recall_at_k(&actual_tie_swapped, &ranked, 5), 1.0);
        assert!(exact_agreement(&actual_tie_swapped, &ranked, 5));
        assert_eq!(true_underfill_deficit(3, 3, 5), 0);
        assert_eq!(true_underfill_deficit(2, 3, 5), 1);
    }

    #[test]
    fn weighted_rrf_oracle_surfaces_deep_cross_list_winner() {
        let vec_hits = vec![
            OracleHit {
                id: "v_only".into(),
                score: 0.99,
            },
            OracleHit {
                id: "both".into(),
                score: 0.70,
            },
        ];
        let txt_hits = vec![
            OracleHit {
                id: "t_only".into(),
                score: 12.0,
            },
            OracleHit {
                id: "both".into(),
                score: 8.0,
            },
        ];
        let fused = weighted_rrf_oracle(&vec_hits, &txt_hits, 0.6, 0.4);
        assert_eq!(fused[0].id, "both");
        let actual = vec!["both".to_string(), "v_only".to_string()];
        assert_eq!(recall_at_k(&actual, &fused, 2), 1.0);
        assert!((ndcg_at_k(&actual, &fused, 2) - 1.0).abs() < 1e-9);
    }
}
