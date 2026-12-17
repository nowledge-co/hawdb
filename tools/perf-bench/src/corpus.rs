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

//! Deterministic synthetic bilingual (CJK/EN) corpus generator and exact
//! brute-force cosine top-10 ground truth builder.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

pub const EMBEDDING_DIM: usize = 1024;
/// Canonical default PRNG seed shared by `hawdb-perf-bench` and `run-ci.sh` (`0x48415744425f5045`).
pub const DEFAULT_SEED: u64 = 0x4841_5744_425F_5045;
const NUM_CLUSTERS: usize = 32;
const EN_VOCAB_SIZE: usize = 512;
const CJK_VOCAB_SIZE: usize = 256;

/// Parses a `u64` benchmark seed from either decimal or `0x`/`0X`-prefixed hexadecimal.
pub fn parse_seed(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u64::from_str_radix(hex, 16).map_err(|e| format!("invalid hex --seed '{raw}': {e}"))
    } else {
        trimmed
            .parse::<u64>()
            .map_err(|e| format!("invalid --seed '{raw}': {e}"))
    }
}

/// Supported dataset scales for the synthetic benchmark corpus.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scale {
    K1,
    K10,
    K100,
}

impl Scale {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "1k" => Ok(Self::K1),
            "10k" => Ok(Self::K10),
            "100k" => Ok(Self::K100),
            other => Err(format!("unsupported scale '{other}', expected 1k|10k|100k")),
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::K1 => "1k",
            Self::K10 => "10k",
            Self::K100 => "100k",
        }
    }

    pub fn doc_count(self) -> usize {
        match self {
            Self::K1 => 1_000,
            Self::K10 => 10_000,
            Self::K100 => 100_000,
        }
    }

    pub fn thread_count(self) -> usize {
        match self {
            Self::K1 => 50,
            Self::K10 => 500,
            Self::K100 => 5_000,
        }
    }

    pub fn warmup_queries(self) -> usize {
        match self {
            Self::K1 => 10,
            Self::K10 | Self::K100 => 20,
        }
    }

    pub fn measured_queries(self) -> usize {
        match self {
            Self::K1 => 100,
            Self::K10 | Self::K100 => 200,
        }
    }

    pub fn burst_ops(self) -> usize {
        125
    }
}

#[derive(Debug, Clone)]
pub struct DocRecord {
    pub doc_id: String,
    pub text: String,
    pub role: String,
    pub thread_id: String,
    pub order_index: i64,
    pub embedding: Vec<f32>,
}

#[derive(Debug, Clone)]
pub struct QueryRecord {
    pub qid: usize,
    pub is_warmup: bool,
    pub expect_long_query: bool,
    pub query_text: String,
    pub query_vec: Vec<f32>,
    pub filter_role: String,
    pub filter_thread_id: String,
    pub filter_thread_text: String,
    pub filter_thread_vec: Vec<f32>,
    pub gt_vec_unfiltered: Vec<String>,
    pub gt_vec_role_user: Vec<String>,
    pub gt_vec_thread_id: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct BurstOp {
    pub op_index: usize,
    pub is_update: bool,
    pub doc_id: String,
    pub token: String,
    pub text: String,
    pub role: String,
    pub thread_id: String,
    pub order_index: i64,
    pub embedding: Vec<f32>,
}

#[derive(Debug, Clone)]
pub struct Corpus {
    pub scale: Scale,
    pub seed: u64,
    pub docs: Vec<DocRecord>,
    pub queries: Vec<QueryRecord>,
    pub burst_ops: Vec<BurstOp>,
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn next_signed_f32(&mut self) -> f32 {
        // Maps upper 24 bits deterministically to [-1.0, 1.0].
        let bits = (self.next_u64() >> 40) as f32 / 8_388_607.5_f32;
        bits - 1.0
    }
}

fn normalize_f32(v: &mut [f32]) {
    let norm_sq: f64 = v.iter().map(|&x| (x as f64) * (x as f64)).sum();
    let inv = if norm_sq > 0.0 {
        1.0 / norm_sq.sqrt()
    } else {
        1.0
    };
    for x in v.iter_mut() {
        *x = ((*x as f64) * inv) as f32;
    }
}

fn random_unit_vec(rng: &mut SplitMix64) -> Vec<f32> {
    let mut v = Vec::with_capacity(EMBEDDING_DIM);
    for _ in 0..EMBEDDING_DIM {
        v.push(rng.next_signed_f32());
    }
    normalize_f32(&mut v);
    v
}

fn perturb_unit_vec(base: &[f32], scale: f32, rng: &mut SplitMix64) -> Vec<f32> {
    let mut v = Vec::with_capacity(EMBEDDING_DIM);
    for &b in base {
        v.push(b + scale * rng.next_signed_f32());
    }
    normalize_f32(&mut v);
    v
}

fn cjk_phrase(idx: usize) -> String {
    // Deterministic 2-char CJK tokens from CJK Unified Ideographs block (U+4E00..).
    let a = char::from_u32(0x4E00 + ((idx * 7) % 2048) as u32).unwrap_or('图');
    let b = char::from_u32(0x4E00 + ((idx * 13 + 31) % 2048) as u32).unwrap_or('库');
    format!("{a}{b}")
}

fn en_word(idx: usize) -> String {
    format!("topicw{idx:03}")
}

fn build_doc_text(
    doc_idx: usize,
    cluster: usize,
    thread_idx: usize,
    rng: &mut SplitMix64,
) -> String {
    let has_cjk = doc_idx % 5 < 2;
    let mut tokens = Vec::with_capacity(14);
    tokens.push(format!("cluster{cluster:02}"));
    tokens.push(format!("thrtok{thread_idx:05}"));
    for _ in 0..6 {
        let w = (rng.next_u64() as usize) % EN_VOCAB_SIZE;
        tokens.push(en_word(w));
    }
    if has_cjk {
        for _ in 0..4 {
            let c = (rng.next_u64() as usize) % CJK_VOCAB_SIZE;
            tokens.push(cjk_phrase(c));
        }
    }
    tokens.join(" ")
}

#[derive(Clone, Copy)]
struct ScoredIdx {
    score: f64,
    idx: usize,
}

impl PartialEq for ScoredIdx {
    fn eq(&self, other: &Self) -> bool {
        self.score == other.score && self.idx == other.idx
    }
}
impl Eq for ScoredIdx {}
impl PartialOrd for ScoredIdx {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ScoredIdx {
    fn cmp(&self, other: &Self) -> Ordering {
        // Min-heap by score (invert comparison on Reverse or negate, here reverse ordering).
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.idx.cmp(&other.idx))
    }
}

fn dot_f64(a: &[f32], b: &[f32]) -> f64 {
    let mut acc = 0.0_f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        acc += (x as f64) * (y as f64);
    }
    acc
}

fn exact_topk_filtered<F>(docs: &[DocRecord], query_vec: &[f32], k: usize, pred: F) -> Vec<String>
where
    F: Fn(&DocRecord) -> bool,
{
    let mut heap: BinaryHeap<ScoredIdx> = BinaryHeap::with_capacity(k + 1);
    for (idx, d) in docs.iter().enumerate() {
        if !pred(d) {
            continue;
        }
        let s = dot_f64(query_vec, &d.embedding);
        if heap.len() < k {
            heap.push(ScoredIdx { score: s, idx });
        } else if let Some(&top) = heap.peek()
            && (s > top.score || (s == top.score && idx < top.idx))
        {
            heap.pop();
            heap.push(ScoredIdx { score: s, idx });
        }
    }
    let mut items: Vec<ScoredIdx> = heap.into_vec();
    items.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.idx.cmp(&b.idx)));
    items
        .into_iter()
        .map(|s| docs[s.idx].doc_id.clone())
        .collect()
}

/// Generates a deterministic synthetic corpus with exact brute-force ground truth.
pub fn generate_corpus(scale: Scale, seed: u64) -> Corpus {
    let mut rng = SplitMix64(seed);
    let n_docs = scale.doc_count();
    let n_threads = scale.thread_count();

    let centroids: Vec<Vec<f32>> = (0..NUM_CLUSTERS)
        .map(|_| random_unit_vec(&mut rng))
        .collect();

    let mut docs = Vec::with_capacity(n_docs);
    let mut thread_first_doc: Vec<Option<usize>> = vec![None; n_threads];
    for i in 0..n_docs {
        let thread_idx = i % n_threads;
        // Messages within the same thread share a primary conversation topic cluster.
        let cluster = thread_idx % NUM_CLUSTERS;
        thread_first_doc[thread_idx].get_or_insert(i);
        let role = if i % 2 == 0 { "user" } else { "assistant" };
        let text = build_doc_text(i, cluster, thread_idx, &mut rng);
        let embedding = perturb_unit_vec(&centroids[cluster], 0.025, &mut rng);
        docs.push(DocRecord {
            doc_id: format!("doc_{i:06}"),
            text,
            role: role.to_string(),
            thread_id: format!("thr_{thread_idx:05}"),
            order_index: (i / n_threads) as i64,
            embedding,
        });
    }

    let n_warmup = scale.warmup_queries();
    let n_measured = scale.measured_queries();
    let total_q = n_warmup + n_measured;
    let mut queries = Vec::with_capacity(total_q);

    for qid in 0..total_q {
        let is_warmup = qid < n_warmup;
        let anchor = (qid * 97 + 13) % n_docs;
        let query_vec = perturb_unit_vec(&docs[anchor].embedding, 0.015, &mut rng);

        let expect_long_query = !is_warmup && (qid - n_warmup).is_multiple_of(10);
        let query_text = if expect_long_query {
            // >72 distinct analyzed EN + CJK terms to exercise #2438 MostSelective.
            let mut terms: Vec<String> = docs[anchor]
                .text
                .split_whitespace()
                .map(str::to_string)
                .collect();
            for j in 0..68 {
                terms.push(en_word((qid * 17 + j * 7) % EN_VOCAB_SIZE));
            }
            for j in 0..8 {
                terms.push(cjk_phrase((qid * 11 + j * 5) % CJK_VOCAB_SIZE));
            }
            terms.join(" ")
        } else {
            docs[anchor]
                .text
                .split_whitespace()
                .take(5)
                .collect::<Vec<_>>()
                .join(" ")
        };

        let thr_idx = qid % n_threads;
        let thr_anchor = thread_first_doc[thr_idx].unwrap_or(0);
        let filter_thread_id = docs[thr_anchor].thread_id.clone();
        let filter_thread_vec = perturb_unit_vec(&docs[thr_anchor].embedding, 0.015, &mut rng);
        let filter_thread_text = docs[thr_anchor]
            .text
            .split_whitespace()
            .take(4)
            .collect::<Vec<_>>()
            .join(" ");

        let (gt_vec_unfiltered, gt_vec_role_user, gt_vec_thread_id) = if is_warmup {
            (Vec::new(), Vec::new(), Vec::new())
        } else {
            (
                exact_topk_filtered(&docs, &query_vec, 10, |_| true),
                exact_topk_filtered(&docs, &query_vec, 10, |d| d.role == "user"),
                exact_topk_filtered(&docs, &filter_thread_vec, 10, |d| {
                    d.thread_id == filter_thread_id
                }),
            )
        };

        queries.push(QueryRecord {
            qid,
            is_warmup,
            expect_long_query,
            query_text,
            query_vec,
            filter_role: "user".to_string(),
            filter_thread_id,
            filter_thread_text,
            filter_thread_vec,
            gt_vec_unfiltered,
            gt_vec_role_user,
            gt_vec_thread_id,
        });
    }

    let n_burst = scale.burst_ops();
    let mut burst_ops = Vec::with_capacity(n_burst);
    for op_index in 0..n_burst {
        let is_update = op_index >= 65;
        let target_idx = if is_update {
            (op_index - 65) * (n_docs / 60).max(1)
        } else {
            n_docs + op_index
        };
        let doc_id = if is_update {
            docs[target_idx % n_docs].doc_id.clone()
        } else {
            format!("doc_burst_{op_index:03}")
        };
        let cluster = op_index % NUM_CLUSTERS;
        let thread_idx = op_index % n_threads;
        let token = format!("burstsentinel{op_index:03}");
        let body_base = build_doc_text(target_idx, cluster, thread_idx, &mut rng);
        let text = format!("{token} {body_base}");
        let embedding = perturb_unit_vec(&centroids[cluster], 0.020, &mut rng);
        burst_ops.push(BurstOp {
            op_index,
            is_update,
            doc_id,
            token,
            text,
            role: if op_index % 2 == 0 {
                "user".to_string()
            } else {
                "assistant".to_string()
            },
            thread_id: format!("thr_{thread_idx:05}"),
            order_index: (n_docs + op_index) as i64,
            embedding,
        });
    }

    Corpus {
        scale,
        seed,
        docs,
        queries,
        burst_ops,
    }
}
