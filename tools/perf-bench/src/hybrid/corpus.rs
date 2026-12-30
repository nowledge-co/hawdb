// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deterministic Mem-modeled hybrid corpus generator (#2962).
//!
//! Generates `Memory` and `Message` documents with independent, correlated,
//! and anti-correlated filter-to-vector neighborhoods, typed numeric/timestamp
//! metadata, missing-key default rows, exact distance ties, empty/tiny
//! domains, and realistic bilingual (EN + CJK) payload sizes.

use super::sqlite_fixture::SqliteMetaRow;
use hawdb::{SearchDocument, SearchProjectionKind, SearchProjectionRow};
use std::collections::BTreeMap;

pub const DEFAULT_HYBRID_SEED: u64 = 0x2962_4859_4252_4944;
pub const BASE_EPOCH_MS: i64 = 1_700_000_000_000;
const NUM_CLUSTERS: usize = 16;

#[derive(Debug, Clone)]
pub struct HybridDoc {
    pub doc_id: String,
    pub kind: SearchProjectionKind,
    pub cluster: usize,
    pub space_id: Option<String>,
    pub source_type: String,
    pub label: String,
    pub thread_id: Option<String>,
    pub role: Option<String>,
    pub importance: i64,
    pub created_at: i64,
    pub has_semantic_embedding: bool,
    pub text: String,
    pub embedding: Vec<f32>,
}

impl HybridDoc {
    pub fn to_search_document(&self) -> SearchDocument {
        let mut metadata = BTreeMap::new();
        if let Some(space) = &self.space_id {
            metadata.insert("space_id".to_string(), space.clone());
        }
        metadata.insert("source_type".to_string(), self.source_type.clone());
        metadata.insert("label".to_string(), self.label.clone());
        if let Some(thread) = &self.thread_id {
            metadata.insert("thread_id".to_string(), thread.clone());
        }
        if let Some(role) = &self.role {
            metadata.insert("role".to_string(), role.clone());
        }
        metadata.insert("importance".to_string(), self.importance.to_string());
        metadata.insert("created_at".to_string(), self.created_at.to_string());
        metadata.insert(
            "has_semantic_embedding".to_string(),
            if self.has_semantic_embedding {
                "true".to_string()
            } else {
                "false".to_string()
            },
        );
        SearchProjectionRow {
            kind: self.kind,
            external_id: self.doc_id.clone(),
            title: format!("{} {}", self.label, self.doc_id),
            body: self.text.clone(),
            embedding: Some(self.embedding.clone()),
            source_id: self.thread_id.clone(),
            metadata,
        }
        .into_document()
    }

    pub fn to_sqlite_row(&self) -> SqliteMetaRow {
        SqliteMetaRow {
            doc_id: self.doc_id.clone(),
            kind: self.kind.as_str().to_string(),
            space_id: self.space_id.clone(),
            source_type: self.source_type.clone(),
            label: self.label.clone(),
            thread_id: self.thread_id.clone(),
            role: self.role.clone(),
            importance: self.importance,
            created_at: self.created_at,
            has_semantic_embedding: self.has_semantic_embedding,
        }
    }
}

#[derive(Debug, Clone)]
pub struct HybridQuerySpec {
    pub query_id: usize,
    pub family: &'static str,
    pub kind: SearchProjectionKind,
    pub query_text: String,
    pub query_vec: Vec<f32>,
    pub space_id: Option<String>,
    pub thread_id: Option<String>,
    pub role: Option<String>,
    pub min_created_at: Option<i64>,
    pub residual_min_importance: Option<i64>,
    pub residual_require_semantic: bool,
    pub query_cluster: usize,
}

impl HybridQuerySpec {
    pub fn matches_doc(&self, doc: &HybridDoc) -> bool {
        if doc.kind != self.kind {
            return false;
        }
        if let Some(space) = &self.space_id
            && doc.space_id.as_deref() != Some(space.as_str())
        {
            return false;
        }
        if let Some(thread) = &self.thread_id
            && doc.thread_id.as_deref() != Some(thread.as_str())
        {
            return false;
        }
        if let Some(role) = &self.role
            && doc.role.as_deref() != Some(role.as_str())
        {
            return false;
        }
        if let Some(min_ts) = self.min_created_at
            && doc.created_at < min_ts
        {
            return false;
        }
        if let Some(min_imp) = self.residual_min_importance
            && doc.importance < min_imp
        {
            return false;
        }
        if self.residual_require_semantic && !doc.has_semantic_embedding {
            return false;
        }
        true
    }

    pub fn has_residual(&self) -> bool {
        self.residual_min_importance.is_some() || self.residual_require_semantic
    }
}

#[derive(Debug, Clone)]
pub struct HybridCorpus {
    pub seed: u64,
    pub dim: usize,
    pub docs: Vec<HybridDoc>,
    pub queries: Vec<HybridQuerySpec>,
    pub tie_query_vec: Vec<f32>,
    pub tie_space_id: String,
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
        let bits = (self.next_u64() >> 40) as f32 / 8_388_607.5_f32;
        bits - 1.0
    }
}

fn normalize(v: &mut [f32]) {
    let norm_sq: f64 = v.iter().map(|&x| f64::from(x) * f64::from(x)).sum();
    let inv = if norm_sq > 0.0 {
        1.0 / norm_sq.sqrt()
    } else {
        1.0
    };
    for x in v.iter_mut() {
        *x = (f64::from(*x) * inv) as f32;
    }
}

fn random_unit_vec(dim: usize, rng: &mut SplitMix64) -> Vec<f32> {
    let mut v = Vec::with_capacity(dim);
    for _ in 0..dim {
        v.push(rng.next_signed_f32());
    }
    normalize(&mut v);
    v
}

fn perturb_unit_vec(base: &[f32], scale: f32, rng: &mut SplitMix64) -> Vec<f32> {
    let mut v = Vec::with_capacity(base.len());
    for &b in base {
        v.push(b + scale * rng.next_signed_f32());
    }
    normalize(&mut v);
    v
}

fn build_body(
    doc_idx: usize,
    cluster: usize,
    space_or_thread: &str,
    label: &str,
    deep_lexical: bool,
    rng: &mut SplitMix64,
) -> String {
    let mut s = String::with_capacity(1024);
    s.push_str(&format!(
        "cluster{cluster:02} {space_or_thread} {label} memory_planner_doc "
    ));
    if deep_lexical {
        s.push_str("deep_lexical_anchor_token 混合检索优化基准 ");
    }
    for _ in 0..6 {
        let w = (rng.next_u64() % 128) as usize;
        s.push_str(&format!("topic{w:03} "));
    }
    if doc_idx.is_multiple_of(3) {
        s.push_str("向量检索 过滤下推 记忆召回 ");
    }
    // Realistic ~800 B body payload so hydration I/O and memory cost are visible.
    for j in 0..16 {
        let token_id = (doc_idx * 17 + j * 31) % 256;
        s.push_str(&format!(
            "context_segment_{token_id:03}_payload_record_note "
        ));
    }
    s
}

/// Generates a deterministic Mem-modeled corpus of `doc_count` documents
/// (75% `Memory`, 25% `Message`, plus edge-case tie & tiny-domain docs) and
/// query sets covering every `#2962` workload family.
pub fn generate_hybrid_corpus(
    doc_count: usize,
    dim: usize,
    queries_per_family: usize,
    seed: u64,
) -> HybridCorpus {
    let mut rng = SplitMix64(seed);
    let centroids: Vec<Vec<f32>> = (0..NUM_CLUSTERS)
        .map(|_| random_unit_vec(dim, &mut rng))
        .collect();

    let memory_count = ((doc_count * 3) / 4).max(40);
    let message_count = doc_count.saturating_sub(memory_count).max(20);
    let thread_count = (message_count / 20).clamp(4, 100);
    let source_types = ["chat", "document", "note"];
    let labels = ["architecture", "incident", "meeting", "general"];

    let mut docs = Vec::with_capacity(memory_count + message_count + 8);

    // 1. Memory documents with controlled independent / correlated / anti-correlated spaces.
    for i in 0..memory_count {
        let cluster = i % NUM_CLUSTERS;
        let roll = (rng.next_u64() % 1000) as usize;
        let space_id: Option<String> = if i % 50 == 49 {
            // 2% missing-key default rows.
            None
        } else if roll < 20 {
            // ~2% independent selective space across all clusters.
            Some("space_indep".to_string())
        } else if cluster < 2 && roll < 680 {
            // Correlated space (~10% global, concentrated in clusters 0..2).
            Some("space_corr".to_string())
        } else if cluster >= 4 && roll < 140 {
            // Anti-correlated space (~10% global, absent from clusters 0..3!).
            Some("space_anticorr".to_string())
        } else if roll < 760 {
            // Broad space (~60% global).
            Some("space_broad".to_string())
        } else {
            Some(format!("space_other_{}", i % 5))
        };

        let source_type = source_types[i % source_types.len()].to_string();
        let label = labels[(i / 3) % labels.len()].to_string();
        // Make importance >= 80 pass ~20% overall, and rare in the first 32 docs of cluster 0
        // so residual filtering creates realistic rejection pressure.
        let importance = if i < 64 && cluster == 0 {
            if i % 8 == 0 {
                85
            } else {
                30
            }
        } else if rng.next_u64().is_multiple_of(5) {
            80 + (rng.next_u64() % 21) as i64
        } else {
            10 + (rng.next_u64() % 65) as i64
        };
        let created_at = BASE_EPOCH_MS + (i as i64) * 1_000;
        let has_semantic_embedding = !i.is_multiple_of(10);
        let deep_lexical = i % 17 == 0;
        let embedding = perturb_unit_vec(&centroids[cluster], 0.22, &mut rng);
        let space_tag = space_id.as_deref().unwrap_or("space_missing_default");
        let text = build_body(i, cluster, space_tag, &label, deep_lexical, &mut rng);

        docs.push(HybridDoc {
            doc_id: format!("mem_{i:06}"),
            kind: SearchProjectionKind::Memory,
            cluster,
            space_id,
            source_type,
            label,
            thread_id: None,
            role: None,
            importance,
            created_at,
            has_semantic_embedding,
            text,
            embedding,
        });
    }

    // 2. Edge-case docs: exact cosine ties + tiny domain (< k=10, exactly 3 docs).
    let tie_query_vec = random_unit_vec(dim, &mut rng);
    let tie_space_id = "space_ties".to_string();
    for j in 0..4usize {
        docs.push(HybridDoc {
            doc_id: format!("mem_tie_{j:02}"),
            kind: SearchProjectionKind::Memory,
            cluster: 0,
            space_id: Some(tie_space_id.clone()),
            source_type: "note".to_string(),
            label: "architecture".to_string(),
            thread_id: None,
            role: None,
            importance: 95,
            created_at: BASE_EPOCH_MS + 900_000 + j as i64,
            has_semantic_embedding: true,
            text: format!("exact_tie_anchor_token architecture tie doc {j}"),
            embedding: tie_query_vec.clone(),
        });
    }
    for j in 0..3usize {
        docs.push(HybridDoc {
            doc_id: format!("mem_tiny_{j:02}"),
            kind: SearchProjectionKind::Memory,
            cluster: 1,
            space_id: Some("space_tiny".to_string()),
            source_type: "note".to_string(),
            label: "incident".to_string(),
            thread_id: None,
            role: None,
            importance: 90,
            created_at: BASE_EPOCH_MS + 950_000 + j as i64,
            has_semantic_embedding: true,
            text: format!("tiny_domain_token incident doc {j}"),
            embedding: perturb_unit_vec(&centroids[1], 0.05, &mut rng),
        });
    }

    // 3. Message documents modeled after Mem `thread_messages` (thread_id + role).
    for i in 0..message_count {
        let cluster = i % NUM_CLUSTERS;
        let thread_idx = i % thread_count;
        let thread_id = format!("thread_{thread_idx:04}");
        let role = if i % 2 == 0 { "user" } else { "assistant" }.to_string();
        let importance = if i % 4 == 0 { 90 } else { 40 };
        let created_at = BASE_EPOCH_MS + (i as i64) * 500;
        let embedding = perturb_unit_vec(&centroids[cluster], 0.20, &mut rng);
        let text = build_body(i, cluster, &thread_id, &role, i % 11 == 0, &mut rng);
        docs.push(HybridDoc {
            doc_id: format!("msg_{i:06}"),
            kind: SearchProjectionKind::Message,
            cluster,
            space_id: None,
            source_type: "chat".to_string(),
            label: "general".to_string(),
            thread_id: Some(thread_id),
            role: Some(role),
            importance,
            created_at,
            has_semantic_embedding: true,
            text,
            embedding,
        });
    }

    // 4. Generate balanced query specs for every family.
    let mut queries = Vec::new();
    let mut qid = 0usize;
    let q_count = queries_per_family.max(4);
    let mid_ts = BASE_EPOCH_MS + ((memory_count as i64) * 1_000) / 4;

    for idx in 0..q_count {
        let c = idx % NUM_CLUSTERS;
        let qv = perturb_unit_vec(&centroids[c], 0.12, &mut rng);
        let qt = format!("cluster{c:02} topic{:03}", (idx * 7) % 128);
        queries.push(HybridQuerySpec {
            query_id: qid,
            family: "vec_selective_indep",
            kind: SearchProjectionKind::Memory,
            query_text: qt,
            query_vec: qv,
            space_id: Some("space_indep".to_string()),
            thread_id: None,
            role: None,
            min_created_at: None,
            residual_min_importance: None,
            residual_require_semantic: false,
            query_cluster: c,
        });
        qid += 1;
    }

    for idx in 0..q_count {
        let c = idx % 2; // Query vectors inside clusters 0..2 where space_corr dominates.
        let qv = perturb_unit_vec(&centroids[c], 0.12, &mut rng);
        let qt = format!("cluster{c:02} space_corr memory_planner_doc");
        queries.push(HybridQuerySpec {
            query_id: qid,
            family: "vec_selective_corr",
            kind: SearchProjectionKind::Memory,
            query_text: qt,
            query_vec: qv,
            space_id: Some("space_corr".to_string()),
            thread_id: None,
            role: None,
            min_created_at: None,
            residual_min_importance: None,
            residual_require_semantic: false,
            query_cluster: c,
        });
        qid += 1;
    }

    for idx in 0..q_count {
        let c = idx % 2; // Query vectors inside clusters 0..2 where space_anticorr has 0 docs!
        let qv = perturb_unit_vec(&centroids[c], 0.12, &mut rng);
        let qt = format!("cluster{c:02} deep_lexical_anchor_token");
        queries.push(HybridQuerySpec {
            query_id: qid,
            family: "vec_selective_anticorr",
            kind: SearchProjectionKind::Memory,
            query_text: qt,
            query_vec: qv,
            space_id: Some("space_anticorr".to_string()),
            thread_id: None,
            role: None,
            min_created_at: None,
            residual_min_importance: None,
            residual_require_semantic: false,
            query_cluster: c,
        });
        qid += 1;
    }

    for idx in 0..q_count {
        let c = idx % NUM_CLUSTERS;
        let qv = perturb_unit_vec(&centroids[c], 0.12, &mut rng);
        let qt = format!("cluster{c:02} space_broad topic{:03}", (idx * 5) % 128);
        queries.push(HybridQuerySpec {
            query_id: qid,
            family: "vec_broad",
            kind: SearchProjectionKind::Memory,
            query_text: qt,
            query_vec: qv,
            space_id: Some("space_broad".to_string()),
            thread_id: None,
            role: None,
            min_created_at: None,
            residual_min_importance: None,
            residual_require_semantic: false,
            query_cluster: c,
        });
        qid += 1;
    }

    // Mem's signature Memory hybrid query with typed created_at + residual importance/has_semantic_embedding.
    for idx in 0..q_count {
        let c = idx % NUM_CLUSTERS;
        let qv = perturb_unit_vec(&centroids[c], 0.12, &mut rng);
        let qt = format!("cluster{c:02} deep_lexical_anchor_token 向量检索");
        queries.push(HybridQuerySpec {
            query_id: qid,
            family: "mem_memory_hybrid_residual",
            kind: SearchProjectionKind::Memory,
            query_text: qt,
            query_vec: qv,
            space_id: Some("space_broad".to_string()),
            thread_id: None,
            role: None,
            min_created_at: Some(mid_ts),
            residual_min_importance: Some(80),
            residual_require_semantic: true,
            query_cluster: c,
        });
        qid += 1;
    }

    // Mem's Message thread_id + role filtered hybrid query.
    for idx in 0..q_count {
        let c = idx % NUM_CLUSTERS;
        let thread_idx = idx % thread_count;
        let qv = perturb_unit_vec(&centroids[c], 0.12, &mut rng);
        let qt = format!("thread_{thread_idx:04} user topic{:03}", (idx * 11) % 128);
        queries.push(HybridQuerySpec {
            query_id: qid,
            family: "mem_message_thread_hybrid",
            kind: SearchProjectionKind::Message,
            query_text: qt,
            query_vec: qv,
            space_id: None,
            thread_id: Some(format!("thread_{thread_idx:04}")),
            role: Some("user".to_string()),
            min_created_at: None,
            residual_min_importance: None,
            residual_require_semantic: false,
            query_cluster: c,
        });
        qid += 1;
    }

    // External SQLite eligible-ID queries (half selective, half broad).
    for idx in 0..q_count {
        let c = idx % NUM_CLUSTERS;
        let qv = perturb_unit_vec(&centroids[c], 0.12, &mut rng);
        let space = if idx % 2 == 0 {
            "space_indep"
        } else {
            "space_broad"
        };
        let qt = format!("cluster{c:02} {space} memory_planner_doc");
        queries.push(HybridQuerySpec {
            query_id: qid,
            family: "hybrid_external_sqlite_ids",
            kind: SearchProjectionKind::Memory,
            query_text: qt,
            query_vec: qv,
            space_id: Some(space.to_string()),
            thread_id: None,
            role: None,
            min_created_at: Some(mid_ts),
            residual_min_importance: Some(80),
            residual_require_semantic: true,
            query_cluster: c,
        });
        qid += 1;
    }

    HybridCorpus {
        seed,
        dim,
        docs,
        queries,
        tie_query_vec,
        tie_space_id,
    }
}
