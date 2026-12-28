// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Ranking stages share the query's working account and borrow score IDs.

use super::*;
use crate::build_memory::{
    checked_add as add, checked_mul as mul, reserve_capacity, RANK_MAP_ENTRY_BYTES,
    RANK_MAP_ROOT_BYTES,
};
use crate::lexical_projection::QueryContext;
use hawdb_executor::QueryMemoryLease;

#[cfg(test)]
mod tests;

pub(super) struct Ranks<'a> {
    values: BTreeMap<&'a str, usize>,
    _memory: Option<QueryMemoryLease>,
}
impl<'a> std::ops::Deref for Ranks<'a> {
    type Target = BTreeMap<&'a str, usize>;
    fn deref(&self) -> &Self::Target {
        &self.values
    }
}
impl<'a> Ranks<'a> {
    pub(super) fn new(
        scores: &'a BTreeMap<String, f64>,
        context: Option<QueryContext<'_>>,
    ) -> Result<Self> {
        if let Some(context) = context {
            context.checkpoint()?;
        }
        let mut output = Self {
            values: BTreeMap::new(),
            _memory: context
                .map(|context| {
                    context.memory.reserve(add(
                        mul(scores.len(), RANK_MAP_ENTRY_BYTES)?,
                        RANK_MAP_ROOT_BYTES,
                    )?)
                })
                .transpose()?,
        };
        let mut sort_memory = context
            .map(|context| context.memory.reserve(0))
            .transpose()?;
        let mut sorted = Vec::new();
        if let Some(memory) = &mut sort_memory {
            reserve_capacity(&mut sorted, scores.len(), memory)?;
        } else {
            sorted.reserve_exact(scores.len());
        }
        for (id, score) in scores {
            if let Some(context) = context {
                context.checkpoint()?;
            }
            sorted.push((id.as_str(), *score));
        }
        sorted.sort_unstable_by(|(left_id, left_score), (right_id, right_score)| {
            right_score
                .partial_cmp(left_score)
                .unwrap_or(CmpOrdering::Equal)
                .then_with(|| left_id.cmp(right_id))
        });
        for (index, (id, _)) in sorted.into_iter().enumerate() {
            if let Some(context) = context {
                context.checkpoint()?;
            }
            output.values.insert(id, index + 1);
        }
        if let Some(context) = context {
            context.checkpoint()?;
        }
        Ok(output)
    }
    pub(super) fn window(
        &self,
        limit: Option<usize>,
        context: Option<QueryContext<'_>>,
    ) -> Result<Self> {
        if let Some(context) = context {
            context.checkpoint()?;
        }
        let count = self
            .values
            .values()
            .filter(|rank| limit.is_none_or(|limit| **rank <= limit))
            .count();
        let mut output = Self {
            values: BTreeMap::new(),
            _memory: context
                .map(|context| {
                    context
                        .memory
                        .reserve(add(mul(count, RANK_MAP_ENTRY_BYTES)?, RANK_MAP_ROOT_BYTES)?)
                })
                .transpose()?,
        };
        for (&id, rank) in &self.values {
            if let Some(context) = context {
                context.checkpoint()?;
            }
            if limit.is_none_or(|limit| *rank <= limit) {
                output.values.insert(id, *rank);
            }
        }
        if let Some(context) = context {
            context.checkpoint()?;
        }
        Ok(output)
    }
}

fn copy_id(id: &str) -> Result<String> {
    let value = id.to_owned();
    if value.capacity() > id.len() {
        return Err(HawDBError::Execution(
            "ranking ID copy exceeded admission".into(),
        ));
    }
    Ok(value)
}

pub(super) struct Inputs<'a> {
    pub(super) vector_scores: &'a BTreeMap<String, f64>,
    pub(super) text_scores: &'a BTreeMap<String, f64>,
    pub(super) vector_ranks: &'a Ranks<'a>,
    pub(super) text_ranks: &'a Ranks<'a>,
    pub(super) vector_window: &'a Ranks<'a>,
    pub(super) text_window: &'a Ranks<'a>,
    pub(super) mode: SearchMode,
    pub(super) weights: crate::SearchFusionWeights,
}
struct ScoredCandidate {
    score: f64,
    vector_score: f64,
    text_score: f64,
    rrf_score: f64,
    vector_rrf_score: f64,
    text_rrf_score: f64,
    vector_rank: Option<usize>,
    text_rank: Option<usize>,
}

fn score_candidate(inputs: &Inputs<'_>, id: &str) -> Option<ScoredCandidate> {
    let vector_score = inputs.vector_scores.get(id).copied().unwrap_or(0.0);
    let text_score = inputs.text_scores.get(id).copied().unwrap_or(0.0);
    let vector_rank = if inputs.mode == SearchMode::Hybrid {
        inputs.vector_window.get(id).copied()
    } else {
        inputs.vector_ranks.get(id).copied()
    };
    let text_rank = if inputs.mode == SearchMode::Hybrid {
        inputs.text_window.get(id).copied()
    } else {
        inputs.text_ranks.get(id).copied()
    };
    let vector_rrf_score = rrf_child_score(vector_rank);
    let text_rrf_score = rrf_child_score(text_rank);
    let rrf_score = weighted_rrf_score(vector_rrf_score, text_rrf_score, inputs.weights);
    let score = match inputs.mode {
        SearchMode::Hybrid => rrf_score,
        SearchMode::Vector => vector_score,
        SearchMode::Text => text_score,
    };
    (score > 0.0).then_some(ScoredCandidate {
        score,
        vector_score,
        text_score,
        rrf_score,
        vector_rrf_score,
        text_rrf_score,
        vector_rank,
        text_rank,
    })
}

/// Visits unique keys across two sorted `BTreeMap`s in strictly ascending order
/// without allocating an intermediate `BTreeSet<String>`.
fn for_each_merged_key<'a>(
    left: &'a BTreeMap<String, f64>,
    right: &'a BTreeMap<String, f64>,
    mut visit: impl FnMut(&'a str) -> Result<()>,
) -> Result<()> {
    if right.is_empty() {
        return left.keys().try_for_each(|id| visit(id.as_str()));
    }
    if left.is_empty() {
        return right.keys().try_for_each(|id| visit(id.as_str()));
    }
    let mut left_iter = left.keys().map(String::as_str).peekable();
    let mut right_iter = right.keys().map(String::as_str).peekable();
    loop {
        match (left_iter.peek(), right_iter.peek()) {
            (Some(&l), Some(&r)) => match l.cmp(r) {
                CmpOrdering::Less => {
                    left_iter.next();
                    visit(l)?;
                }
                CmpOrdering::Greater => {
                    right_iter.next();
                    visit(r)?;
                }
                CmpOrdering::Equal => {
                    left_iter.next();
                    right_iter.next();
                    visit(l)?;
                }
            },
            (Some(&l), None) => {
                left_iter.next();
                visit(l)?;
            }
            (None, Some(&r)) => {
                right_iter.next();
                visit(r)?;
            }
            (None, None) => return Ok(()),
        }
    }
}

pub(super) struct Candidates {
    pub(super) values: Vec<SearchScoredCandidate>,
    memory: Option<QueryMemoryLease>,
}
impl Candidates {
    pub(super) fn new(inputs: Inputs<'_>, context: Option<QueryContext<'_>>) -> Result<Self> {
        let mut output = Self {
            values: Vec::new(),
            memory: context
                .map(|context| context.memory.reserve(0))
                .transpose()?,
        };
        // Pass 1: count exact positive candidates over sorted keys so tight
        // budgets never over-reserve for overlapping or zero-score entries.
        let mut positive_count = 0usize;
        for_each_merged_key(inputs.vector_scores, inputs.text_scores, |id| {
            if let Some(context) = context {
                context.checkpoint()?;
            }
            if score_candidate(&inputs, id).is_some() {
                positive_count = add(positive_count, 1)?;
            }
            Ok(())
        })?;
        if positive_count > 0 {
            if let Some(memory) = &mut output.memory {
                reserve_capacity(&mut output.values, positive_count, memory)?;
            } else {
                output.values.reserve_exact(positive_count);
            }
            for_each_merged_key(inputs.vector_scores, inputs.text_scores, |id| {
                if let Some(context) = context {
                    context.checkpoint()?;
                }
                let Some(scored) = score_candidate(&inputs, id) else {
                    return Ok(());
                };
                if let Some(memory) = &mut output.memory {
                    memory.grow(id.len())?;
                }
                let owned = copy_id(id)?;
                output.values.push(SearchScoredCandidate {
                    id: owned,
                    score: scored.score,
                    vector_score: scored.vector_score,
                    text_score: scored.text_score,
                    rrf_score: scored.rrf_score,
                    vector_rrf_score: scored.vector_rrf_score,
                    text_rrf_score: scored.text_rrf_score,
                    vector_rank: scored.vector_rank,
                    text_rank: scored.text_rank,
                });
                Ok(())
            })?;
        }
        output.values.sort_unstable_by(|left, right| {
            right
                .score
                .partial_cmp(&left.score)
                .unwrap_or(CmpOrdering::Equal)
                .then_with(|| left.id.cmp(&right.id))
        });
        if let Some(context) = context {
            context.checkpoint()?;
        }
        Ok(output)
    }
    pub(super) fn page(&mut self, offset: usize, limit: usize) -> Result<()> {
        // Compaction keeps the vector allocation: refund only destroyed IDs.
        let start = offset.min(self.values.len());
        let end = start.saturating_add(limit).min(self.values.len());
        let removed = self.values[..start]
            .iter()
            .chain(&self.values[end..])
            .try_fold(0, |bytes, value| add(bytes, value.id.capacity()))?;
        drop(self.values.drain(..start));
        self.values.truncate(limit);
        if let Some(memory) = &mut self.memory {
            memory.shrink(removed);
        }
        Ok(())
    }
}
