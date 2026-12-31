// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Pull-based resumable vector scan cursor with snapshot-identity fencing and
//! batched residual predicate evaluation (#2965).

use super::*;
use crate::{RuntimeTaskContext, DEFAULT_VECTOR_SEARCH_WORKING_BYTES};
use std::collections::{BTreeMap, BTreeSet};

/// Execution ordering semantics of a [`SearchOutOfCoreResumableVectorCursor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResumableVectorScanMode {
    /// Exhaustively scored over the eligible domain and deterministically
    /// ordered by `(score desc, id asc)`. Prefixes are globally exact.
    ExactOrdered,
    /// Best-first approximate DiskANN graph traversal resuming from retained
    /// frontier and visited bitsets. Prefixes are heuristic and do not claim
    /// global top-k ordering.
    ApproximateBestFirst,
}

/// Terminal or continuation state of a resumable vector scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResumableVectorCursorStatus {
    /// Additional candidates remain available in the cursor.
    MoreAvailable,
    /// The caller's `offset + limit` target was satisfied.
    Satisfied,
    /// The eligible candidate domain was genuinely exhausted.
    Exhausted,
    /// Stopped because a visit, batch, or memory budget was reached before
    /// exhausting the domain. Distinct from [`Self::Exhausted`].
    BudgetStopped,
}

/// One candidate emitted by a resumable vector scan cursor.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ResumableVectorCandidate {
    pub id: String,
    pub score: f64,
    pub distance: f64,
    pub layer: usize,
    pub ordinal: Option<u64>,
}

/// Options governing a pull-based resumable vector scan cursor (#2965).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ResumableVectorCursorOptions {
    pub exact: bool,
    pub batch_size: usize,
    pub initial_beam_width: usize,
    pub max_visited: usize,
    pub max_working_bytes: usize,
    pub max_batches: usize,
    pub metadata_filters: BTreeMap<String, String>,
    pub policy_epoch: Option<u64>,
}

impl Default for ResumableVectorCursorOptions {
    fn default() -> Self {
        Self {
            exact: false,
            batch_size: 32,
            initial_beam_width: 64,
            max_visited: 1_000_000,
            max_working_bytes: DEFAULT_VECTOR_SEARCH_WORKING_BYTES,
            max_batches: 256,
            metadata_filters: BTreeMap::new(),
            policy_epoch: None,
        }
    }
}

/// Cumulative work, deduplication, residual filtering, and memory statistics.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ResumableVectorCursorStats {
    pub mode: ResumableVectorScanMode,
    /// True only for [`ResumableVectorScanMode::ExactOrdered`]. Approximate
    /// DiskANN cursors never claim globally ordered prefixes.
    pub is_globally_ordered: bool,
    pub batches_pulled: usize,
    pub candidates_pulled: usize,
    pub duplicates_skipped: usize,
    pub residual_evaluated: usize,
    pub residual_accepted: usize,
    pub residual_rejected: usize,
    pub visited_nodes: usize,
    pub expanded_nodes: usize,
    pub distance_comparisons: usize,
    pub peak_working_bytes: usize,
}

/// One pulled batch from [`SearchOutOfCoreResumableVectorCursor`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ResumableVectorBatch {
    pub candidates: Vec<ResumableVectorCandidate>,
    pub status: ResumableVectorCursorStatus,
    pub stats: ResumableVectorCursorStats,
}

/// Final outcome of collecting top-k hits through batched residual evaluation.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ResumableVectorFilterResult {
    pub hits: Vec<ResumableVectorCandidate>,
    pub status: ResumableVectorCursorStatus,
    pub stats: ResumableVectorCursorStats,
    pub snapshot_fingerprint: String,
}

enum CursorBackend {
    Exact {
        sorted: Vec<ResumableVectorCandidate>,
        cursor: usize,
    },
    #[cfg(feature = "vector-search")]
    ApproximateDiskAnn {
        layer_cursors: Vec<LayerDiskAnnCursor>,
        /// Round-robin starting layer offset rotated across disk pulls so
        /// small `batch_size` values (including `batch_size = 1`) interleave
        /// fairly across multiple disk layers without starving newer delta layers.
        next_layer_idx: usize,
        /// Eligible overlay candidates stored in reverse rank order (worst
        /// first, best at the tail) so `next_batch` drains incrementally by
        /// `batch_size` via `pop()` without shifting or full-buffer draining.
        overlay_pending: Vec<ResumableVectorCandidate>,
        query_embedding: Vec<f32>,
        metric: hawdb_core::VectorDistance,
        scoring: crate::SearchVectorScoring,
        max_batches: usize,
    },
}

#[cfg(feature = "vector-search")]
struct LayerDiskAnnCursor {
    layer: usize,
    cursor: hawdb_vector_projection::diskann::DiskAnnResumableCursor,
    status: hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus,
}

/// Pull-based resumable vector cursor pinned to a specific out-of-core
/// snapshot and overlay revision (#2965).
pub struct SearchOutOfCoreResumableVectorCursor<'a> {
    reader: &'a SearchOutOfCoreReader,
    snapshot_fingerprint: String,
    policy_epoch: Option<u64>,
    backend: CursorBackend,
    seen_logical_ids: BTreeSet<String>,
    stats: ResumableVectorCursorStats,
    default_batch_size: usize,
    #[cfg(feature = "vector-search")]
    max_working_bytes: usize,
    terminal_status: Option<ResumableVectorCursorStatus>,
}

fn cursor_snapshot_fingerprint(
    reader: &SearchOutOfCoreReader,
    overlay: Option<&SearchOutOfCoreDeltaOverlay>,
    policy_epoch: Option<u64>,
) -> String {
    let overlay = overlay.filter(|o| !o.is_empty());
    let overlay_rev = overlay.map_or(0, SearchOutOfCoreDeltaOverlay::revision);
    let overlay_entries = overlay.map_or(0, SearchOutOfCoreDeltaOverlay::entry_count);
    let overlay_state = overlay.map_or(0, SearchOutOfCoreDeltaOverlay::state_id);
    let source_epoch = overlay
        .and_then(SearchOutOfCoreDeltaOverlay::source_graph_commit_epoch)
        .or(reader.manifest.source_graph_commit_epoch)
        .map_or_else(|| "none".to_string(), |e| e.to_string());
    let policy = policy_epoch.map_or_else(|| "none".to_string(), |p| p.to_string());
    format!(
        "cursor:gen={}:layers={}:docs={}:src={}:ov_rev={}:ov_cnt={}:ov_state={}:pol={}",
        reader.manifest.generation,
        reader.segments.len(),
        reader.manifest.document_count,
        source_epoch,
        overlay_rev,
        overlay_entries,
        overlay_state,
        policy
    )
}

fn distance_from_ranking_score(
    scoring: crate::SearchVectorScoring,
    metric: hawdb_core::VectorDistance,
    ranking_score: f64,
) -> f64 {
    if let Some(squared_distance) = scoring.decoded_squared_distance(ranking_score) {
        return squared_distance;
    }
    match metric {
        hawdb_core::VectorDistance::Cosine => (1.0 - ranking_score).max(0.0),
        hawdb_core::VectorDistance::Euclidean => {
            if ranking_score <= 0.0 {
                f64::INFINITY
            } else {
                ((1.0 / ranking_score) - 1.0).max(0.0)
            }
        }
    }
}

#[cfg(feature = "vector-search")]
fn seen_logical_ids_bytes(seen: &BTreeSet<String>) -> usize {
    seen.iter()
        .map(|id| id.len().saturating_add(32))
        .fold(0usize, usize::saturating_add)
}

#[cfg(feature = "vector-search")]
fn overlay_candidates_bytes(
    capacity: usize,
    overlay_pending: &[ResumableVectorCandidate],
) -> usize {
    let vec_bytes = capacity.saturating_mul(std::mem::size_of::<ResumableVectorCandidate>());
    let id_bytes = overlay_pending
        .iter()
        .map(|c| c.id.capacity())
        .fold(0usize, usize::saturating_add);
    vec_bytes.saturating_add(id_bytes)
}

#[cfg(feature = "vector-search")]
fn projected_vec_capacity(len: usize, cap: usize) -> usize {
    if len < cap {
        cap
    } else if cap == 0 {
        4
    } else {
        cap.saturating_mul(2)
    }
}

#[cfg(feature = "vector-search")]
fn resumable_cursor_budget_refusal(
    requested: usize,
    used: usize,
    budget: usize,
    budget_option: hawdb_core::ResourceBudgetOption,
    message: String,
) -> HawDBError {
    HawDBError::ResourceBudgetExceeded(Box::new(hawdb_core::ResourceBudgetError {
        resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
        scope: hawdb_core::ResourceBudgetScope::Operator,
        owner: "resumable vector cursor".into(),
        memory_class: None,
        requested: requested as u64,
        used: used as u64,
        budget: budget as u64,
        budget_option,
        message,
        retryable: false,
    }))
}

fn compare_candidates(
    a: &ResumableVectorCandidate,
    b: &ResumableVectorCandidate,
) -> std::cmp::Ordering {
    b.score
        .total_cmp(&a.score)
        .then_with(|| a.distance.total_cmp(&b.distance))
        .then_with(|| a.id.cmp(&b.id))
}

impl SearchOutOfCoreReader {
    /// Opens a pull-based resumable vector scan cursor pinned to this reader
    /// and optional delta overlay (#2965).
    pub fn open_resumable_vector_cursor<'a>(
        &'a self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        query_embedding: &[f32],
        options: ResumableVectorCursorOptions,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<SearchOutOfCoreResumableVectorCursor<'a>> {
        if let Some(task) = task_context {
            crate::build_control::checkpoint(task)?;
        }
        if options.batch_size == 0 {
            return Err(HawDBError::Semantic(
                "resumable vector cursor batch_size must be positive".into(),
            ));
        }
        let overlay = overlay.filter(|o| !o.is_empty());
        let snapshot_fingerprint = cursor_snapshot_fingerprint(self, overlay, options.policy_epoch);
        let metric = self.vector_metric()?;
        let scoring = self.vector_scoring();
        let config_working_bytes = self.config.max_vector_search_working_bytes.get();
        let effective_max_working_bytes = options.max_working_bytes.min(config_working_bytes);

        #[cfg(feature = "vector-search")]
        let use_diskann = !options.exact
            && !self.manifest.vector_quantization.drops_raw_vectors()
            && self.vector_layers_use_diskann();
        #[cfg(not(feature = "vector-search"))]
        let use_diskann = false;

        if !use_diskann {
            // Exact mode: exhaustively score the complete eligible domain
            // (base layers + overlay) using the internal lossless ranking key
            // so ordering matches ordinary exact search even under clipped
            // scoring policies such as `LinearSquaredL2`.
            let effective_embedding_dimension = self
                .manifest
                .embedding_dimension
                .or_else(|| overlay.and_then(SearchOutOfCoreDeltaOverlay::embedding_dimension));
            let vector_available =
                effective_embedding_dimension.is_some_and(|dim| dim == query_embedding.len());

            let (sorted, visited) = if vector_available {
                let mut predicate_pushdown =
                    query_memory::Predicates::new(&options.metadata_filters, None)?;
                let mut typed_report = crate::TypedSearchPredicateReport::default();
                let mut metrics = SearchOutOfCoreMetrics::default();
                let empty_typed = hawdb_optimizer_predicate::TypedSearchPredicateSet::empty();
                let candidate_set = self.build_candidate_set_typed(
                    candidate_set::CandidateFilter {
                        predicates: &predicate_pushdown.predicates,
                        typed_predicates: Some(&empty_typed),
                        eligible: None,
                        overlay,
                    },
                    &mut predicate_pushdown.report,
                    &mut typed_report,
                    &mut metrics,
                    None,
                    None,
                    query_output::Memory(None),
                )?;
                let exec = VectorSearchExecutionOptions::bounded(
                    std::num::NonZeroUsize::MIN,
                    effective_max_working_bytes,
                    task_context,
                )
                .with_exact_search();
                let scan = self.scan_vector_scores(
                    query_embedding,
                    &candidate_set,
                    None,
                    vector_serving::ScanOptions {
                        compressed: CompressedVectorSearchMode::Disabled,
                        execution: exec,
                        #[cfg(feature = "vector-search")]
                        candidate_window: None,
                        query: None,
                        overlay,
                        allowed_overlay_ids: None,
                        predicates: &predicate_pushdown.predicates,
                        typed_predicates: &empty_typed,
                    },
                    &mut metrics,
                )?;
                let mut ranked: Vec<(String, f64)> = scan
                    .scores
                    .into_iter()
                    .filter(|(_, raw)| raw.is_finite() && *raw > 0.0)
                    .collect();
                ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                let sorted: Vec<ResumableVectorCandidate> = ranked
                    .into_iter()
                    .map(|(id, raw_score)| ResumableVectorCandidate {
                        id,
                        score: scoring.exposed(raw_score),
                        distance: distance_from_ranking_score(scoring, metric, raw_score),
                        layer: 0,
                        ordinal: None,
                    })
                    .collect();
                (sorted, scan.vector_document_count)
            } else {
                (Vec::new(), 0)
            };
            let peak_bytes = sorted
                .iter()
                .map(|c| c.id.len() + std::mem::size_of::<ResumableVectorCandidate>())
                .fold(0usize, usize::saturating_add);
            let exhausted = sorted.is_empty();
            return Ok(SearchOutOfCoreResumableVectorCursor {
                reader: self,
                snapshot_fingerprint,
                policy_epoch: options.policy_epoch,
                backend: CursorBackend::Exact { sorted, cursor: 0 },
                seen_logical_ids: BTreeSet::new(),
                stats: ResumableVectorCursorStats {
                    mode: ResumableVectorScanMode::ExactOrdered,
                    is_globally_ordered: true,
                    batches_pulled: 0,
                    candidates_pulled: 0,
                    duplicates_skipped: 0,
                    residual_evaluated: 0,
                    residual_accepted: 0,
                    residual_rejected: 0,
                    visited_nodes: visited,
                    expanded_nodes: 0,
                    distance_comparisons: visited,
                    peak_working_bytes: peak_bytes,
                },
                default_batch_size: options.batch_size,
                #[cfg(feature = "vector-search")]
                max_working_bytes: effective_max_working_bytes,
                terminal_status: exhausted.then_some(ResumableVectorCursorStatus::Exhausted),
            });
        }

        #[cfg(not(feature = "vector-search"))]
        {
            unreachable!("exact mode returns above when vector-search is disabled")
        }

        #[cfg(feature = "vector-search")]
        {
            let mut predicate_pushdown =
                query_memory::Predicates::new(&options.metadata_filters, None)?;
            let mut typed_report = crate::TypedSearchPredicateReport::default();
            let mut metrics = SearchOutOfCoreMetrics::default();
            let empty_typed = hawdb_optimizer_predicate::TypedSearchPredicateSet::empty();
            let candidate_set = self.build_candidate_set_typed(
                candidate_set::CandidateFilter {
                    predicates: &predicate_pushdown.predicates,
                    typed_predicates: Some(&empty_typed),
                    eligible: None,
                    overlay,
                },
                &mut predicate_pushdown.report,
                &mut typed_report,
                &mut metrics,
                None,
                None,
                query_output::Memory(None),
            )?;

            let budget_option = if options.max_working_bytes <= config_working_bytes {
                hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes
            } else {
                hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxVectorSearchWorkingBytes
            };
            let retained_query_bytes = query_embedding
                .len()
                .saturating_mul(std::mem::size_of::<f32>());
            if retained_query_bytes > effective_max_working_bytes {
                return Err(resumable_cursor_budget_refusal(
                    retained_query_bytes,
                    0,
                    effective_max_working_bytes,
                    budget_option,
                    format!(
                        "resumable vector cursor query buffer requires {retained_query_bytes} bytes, exceeding shared cap {effective_max_working_bytes}"
                    ),
                ));
            }

            let mut layer_cursors = Vec::new();
            let mut shared_reserved_bytes = retained_query_bytes;
            let mut peak_working_bytes = shared_reserved_bytes;
            let mut visited_nodes = 0usize;
            let mut distance_comparisons = 0usize;

            for (layer, artifact) in self.segments.iter().enumerate() {
                if let Some(task) = task_context {
                    crate::build_control::checkpoint(task)?;
                }
                if !Self::layer_has_vectors(artifact) {
                    continue;
                }
                let Some(projection) = artifact.rabitq_projection.as_ref() else {
                    continue;
                };
                let remaining_budget =
                    effective_max_working_bytes.saturating_sub(shared_reserved_bytes);
                let allowlist_decode_peak = candidate_set.vector_allowlist_required_bytes(layer)?;
                let allowlist = candidate_set
                    .vector_ordinals_for_layer(
                        layer,
                        remaining_budget as u64,
                        budget_option,
                        task_context,
                        &mut metrics,
                    )
                    .map_err(|err| match err {
                        HawDBError::ResourceBudgetExceeded(mut budget_err) => {
                            budget_err.used = shared_reserved_bytes as u64;
                            budget_err.budget = effective_max_working_bytes as u64;
                            HawDBError::ResourceBudgetExceeded(budget_err)
                        }
                        other => other,
                    })?
                    .map(candidate_set::Ordinals::into_vec);
                peak_working_bytes = peak_working_bytes
                    .max(shared_reserved_bytes.saturating_add(allowlist_decode_peak));
                let mut cursor_opts =
                    hawdb_vector_projection::diskann::DiskAnnResumableCursorOptions::default();
                cursor_opts.initial_beam_width = options.initial_beam_width.max(1);
                cursor_opts.max_visited = options.max_visited.max(1);
                cursor_opts.max_working_bytes = remaining_budget;
                cursor_opts.snapshot_identity = snapshot_fingerprint.clone();

                let Some(cursor_res) = projection.open_diskann_resumable_cursor(
                    query_embedding,
                    allowlist,
                    cursor_opts,
                    task_context,
                ) else {
                    continue;
                };
                let cursor = cursor_res.map_err(|err| match err {
                    hawdb_vector_projection::ProjectionError::ResourceBudgetExceeded {
                        required,
                        ..
                    } => resumable_cursor_budget_refusal(
                        required,
                        shared_reserved_bytes,
                        effective_max_working_bytes,
                        budget_option,
                        format!(
                            "resumable vector cursor layer {layer} requires {required} working bytes with {shared_reserved_bytes} already reserved, exceeding shared cap {effective_max_working_bytes}"
                        ),
                    ),
                    other => vector_projection_error(other),
                })?;
                let st = cursor.stats();
                peak_working_bytes = peak_working_bytes
                    .max(shared_reserved_bytes.saturating_add(st.peak_working_bytes));
                shared_reserved_bytes =
                    shared_reserved_bytes.saturating_add(cursor.current_working_bytes());
                visited_nodes = visited_nodes.saturating_add(st.visited_nodes);
                distance_comparisons = distance_comparisons.saturating_add(st.distance_comparisons);
                let init_status = if st.exhausted {
                    hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::Exhausted
                } else if st.budget_stopped {
                    hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::BudgetStopped
                } else {
                    hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::MoreAvailable
                };
                layer_cursors.push(LayerDiskAnnCursor {
                    layer,
                    cursor,
                    status: init_status,
                });
            }

            // Stream eligible overlay candidates directly into a single
            // byte-bounded buffer (no intermediate score map/collector) and
            // fail closed on the first entry whose ID + Vec capacity growth
            // would exceed the remaining shared working-memory cap.
            let mut overlay_pending = Vec::new();
            if let Some(overlay) = overlay {
                let max_score_entries = self.config.max_score_entries.get();
                let mut ov_count = 0usize;
                let mut overlay_id_bytes = 0usize;
                overlay.visit_scored_vectors(
                    query_embedding,
                    metric,
                    scoring,
                    &predicate_pushdown.predicates,
                    &empty_typed,
                    None,
                    &mut ov_count,
                    task_context,
                    |id, raw_score| {
                        if overlay_pending.len() >= max_score_entries {
                            return Err(HawDBError::ResourceBudgetExceeded(Box::new(
                                hawdb_core::ResourceBudgetError {
                                    resource: hawdb_core::ResourceBudgetKind::MetadataEntries,
                                    scope: hawdb_core::ResourceBudgetScope::Operator,
                                    owner: "resumable vector cursor overlay".into(),
                                    memory_class: None,
                                    requested: overlay_pending.len().saturating_add(1) as u64,
                                    used: overlay_pending.len() as u64,
                                    budget: max_score_entries as u64,
                                    budget_option:
                                        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxScoreEntries,
                                    message: format!(
                                        "resumable vector cursor overlay exceeded max_score_entries ({max_score_entries})"
                                    ),
                                    retryable: false,
                                },
                            )));
                        }
                        let next_cap =
                            projected_vec_capacity(overlay_pending.len(), overlay_pending.capacity());
                        let projected_vec_bytes =
                            next_cap.saturating_mul(std::mem::size_of::<ResumableVectorCandidate>());
                        let projected_overlay_bytes = overlay_id_bytes
                            .saturating_add(id.len())
                            .saturating_add(projected_vec_bytes);
                        if shared_reserved_bytes.saturating_add(projected_overlay_bytes)
                            > effective_max_working_bytes
                        {
                            return Err(resumable_cursor_budget_refusal(
                                projected_overlay_bytes,
                                shared_reserved_bytes,
                                effective_max_working_bytes,
                                budget_option,
                                format!(
                                    "resumable vector cursor overlay buffer would require {projected_overlay_bytes} bytes with {shared_reserved_bytes} already reserved, exceeding shared cap {effective_max_working_bytes}"
                                ),
                            ));
                        }
                        let owned_id = id.to_owned();
                        overlay_id_bytes = overlay_id_bytes.saturating_add(owned_id.capacity());
                        let exposed = scoring.exposed(raw_score);
                        overlay_pending.push(ResumableVectorCandidate {
                            id: owned_id,
                            score: exposed,
                            distance: distance_from_ranking_score(scoring, metric, raw_score),
                            layer: usize::MAX,
                            ordinal: None,
                        });
                        Ok(())
                    },
                )?;
                // In-place unstable sort allocates zero merge scratch;
                // `compare_candidates` is a total order on unique overlay IDs.
                // Reverse order places the best candidate at the tail for O(1) pop().
                overlay_pending.sort_unstable_by(|a, b| compare_candidates(b, a));
            }

            let overlay_bytes =
                overlay_candidates_bytes(overlay_pending.capacity(), &overlay_pending);
            shared_reserved_bytes = shared_reserved_bytes.saturating_add(overlay_bytes);
            peak_working_bytes = peak_working_bytes.max(shared_reserved_bytes);

            let any_more = layer_cursors.iter().any(|c| {
                c.status
                    == hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::MoreAvailable
            });
            let any_budget_stopped = layer_cursors.iter().any(|c| {
                c.status
                    == hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::BudgetStopped
            });
            let terminal_status = if !any_more && overlay_pending.is_empty() {
                if any_budget_stopped {
                    Some(ResumableVectorCursorStatus::BudgetStopped)
                } else {
                    Some(ResumableVectorCursorStatus::Exhausted)
                }
            } else {
                None
            };

            Ok(SearchOutOfCoreResumableVectorCursor {
                reader: self,
                snapshot_fingerprint,
                policy_epoch: options.policy_epoch,
                backend: CursorBackend::ApproximateDiskAnn {
                    layer_cursors,
                    next_layer_idx: 0,
                    overlay_pending,
                    query_embedding: query_embedding.to_vec(),
                    metric,
                    scoring,
                    max_batches: options.max_batches.max(1),
                },
                seen_logical_ids: BTreeSet::new(),
                stats: ResumableVectorCursorStats {
                    mode: ResumableVectorScanMode::ApproximateBestFirst,
                    is_globally_ordered: false,
                    batches_pulled: 0,
                    candidates_pulled: 0,
                    duplicates_skipped: 0,
                    residual_evaluated: 0,
                    residual_accepted: 0,
                    residual_rejected: 0,
                    visited_nodes,
                    expanded_nodes: 0,
                    distance_comparisons,
                    peak_working_bytes,
                },
                default_batch_size: options.batch_size,
                max_working_bytes: effective_max_working_bytes,
                terminal_status,
            })
        }
    }
}

impl SearchOutOfCoreResumableVectorCursor<'_> {
    pub fn snapshot_fingerprint(&self) -> &str {
        &self.snapshot_fingerprint
    }

    pub fn stats(&self) -> &ResumableVectorCursorStats {
        &self.stats
    }

    /// Pulls the next batch of deduplicated vector candidates without
    /// restarting graph traversal. Fails closed if the pinned snapshot or
    /// overlay has changed since the cursor was opened.
    pub fn next_batch(
        &mut self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        batch_size: usize,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<ResumableVectorBatch> {
        if let Some(task) = task_context {
            crate::build_control::checkpoint(task)?;
        }
        let actual_fp = cursor_snapshot_fingerprint(self.reader, overlay, self.policy_epoch);
        if actual_fp != self.snapshot_fingerprint {
            return Err(HawDBError::Execution(format!(
                "resumable vector cursor snapshot mismatch: pinned {}, current {actual_fp}",
                self.snapshot_fingerprint
            )));
        }
        if let Some(terminal) = self.terminal_status {
            return Ok(ResumableVectorBatch {
                candidates: Vec::new(),
                status: terminal,
                stats: self.stats.clone(),
            });
        }
        let batch_size = batch_size.max(1);
        match &mut self.backend {
            CursorBackend::Exact { sorted, cursor } => {
                let mut out = Vec::with_capacity(batch_size);
                while *cursor < sorted.len() && out.len() < batch_size {
                    if let Some(task) = task_context {
                        crate::build_control::checkpoint(task)?;
                    }
                    let cand = sorted[*cursor].clone();
                    *cursor += 1;
                    if self.seen_logical_ids.insert(cand.id.clone()) {
                        out.push(cand);
                    } else {
                        self.stats.duplicates_skipped =
                            self.stats.duplicates_skipped.saturating_add(1);
                    }
                }
                self.stats.batches_pulled = self.stats.batches_pulled.saturating_add(1);
                self.stats.candidates_pulled =
                    self.stats.candidates_pulled.saturating_add(out.len());
                let status = if *cursor >= sorted.len() {
                    self.terminal_status = Some(ResumableVectorCursorStatus::Exhausted);
                    ResumableVectorCursorStatus::Exhausted
                } else {
                    ResumableVectorCursorStatus::MoreAvailable
                };
                Ok(ResumableVectorBatch {
                    candidates: out,
                    status,
                    stats: self.stats.clone(),
                })
            }
            #[cfg(feature = "vector-search")]
            CursorBackend::ApproximateDiskAnn {
                layer_cursors,
                next_layer_idx,
                overlay_pending,
                query_embedding,
                metric,
                scoring,
                max_batches,
            } => {
                if self.stats.batches_pulled >= *max_batches {
                    self.terminal_status = Some(ResumableVectorCursorStatus::BudgetStopped);
                    return Ok(ResumableVectorBatch {
                        candidates: Vec::new(),
                        status: ResumableVectorCursorStatus::BudgetStopped,
                        stats: self.stats.clone(),
                    });
                }
                let overlay = overlay.filter(|o| !o.is_empty());
                let retained_query_bytes = query_embedding
                    .len()
                    .saturating_mul(std::mem::size_of::<f32>());
                let mut batch = Vec::with_capacity(batch_size);
                let mut hit_mem_budget = false;

                // Drain at most `batch_size` overlay candidates incrementally
                // while accounting for the still-live `overlay_pending` buffer
                // when admitting new IDs into `seen_logical_ids`.
                if !overlay_pending.is_empty() {
                    let all_layers_bytes: usize = layer_cursors
                        .iter()
                        .map(|c| c.cursor.current_working_bytes())
                        .fold(0usize, usize::saturating_add);
                    let mut seen_bytes = seen_logical_ids_bytes(&self.seen_logical_ids);
                    while batch.len() < batch_size {
                        if let Some(task) = task_context {
                            crate::build_control::checkpoint(task)?;
                        }
                        let Some(next_cand) = overlay_pending.last() else {
                            break;
                        };
                        if self.seen_logical_ids.contains(&next_cand.id) {
                            let _ = overlay_pending.pop();
                            self.stats.duplicates_skipped =
                                self.stats.duplicates_skipped.saturating_add(1);
                            continue;
                        }
                        let live_overlay_bytes =
                            overlay_candidates_bytes(overlay_pending.capacity(), overlay_pending);
                        let entry_bytes = next_cand.id.len().saturating_add(32);
                        let projected = retained_query_bytes
                            .saturating_add(all_layers_bytes)
                            .saturating_add(live_overlay_bytes)
                            .saturating_add(seen_bytes)
                            .saturating_add(entry_bytes);
                        if projected > self.max_working_bytes {
                            hit_mem_budget = true;
                            break;
                        }
                        let cand = overlay_pending.pop().expect("checked non-empty");
                        self.seen_logical_ids.insert(cand.id.clone());
                        seen_bytes = seen_bytes.saturating_add(entry_bytes);
                        self.stats.peak_working_bytes =
                            self.stats.peak_working_bytes.max(projected);
                        batch.push(cand);
                    }
                    if overlay_pending.is_empty() {
                        *overlay_pending = Vec::new();
                    }
                }

                let query_scorer = if batch.len() < batch_size && !hit_mem_budget {
                    Some(
                        VectorRelevanceQuery::with_work(query_embedding, *metric, || {
                            task_context.map_or(Ok(()), crate::build_control::checkpoint)
                        })?
                        .with_scoring(*scoring),
                    )
                } else {
                    None
                };
                let mut metrics = SearchOutOfCoreMetrics::default();
                let mut embedding_buf = Vec::new();
                let mut any_more = !overlay_pending.is_empty();
                let mut any_budget_stopped = false;
                let mut total_visited = 0usize;
                let mut total_expanded = 0usize;
                let mut total_comparisons = 0usize;

                let layer_count = layer_cursors.len();
                let start_layer = if layer_count > 0 {
                    *next_layer_idx % layer_count
                } else {
                    0
                };
                let mut active_layers_remaining = layer_cursors
                    .iter()
                    .filter(|lc| {
                        lc.status
                            == hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::MoreAvailable
                    })
                    .count();
                let mut pulled_any_layer = false;

                for step in 0..layer_count {
                    if let Some(task) = task_context {
                        crate::build_control::checkpoint(task)?;
                    }
                    let idx = (start_layer + step) % layer_count;
                    let remaining_batch = batch_size.saturating_sub(batch.len());
                    let other_layers_bytes: usize = layer_cursors
                        .iter()
                        .enumerate()
                        .filter(|&(j, _)| j != idx)
                        .map(|(_, c)| c.cursor.current_working_bytes())
                        .fold(0usize, usize::saturating_add);
                    let live_overlay_bytes =
                        overlay_candidates_bytes(overlay_pending.capacity(), overlay_pending);
                    let mut seen_bytes = seen_logical_ids_bytes(&self.seen_logical_ids);
                    let shared_other = retained_query_bytes
                        .saturating_add(live_overlay_bytes)
                        .saturating_add(seen_bytes)
                        .saturating_add(other_layers_bytes);

                    let lc = &mut layer_cursors[idx];
                    if remaining_batch == 0
                        || hit_mem_budget
                        || lc.status
                            != hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::MoreAvailable
                    {
                        let st = lc.cursor.stats();
                        total_visited = total_visited.saturating_add(st.visited_nodes);
                        total_expanded = total_expanded.saturating_add(st.expanded_nodes);
                        total_comparisons =
                            total_comparisons.saturating_add(st.distance_comparisons);
                        match lc.status {
                            hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::MoreAvailable => {
                                any_more = true;
                            }
                            hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::BudgetStopped => {
                                any_budget_stopped = true;
                            }
                            hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::Exhausted | _ => {}
                        }
                        continue;
                    }

                    // Fair-share pull limit across active disk layers: strictly
                    // `<= remaining_batch` so aggregate emitted candidates never
                    // exceed `batch_size`, while giving every active layer a
                    // slice whenever `remaining_batch >= active_layers_remaining`.
                    let layer_pull_limit = remaining_batch.div_ceil(active_layers_remaining.max(1));
                    active_layers_remaining = active_layers_remaining.saturating_sub(1);
                    pulled_any_layer = true;

                    // Enforce the shared effective working-memory budget before
                    // advancing this layer's frontier so aggregate concurrent
                    // memory across all open layers + live overlay stays within
                    // the cap.
                    let layer_allowed_bytes = self.max_working_bytes.saturating_sub(shared_other);
                    lc.cursor.set_max_working_bytes(layer_allowed_bytes);

                    let artifact = &self.reader.segments[lc.layer];
                    let projection = artifact
                        .rabitq_projection
                        .as_ref()
                        .expect("layer cursor requires DiskANN projection");
                    let pulled = projection
                        .next_diskann_resumable_batch(
                            &mut lc.cursor,
                            &self.snapshot_fingerprint,
                            layer_pull_limit,
                            task_context,
                        )
                        .expect("checked DiskANN projection")
                        .map_err(vector_projection_error)?;
                    lc.status = pulled.status;
                    let layer_current_bytes = lc.cursor.current_working_bytes();
                    let all_layers_bytes = other_layers_bytes.saturating_add(layer_current_bytes);
                    self.stats.peak_working_bytes = self
                        .stats
                        .peak_working_bytes
                        .max(shared_other.saturating_add(layer_current_bytes));
                    let st = &pulled.stats;
                    total_visited = total_visited.saturating_add(st.visited_nodes);
                    total_expanded = total_expanded.saturating_add(st.expanded_nodes);
                    total_comparisons = total_comparisons.saturating_add(st.distance_comparisons);
                    match pulled.status {
                        hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::MoreAvailable => {
                            any_more = true;
                        }
                        hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::BudgetStopped => {
                            any_budget_stopped = true;
                        }
                        hawdb_vector_projection::diskann::DiskAnnCursorBatchStatus::Exhausted | _ => {}
                    }

                    if pulled.hits.is_empty() {
                        continue;
                    }
                    let mut ordinals: Vec<u64> = pulled.hits.iter().map(|h| h.id).collect();
                    ordinals.sort_unstable();
                    ordinals.dedup();
                    let mut ord_to_id: BTreeMap<u64, String> = BTreeMap::new();
                    for (layout, segment) in artifact
                        .layout
                        .segments
                        .iter()
                        .zip(&artifact.descriptor.segments)
                    {
                        let end = layout
                            .vector_ordinal_base
                            .saturating_add(layout.vectors.entry_count as u64);
                        let start_idx =
                            ordinals.partition_point(|&ord| ord < layout.vector_ordinal_base);
                        let end_idx = ordinals.partition_point(|&ord| ord < end);
                        if start_idx == end_idx {
                            continue;
                        }
                        self.reader.visit_vector_segment_selected_ids(
                            artifact,
                            segment,
                            &mut metrics,
                            None,
                            ordinals[start_idx..end_idx].iter().copied(),
                            |ordinal, id| {
                                ord_to_id.insert(ordinal, id.to_string());
                                Ok(())
                            },
                        )?;
                    }
                    let scorer = query_scorer
                        .as_ref()
                        .expect("scorer prepared when remaining_batch > 0");
                    for hit in pulled.hits {
                        let Some(id) = ord_to_id.remove(&hit.id) else {
                            continue;
                        };
                        if overlay.is_some_and(|ov| ov.is_superseded(&id))
                            || !self
                                .reader
                                .visibility
                                .is_visible(artifact.content_segment_id, &id)
                        {
                            continue;
                        }
                        if self.seen_logical_ids.contains(&id) {
                            self.stats.duplicates_skipped =
                                self.stats.duplicates_skipped.saturating_add(1);
                            continue;
                        }
                        let entry_bytes = id.len().saturating_add(32);
                        let projected = retained_query_bytes
                            .saturating_add(live_overlay_bytes)
                            .saturating_add(all_layers_bytes)
                            .saturating_add(seen_bytes)
                            .saturating_add(entry_bytes);
                        if projected > self.max_working_bytes {
                            hit_mem_budget = true;
                            break;
                        }
                        self.seen_logical_ids.insert(id.clone());
                        seen_bytes = seen_bytes.saturating_add(entry_bytes);
                        self.stats.peak_working_bytes =
                            self.stats.peak_working_bytes.max(projected);
                        let found = projection
                            .read_diskann_embedding(hit.id, &mut embedding_buf, task_context)
                            .expect("checked DiskANN projection")
                            .map_err(vector_projection_error)?;
                        if !found {
                            continue;
                        }
                        if let Some(raw_score) = scorer.score(&embedding_buf)
                            && raw_score > 0.0
                        {
                            let exposed = scoring.exposed(raw_score);
                            batch.push(ResumableVectorCandidate {
                                id,
                                score: exposed,
                                distance: distance_from_ranking_score(*scoring, *metric, raw_score),
                                layer: lc.layer,
                                ordinal: Some(hit.id),
                            });
                        }
                    }
                }

                if pulled_any_layer && layer_count > 1 {
                    *next_layer_idx = (start_layer + 1) % layer_count;
                }

                // Order within the batch deterministically by
                // `(score desc, distance asc, id asc)` so clipped zero-score
                // policies preserve raw distance order. Cross-batch global
                // order is explicitly NOT claimed in approximate mode.
                batch.sort_by(compare_candidates);
                let final_aggregate_bytes = retained_query_bytes
                    .saturating_add(overlay_candidates_bytes(
                        overlay_pending.capacity(),
                        overlay_pending,
                    ))
                    .saturating_add(seen_logical_ids_bytes(&self.seen_logical_ids))
                    .saturating_add(
                        layer_cursors
                            .iter()
                            .map(|c| c.cursor.current_working_bytes())
                            .fold(0usize, usize::saturating_add),
                    );
                self.stats.batches_pulled = self.stats.batches_pulled.saturating_add(1);
                self.stats.candidates_pulled =
                    self.stats.candidates_pulled.saturating_add(batch.len());
                self.stats.visited_nodes = total_visited;
                self.stats.expanded_nodes = total_expanded;
                self.stats.distance_comparisons = total_comparisons;
                self.stats.peak_working_bytes =
                    self.stats.peak_working_bytes.max(final_aggregate_bytes);

                let hit_mem_budget =
                    hit_mem_budget || self.stats.peak_working_bytes > self.max_working_bytes;
                let status = if hit_mem_budget || (any_budget_stopped && !any_more) {
                    self.terminal_status = Some(ResumableVectorCursorStatus::BudgetStopped);
                    ResumableVectorCursorStatus::BudgetStopped
                } else if any_more {
                    ResumableVectorCursorStatus::MoreAvailable
                } else {
                    self.terminal_status = Some(ResumableVectorCursorStatus::Exhausted);
                    ResumableVectorCursorStatus::Exhausted
                };

                Ok(ResumableVectorBatch {
                    candidates: batch,
                    status,
                    stats: self.stats.clone(),
                })
            }
        }
    }

    /// Pulls batches from the cursor and evaluates a caller-supplied batched
    /// residual predicate until `offset + limit` surviving hits are collected,
    /// the domain is exhausted, a budget cap is hit, or the task is cancelled.
    pub fn collect_with_batched_residual(
        &mut self,
        overlay: Option<&SearchOutOfCoreDeltaOverlay>,
        limit: usize,
        offset: usize,
        task_context: Option<&RuntimeTaskContext>,
        mut residual_batch_eval: impl FnMut(&[ResumableVectorCandidate]) -> Result<Vec<bool>>,
    ) -> Result<ResumableVectorFilterResult> {
        if let Some(task) = task_context {
            crate::build_control::checkpoint(task)?;
        }
        let target = offset.saturating_add(limit);
        if target == 0 {
            return Ok(ResumableVectorFilterResult {
                hits: Vec::new(),
                status: ResumableVectorCursorStatus::Satisfied,
                stats: self.stats.clone(),
                snapshot_fingerprint: self.snapshot_fingerprint.clone(),
            });
        }
        let mut accepted = Vec::with_capacity(target);
        let final_status;
        loop {
            if let Some(task) = task_context {
                crate::build_control::checkpoint(task)?;
            }
            let batch = self.next_batch(overlay, self.default_batch_size, task_context)?;
            if !batch.candidates.is_empty() {
                let flags = residual_batch_eval(&batch.candidates)?;
                if flags.len() != batch.candidates.len() {
                    return Err(HawDBError::Execution(format!(
                        "batched residual evaluator returned {} flags for {} candidates",
                        flags.len(),
                        batch.candidates.len()
                    )));
                }
                self.stats.residual_evaluated = self
                    .stats
                    .residual_evaluated
                    .saturating_add(batch.candidates.len());
                for (cand, keep) in batch.candidates.into_iter().zip(flags) {
                    if keep {
                        self.stats.residual_accepted =
                            self.stats.residual_accepted.saturating_add(1);
                        accepted.push(cand);
                        if accepted.len() >= target {
                            break;
                        }
                    } else {
                        self.stats.residual_rejected =
                            self.stats.residual_rejected.saturating_add(1);
                    }
                }
            }
            if accepted.len() >= target {
                final_status = ResumableVectorCursorStatus::Satisfied;
                break;
            }
            match batch.status {
                ResumableVectorCursorStatus::MoreAvailable => continue,
                ResumableVectorCursorStatus::Exhausted => {
                    final_status = ResumableVectorCursorStatus::Exhausted;
                    break;
                }
                ResumableVectorCursorStatus::BudgetStopped => {
                    final_status = ResumableVectorCursorStatus::BudgetStopped;
                    break;
                }
                ResumableVectorCursorStatus::Satisfied => {
                    final_status = ResumableVectorCursorStatus::Satisfied;
                    break;
                }
            }
        }
        // In exact mode, `accepted` is already globally sorted. In approximate
        // mode, re-order surviving hits by exact raw score for deterministic
        // presentation while keeping `stats.is_globally_ordered == false`.
        if self.stats.mode == ResumableVectorScanMode::ApproximateBestFirst {
            accepted.sort_by(compare_candidates);
        }
        let hits: Vec<ResumableVectorCandidate> =
            accepted.into_iter().skip(offset).take(limit).collect();
        Ok(ResumableVectorFilterResult {
            hits,
            status: final_status,
            stats: self.stats.clone(),
            snapshot_fingerprint: self.snapshot_fingerprint.clone(),
        })
    }
}

#[cfg(all(test, feature = "vector-search"))]
mod tests {
    use super::*;
    use crate::{
        SearchDocument, SearchFusionWeights, SearchMode, SearchOutOfCoreDeltaOverlay,
        SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
        SearchOutOfCoreReader, SearchOutOfCoreStorageFormat, SearchProjectionDelta,
        SearchProjectionKind, SearchProjectionRow, SearchQueryOptions, SearchVectorScoring,
    };

    #[test]
    fn exact_cursor_linear_squared_l2_preserves_raw_distance_order_across_clipped_unclipped_overlay_and_offset(
    ) {
        let dir = std::env::temp_dir().join(format!(
            "hawdb-cursor-l2-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());

        let make_doc = |id: &str, v: f32| SearchDocument {
            id: format!("memory:{id}"),
            title: String::new(),
            content: id.to_string(),
            embedding: Some(vec![v]),
            metadata: BTreeMap::new(),
        };

        // Query = [1.0]:
        // Base docs:
        //   "u_far" = [2.0]  -> d^2 = 1.0,  exposed = 0.5   (unclipped)
        //   "z"     = [3.0]  -> d^2 = 4.0,  exposed = 0.0   (clipped!)
        //   "a"     = [4.0]  -> d^2 = 9.0,  exposed = 0.0   (clipped!)
        //   "ov_old"= [10.0] -> superseded in overlay to [1.5] (d^2 = 0.25, exposed = 0.875)
        let mut docs = vec![
            make_doc("a", 4.0),
            make_doc("ov_old", 10.0),
            make_doc("u_far", 2.0),
            make_doc("z", 3.0),
        ];
        docs.sort_by(|a, b| a.id.cmp(&b.id));

        let build_opts = SearchOutOfCoreGenerationBuildOptions {
            vector_scoring: SearchVectorScoring::LinearSquaredL2,
            ..Default::default()
        };
        let mut writer = SearchOutOfCoreGenerationWriter::create(&dir, build_opts.clone())
            .unwrap()
            .with_storage_format(SearchOutOfCoreStorageFormat::default());
        for doc in docs {
            writer.push(doc).unwrap();
        }
        writer.finish().unwrap();

        let reader = SearchOutOfCoreReader::open(&dir).unwrap();
        assert_eq!(
            reader.vector_scoring(),
            SearchVectorScoring::LinearSquaredL2
        );

        // Overlay updates "ov_old" -> [1.5] (d^2 = 0.25, unclipped) and inserts
        // "m" -> [3.5] (d^2 = 6.25, clipped to 0.0, strictly between "z" d^2=4 and "a" d^2=9).
        let mut overlay = SearchOutOfCoreDeltaOverlay::default();
        overlay
            .validate_and_apply(
                SearchProjectionDelta {
                    upserts: vec![
                        SearchProjectionRow {
                            kind: SearchProjectionKind::Memory,
                            external_id: "ov_old".to_string(),
                            title: String::new(),
                            body: "ov_old".to_string(),
                            embedding: Some(vec![1.5]),
                            source_id: None,
                            metadata: BTreeMap::new(),
                        },
                        SearchProjectionRow {
                            kind: SearchProjectionKind::Memory,
                            external_id: "m".to_string(),
                            title: String::new(),
                            body: "m".to_string(),
                            embedding: Some(vec![3.5]),
                            source_id: None,
                            metadata: BTreeMap::new(),
                        },
                    ],
                    source_graph_commit_epoch: Some(2),
                    ..Default::default()
                },
                &reader,
                &build_opts,
                &RuntimeTaskContext::default(),
            )
            .unwrap();

        let query = [1.0_f32];
        // Ordinary exact search baseline with offset=1, limit=4.
        let ordinary_opts = SearchQueryOptions {
            limit: 4,
            offset: 1,
            rank_window: None,
            fusion_weights: SearchFusionWeights::default(),
            metadata_filters: BTreeMap::new(),
            policy_epoch: None,
        };
        let ordinary = reader
            .search_with_options_compressed_overlay_execution_options(
                Some(&overlay),
                "",
                Some(&query),
                SearchMode::Vector,
                ordinary_opts,
                CompressedVectorSearchMode::Disabled,
                VectorSearchExecutionOptions::default().with_exact_search(),
            )
            .unwrap();
        let ordinary_ids: Vec<&str> = ordinary.result.hits.iter().map(|h| h.id.as_str()).collect();
        let ordinary_scores: Vec<f64> = ordinary
            .result
            .hits
            .iter()
            .map(|h| h.vector_score)
            .collect();
        assert_eq!(
            ordinary_ids,
            vec!["memory:u_far", "memory:z", "memory:m", "memory:a"]
        );
        assert_eq!(ordinary_scores, vec![0.5, 0.0, 0.0, 0.0]);

        // Exact resumable cursor with batch_size=1, offset=1, limit=4 must match
        // ordinary exact search bit-for-bit and expose exact raw squared L2 distances!
        let mut cursor = reader
            .open_resumable_vector_cursor(
                Some(&overlay),
                &query,
                ResumableVectorCursorOptions {
                    batch_size: 1,
                    exact: true,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let res = cursor
            .collect_with_batched_residual(Some(&overlay), 4, 1, None, |batch| {
                assert_eq!(batch.len(), 1);
                Ok(vec![true; batch.len()])
            })
            .unwrap();
        assert_eq!(res.status, ResumableVectorCursorStatus::Satisfied);
        let cursor_ids: Vec<&str> = res.hits.iter().map(|c| c.id.as_str()).collect();
        let cursor_scores: Vec<f64> = res.hits.iter().map(|c| c.score).collect();
        let cursor_distances: Vec<f64> = res.hits.iter().map(|c| c.distance).collect();
        assert_eq!(cursor_ids, ordinary_ids);
        assert_eq!(cursor_scores, ordinary_scores);
        assert_eq!(cursor_distances, vec![1.0, 4.0, 6.25, 9.0]);

        // Full pagination with batch_size=1, offset=0 also places overlay "ov_old" (d^2=0.25) first.
        let mut full_cursor = reader
            .open_resumable_vector_cursor(
                Some(&overlay),
                &query,
                ResumableVectorCursorOptions {
                    batch_size: 1,
                    exact: true,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let full = full_cursor
            .collect_with_batched_residual(Some(&overlay), 10, 0, None, |b| Ok(vec![true; b.len()]))
            .unwrap();
        assert_eq!(full.status, ResumableVectorCursorStatus::Exhausted);
        assert_eq!(
            full.hits.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            vec![
                "memory:ov_old",
                "memory:u_far",
                "memory:z",
                "memory:m",
                "memory:a"
            ]
        );
        assert_eq!(
            full.hits.iter().map(|c| c.score).collect::<Vec<_>>(),
            vec![0.875, 0.5, 0.0, 0.0, 0.0]
        );
        assert_eq!(
            full.hits.iter().map(|c| c.distance).collect::<Vec<_>>(),
            vec![0.25, 1.0, 4.0, 6.25, 9.0]
        );
    }

    #[test]
    fn divergent_overlays_with_same_revision_count_and_epoch_fail_closed_in_exact_and_diskann_modes(
    ) {
        let dir = std::env::temp_dir().join(format!(
            "hawdb-cursor-ov-fence-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());

        let dim = 16usize;
        let mut docs = Vec::with_capacity(48);
        for i in 0..48usize {
            let mut emb = vec![0.0_f32; dim];
            emb[0] = 1.0 - (i as f32) * 0.01;
            emb[1 + (i % (dim - 1))] = 0.2;
            docs.push(SearchDocument {
                id: format!("memory:doc_{i:02}"),
                title: String::new(),
                content: format!("doc {i}"),
                embedding: Some(emb),
                metadata: BTreeMap::new(),
            });
        }
        docs.sort_by(|a, b| a.id.cmp(&b.id));

        let build_opts = SearchOutOfCoreGenerationBuildOptions::default();
        let mut writer = SearchOutOfCoreGenerationWriter::create(&dir, build_opts.clone())
            .unwrap()
            .with_storage_format(SearchOutOfCoreStorageFormat::default());
        for doc in docs {
            writer.push(doc).unwrap();
        }
        writer.finish().unwrap();

        let reader = SearchOutOfCoreReader::open(&dir).unwrap();
        let mut q = vec![0.0_f32; dim];
        q[0] = 1.0;

        let make_overlay = |target_ext: &str, body: &str| {
            let mut emb = vec![0.0_f32; dim];
            emb[0] = 1.0;
            let mut ov = SearchOutOfCoreDeltaOverlay::default();
            ov.validate_and_apply(
                SearchProjectionDelta {
                    upserts: vec![SearchProjectionRow {
                        kind: SearchProjectionKind::Memory,
                        external_id: target_ext.to_string(),
                        title: String::new(),
                        body: body.to_string(),
                        embedding: Some(emb),
                        source_id: None,
                        metadata: BTreeMap::new(),
                    }],
                    source_graph_commit_epoch: Some(2),
                    ..Default::default()
                },
                &reader,
                &build_opts,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
            ov
        };

        let ov_a = make_overlay("doc_00", "replacement_a");
        let ov_b = make_overlay("doc_01", "replacement_b");
        // Identical revision, entry count, and source commit epoch — different content!
        assert_eq!(ov_a.revision(), 1);
        assert_eq!(ov_b.revision(), 1);
        assert_eq!(ov_a.entry_count(), 1);
        assert_eq!(ov_b.entry_count(), 1);
        assert_eq!(ov_a.source_graph_commit_epoch(), Some(2));
        assert_eq!(ov_b.source_graph_commit_epoch(), Some(2));
        assert_ne!(ov_a.state_id(), ov_b.state_id());

        for exact in [true, false] {
            let mut cursor = reader
                .open_resumable_vector_cursor(
                    Some(&ov_a),
                    &q,
                    ResumableVectorCursorOptions {
                        batch_size: 4,
                        exact,
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
            if exact {
                assert_eq!(cursor.stats().mode, ResumableVectorScanMode::ExactOrdered);
            } else {
                assert_eq!(
                    cursor.stats().mode,
                    ResumableVectorScanMode::ApproximateBestFirst
                );
            }
            // Same immutable overlay (or exact immutable clone) succeeds.
            let ov_a_clone = ov_a.clone();
            let first = cursor.next_batch(Some(&ov_a_clone), 4, None).unwrap();
            assert!(!first.candidates.is_empty());

            // Divergent overlay with same revision/count/epoch MUST fail closed!
            let err = cursor
                .next_batch(Some(&ov_b), 4, None)
                .expect_err("divergent overlay must fail snapshot fence");
            assert!(
                err.to_string().contains("snapshot mismatch"),
                "unexpected error for exact={exact}: {err}"
            );
        }
    }

    #[test]
    fn two_layer_shared_working_budget_enforces_aggregate_cap_for_both_request_and_config_limits() {
        let base_dir = std::env::temp_dir().join(format!(
            "hawdb-cursor-two-layer-budget-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let single_dir = base_dir.join("single");
        let two_layer_dir = base_dir.join("two_layer");
        std::fs::create_dir_all(&single_dir).unwrap();
        std::fs::create_dir_all(&two_layer_dir).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(base_dir);

        let dim = 32usize;
        let per_layer_docs = 256usize;
        let make_emb = |seed: usize| {
            let mut emb = vec![0.0_f32; dim];
            let angle = ((seed % 512) as f64 / 512.0) * std::f64::consts::FRAC_PI_2;
            emb[0] = angle.cos() as f32;
            emb[1] = angle.sin() as f32;
            emb[2 + (seed % (dim - 2))] = 0.05;
            let norm: f64 = emb
                .iter()
                .map(|&x| f64::from(x) * f64::from(x))
                .sum::<f64>()
                .sqrt();
            for x in &mut emb {
                *x = (f64::from(*x) / norm) as f32;
            }
            emb
        };

        let make_layer_docs = |prefix: &str, seed_offset: usize| {
            let mut docs = Vec::with_capacity(per_layer_docs);
            for i in 0..per_layer_docs {
                let mut metadata = BTreeMap::new();
                metadata.insert(
                    "bucket".to_string(),
                    if i < 200 { "hot" } else { "cold" }.to_string(),
                );
                docs.push(SearchDocument {
                    id: format!("memory:{prefix}_{i:04}"),
                    title: String::new(),
                    content: format!("{prefix} doc {i}"),
                    embedding: Some(make_emb(seed_offset + i)),
                    metadata,
                });
            }
            docs.sort_by(|a, b| a.id.cmp(&b.id));
            docs
        };

        let build_opts = SearchOutOfCoreGenerationBuildOptions::default();

        // 1. Build a single-layer control index with the exact same per-layer shape.
        let mut single_writer =
            SearchOutOfCoreGenerationWriter::create(&single_dir, build_opts.clone())
                .unwrap()
                .with_storage_format(SearchOutOfCoreStorageFormat::default());
        for doc in make_layer_docs("l0", 0) {
            single_writer.push(doc).unwrap();
        }
        single_writer.finish().unwrap();

        // 2. Build a two-layer index: base layer 0 + flushed delta layer 1.
        let mut two_writer =
            SearchOutOfCoreGenerationWriter::create(&two_layer_dir, build_opts.clone())
                .unwrap()
                .with_storage_format(SearchOutOfCoreStorageFormat::default());
        for doc in make_layer_docs("l0", 0) {
            two_writer.push(doc).unwrap();
        }
        two_writer.finish().unwrap();

        let base_reader = SearchOutOfCoreReader::open(&two_layer_dir).unwrap();
        let layer1_upserts: Vec<SearchProjectionRow> = (0..per_layer_docs)
            .map(|i| {
                let mut metadata = BTreeMap::new();
                metadata.insert(
                    "bucket".to_string(),
                    if i < 200 { "hot" } else { "cold" }.to_string(),
                );
                SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: format!("l1_{i:04}"),
                    title: String::new(),
                    body: format!("l1 doc {i}"),
                    embedding: Some(make_emb(per_layer_docs + i)),
                    source_id: None,
                    metadata,
                }
            })
            .collect();
        SearchOutOfCoreGenerationUpdate::prepare(
            &base_reader,
            SearchProjectionDelta {
                upserts: layer1_upserts,
                source_graph_commit_epoch: Some(2),
                ..Default::default()
            },
            build_opts,
            RuntimeTaskContext::default(),
        )
        .unwrap()
        .finish()
        .unwrap();

        let single_reader = SearchOutOfCoreReader::open(&single_dir).unwrap();
        let two_layer_reader = SearchOutOfCoreReader::open(&two_layer_dir).unwrap();
        assert_eq!(single_reader.segments.len(), 1);
        assert_eq!(two_layer_reader.segments.len(), 2);

        let mut query = vec![0.0_f32; dim];
        query[0] = 1.0;
        let mut filters = BTreeMap::new();
        filters.insert("bucket".to_string(), "hot".to_string());

        // Measure unconstrained single-layer open vs two-layer open and advance footprints.
        let base_opts = || ResumableVectorCursorOptions {
            exact: false,
            batch_size: 24,
            initial_beam_width: 48,
            metadata_filters: filters.clone(),
            ..Default::default()
        };

        let single_open_peak = single_reader
            .open_resumable_vector_cursor(None, &query, base_opts(), None)
            .unwrap()
            .stats()
            .peak_working_bytes;
        let mut two_unbounded = two_layer_reader
            .open_resumable_vector_cursor(None, &query, base_opts(), None)
            .unwrap();
        assert_eq!(
            two_unbounded.stats().mode,
            ResumableVectorScanMode::ApproximateBestFirst
        );
        let two_open_peak = two_unbounded.stats().peak_working_bytes;
        loop {
            let b = two_unbounded.next_batch(None, 24, None).unwrap();
            if b.status != ResumableVectorCursorStatus::MoreAvailable {
                break;
            }
        }
        let two_advance_peak = two_unbounded.stats().peak_working_bytes;
        assert!(
            single_open_peak < two_open_peak && two_open_peak < two_advance_peak,
            "expected single_open ({single_open_peak}) < two_open ({two_open_peak}) < two_advance ({two_advance_peak})"
        );

        // Choose an open-time cap where ONE layer fits comfortably (including
        // temporary allowlist decode), while TWO concurrent layers exceed it.
        let open_cap = single_open_peak + (two_open_peak - single_open_peak) / 3;
        assert!(open_cap > single_open_peak && open_cap < two_open_peak);

        // Control: single-layer reader opens cleanly under `open_cap`.
        let mut single_req_opts = base_opts();
        single_req_opts.max_working_bytes = open_cap;
        let single_under_cap = single_reader
            .open_resumable_vector_cursor(None, &query, single_req_opts, None)
            .expect("single layer must fit alone under open_cap");
        assert!(single_under_cap.stats().peak_working_bytes <= open_cap);

        // Case 1a: Request `max_working_bytes` is the tighter cap -> two-layer open refuses before allocating layer 2.
        let mut two_req_opts = base_opts();
        two_req_opts.max_working_bytes = open_cap;
        let req_err = match two_layer_reader.open_resumable_vector_cursor(
            None,
            &query,
            two_req_opts,
            None,
        ) {
            Ok(_) => panic!("two layers must refuse when request cap {open_cap} is below pair footprint {two_open_peak}"),
            Err(err) => err,
        };
        assert!(
            matches!(
                req_err,
                HawDBError::ResourceBudgetExceeded(ref detail)
                    if detail.budget_option
                        == hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes
                        && detail.budget == open_cap as u64
            ),
            "expected request-capped ResourceBudgetExceeded, got: {req_err:?}"
        );

        // Case 1b: Reader config `max_vector_search_working_bytes` is the tighter cap -> two-layer open refuses.
        let tight_open_cfg = SearchOutOfCoreConfig {
            max_vector_search_working_bytes: std::num::NonZeroUsize::new(open_cap).unwrap(),
            ..Default::default()
        };
        let tight_open_reader =
            SearchOutOfCoreReader::open_with_config(&two_layer_dir, tight_open_cfg).unwrap();
        let cfg_err = match tight_open_reader.open_resumable_vector_cursor(
            None,
            &query,
            base_opts(),
            None,
        ) {
            Ok(_) => panic!("two layers must refuse when config cap {open_cap} is below pair footprint {two_open_peak}"),
            Err(err) => err,
        };
        assert!(
            matches!(
                cfg_err,
                HawDBError::ResourceBudgetExceeded(ref detail)
                    if detail.budget_option
                        == hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxVectorSearchWorkingBytes
                        && detail.budget == open_cap as u64
            ),
            "expected config-capped ResourceBudgetExceeded, got: {cfg_err:?}"
        );

        // Case 2: Both layers fit at open, but advancing both frontiers exceeds `advance_cap`.
        // Verify BOTH request-tighter and config-tighter stop with BudgetStopped strictly within `advance_cap`!
        let advance_cap = two_open_peak + ((two_advance_peak - two_open_peak) / 4).max(256);
        assert!(advance_cap > two_open_peak && advance_cap < two_advance_peak);

        // Case 2a: Request `max_working_bytes` is tighter during advance.
        let mut req_adv_opts = base_opts();
        req_adv_opts.max_working_bytes = advance_cap;
        let mut req_adv_cursor = two_layer_reader
            .open_resumable_vector_cursor(None, &query, req_adv_opts, None)
            .unwrap();
        assert!(
            req_adv_cursor.stats().peak_working_bytes <= advance_cap,
            "open peak {} exceeded request advance cap {}",
            req_adv_cursor.stats().peak_working_bytes,
            advance_cap
        );
        let mut req_terminal = ResumableVectorCursorStatus::MoreAvailable;
        for _ in 0..64 {
            let batch = req_adv_cursor.next_batch(None, 24, None).unwrap();
            assert!(
                batch.stats.peak_working_bytes <= advance_cap,
                "request-capped peak {} exceeded advance cap {}",
                batch.stats.peak_working_bytes,
                advance_cap
            );
            req_terminal = batch.status;
            if req_terminal != ResumableVectorCursorStatus::MoreAvailable {
                break;
            }
        }
        assert_eq!(req_terminal, ResumableVectorCursorStatus::BudgetStopped);

        // Case 2b: Reader config `max_vector_search_working_bytes` is tighter during advance.
        let tight_adv_cfg = SearchOutOfCoreConfig {
            max_vector_search_working_bytes: std::num::NonZeroUsize::new(advance_cap).unwrap(),
            ..Default::default()
        };
        let tight_adv_reader =
            SearchOutOfCoreReader::open_with_config(&two_layer_dir, tight_adv_cfg).unwrap();
        let mut cfg_adv_cursor = tight_adv_reader
            .open_resumable_vector_cursor(None, &query, base_opts(), None)
            .unwrap();
        assert!(
            cfg_adv_cursor.stats().peak_working_bytes <= advance_cap,
            "open peak {} exceeded config advance cap {}",
            cfg_adv_cursor.stats().peak_working_bytes,
            advance_cap
        );
        let mut cfg_terminal = ResumableVectorCursorStatus::MoreAvailable;
        for _ in 0..64 {
            let batch = cfg_adv_cursor.next_batch(None, 24, None).unwrap();
            assert!(
                batch.stats.peak_working_bytes <= advance_cap,
                "config-capped peak {} exceeded advance cap {}",
                batch.stats.peak_working_bytes,
                advance_cap
            );
            cfg_terminal = batch.status;
            if cfg_terminal != ResumableVectorCursorStatus::MoreAvailable {
                break;
            }
        }
        assert_eq!(cfg_terminal, ResumableVectorCursorStatus::BudgetStopped);
    }

    #[test]
    fn overlay_collection_stops_early_within_remaining_byte_budget_and_first_pull_honors_batch_size_and_live_pending(
    ) {
        let dir = std::env::temp_dir().join(format!(
            "hawdb-cursor-overlay-budget-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());

        let dim = 16usize;
        let mut docs = Vec::with_capacity(64);
        for i in 0..64usize {
            let mut emb = vec![0.0_f32; dim];
            emb[0] = 1.0 - (i as f32) * 0.005;
            emb[1 + (i % (dim - 1))] = 0.2;
            docs.push(SearchDocument {
                id: format!("memory:base_{i:03}"),
                title: String::new(),
                content: format!("base {i}"),
                embedding: Some(emb),
                metadata: BTreeMap::new(),
            });
        }
        docs.sort_by(|a, b| a.id.cmp(&b.id));

        let build_opts = SearchOutOfCoreGenerationBuildOptions::default();
        let mut writer = SearchOutOfCoreGenerationWriter::create(&dir, build_opts.clone())
            .unwrap()
            .with_storage_format(SearchOutOfCoreStorageFormat::default());
        for doc in docs {
            writer.push(doc).unwrap();
        }
        writer.finish().unwrap();

        // High `max_score_entries` so the entry-count cap never fires; only the
        // remaining byte budget governs overlay collection.
        let high_entry_cfg = SearchOutOfCoreConfig {
            max_score_entries: std::num::NonZeroUsize::new(100_000).unwrap(),
            ..Default::default()
        };
        let reader = SearchOutOfCoreReader::open_with_config(&dir, high_entry_cfg).unwrap();

        let mut query = vec![0.0_f32; dim];
        query[0] = 1.0;

        // Measure disk-only open footprint first.
        let disk_only_open_bytes = reader
            .open_resumable_vector_cursor(
                None,
                &query,
                ResumableVectorCursorOptions {
                    exact: false,
                    batch_size: 4,
                    ..Default::default()
                },
                None,
            )
            .unwrap()
            .stats()
            .peak_working_bytes;

        // Build an overlay with 40 long-ID documents (~1 KiB each -> >40 KiB total).
        let long_pad = "x".repeat(1024);
        let upserts: Vec<SearchProjectionRow> = (0..40usize)
            .map(|i| {
                let mut emb = vec![0.0_f32; dim];
                emb[0] = 1.0;
                emb[1] = (i as f32) * 0.01;
                SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: format!("ov_{i:02}_{long_pad}"),
                    title: String::new(),
                    body: format!("overlay {i}"),
                    embedding: Some(emb),
                    source_id: None,
                    metadata: BTreeMap::new(),
                }
            })
            .collect();
        let mut overlay = SearchOutOfCoreDeltaOverlay::default();
        overlay
            .validate_and_apply(
                SearchProjectionDelta {
                    upserts,
                    source_graph_commit_epoch: Some(2),
                    ..Default::default()
                },
                &reader,
                &build_opts,
                &RuntimeTaskContext::default(),
            )
            .unwrap();

        // 1. Direct early-stop check on `visit_scored_vectors`: returning an
        //    error stops iteration immediately without visiting all 40 entries.
        let mut visited_count = 0usize;
        let mut scored_docs = 0usize;
        let empty_predicates = hawdb_optimizer_predicate::SearchPredicateSet::default();
        let empty_typed = hawdb_optimizer_predicate::TypedSearchPredicateSet::empty();
        let early_err = overlay
            .visit_scored_vectors(
                &query,
                reader.vector_metric().unwrap(),
                reader.vector_scoring(),
                &empty_predicates,
                &empty_typed,
                None,
                &mut scored_docs,
                None,
                |_id, _score| {
                    visited_count += 1;
                    if visited_count == 3 {
                        return Err(HawDBError::Execution("stop_at_3".into()));
                    }
                    Ok(())
                },
            )
            .unwrap_err();
        assert!(early_err.to_string().contains("stop_at_3"));
        assert_eq!(visited_count, 3);
        assert_eq!(scored_docs, 3);

        // 2. Small remaining byte budget during `open_resumable_vector_cursor`
        //    with high `max_score_entries`: allows ~2 overlay IDs (~2.5 KiB)
        //    but refuses early during collection BEFORE materializing all 40
        //    overlay entries (>40 KiB).
        let remaining_cap = 2_800usize;
        let tight_open_cap = disk_only_open_bytes + remaining_cap;
        let open_err = match reader.open_resumable_vector_cursor(
            Some(&overlay),
            &query,
            ResumableVectorCursorOptions {
                exact: false,
                batch_size: 4,
                max_working_bytes: tight_open_cap,
                ..Default::default()
            },
            None,
        ) {
            Ok(_) => panic!("expected early overlay budget refusal under {tight_open_cap}"),
            Err(err) => err,
        };
        match open_err {
            HawDBError::ResourceBudgetExceeded(ref detail) => {
                assert_eq!(
                    detail.budget_option,
                    hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes
                );
                assert_eq!(detail.budget, tight_open_cap as u64);
                // Early stop proof: requested bytes reflect the ~3rd entry (~3.5 KiB),
                // nowhere near the >40 KiB required if all 40 overlay IDs were buffered.
                assert!(
                    detail.requested < 8_000,
                    "overlay collection must stop early during collection, not after buffering all 40 entries (requested={})",
                    detail.requested
                );
            }
            other => panic!("expected ResourceBudgetExceeded, got: {other:?}"),
        }

        // 3. `batch_size = 1` first pull drains ONLY 1 overlay candidate (not
        //    all 5) and accounts for the still-live `overlay_pending` buffer
        //    when admitting `seen_logical_ids`.
        let small_upserts: Vec<SearchProjectionRow> = (0..5usize)
            .map(|i| {
                let mut emb = vec![0.0_f32; dim];
                emb[0] = 1.0;
                emb[1] = (i as f32) * 0.01;
                SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: format!("ov5_{i:02}_{long_pad}"),
                    title: String::new(),
                    body: format!("overlay5 {i}"),
                    embedding: Some(emb),
                    source_id: None,
                    metadata: BTreeMap::new(),
                }
            })
            .collect();
        let mut small_overlay = SearchOutOfCoreDeltaOverlay::default();
        small_overlay
            .validate_and_apply(
                SearchProjectionDelta {
                    upserts: small_upserts,
                    source_graph_commit_epoch: Some(3),
                    ..Default::default()
                },
                &reader,
                &build_opts,
                &RuntimeTaskContext::default(),
            )
            .unwrap();

        let open_with_5_peak = reader
            .open_resumable_vector_cursor(
                Some(&small_overlay),
                &query,
                ResumableVectorCursorOptions {
                    exact: false,
                    batch_size: 1,
                    ..Default::default()
                },
                None,
            )
            .unwrap()
            .stats()
            .peak_working_bytes;

        // 3a. With headroom smaller than one long-ID `seen_logical_ids` entry
        //     (~1,070 B) above `open_with_5_peak`, the first pull MUST stop
        //     immediately as BudgetStopped because `overlay_pending` is still
        //     live (omitting `overlay_pending` would wrongly admit all 5!).
        let no_seen_headroom_cap = open_with_5_peak + 500;
        let mut tight_pull_cursor = reader
            .open_resumable_vector_cursor(
                Some(&small_overlay),
                &query,
                ResumableVectorCursorOptions {
                    exact: false,
                    batch_size: 1,
                    max_working_bytes: no_seen_headroom_cap,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let blocked = tight_pull_cursor
            .next_batch(Some(&small_overlay), 1, None)
            .unwrap();
        assert_eq!(blocked.status, ResumableVectorCursorStatus::BudgetStopped);
        assert!(blocked.candidates.is_empty());
        assert!(blocked.stats.peak_working_bytes <= no_seen_headroom_cap);

        // 3b. With headroom of 1,085 B above `open_with_5_peak`, pull 1 admits
        //     EXACTLY 1 overlay candidate (`batch_size = 1`, +1,070 B overlap
        //     while `overlay_pending` is live) and leaves the remaining 4
        //     queued; pull 2 (+1,102 B) stops cleanly as BudgetStopped!
        let pull_cap = open_with_5_peak + 1_085;
        let mut cursor = reader
            .open_resumable_vector_cursor(
                Some(&small_overlay),
                &query,
                ResumableVectorCursorOptions {
                    exact: false,
                    batch_size: 1,
                    max_working_bytes: pull_cap,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let first = cursor.next_batch(Some(&small_overlay), 1, None).unwrap();
        assert_eq!(
            first.candidates.len(),
            1,
            "first pull with batch_size=1 must not drain the entire overlay"
        );
        assert_eq!(first.status, ResumableVectorCursorStatus::MoreAvailable);
        assert!(
            first.stats.peak_working_bytes <= pull_cap,
            "first pull peak {} exceeded cap {}",
            first.stats.peak_working_bytes,
            pull_cap
        );
        assert!(first.candidates[0].id.starts_with("memory:ov5_00_"));

        let second = cursor.next_batch(Some(&small_overlay), 1, None).unwrap();
        assert_eq!(second.status, ResumableVectorCursorStatus::BudgetStopped);
        assert!(
            second.stats.peak_working_bytes <= pull_cap,
            "second pull peak {} exceeded cap {}",
            second.stats.peak_working_bytes,
            pull_cap
        );

        // 3c. With ample budget and `batch_size = 1`, all 5 overlay candidates
        //     drain one per batch in rank order before disk batches follow.
        let mut incremental = reader
            .open_resumable_vector_cursor(
                Some(&small_overlay),
                &query,
                ResumableVectorCursorOptions {
                    exact: false,
                    batch_size: 1,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        for expected_idx in 0..5usize {
            let b = incremental
                .next_batch(Some(&small_overlay), 1, None)
                .unwrap();
            assert_eq!(b.candidates.len(), 1);
            assert_eq!(b.status, ResumableVectorCursorStatus::MoreAvailable);
            assert!(
                b.candidates[0]
                    .id
                    .starts_with(&format!("memory:ov5_{expected_idx:02}_")),
                "expected overlay candidate {expected_idx}, got {}",
                b.candidates[0].id
            );
        }
    }

    #[test]
    fn two_disjoint_disk_layers_with_batch_size_one_enforce_callback_width_and_exhaust_all_ids() {
        let dir = std::env::temp_dir().join(format!(
            "hawdb-cursor-two-layer-bs1-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());

        let dim = 16usize;
        let per_layer = 24usize;
        let make_emb = |idx: usize| {
            let mut emb = vec![0.0_f32; dim];
            let angle = (idx as f64 / (per_layer * 2) as f64) * std::f64::consts::FRAC_PI_2 * 0.8;
            emb[0] = angle.cos() as f32;
            emb[1] = angle.sin() as f32;
            emb[2 + (idx % (dim - 2))] = 0.05;
            let norm: f64 = emb
                .iter()
                .map(|&x| f64::from(x) * f64::from(x))
                .sum::<f64>()
                .sqrt();
            for x in &mut emb {
                *x = (f64::from(*x) / norm) as f32;
            }
            emb
        };

        let mut expected_ids = BTreeSet::new();
        let mut layer0_docs = Vec::with_capacity(per_layer);
        for i in 0..per_layer {
            let id = format!("memory:l0_{i:02}");
            expected_ids.insert(id.clone());
            layer0_docs.push(SearchDocument {
                id,
                title: String::new(),
                content: format!("layer0 doc {i}"),
                embedding: Some(make_emb(i)),
                metadata: BTreeMap::new(),
            });
        }
        layer0_docs.sort_by(|a, b| a.id.cmp(&b.id));

        let build_opts = SearchOutOfCoreGenerationBuildOptions::default();
        let mut writer = SearchOutOfCoreGenerationWriter::create(&dir, build_opts.clone())
            .unwrap()
            .with_storage_format(SearchOutOfCoreStorageFormat::default());
        for doc in layer0_docs {
            writer.push(doc).unwrap();
        }
        writer.finish().unwrap();

        let base_reader = SearchOutOfCoreReader::open(&dir).unwrap();
        let layer1_upserts: Vec<SearchProjectionRow> = (0..per_layer)
            .map(|i| {
                expected_ids.insert(format!("memory:l1_{i:02}"));
                SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: format!("l1_{i:02}"),
                    title: String::new(),
                    body: format!("layer1 doc {i}"),
                    embedding: Some(make_emb(per_layer + i)),
                    source_id: None,
                    metadata: BTreeMap::new(),
                }
            })
            .collect();
        SearchOutOfCoreGenerationUpdate::prepare(
            &base_reader,
            SearchProjectionDelta {
                upserts: layer1_upserts,
                source_graph_commit_epoch: Some(2),
                ..Default::default()
            },
            build_opts,
            RuntimeTaskContext::default(),
        )
        .unwrap()
        .finish()
        .unwrap();

        let reader = SearchOutOfCoreReader::open(&dir).unwrap();
        assert_eq!(reader.segments.len(), 2);

        let mut query = vec![0.0_f32; dim];
        query[0] = 1.0;

        let mut cursor = reader
            .open_resumable_vector_cursor(
                None,
                &query,
                ResumableVectorCursorOptions {
                    exact: false,
                    batch_size: 1,
                    max_batches: 256,
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        assert_eq!(
            cursor.stats().mode,
            ResumableVectorScanMode::ApproximateBestFirst
        );

        let mut callback_calls = 0usize;
        let mut max_callback_width = 0usize;
        let mut seen_in_callbacks = BTreeSet::new();
        let result = cursor
            .collect_with_batched_residual(None, per_layer * 4, 0, None, |batch| {
                callback_calls += 1;
                max_callback_width = max_callback_width.max(batch.len());
                assert!(
                    batch.len() <= 1,
                    "batch_size=1 must deliver at most 1 candidate per residual callback across multiple disk layers, got {}",
                    batch.len()
                );
                for cand in batch {
                    assert!(
                        seen_in_callbacks.insert(cand.id.clone()),
                        "duplicate candidate emitted: {}",
                        cand.id
                    );
                }
                Ok(vec![true; batch.len()])
            })
            .unwrap();

        assert_eq!(result.status, ResumableVectorCursorStatus::Exhausted);
        assert_eq!(max_callback_width, 1);
        assert_eq!(callback_calls, expected_ids.len());
        let actual_ids: BTreeSet<String> = result.hits.into_iter().map(|h| h.id).collect();
        assert_eq!(actual_ids, expected_ids);
        assert_eq!(seen_in_callbacks, expected_ids);
    }
}
