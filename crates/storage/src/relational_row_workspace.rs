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

//! Bounded transaction row overlays and sparse live workspace hydration.
//!
//! The facade selects snapshots and policy. Storage owns row admission,
//! constraint closure, and read-your-own-writes state before WAL publication.

mod metrics;
#[cfg(test)]
mod tests;
mod transaction;
pub use metrics::RelationalMonotonicAppendMetrics;
pub use transaction::RelationalTransactionRowView;

use crate::relational::{
    decode_search_document_ordinal, search_index_backfill_key, search_index_block_fence,
    search_index_bounds_key, search_index_bounds_upper_key, search_index_dictionary_key,
    search_index_document_key, search_index_filter_bounds_key,
    search_index_filter_bounds_upper_key, search_index_filter_dictionary_key,
    search_index_filter_sealed_block_key, search_index_length_block_key,
    search_index_sealed_block_key, search_index_statistics_key, RelationalConstraintIndex,
    RelationalError, RelationalHydrationBudget, RelationalIndexChangeCaptureLimits,
    RelationalMonotonicAppendHydration, RelationalProjectedRow, RelationalReplayAccess,
    RelationalRow, RelationalRowChangeCaptureLimits, RelationalRowPageDemandReadError,
    RelationalRowPageProjectedRange, RelationalRowPageReadViewIdentity,
    RelationalRowPageSnapshotPointReport, RelationalRowPageSnapshotRangeReport,
    RelationalRowPageSnapshotReadError, RelationalRowPageSnapshotReadLimits,
    RelationalRowPageSnapshotReader, RelationalRowPageSnapshotRowSource,
    RelationalSparseIndexProbe, RelationalSparseLivePreparationStage, RelationalSparseRecoveryRow,
    RelationalSparseWorkspaceBuilder, RelationalState, RelationalTransaction, RelationalValue,
    SearchIndexStatistics, SearchTermDictionary, RELATIONAL_PRIMARY_INDEX_NAME,
    SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS, SEARCH_INDEX_TAIL_POSTINGS,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    ops::Bound,
    sync::Arc,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RelationalSparseLiveHydrationReport {
    pub point_reads: usize,
    pub range_reads: usize,
    pub monotonic_append_attempts: usize,
    pub monotonic_append_hits: usize,
    pub monotonic_append_fallbacks: usize,
    pub pages_read: usize,
    pub rows_decoded: usize,
    pub bytes_read: usize,
}

pub struct RelationalSparseLiveWorkspace {
    pub rows: Vec<RelationalSparseRecoveryRow>,
    pub proven_absent_primary_keys: BTreeSet<RelationalReplayAccess>,
}

pub struct RelationalProvenAbsenceConstraintIndex<'a> {
    inner: &'a dyn RelationalConstraintIndex,
    proven_absent_primary_keys: &'a BTreeSet<RelationalReplayAccess>,
}

impl<'a> RelationalProvenAbsenceConstraintIndex<'a> {
    pub fn new(
        inner: &'a dyn RelationalConstraintIndex,
        proven_absent_primary_keys: &'a BTreeSet<RelationalReplayAccess>,
    ) -> Self {
        Self {
            inner,
            proven_absent_primary_keys,
        }
    }
}

impl RelationalConstraintIndex for RelationalProvenAbsenceConstraintIndex<'_> {
    fn visit_exact_primary_keys(
        &self,
        table: &str,
        index: &str,
        key: &crate::relational::RelationalKey,
        visit: &mut dyn FnMut(&crate::relational::RelationalKey) -> bool,
    ) -> Result<(), RelationalError> {
        if index == RELATIONAL_PRIMARY_INDEX_NAME
            && self
                .proven_absent_primary_keys
                .contains(&RelationalReplayAccess {
                    table: table.to_string(),
                    primary_key: key.clone(),
                })
        {
            return Ok(());
        }
        self.inner
            .visit_exact_primary_keys(table, index, key, visit)
    }
}

struct RelationalSparseLiveHydrator<'a> {
    state: &'a RelationalState,
    reader: RelationalRowPageSnapshotReader,
    workspace: RelationalSparseWorkspaceBuilder,
    requested_fields: BTreeMap<String, Arc<[usize]>>,
    resolved_probes: BTreeSet<RelationalSparseIndexProbe>,
    hydration: RelationalHydrationBudget,
    task: hawdb_core::RuntimeTaskContext,
    limits: RelationalRowPageSnapshotReadLimits,
    pages_read: usize,
    rows_decoded: usize,
    bytes_read: usize,
    overlay_entries: usize,
    overlay_resident_bytes: usize,
    point_reads: usize,
    range_reads: usize,
    monotonic_append_attempts: usize,
    monotonic_append_hits: usize,
    monotonic_append_fallbacks: usize,
    proven_absent_primary_keys: BTreeSet<RelationalReplayAccess>,
    monotonic_append_metrics: Arc<RelationalMonotonicAppendMetrics>,
}

impl<'a> RelationalSparseLiveHydrator<'a> {
    fn new(
        state: &'a RelationalState,
        reader: RelationalRowPageSnapshotReader,
        workspace_limits: RelationalRowChangeCaptureLimits,
        monotonic_append_metrics: Arc<RelationalMonotonicAppendMetrics>,
    ) -> Self {
        let mut limits = RelationalRowPageSnapshotReadLimits::default();
        limits.demand.max_rows = nonzero_min(limits.demand.max_rows, workspace_limits.max_entries);
        limits.demand.max_bytes = nonzero_min(limits.demand.max_bytes, workspace_limits.max_bytes);
        limits.max_overlay_entries =
            nonzero_min(limits.max_overlay_entries, workspace_limits.max_entries);
        limits.max_overlay_bytes =
            nonzero_min(limits.max_overlay_bytes, workspace_limits.max_bytes);
        let max_rows = limits.demand.max_rows.get();
        let max_bytes = limits.demand.max_bytes.get();
        Self {
            state,
            reader,
            workspace: RelationalSparseWorkspaceBuilder::new(workspace_limits),
            requested_fields: BTreeMap::new(),
            resolved_probes: BTreeSet::new(),
            hydration: RelationalHydrationBudget {
                max_rows,
                max_compressed_bytes: max_bytes,
                max_decompressed_bytes: max_bytes,
                max_memory_bytes: max_bytes,
                ..RelationalHydrationBudget::default()
            },
            task: hawdb_core::RuntimeTaskContext::default(),
            limits,
            pages_read: 0,
            rows_decoded: 0,
            bytes_read: 0,
            overlay_entries: 0,
            overlay_resident_bytes: 0,
            point_reads: 0,
            range_reads: 0,
            monotonic_append_attempts: 0,
            monotonic_append_hits: 0,
            monotonic_append_fallbacks: 0,
            proven_absent_primary_keys: BTreeSet::new(),
            monotonic_append_metrics,
        }
    }

    fn workspace_snapshot(&self) -> Vec<RelationalSparseRecoveryRow> {
        self.workspace.snapshot()
    }

    fn fields(&mut self, table: &str) -> Result<Arc<[usize]>, RelationalError> {
        if let Some(fields) = self.requested_fields.get(table) {
            return Ok(Arc::clone(fields));
        }
        let schema = self.state.table_schema(table).ok_or_else(|| {
            RelationalError::Corruption(format!(
                "sparse relational live hydration references unknown table {table}"
            ))
        })?;
        let fields = Arc::<[usize]>::from((0..schema.columns.len()).collect::<Vec<_>>());
        self.requested_fields
            .insert(table.to_string(), Arc::clone(&fields));
        Ok(fields)
    }

    fn hydrate_point(&mut self, access: &RelationalReplayAccess) -> Result<bool, RelationalError> {
        if self.workspace.contains(access) {
            return Ok(false);
        }
        self.point_reads = self.point_reads.checked_add(1).ok_or_else(|| {
            RelationalError::Admission(
                "sparse relational live point-read counter overflow".to_string(),
            )
        })?;
        let fields = self.fields(&access.table)?;
        let limits = self.remaining_limits()?;
        let (mut projected, report) = self
            .reader
            .point_projected(
                &access.table,
                &access.primary_key,
                &fields,
                limits,
                &mut self.hydration,
                &self.task,
            )
            .map_err(map_sparse_live_snapshot_error)?;
        if projected
            .as_ref()
            .is_some_and(|row| row.primary_key != access.primary_key)
        {
            return Err(RelationalError::Corruption(format!(
                "sparse relational live point read returned the wrong primary key for table {}",
                access.table
            )));
        }
        if let Some(row) = &mut projected {
            self.state.hydrate_projected_row_with_context(
                &access.table,
                row,
                &mut self.hydration,
                Some(&self.task),
            )?;
        }
        self.record_point(&report)?;
        let row = projected
            .map(|row| complete_sparse_projected_row(&access.table, &fields, row))
            .transpose()?;
        self.workspace.insert(RelationalSparseRecoveryRow {
            table: access.table.clone(),
            primary_key: access.primary_key.clone(),
            row,
        })
    }

    fn hydrate_table(&mut self, table: &str) -> Result<(), RelationalError> {
        self.hydrate_range(table, Bound::Unbounded, Bound::Unbounded)
    }

    fn hydrate_range(
        &mut self,
        table: &str,
        lower: Bound<&crate::relational::RelationalKey>,
        upper: Bound<&crate::relational::RelationalKey>,
    ) -> Result<(), RelationalError> {
        self.range_reads = self.range_reads.checked_add(1).ok_or_else(|| {
            RelationalError::Admission(
                "sparse relational live range-read counter overflow".to_string(),
            )
        })?;
        let fields = self.fields(table)?;
        let limits = self.remaining_limits()?;
        let state = self.state;
        let task = &self.task;
        let workspace = &mut self.workspace;
        let mut callback_error = None;
        let read_result = self.reader.visit_projected_range_resolving(
            RelationalRowPageProjectedRange {
                table,
                lower,
                upper,
                requested_fields: &fields,
            },
            limits,
            &mut self.hydration,
            task,
            |row, budget, task| {
                state
                    .hydrate_projected_row_with_context(table, row, budget, Some(task))
                    .map_err(map_sparse_live_state_to_demand_error)
            },
            |row, _| {
                let primary_key = row.primary_key.clone();
                match complete_sparse_projected_row(table, &fields, row).and_then(|row| {
                    workspace.insert(RelationalSparseRecoveryRow {
                        table: table.to_string(),
                        primary_key,
                        row: Some(row),
                    })
                }) {
                    Ok(_) => true,
                    Err(error) => {
                        callback_error = Some(error);
                        false
                    }
                }
            },
        );
        let report = read_result.map_err(map_sparse_live_snapshot_error)?;
        self.record_range(&report)?;
        if let Some(error) = callback_error {
            return Err(error);
        }
        if report.demand.stopped_early {
            return Err(RelationalError::Corruption(format!(
                "sparse relational live hydration stopped while scanning table {table}"
            )));
        }
        Ok(())
    }

    fn hydrate_monotonic_append(
        &mut self,
        append: &RelationalMonotonicAppendHydration,
    ) -> Result<(), RelationalError> {
        self.monotonic_append_attempts =
            self.monotonic_append_attempts
                .checked_add(1)
                .ok_or_else(|| {
                    RelationalError::Admission(
                        "sparse relational monotonic-append counter overflow".to_string(),
                    )
                })?;
        let Some(first_key) = append.primary_keys.first() else {
            return Err(RelationalError::Corruption(
                "monotonic append hydration contains no primary keys".to_string(),
            ));
        };
        // A page straddling the partition's end costs one real page read.
        // It runs under this hydration's remaining limits and shared budget,
        // and is charged on the hit and the fallback path alike.
        let limits = self.remaining_limits()?;
        let proof = self
            .reader
            .prove_partition_absent_at_or_after(
                &append.table,
                &append.partition_prefix,
                first_key,
                limits.demand,
                &mut self.hydration,
                &self.task,
            )
            .map_err(map_sparse_live_snapshot_error)?;
        self.record_snapshot_read(proof.identity, &proof.demand, 0, 0, 0)?;
        if !proof.absent {
            self.monotonic_append_fallbacks = self
                .monotonic_append_fallbacks
                .checked_add(1)
                .ok_or_else(|| {
                    RelationalError::Admission(
                        "sparse relational monotonic-append fallback counter overflow".to_string(),
                    )
                })?;
            self.monotonic_append_metrics.record_fallback();
            return self.hydrate_append_points(append);
        }

        self.monotonic_append_hits =
            self.monotonic_append_hits.checked_add(1).ok_or_else(|| {
                RelationalError::Admission(
                    "sparse relational monotonic-append hit counter overflow".to_string(),
                )
            })?;
        self.monotonic_append_metrics
            .record_hit(append.primary_keys.len());
        for primary_key in &append.primary_keys {
            self.proven_absent_primary_keys
                .insert(RelationalReplayAccess {
                    table: append.table.clone(),
                    primary_key: primary_key.clone(),
                });
            self.workspace.insert(RelationalSparseRecoveryRow {
                table: append.table.clone(),
                primary_key: primary_key.clone(),
                row: None,
            })?;
        }
        Ok(())
    }

    fn hydrate_append_points(
        &mut self,
        append: &RelationalMonotonicAppendHydration,
    ) -> Result<(), RelationalError> {
        for primary_key in &append.primary_keys {
            self.hydrate_point(&RelationalReplayAccess {
                table: append.table.clone(),
                primary_key: primary_key.clone(),
            })?;
        }
        Ok(())
    }

    fn search_index_row_bytes(
        &self,
        table: &str,
        key: &crate::relational::RelationalKey,
    ) -> Result<Option<Vec<u8>>, RelationalError> {
        let access = RelationalReplayAccess {
            table: table.to_string(),
            primary_key: key.clone(),
        };
        let Some(row) = self.workspace.get(&access) else {
            return Ok(None);
        };
        match row.values() {
            [_, _, _, RelationalValue::Bytea(data)] => Ok(Some(data.clone())),
            _ => Err(RelationalError::Corruption(
                "search index row has an invalid payload".into(),
            )),
        }
    }

    fn scan_search_index_block_fences(
        &mut self,
        index_table: &str,
        lower: &crate::relational::RelationalKey,
        upper: &crate::relational::RelationalKey,
    ) -> Result<Vec<u64>, RelationalError> {
        self.range_reads = self.range_reads.checked_add(1).ok_or_else(|| {
            RelationalError::Admission(
                "sparse relational live range-read counter overflow".to_string(),
            )
        })?;
        let limits = self.remaining_limits()?;
        let mut fences = Vec::new();
        let mut callback_error = None;
        let read_result = self.reader.visit_projected_range_unhydrated(
            RelationalRowPageProjectedRange {
                table: index_table,
                lower: Bound::Included(lower),
                upper: Bound::Excluded(upper),
                requested_fields: &[2],
            },
            limits,
            &self.task,
            |row| match search_index_block_fence(&row.primary_key.0[2]) {
                Ok(fence) => {
                    fences.push(fence);
                    true
                }
                Err(error) => {
                    callback_error = Some(error);
                    false
                }
            },
        );
        let report = read_result.map_err(map_sparse_live_snapshot_error)?;
        self.record_range(&report)?;
        if let Some(error) = callback_error {
            return Err(error);
        }
        if report.demand.stopped_early {
            return Err(RelationalError::Corruption(format!(
                "sparse relational live hydration stopped while scanning search index {index_table} block bounds"
            )));
        }
        Ok(fences)
    }

    #[allow(clippy::too_many_arguments)]
    fn hydrate_search_posting_space<K: Ord>(
        &mut self,
        index_table: &str,
        all_keys: BTreeSet<K>,
        added_per_key: &BTreeMap<K, usize>,
        existing_ordinals_by_key: &BTreeMap<K, Vec<u64>>,
        added_ordinals_by_key: &BTreeMap<K, Vec<u64>>,
        removed_keys: &BTreeSet<K>,
        dictionary_key: impl Fn(&K) -> crate::relational::RelationalKey,
        sealed_block_key: impl Fn(&K, u64) -> crate::relational::RelationalKey,
        bounds_key: impl Fn(&K, u64) -> crate::relational::RelationalKey,
        bounds_upper_key: impl Fn(&K) -> crate::relational::RelationalKey,
    ) -> Result<(), RelationalError> {
        for key in all_keys {
            let dict_key = dictionary_key(&key);
            self.hydrate_point(&RelationalReplayAccess {
                table: index_table.to_string(),
                primary_key: dict_key.clone(),
            })?;
            let Some(dict_bytes) = self.search_index_row_bytes(index_table, &dict_key)? else {
                continue;
            };
            let dictionary = SearchTermDictionary::decode(&dict_bytes)?;
            if dictionary.sealed_blocks == 0 {
                continue;
            }
            let mut sealed_ordinals = existing_ordinals_by_key
                .get(&key)
                .map(|ordinals| {
                    ordinals
                        .iter()
                        .copied()
                        .filter(|&ordinal| ordinal < dictionary.tail_start)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            sealed_ordinals.sort_unstable();
            sealed_ordinals.dedup();
            let added_tail = added_per_key
                .get(&key)
                .copied()
                .unwrap_or(0)
                .saturating_add(
                    added_ordinals_by_key
                        .get(&key)
                        .map(|ordinals| {
                            ordinals
                                .iter()
                                .filter(|&&ordinal| ordinal >= dictionary.tail_start)
                                .count()
                        })
                        .unwrap_or(0),
                );
            let tail_may_flush =
                dictionary.tail.len().saturating_add(added_tail) >= SEARCH_INDEX_TAIL_POSTINGS;
            let may_delete_fence_zero =
                dictionary.sealed_blocks == 1 && removed_keys.contains(&key);
            if sealed_ordinals.is_empty() && !tail_may_flush && !may_delete_fence_zero {
                continue;
            }
            let mut fences_to_hydrate = BTreeSet::<u64>::new();
            if may_delete_fence_zero {
                fences_to_hydrate.insert(0);
            }
            if !sealed_ordinals.is_empty() || tail_may_flush {
                let lower = bounds_key(&key, 0);
                let upper = bounds_upper_key(&key);
                let fences = self.scan_search_index_block_fences(index_table, &lower, &upper)?;
                if tail_may_flush && let Some(&last_fence) = fences.last() {
                    fences_to_hydrate.insert(last_fence);
                }
                for ordinal in sealed_ordinals {
                    if fences.is_empty() {
                        break;
                    }
                    let idx = fences
                        .partition_point(|&fence| fence <= ordinal)
                        .saturating_sub(1);
                    fences_to_hydrate.insert(fences[idx]);
                    if let Some(prev) = idx.checked_sub(1).and_then(|i| fences.get(i)).copied() {
                        fences_to_hydrate.insert(prev);
                    }
                    if let Some(next) = fences.get(idx + 1).copied() {
                        fences_to_hydrate.insert(next);
                    }
                }
            }
            for fence in fences_to_hydrate {
                for row_key in [sealed_block_key(&key, fence), bounds_key(&key, fence)] {
                    self.hydrate_point(&RelationalReplayAccess {
                        table: index_table.to_string(),
                        primary_key: row_key,
                    })?;
                }
            }
        }
        Ok(())
    }

    fn hydrate_search_indexes(
        &mut self,
        transaction: &RelationalTransaction,
        options: &RelationalSparseLiveHydrationOptions,
    ) -> Result<(), RelationalError> {
        if !self.state.has_search_indexes() {
            return Ok(());
        }
        let targets = self.state.collect_sparse_search_index_hydration_targets(
            RelationalSparseLivePreparationStage {
                transaction: transaction.clone(),
                hydrated_workspace: self.workspace.snapshot(),
                mutation_limits: options.mutation_limits,
                overflow_config: options.overflow_config,
                index_capture_limits: options.index_capture_limits,
                row_capture_limits: options.row_capture_limits,
            },
        )?;
        for target in targets {
            let index_table = &target.index_table;
            if target.backfill_pending {
                self.hydrate_point(&RelationalReplayAccess {
                    table: index_table.clone(),
                    primary_key: search_index_backfill_key(),
                })?;
            }
            let stats_key = search_index_statistics_key();
            self.hydrate_point(&RelationalReplayAccess {
                table: index_table.clone(),
                primary_key: stats_key.clone(),
            })?;
            let statistics = self
                .search_index_row_bytes(index_table, &stats_key)?
                .map(|bytes| SearchIndexStatistics::decode(&bytes))
                .transpose()?
                .unwrap_or_default();

            // Hydrate length blocks for newly allocated ordinals.
            let mut length_blocks = BTreeSet::<u64>::new();
            for offset in 0..target.new_document_count {
                let ordinal = statistics.next_ordinal.saturating_add(offset);
                length_blocks.insert(ordinal / SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS);
            }

            // Hydrate existing document rows to discover their ordinals and length blocks.
            let mut all_terms: BTreeSet<String> = target.added_per_term.keys().cloned().collect();
            let mut existing_ordinals_by_term = BTreeMap::<String, Vec<u64>>::new();
            let mut added_ordinals_by_term = BTreeMap::<String, Vec<u64>>::new();
            let mut removed_terms = BTreeSet::<String>::new();
            let mut all_filters: BTreeSet<Vec<u8>> =
                target.added_per_filter.keys().cloned().collect();
            let mut existing_ordinals_by_filter = BTreeMap::<Vec<u8>, Vec<u64>>::new();
            let mut added_ordinals_by_filter = BTreeMap::<Vec<u8>, Vec<u64>>::new();
            let mut removed_filters = BTreeSet::<Vec<u8>>::new();
            for existing in &target.existing_documents {
                let doc_key = search_index_document_key(&existing.document_key);
                self.hydrate_point(&RelationalReplayAccess {
                    table: index_table.clone(),
                    primary_key: doc_key.clone(),
                })?;
                let Some(ordinal_bytes) = self.search_index_row_bytes(index_table, &doc_key)?
                else {
                    continue;
                };
                let ordinal = decode_search_document_ordinal(&ordinal_bytes)?;
                length_blocks.insert(ordinal / SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS);
                for term in &existing.terms {
                    all_terms.insert(term.clone());
                    existing_ordinals_by_term
                        .entry(term.clone())
                        .or_default()
                        .push(ordinal);
                }
                for term in &existing.added_terms {
                    added_ordinals_by_term
                        .entry(term.clone())
                        .or_default()
                        .push(ordinal);
                }
                for term in &existing.removed_terms {
                    removed_terms.insert(term.clone());
                }
                for filter_key in &existing.filters {
                    all_filters.insert(filter_key.clone());
                    existing_ordinals_by_filter
                        .entry(filter_key.clone())
                        .or_default()
                        .push(ordinal);
                }
                for filter_key in &existing.added_filters {
                    added_ordinals_by_filter
                        .entry(filter_key.clone())
                        .or_default()
                        .push(ordinal);
                }
                for filter_key in &existing.removed_filters {
                    removed_filters.insert(filter_key.clone());
                }
            }

            for block in length_blocks {
                let key = search_index_length_block_key(
                    block.saturating_mul(SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS),
                );
                self.hydrate_point(&RelationalReplayAccess {
                    table: index_table.clone(),
                    primary_key: key,
                })?;
            }

            self.hydrate_search_posting_space(
                index_table,
                all_terms,
                &target.added_per_term,
                &existing_ordinals_by_term,
                &added_ordinals_by_term,
                &removed_terms,
                |term| search_index_dictionary_key(term),
                |term, fence| search_index_sealed_block_key(term, fence),
                |term, fence| search_index_bounds_key(term, fence),
                |term| search_index_bounds_upper_key(term),
            )?;
            self.hydrate_search_posting_space(
                index_table,
                all_filters,
                &target.added_per_filter,
                &existing_ordinals_by_filter,
                &added_ordinals_by_filter,
                &removed_filters,
                |filter_key| search_index_filter_dictionary_key(filter_key),
                |filter_key, fence| search_index_filter_sealed_block_key(filter_key, fence),
                |filter_key, fence| search_index_filter_bounds_key(filter_key, fence),
                |filter_key| search_index_filter_bounds_upper_key(filter_key),
            )?;
        }
        Ok(())
    }

    fn report(&self) -> RelationalSparseLiveHydrationReport {
        RelationalSparseLiveHydrationReport {
            point_reads: self.point_reads,
            range_reads: self.range_reads,
            monotonic_append_attempts: self.monotonic_append_attempts,
            monotonic_append_hits: self.monotonic_append_hits,
            monotonic_append_fallbacks: self.monotonic_append_fallbacks,
            pages_read: self.pages_read,
            rows_decoded: self.rows_decoded,
            bytes_read: self.bytes_read,
        }
    }

    fn proven_absent_primary_keys(&self) -> BTreeSet<RelationalReplayAccess> {
        self.proven_absent_primary_keys.clone()
    }

    fn resolve_probe(
        &mut self,
        probe: &RelationalSparseIndexProbe,
        index: &dyn RelationalConstraintIndex,
    ) -> Result<(), RelationalError> {
        if self.resolved_probes.contains(probe) {
            return Ok(());
        }
        if probe.index == RELATIONAL_PRIMARY_INDEX_NAME
            && self
                .proven_absent_primary_keys
                .contains(&RelationalReplayAccess {
                    table: probe.table.clone(),
                    primary_key: probe.index_key.clone(),
                })
        {
            self.resolved_probes.insert(probe.clone());
            return Ok(());
        }
        let mut missing = Vec::new();
        let mut stopped_for_budget = false;
        let remaining_entries = self.workspace.remaining_entries();
        index.visit_exact_primary_keys(
            &probe.table,
            &probe.index,
            &probe.index_key,
            &mut |primary_key| {
                let access = RelationalReplayAccess {
                    table: probe.table.clone(),
                    primary_key: primary_key.clone(),
                };
                if self.workspace.contains(&access) {
                    return true;
                }
                if missing.len() >= remaining_entries {
                    stopped_for_budget = true;
                    return false;
                }
                missing.push(access);
                true
            },
        )?;
        if stopped_for_budget {
            return Err(RelationalError::Admission(format!(
                "sparse relational live index probe {}.{} exceeds the remaining {}-entry workspace budget",
                probe.table, probe.index, remaining_entries
            )));
        }
        for access in missing {
            self.hydrate_point(&access)?;
        }
        self.resolved_probes.insert(probe.clone());
        Ok(())
    }

    fn remaining_limits(&self) -> Result<RelationalRowPageSnapshotReadLimits, RelationalError> {
        Ok(RelationalRowPageSnapshotReadLimits {
            demand: crate::relational::RelationalRowPageDemandReadLimits {
                max_pages: sparse_remaining(self.limits.demand.max_pages, self.pages_read, "page")?,
                max_rows: sparse_remaining(self.limits.demand.max_rows, self.rows_decoded, "row")?,
                max_bytes: sparse_remaining(
                    self.limits.demand.max_bytes,
                    self.bytes_read,
                    "read-byte",
                )?,
                max_pins: self.limits.demand.max_pins,
                max_tree_height: self.limits.demand.max_tree_height,
            },
            max_overlay_entries: sparse_remaining(
                self.limits.max_overlay_entries,
                self.overlay_entries,
                "overlay-entry",
            )?,
            max_overlay_bytes: sparse_remaining(
                self.limits.max_overlay_bytes,
                self.overlay_resident_bytes,
                "overlay-byte",
            )?,
        })
    }

    fn record_point(
        &mut self,
        report: &RelationalRowPageSnapshotPointReport,
    ) -> Result<(), RelationalError> {
        let overlay_entries = usize::from(matches!(
            report.source,
            RelationalRowPageSnapshotRowSource::Recovery
                | RelationalRowPageSnapshotRowSource::Live
                | RelationalRowPageSnapshotRowSource::Deleted
        ));
        self.record_snapshot_read(
            report.identity,
            &report.demand,
            report.recovery.bytes_read,
            overlay_entries,
            report.overlay_resident_bytes,
        )
    }

    fn record_range(
        &mut self,
        report: &RelationalRowPageSnapshotRangeReport,
    ) -> Result<(), RelationalError> {
        self.record_snapshot_read(
            report.identity,
            &report.demand,
            report.recovery.bytes_read,
            report.overlay_entries,
            report.overlay_resident_bytes,
        )
    }

    fn record_snapshot_read(
        &mut self,
        identity: RelationalRowPageReadViewIdentity,
        demand: &crate::relational::RelationalRowPageDemandReadReport,
        recovery_bytes: u64,
        overlay_entries: usize,
        overlay_resident_bytes: usize,
    ) -> Result<(), RelationalError> {
        if identity != self.reader.identity() {
            return Err(RelationalError::Corruption(
                "sparse relational live row view identity changed during hydration".to_string(),
            ));
        }
        self.pages_read = sparse_add_with_limit(
            self.pages_read,
            demand.pages_read,
            self.limits.demand.max_pages.get(),
            "page",
        )?;
        self.rows_decoded = sparse_add_with_limit(
            self.rows_decoded,
            demand.rows_decoded,
            self.limits.demand.max_rows.get(),
            "row",
        )?;
        let recovery_bytes = usize::try_from(recovery_bytes).map_err(|_| {
            RelationalError::Admission(
                "sparse relational live recovery bytes exceed platform capacity".to_string(),
            )
        })?;
        let read_bytes = demand
            .bytes_read
            .checked_add(recovery_bytes)
            .ok_or_else(|| {
                RelationalError::Admission(
                    "sparse relational live read-byte counter overflow".to_string(),
                )
            })?;
        self.bytes_read = sparse_add_with_limit(
            self.bytes_read,
            read_bytes,
            self.limits.demand.max_bytes.get(),
            "read-byte",
        )?;
        self.overlay_entries = sparse_add_with_limit(
            self.overlay_entries,
            overlay_entries,
            self.limits.max_overlay_entries.get(),
            "overlay-entry",
        )?;
        self.overlay_resident_bytes = sparse_add_with_limit(
            self.overlay_resident_bytes,
            overlay_resident_bytes,
            self.limits.max_overlay_bytes.get(),
            "overlay-byte",
        )?;
        Ok(())
    }
}

pub fn nonzero_min(left: NonZeroUsize, right: NonZeroUsize) -> NonZeroUsize {
    NonZeroUsize::new(left.get().min(right.get())).expect("minimum of non-zero limits is non-zero")
}

fn sparse_remaining(
    limit: NonZeroUsize,
    used: usize,
    name: &'static str,
) -> Result<NonZeroUsize, RelationalError> {
    limit
        .get()
        .checked_sub(used)
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| {
            RelationalError::Admission(format!(
                "sparse relational live hydration exhausted its {} {name} budget",
                limit.get()
            ))
        })
}

fn sparse_add_with_limit(
    current: usize,
    additional: usize,
    limit: usize,
    name: &'static str,
) -> Result<usize, RelationalError> {
    let next = current.checked_add(additional).ok_or_else(|| {
        RelationalError::Admission(format!(
            "sparse relational live hydration {name} counter overflow"
        ))
    })?;
    if next > limit {
        return Err(RelationalError::Admission(format!(
            "sparse relational live hydration requires {next} {name}s, exceeding limit {limit}"
        )));
    }
    Ok(next)
}

fn complete_sparse_projected_row(
    table: &str,
    fields: &[usize],
    projected: RelationalProjectedRow,
) -> Result<RelationalRow, RelationalError> {
    if projected.fields.len() != fields.len()
        || projected
            .fields
            .iter()
            .zip(fields)
            .any(|(field, expected)| field.ordinal != *expected)
    {
        return Err(RelationalError::Corruption(format!(
            "sparse relational live read returned an incomplete row for table {table}"
        )));
    }
    Ok(RelationalRow::new(
        projected
            .fields
            .into_iter()
            .map(|field| field.value)
            .collect(),
    ))
}

fn map_sparse_live_state_to_demand_error(
    error: RelationalError,
) -> RelationalRowPageDemandReadError {
    match error {
        RelationalError::UnsupportedFormat(error) => {
            RelationalRowPageDemandReadError::UnsupportedFormat(error)
        }
        RelationalError::FileDescriptors(error) => {
            RelationalRowPageDemandReadError::FileDescriptors(error)
        }
        RelationalError::Stopped(reason) => RelationalRowPageDemandReadError::Stopped(reason),
        RelationalError::Admission(message) | RelationalError::LiveOverlayLimit { message, .. } => {
            RelationalRowPageDemandReadError::Admission(message)
        }
        RelationalError::Durability(message) => {
            RelationalRowPageDemandReadError::Durability(message)
        }
        RelationalError::Schema(message)
        | RelationalError::Constraint(message)
        | RelationalError::Corruption(message) => {
            RelationalRowPageDemandReadError::Corrupt(message)
        }
    }
}

fn map_sparse_live_snapshot_error(error: RelationalRowPageSnapshotReadError) -> RelationalError {
    match error {
        RelationalRowPageSnapshotReadError::UnsupportedFormat(error) => {
            RelationalError::UnsupportedFormat(error)
        }
        RelationalRowPageSnapshotReadError::FileDescriptors(error) => {
            RelationalError::FileDescriptors(error)
        }
        RelationalRowPageSnapshotReadError::Admission(message) => {
            RelationalError::Admission(message)
        }
        RelationalRowPageSnapshotReadError::Stopped(reason) => RelationalError::Stopped(reason),
        RelationalRowPageSnapshotReadError::MissingTable(table) => RelationalError::Corruption(
            format!("sparse relational live snapshot is missing table {table}"),
        ),
        RelationalRowPageSnapshotReadError::Corrupt(message) => {
            RelationalError::Corruption(message)
        }
        RelationalRowPageSnapshotReadError::Durability(message) => {
            RelationalError::Durability(message)
        }
    }
}

/// Explicit facade-selected policy for one bounded hydration operation.
#[derive(Debug, Clone, Copy)]
pub struct RelationalSparseLiveHydrationOptions {
    pub mutation_limits: crate::relational::RelationalMutationLimits,
    pub overflow_config: crate::relational::RelationalOverflowConfig,
    pub index_capture_limits: RelationalIndexChangeCaptureLimits,
    pub row_capture_limits: RelationalRowChangeCaptureLimits,
    pub monotonic_append_fast_path_enabled: bool,
}

/// Completes the row and constraint working set against one pinned snapshot.
/// This does not select a database generation or publish a WAL mutation.
pub fn hydrate_sparse_relational_workspace(
    state: &RelationalState,
    reader: RelationalRowPageSnapshotReader,
    transaction: &RelationalTransaction,
    constraint_index: &dyn RelationalConstraintIndex,
    options: RelationalSparseLiveHydrationOptions,
    metrics: Arc<RelationalMonotonicAppendMetrics>,
) -> Result<
    (
        Vec<RelationalSparseRecoveryRow>,
        RelationalSparseLiveHydrationReport,
        BTreeSet<RelationalReplayAccess>,
    ),
    RelationalError,
> {
    if !state.canonical_row_metadata_only() {
        return Err(RelationalError::Admission(
            "sparse relational live hydration requires canonical metadata-only state".to_string(),
        ));
    }
    let plan = state.plan_sparse_transaction_hydration(transaction)?;
    let mut hydrator =
        RelationalSparseLiveHydrator::new(state, reader, options.row_capture_limits, metrics);
    for access in plan.point_access() {
        hydrator.hydrate_point(access)?;
    }
    for append in plan.monotonic_appends() {
        if options.monotonic_append_fast_path_enabled {
            hydrator.hydrate_monotonic_append(append)?;
        } else {
            hydrator.hydrate_append_points(append)?;
        }
    }
    for table in plan.scan_tables() {
        hydrator.hydrate_table(table)?;
    }
    for (table, range) in plan.ranges() {
        hydrator.hydrate_range(table, range.lower.as_ref(), range.upper.as_ref())?;
    }
    for probe in plan.index_probes() {
        hydrator.resolve_probe(probe, constraint_index)?;
    }

    loop {
        let previous_entries = hydrator.workspace.len();
        hydrator.hydrate_search_indexes(transaction, &options)?;
        let preparation = state.prepare_sparse_transaction_for_authoritative_live(
            RelationalSparseLivePreparationStage {
                transaction: transaction.clone(),
                hydrated_workspace: hydrator.workspace_snapshot(),
                mutation_limits: options.mutation_limits,
                overflow_config: options.overflow_config,
                index_capture_limits: options.index_capture_limits,
                row_capture_limits: options.row_capture_limits,
            },
        )?;
        for access in preparation.replay_access().entries() {
            hydrator.hydrate_point(access)?;
        }
        for probe in preparation.constraint_probes() {
            hydrator.resolve_probe(probe, constraint_index)?;
        }
        if hydrator.workspace.len() == previous_entries {
            let report = hydrator.report();
            let proven_absent_primary_keys = hydrator.proven_absent_primary_keys();
            return Ok((
                hydrator.workspace_snapshot(),
                report,
                proven_absent_primary_keys,
            ));
        }
    }
}
