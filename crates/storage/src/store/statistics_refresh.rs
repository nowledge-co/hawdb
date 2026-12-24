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

use super::*;
use hawdb_storage::statistics_refresh::{
    OptimizerStatisticsRefreshAccounting, RefreshSpillDirectory, StatsRecord, StatsRunOptions,
    StatsRunWriter,
};

/// Outcome of installing snapshot-computed optimizer statistics under the
/// short write guard (#2033).
#[doc(hidden)]
#[derive(Debug, Clone)]
pub enum StatisticsInstallOutcome {
    Installed {
        previous_statistics: Box<GraphStatistics>,
        previous_dirty_state: AdvancedStatisticsDirtyState,
    },
    Discarded,
}

impl GraphStore {
    /// Background optimizer-statistics refresh work, if any is due.
    ///
    /// Only durable stores have the background task. An out-of-core store is
    /// due after any change; a resident store above the synchronous bound is
    /// due once its committed dirty operations exceed
    /// `max(1000, 10% of records)`, its distributions are unavailable, or an
    /// index sample is missing or stale.
    #[doc(hidden)]
    pub fn optimizer_statistics_refresh_work(
        &self,
        catalog: &Catalog,
    ) -> Option<OptimizerStatisticsRefreshWork> {
        if self.durable.is_none()
            || self.optimizer_statistics_path() == OptimizerStatisticsPath::SynchronousSmallGraph
        {
            return None;
        }

        let mut missing_sample_count = 0usize;
        let mut stale_updates = 0u64;
        let supported_index_ids = catalog
            .property_indexes()
            .map(|index| index.id)
            .chain(catalog.composite_property_indexes().map(|index| index.id))
            .filter(|index_id| catalog.supports_index_statistics(*index_id));
        for index_id in supported_index_ids {
            match self.checkpoint_statistics.index_samples.get(&index_id) {
                None => missing_sample_count = missing_sample_count.saturating_add(1),
                Some(sample) if sample.is_stale() => {
                    stale_updates = stale_updates.saturating_add(sample.updates_since_sample);
                }
                Some(_) => {}
            }
        }
        let freshness = self
            .checkpoint_statistics
            .advanced_statistics_freshness(self.commit_epoch);
        let record_count = self.committed_statistics_records();
        let dirty_operations = self.advanced_statistics_dirty.mutation_operations();
        let due = if self.canonical_base_out_of_core {
            freshness != AdvancedStatisticsFreshness::Fresh
                || !self.advanced_statistics_dirty.is_empty()
                || missing_sample_count != 0
                || stale_updates != 0
        } else {
            freshness == AdvancedStatisticsFreshness::Unavailable
                || dirty_operations > statistics_refresh_dirty_operation_threshold(record_count)
                || missing_sample_count != 0
                || stale_updates != 0
        };
        if !due {
            return None;
        }

        Some(OptimizerStatisticsRefreshWork {
            estimated_operations: usize::try_from(record_count).unwrap_or(usize::MAX).max(1),
            recent_delta_operations: usize::try_from(stale_updates.max(dirty_operations))
                .unwrap_or(usize::MAX)
                .saturating_add(missing_sample_count),
            source_commit_lag: self
                .checkpoint_statistics
                .advanced_statistics_commit_lag(self.commit_epoch),
        })
    }

    /// Returns whether this store is backed by durable storage.
    #[doc(hidden)]
    pub fn has_durable_storage(&self) -> bool {
        self.durable.is_some()
    }

    /// Refreshes the cached optimizer statistics of a durable store. An
    /// out-of-core store streams its graph through bounded spill runs; a
    /// resident store recomputes from its resident records, bounded by
    /// `max_input_records`.
    pub fn refresh_optimizer_statistics_external(
        &mut self,
        catalog: &Catalog,
        options: &OptimizerStatisticsRefreshOptions,
    ) -> Result<OptimizerStatisticsRefreshReport> {
        options.validate()?;
        if self.durable.is_none() {
            return Err(HawDBError::Execution(
                "external optimizer statistics refresh requires durable storage".to_string(),
            ));
        }
        let snapshot_dirty_state = self.advanced_statistics_dirty;
        let (statistics, report) = self.compute_optimizer_statistics_external(catalog, options)?;
        match self.install_refreshed_statistics(
            statistics,
            report.source_commit_epoch,
            snapshot_dirty_state,
        ) {
            StatisticsInstallOutcome::Installed { .. } => Ok(report),
            StatisticsInstallOutcome::Discarded => Err(HawDBError::Execution(
                "optimizer statistics refresh source epoch changed before publication".to_string(),
            )),
        }
    }

    /// Computes refreshed optimizer statistics from this store (typically a
    /// read snapshot taken without holding the database write guard, #2033)
    /// without mutating live statistics or requiring `self.durable`.
    #[doc(hidden)]
    pub fn compute_optimizer_statistics_external(
        &self,
        catalog: &Catalog,
        options: &OptimizerStatisticsRefreshOptions,
    ) -> Result<(GraphStatistics, OptimizerStatisticsRefreshReport)> {
        options.validate()?;
        if !self.canonical_base_out_of_core {
            return self.compute_resident_optimizer_statistics_background(catalog, options);
        }

        self.statistics_recomputes
            .record(StatisticsRecomputeSite::Background);
        let source_commit_epoch = self.commit_epoch;
        let spill = RefreshSpillDirectory::create(&options.spill_directory)?;
        let run_options = StatsRunOptions {
            memory_budget_bytes: options.memory_budget_bytes,
            max_spill_bytes: options.max_spill_bytes,
            max_spill_runs: options.max_spill_runs,
            max_generated_facts: options.max_generated_facts,
        };
        let mut writer = StatsRunWriter::new(spill.path(), catalog, &run_options);
        let mut work = OptimizerStatisticsRefreshAccounting::new(options);

        self.try_visit_nodes_owned(None, |node| {
            work.read_node()?;
            for label in &node.labels {
                for (property, value) in &node.properties {
                    writer.push_node_property(*label, property, value)?;
                }
            }
            writer.push_node_index_entries(&node)?;
            Ok(GraphScanControl::Continue)
        })?;

        self.try_visit_relationships_owned(None, |relationship| {
            work.read_relationship()?;
            writer.push(StatsRecord::RelSource {
                rel_type: relationship.rel_type,
                node: relationship.source,
            })?;
            writer.push(StatsRecord::RelTarget {
                rel_type: relationship.rel_type,
                node: relationship.target,
            })?;
            for (property, value) in &relationship.properties {
                writer.push_relationship_property(relationship.rel_type, property, value)?;
            }
            let source = self.node_owned(relationship.source)?.ok_or_else(|| {
                HawDBError::Storage(format!(
                    "optimizer statistics refresh found relationship {} with missing source {}",
                    relationship.id.0, relationship.source.0
                ))
            })?;
            work.read_node()?;
            let target = self.node_owned(relationship.target)?.ok_or_else(|| {
                HawDBError::Storage(format!(
                    "optimizer statistics refresh found relationship {} with missing target {}",
                    relationship.id.0, relationship.target.0
                ))
            })?;
            work.read_node()?;
            for source_label in &source.labels {
                for target_label in &target.labels {
                    writer.push(StatsRecord::PathCount {
                        source_label: *source_label,
                        rel_type: relationship.rel_type,
                        target_label: *target_label,
                    })?;
                    writer.push(StatsRecord::PathSource {
                        source_label: *source_label,
                        rel_type: relationship.rel_type,
                        target_label: *target_label,
                        node: relationship.source,
                    })?;
                    writer.push(StatsRecord::PathTarget {
                        source_label: *source_label,
                        rel_type: relationship.rel_type,
                        target_label: *target_label,
                        node: relationship.target,
                    })?;
                }
            }
            Ok(GraphScanControl::Continue)
        })?;

        let rel_types = self
            .basic_statistics()
            .rel_type_counts
            .keys()
            .copied()
            .collect::<Vec<_>>();
        self.try_visit_nodes_owned(None, |source| {
            work.read_node()?;
            for source_label in &source.labels {
                for rel_type in &rel_types {
                    collect_bounded_path_facts(
                        self,
                        source.id,
                        1,
                        BoundedPathSpec {
                            root_source: source.id,
                            source_label: *source_label,
                            rel_type: *rel_type,
                        },
                        &mut writer,
                        &mut work,
                    )?;
                }
            }
            if work.bounded_path_exhausted() {
                return Ok(GraphScanControl::Stop);
            }
            Ok(GraphScanControl::Continue)
        })?;

        let basic = self.basic_statistics();
        let (mut statistics, merge_report) =
            writer.finish(graph_statistics_from_basic(basic, true))?;
        if work.bounded_path_exhausted() {
            statistics.bounded_path_counts.clear();
            statistics.bounded_path_source_distinct_counts.clear();
            statistics.bounded_path_target_distinct_counts.clear();
        } else {
            statistics.bounded_path_complete_through_hop = Some(MAX_BOUNDED_PATH_STAT_HOPS);
        }
        let report = OptimizerStatisticsRefreshReport {
            source_commit_epoch,
            node_records_read: work.node_records_read(),
            relationship_records_read: work.relationship_records_read(),
            path_expansions: work.path_expansions(),
            generated_facts: merge_report.generated_facts,
            spill_run_count: merge_report.spill_run_count,
            spilled_bytes: merge_report.spilled_bytes,
            peak_buffer_bytes: merge_report.peak_buffer_bytes,
            output_statistics_bytes: merge_report.output_statistics_bytes,
            property_group_count: statistics.property_distinct_counts.len(),
            relationship_property_group_count: statistics.rel_property_distinct_counts.len(),
            excluded_property_group_count: merge_report.excluded_property_group_count,
            excluded_relationship_property_group_count: merge_report
                .excluded_relationship_property_group_count,
            index_sample_count: statistics.index_samples.len(),
            path_group_count: statistics.path_counts.len(),
            bounded_path_group_count: statistics.bounded_path_counts.len(),
            bounded_path_truncated: work.bounded_path_exhausted(),
            checkpoint_persisted: false,
        };
        Ok((statistics, report))
    }

    fn compute_resident_optimizer_statistics_background(
        &self,
        catalog: &Catalog,
        options: &OptimizerStatisticsRefreshOptions,
    ) -> Result<(GraphStatistics, OptimizerStatisticsRefreshReport)> {
        let source_commit_epoch = self.commit_epoch;
        let node_records_read = self.basic_statistics.node_count;
        let relationship_records_read = self.basic_statistics.relationship_count;
        if node_records_read.saturating_add(relationship_records_read) > options.max_input_records {
            return Err(HawDBError::Execution(format!(
                "optimizer statistics refresh exceeded max_input_records {}",
                options.max_input_records
            )));
        }
        let statistics =
            self.compute_resident_statistics(catalog, StatisticsRecomputeSite::Background);
        let report = OptimizerStatisticsRefreshReport {
            source_commit_epoch,
            node_records_read,
            relationship_records_read,
            path_expansions: 0,
            generated_facts: 0,
            spill_run_count: 0,
            spilled_bytes: 0,
            peak_buffer_bytes: 0,
            output_statistics_bytes: 0,
            property_group_count: statistics.property_distinct_counts.len(),
            relationship_property_group_count: statistics.rel_property_distinct_counts.len(),
            excluded_property_group_count: 0,
            excluded_relationship_property_group_count: 0,
            index_sample_count: statistics.index_samples.len(),
            path_group_count: statistics.path_counts.len(),
            bounded_path_group_count: statistics.bounded_path_counts.len(),
            bounded_path_truncated: false,
            checkpoint_persisted: false,
        };
        Ok((statistics, report))
    }

    /// Atomically swaps in statistics computed from `source_commit_epoch`
    /// under a short write guard (#2033).
    ///
    /// - If newer complete statistics are already installed, discards cleanly.
    /// - If `self.commit_epoch == source_commit_epoch`, installs and clears
    ///   dirty state.
    /// - If concurrent writes arrived after the snapshot but their dirty-op
    ///   delta fits `refresh_dirty_operation_threshold`, installs keeping the
    ///   remaining dirty state and the snapshot's `computed_at_commit_epoch`
    ///   so lag stays honest.
    /// - Otherwise discards cleanly without touching live statistics or dirty
    ///   state, incrementing `background_refresh_discarded`.
    #[doc(hidden)]
    pub fn install_refreshed_statistics(
        &mut self,
        statistics: GraphStatistics,
        source_commit_epoch: u64,
        snapshot_dirty_state: AdvancedStatisticsDirtyState,
    ) -> StatisticsInstallOutcome {
        if self.checkpoint_statistics.advanced_statistics_complete
            && self.checkpoint_statistics.computed_at_commit_epoch > source_commit_epoch
        {
            self.statistics_recomputes
                .background_refresh_discarded
                .fetch_add(1, AtomicOrdering::Relaxed);
            return StatisticsInstallOutcome::Discarded;
        }
        let remaining_dirty = if source_commit_epoch == self.commit_epoch {
            AdvancedStatisticsDirtyState::default()
        } else if source_commit_epoch < self.commit_epoch {
            let Some(delta) = self
                .advanced_statistics_dirty
                .delta_since(snapshot_dirty_state)
            else {
                self.statistics_recomputes
                    .background_refresh_discarded
                    .fetch_add(1, AtomicOrdering::Relaxed);
                return StatisticsInstallOutcome::Discarded;
            };
            let threshold =
                statistics_refresh_dirty_operation_threshold(self.committed_statistics_records());
            if delta.mutation_operations() > threshold {
                self.statistics_recomputes
                    .background_refresh_discarded
                    .fetch_add(1, AtomicOrdering::Relaxed);
                return StatisticsInstallOutcome::Discarded;
            }
            delta
        } else {
            self.statistics_recomputes
                .background_refresh_discarded
                .fetch_add(1, AtomicOrdering::Relaxed);
            return StatisticsInstallOutcome::Discarded;
        };
        let previous_statistics = Box::new(self.checkpoint_statistics.materialize());
        let previous_dirty_state = self.advanced_statistics_dirty;
        self.checkpoint_statistics = statistics.into();
        self.advanced_statistics_dirty = remaining_dirty;
        StatisticsInstallOutcome::Installed {
            previous_statistics,
            previous_dirty_state,
        }
    }

    fn publish_refreshed_statistics(&mut self, statistics: GraphStatistics) {
        self.checkpoint_statistics = statistics.into();
        self.advanced_statistics_dirty = AdvancedStatisticsDirtyState::default();
    }

    /// Statistics maintenance after the real store published a commit. Never
    /// runs on a transaction's private workspace, so staged writes count only
    /// once the transaction commits.
    ///
    /// A resident store that crosses [`SYNC_STATISTICS_MAX_RECORDS`] computes
    /// its distributions once here, so the first cached plan has them. A
    /// resident store without durable storage has no background refresh task:
    /// it refreshes here once committed dirty operations exceed
    /// `max(1000, 10% of records)`. Durable stores leave that refresh to the
    /// background task. Returns whether a full recompute ran.
    #[doc(hidden)]
    pub fn after_committed_statistics_maintenance(&mut self, catalog: &Catalog) -> bool {
        if self.optimizer_statistics_path() != OptimizerStatisticsPath::Cached
            || self.canonical_base_out_of_core
            || ensure_graph_read_flags_usable(
                &self.integrity_poisoned,
                &self.post_wal_apply_poisoned,
            )
            .is_err()
        {
            return false;
        }
        let records = self.committed_statistics_records();
        let cached_records = self
            .checkpoint_statistics
            .node_count
            .saturating_add(self.checkpoint_statistics.relationship_count);
        let crossed_bound = !self.checkpoint_statistics.advanced_statistics_complete
            || cached_records <= SYNC_STATISTICS_MAX_RECORDS;
        let amortized_refresh_due = self.durable.is_none()
            && self.advanced_statistics_dirty.mutation_operations()
                > statistics_refresh_dirty_operation_threshold(records);
        if !crossed_bound && !amortized_refresh_due {
            return false;
        }
        let statistics = self.compute_resident_statistics(catalog, StatisticsRecomputeSite::Commit);
        self.publish_refreshed_statistics(statistics);
        true
    }

    /// Recomputes and publishes resident optimizer statistics now. Out-of-core
    /// stores refresh through [`Self::refresh_optimizer_statistics_external`].
    #[doc(hidden)]
    pub fn refresh_resident_optimizer_statistics_now(&mut self, catalog: &Catalog) -> Result<()> {
        if self.canonical_base_out_of_core {
            return Err(HawDBError::Execution(
                "a synchronous optimizer statistics refresh requires resident storage".to_string(),
            ));
        }
        let statistics = self.compute_resident_statistics(catalog, StatisticsRecomputeSite::Forced);
        self.publish_refreshed_statistics(statistics);
        Ok(())
    }

    /// Which statistics path planning uses, the cached distributions' lag,
    /// and full recomputations by caller site.
    pub fn optimizer_statistics_maintenance_report(&self) -> OptimizerStatisticsMaintenanceReport {
        let committed_records = self.committed_statistics_records();
        OptimizerStatisticsMaintenanceReport {
            path: self.optimizer_statistics_path(),
            committed_records,
            commit_lag: self
                .checkpoint_statistics
                .advanced_statistics_commit_lag(self.commit_epoch),
            dirty_mutation_operations: self.advanced_statistics_dirty.mutation_operations(),
            refresh_dirty_operation_threshold: statistics_refresh_dirty_operation_threshold(
                committed_records,
            ),
            recomputes: self.statistics_recomputes.snapshot(),
            background_refresh_refused: self
                .statistics_recomputes
                .background_refresh_refused
                .load(AtomicOrdering::Relaxed),
            background_refresh_skipped: self
                .statistics_recomputes
                .background_refresh_skipped
                .load(AtomicOrdering::Relaxed),
            background_refresh_discarded: self
                .statistics_recomputes
                .background_refresh_discarded
                .load(AtomicOrdering::Relaxed),
            last_refresh_write_guard_hold: self.statistics_recomputes.last_write_guard_hold(),
            max_refresh_write_guard_hold: self.statistics_recomputes.max_write_guard_hold(),
        }
    }

    /// Counts a background refresh refused by local QoS admission.
    #[doc(hidden)]
    pub fn record_optimizer_statistics_refresh_refused(&self) {
        self.statistics_recomputes
            .background_refresh_refused
            .fetch_add(1, AtomicOrdering::Relaxed);
    }

    /// Counts a background refresh skipped because runtime memory admission
    /// was unavailable.
    #[doc(hidden)]
    pub fn record_optimizer_statistics_refresh_skipped(&self) {
        self.statistics_recomputes
            .background_refresh_skipped
            .fetch_add(1, AtomicOrdering::Relaxed);
    }

    /// Records how long one refresh held the database write guard.
    #[doc(hidden)]
    pub fn record_optimizer_statistics_refresh_write_guard_hold(&self, hold: std::time::Duration) {
        self.statistics_recomputes.record_write_guard_hold(hold);
    }

    #[doc(hidden)]
    pub fn restore_checkpoint_statistics(
        &mut self,
        statistics: GraphStatistics,
        dirty_state: AdvancedStatisticsDirtyState,
    ) {
        self.checkpoint_statistics = statistics.into();
        self.advanced_statistics_dirty = dirty_state;
    }

    #[doc(hidden)]
    pub fn checkpoint_statistics_snapshot(&self) -> GraphStatistics {
        self.checkpoint_statistics.materialize()
    }

    #[doc(hidden)]
    pub fn advanced_statistics_dirty_snapshot(&self) -> AdvancedStatisticsDirtyState {
        self.advanced_statistics_dirty
    }
}

#[derive(Clone, Copy)]
struct BoundedPathSpec {
    root_source: NodeId,
    source_label: LabelId,
    rel_type: RelTypeId,
}

fn collect_bounded_path_facts(
    store: &GraphStore,
    current: NodeId,
    hop: usize,
    spec: BoundedPathSpec,
    writer: &mut StatsRunWriter<'_>,
    work: &mut OptimizerStatisticsRefreshAccounting<'_>,
) -> Result<()> {
    if work.bounded_path_exhausted() || hop > MAX_BOUNDED_PATH_STAT_HOPS {
        return Ok(());
    }
    // Only the key (id, target) is used: no canonical record lookup (#2161).
    store.visit_adjacent_relationship_refs(
        current,
        Some(spec.rel_type),
        AdjacencyDirection::Outgoing,
        |relationship| {
            work.read_relationship()?;
            work.expand_path()?;
            if work.bounded_path_exhausted() {
                return Ok(GraphScanControl::Stop);
            }
            let target = store.node_owned(relationship.target)?.ok_or_else(|| {
                HawDBError::Storage(format!(
                    "optimizer statistics refresh found relationship {} with missing target {}",
                    relationship.id.0, relationship.target.0
                ))
            })?;
            work.read_node()?;
            for target_label in &target.labels {
                writer.push(StatsRecord::BoundedPathCount {
                    source_label: spec.source_label,
                    rel_type: spec.rel_type,
                    target_label: *target_label,
                    hop,
                })?;
                writer.push(StatsRecord::BoundedPathSource {
                    source_label: spec.source_label,
                    rel_type: spec.rel_type,
                    target_label: *target_label,
                    hop,
                    node: spec.root_source,
                })?;
                writer.push(StatsRecord::BoundedPathTarget {
                    source_label: spec.source_label,
                    rel_type: spec.rel_type,
                    target_label: *target_label,
                    hop,
                    node: relationship.target,
                })?;
            }
            collect_bounded_path_facts(store, relationship.target, hop + 1, spec, writer, work)?;
            if work.bounded_path_exhausted() {
                return Ok(GraphScanControl::Stop);
            }
            Ok(GraphScanControl::Continue)
        },
    )?;
    Ok(())
}

#[cfg(test)]
mod facade_tests {
    use super::*;
    use std::any::TypeId;

    #[test]
    fn root_facade_preserves_storage_statistics_refresh_contract_identity() {
        assert_eq!(
            TypeId::of::<OptimizerStatisticsRefreshOptions>(),
            TypeId::of::<hawdb_storage::statistics_refresh::OptimizerStatisticsRefreshOptions>()
        );
        assert_eq!(
            TypeId::of::<OptimizerStatisticsRefreshReport>(),
            TypeId::of::<hawdb_storage::statistics_refresh::OptimizerStatisticsRefreshReport>()
        );
        assert_eq!(
            TypeId::of::<OptimizerStatisticsRefreshWork>(),
            TypeId::of::<hawdb_storage::statistics_refresh::OptimizerStatisticsRefreshWork>()
        );
    }
}
