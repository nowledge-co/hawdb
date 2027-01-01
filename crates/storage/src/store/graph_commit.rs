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

//! Mutation transaction commit paths and out-of-core delta admission for [`GraphStore`].

use super::*;

#[path = "graph_commit/checkpoint_delta.rs"]
mod checkpoint_delta;
#[path = "graph_commit/prefix_updates.rs"]
mod prefix_updates;
use crate::mutation::MatchedNodeSet;
use hawdb_core::error::{OutOfCoreDeltaLimitCause, OutOfCoreDeltaLimitError};
use hawdb_storage::version::{
    VersionConflict, VersionDisposition, VersionIndex, VersionKey, VersionWriteSet,
};
use hawdb_storage::{
    relational::{RelationalError, RelationalWrite},
    wal::WalOp,
};

impl GraphStore {
    pub fn commit_mutations(
        &mut self,
        catalog: &mut Catalog,
        mutations: Vec<GraphMutation>,
    ) -> Result<MutationSummary> {
        self.commit_mutations_with_limits(catalog, mutations, MutationLimits::default())
    }

    #[doc(hidden)]
    pub fn begin_mutation_transaction(&self, catalog: &Catalog) -> GraphMutationTransaction {
        GraphMutationTransaction {
            base_commit_epoch: self.commit_epoch,
            base_catalog: catalog.clone(),
            catalog: catalog.clone(),
            store: self.snapshot(),
            ops: Vec::new(),
            rows: Vec::new(),
            catalog_changed: false,
            persistent_commit: self.durable.is_some(),
            creation_clock: hawdb_core::PropertyDefault::creation_clock(),
        }
    }

    #[doc(hidden)]
    pub fn commit_mutation_transaction_and_relational(
        &mut self,
        catalog: &mut Catalog,
        transaction: GraphMutationTransaction,
        relational_transaction: RelationalTransaction,
        limits: MutationLimits,
    ) -> Result<MutationSummary> {
        self.commit_mutation_transaction_and_relational_internal(
            catalog,
            transaction.prepare_commit(limits, relational_transaction.writes.is_empty())?,
            relational_transaction,
            AppendTransaction::default(),
            limits,
            false,
        )
    }

    #[doc(hidden)]
    pub fn commit_mutation_transaction_relational_and_append(
        &mut self,
        catalog: &mut Catalog,
        transaction: GraphMutationTransaction,
        relational_transaction: RelationalTransaction,
        append_transaction: AppendTransaction,
        limits: MutationLimits,
    ) -> Result<MutationSummary> {
        self.commit_mutation_transaction_and_relational_internal(
            catalog,
            transaction.prepare_commit(
                limits,
                relational_transaction.writes.is_empty() && append_transaction.writes.is_empty(),
            )?,
            relational_transaction,
            append_transaction,
            limits,
            false,
        )
    }

    #[doc(hidden)]
    pub fn commit_rebased_mutation_transaction_relational_and_append(
        &mut self,
        catalog: &mut Catalog,
        transaction: GraphMutationTransaction,
        relational_transaction: RelationalTransaction,
        append_transaction: AppendTransaction,
        limits: MutationLimits,
    ) -> Result<MutationSummary> {
        self.commit_mutation_transaction_and_relational_internal(
            catalog,
            transaction.prepare_commit(
                limits,
                relational_transaction.writes.is_empty() && append_transaction.writes.is_empty(),
            )?,
            relational_transaction,
            append_transaction,
            limits,
            true,
        )
    }

    #[doc(hidden)]
    pub fn commit_prepared_graph_transaction(
        &mut self,
        catalog: &mut Catalog,
        transaction: PreparedGraphMutationTransaction,
        relational: RelationalTransaction,
        append: AppendTransaction,
        limits: MutationLimits,
        allow_stale_rebase: bool,
    ) -> Result<MutationSummary> {
        self.commit_mutation_transaction_and_relational_internal(
            catalog,
            transaction,
            relational,
            append,
            limits,
            allow_stale_rebase,
        )
    }

    /// Commits like [`Self::commit_prepared_graph_transaction`], except that
    /// a commit which fits an empty relational live overlay but not its
    /// remaining headroom returns its unconsumed inputs instead of only an
    /// error. Nothing was applied; the caller can wait for a drain, outside
    /// every lock the checkpoint needs, and commit the same inputs (#1479).
    #[doc(hidden)]
    pub fn commit_prepared_graph_transaction_with_live_headroom(
        &mut self,
        catalog: &mut Catalog,
        inputs: PreparedTransactionCommit,
        limits: MutationLimits,
        allow_stale_rebase: bool,
    ) -> Result<LiveHeadroomCommit<PreparedTransactionCommit>> {
        let capture_relational_mutation_rows = inputs.capture_relational_mutation_rows;
        let mut retained = None;
        let result = self.commit_prepared_transaction_parts_pending(
            catalog,
            inputs,
            limits,
            allow_stale_rebase,
            Some(&mut retained),
        );
        match (result, retained) {
            (Err(error), Some((retained, transaction))) => Ok(LiveHeadroomCommit::NeedsHeadroom {
                shortfall: retained.shortfall,
                inputs: PreparedTransactionCommit {
                    transaction,
                    relational: retained.relational.unwrap_or_default(),
                    pending_relational: retained.pending_relational.unwrap_or_default(),
                    pre_staged_relational: retained.pre_staged_relational,
                    append: retained.append.unwrap_or_default(),
                    capture_relational_mutation_rows,
                },
                error,
            }),
            (result, _) => result.map(LiveHeadroomCommit::Committed),
        }
    }

    /// The relational-only form of
    /// [`Self::commit_prepared_graph_transaction_with_live_headroom`].
    #[doc(hidden)]
    pub fn commit_relational_transaction_with_live_headroom(
        &mut self,
        catalog: &mut Catalog,
        transaction: RelationalTransaction,
    ) -> Result<LiveHeadroomCommit<RelationalTransaction>> {
        let mut retained = None;
        let result = self.commit_mutations_internal(
            catalog,
            Vec::new(),
            MutationLimits::default(),
            MutationCommitOptions {
                relational: Some(transaction),
                retain_on_live_headroom: Some(&mut retained),
                ..MutationCommitOptions::default()
            },
        );
        match (result, retained) {
            (Err(error), Some(retained)) => Ok(LiveHeadroomCommit::NeedsHeadroom {
                shortfall: retained.shortfall,
                inputs: retained.relational.unwrap_or_default(),
                error,
            }),
            (result, _) => result.map(LiveHeadroomCommit::Committed),
        }
    }

    fn commit_mutation_transaction_and_relational_internal(
        &mut self,
        catalog: &mut Catalog,
        prepared: PreparedGraphMutationTransaction,
        relational_transaction: RelationalTransaction,
        append_transaction: AppendTransaction,
        limits: MutationLimits,
        allow_stale_rebase: bool,
    ) -> Result<MutationSummary> {
        self.commit_prepared_transaction_parts(
            catalog,
            prepared,
            relational_transaction,
            append_transaction,
            true,
            limits,
            allow_stale_rebase,
            None,
        )
    }

    /// With `retain`, a live-overlay headroom shortfall moves the unconsumed
    /// inputs and the rebuilt graph preparation into it before returning the
    /// rejection.
    #[allow(clippy::too_many_arguments)]
    fn commit_prepared_transaction_parts(
        &mut self,
        catalog: &mut Catalog,
        prepared: PreparedGraphMutationTransaction,
        relational_transaction: RelationalTransaction,
        append_transaction: AppendTransaction,
        capture_relational_mutation_rows: bool,
        limits: MutationLimits,
        allow_stale_rebase: bool,
        retain: Option<&mut Option<(RetainedLiveHeadroomCommit, PreparedGraphMutationTransaction)>>,
    ) -> Result<MutationSummary> {
        self.commit_prepared_transaction_parts_pending(
            catalog,
            PreparedTransactionCommit {
                transaction: prepared,
                relational: relational_transaction,
                pending_relational: Vec::new(),
                pre_staged_relational: None,
                append: append_transaction,
                capture_relational_mutation_rows,
            },
            limits,
            allow_stale_rebase,
            retain,
        )
    }

    fn commit_prepared_transaction_parts_pending(
        &mut self,
        catalog: &mut Catalog,
        inputs: PreparedTransactionCommit,
        limits: MutationLimits,
        allow_stale_rebase: bool,
        retain: Option<&mut Option<(RetainedLiveHeadroomCommit, PreparedGraphMutationTransaction)>>,
    ) -> Result<MutationSummary> {
        let PreparedTransactionCommit {
            transaction: prepared,
            relational: relational_transaction,
            pending_relational,
            pre_staged_relational,
            append: append_transaction,
            capture_relational_mutation_rows,
        } = inputs;
        let PreparedGraphMutationTransaction {
            mut transaction,
            wal,
            had_graph_writes,
        } = prepared;
        let has_relational =
            !relational_transaction.writes.is_empty() || !pending_relational.is_empty();
        // Mixed SQL/append staging determines its final WAL under current-state
        // validation. Never use graph-only bytes for such a mixed transaction.
        let prepared_wal = wal.filter(|_| !has_relational && append_transaction.writes.is_empty());
        let read_only =
            !had_graph_writes && !has_relational && append_transaction.writes.is_empty();
        let mvcc_read_epoch =
            (!read_only && !allow_stale_rebase).then_some(transaction.base_commit_epoch);
        // A data-only transaction must not replace symbols or constraints
        // published by another writer after its snapshot. Catalog edits cannot
        // be rebased by name: staged operations may already contain numeric IDs.
        let working_catalog = if transaction.catalog == transaction.base_catalog {
            catalog.clone()
        } else if *catalog == transaction.base_catalog {
            if retain.is_some() {
                transaction.catalog.clone()
            } else {
                std::mem::take(&mut transaction.catalog)
            }
        } else {
            return Err(HawDBError::TransactionConflict {
                read_epoch: transaction.base_commit_epoch,
                committed_epoch: self.commit_epoch,
                key: "catalog".into(),
            });
        };
        let ops = std::mem::take(&mut transaction.ops);
        let rows = std::mem::take(&mut transaction.rows);
        let pending_opt = (!pending_relational.is_empty()).then_some(pending_relational);
        let Some(retain) = retain else {
            return self.commit_prepared_mutation_ops(
                catalog,
                working_catalog,
                ops,
                rows,
                limits,
                MutationCommitOptions {
                    relational: Some(relational_transaction),
                    pending_relational: pending_opt,
                    pre_staged_relational,
                    capture_relational_mutation_rows: Some(capture_relational_mutation_rows),
                    append: Some(append_transaction),
                    mvcc_read_epoch,
                    prepared_wal,
                    ..MutationCommitOptions::default()
                },
            );
        };
        let mut retained = None;
        let result = self.commit_prepared_mutation_ops(
            catalog,
            working_catalog,
            ops,
            rows,
            limits,
            MutationCommitOptions {
                relational: Some(relational_transaction),
                pending_relational: pending_opt,
                pre_staged_relational,
                capture_relational_mutation_rows: Some(capture_relational_mutation_rows),
                append: Some(append_transaction),
                mvcc_read_epoch,
                prepared_wal,
                retain_on_live_headroom: Some(&mut retained),
                ..MutationCommitOptions::default()
            },
        );
        if let Some(mut retained) = retained {
            // A shortfall is found only with relational writes, so the graph-only
            // WAL preparation was never usable and is not rebuilt.
            transaction.ops = std::mem::take(&mut retained.ops);
            transaction.rows = std::mem::take(&mut retained.rows);
            *retain = Some((
                retained,
                PreparedGraphMutationTransaction {
                    transaction,
                    wal: None,
                    had_graph_writes,
                },
            ));
        }
        result
    }

    pub fn commit_mutation_with_limits(
        &mut self,
        catalog: &mut Catalog,
        mutation: GraphMutation,
        limits: MutationLimits,
    ) -> Result<MutationSummary> {
        self.commit_mutations_internal(
            catalog,
            vec![mutation],
            limits,
            MutationCommitOptions {
                preserve_single_create_wal: true,
                ..MutationCommitOptions::default()
            },
        )
    }

    pub fn commit_mutations_with_limits(
        &mut self,
        catalog: &mut Catalog,
        mutations: Vec<GraphMutation>,
        limits: MutationLimits,
    ) -> Result<MutationSummary> {
        self.commit_mutations_internal(catalog, mutations, limits, MutationCommitOptions::default())
    }

    #[doc(hidden)]
    pub fn commit_relational_transaction(
        &mut self,
        catalog: &mut Catalog,
        transaction: RelationalTransaction,
    ) -> Result<MutationSummary> {
        self.commit_mutations_and_relational(
            catalog,
            Vec::new(),
            transaction,
            MutationLimits::default(),
        )
    }

    pub(crate) fn commit_mutations_and_relational(
        &mut self,
        catalog: &mut Catalog,
        mutations: Vec<GraphMutation>,
        transaction: RelationalTransaction,
        limits: MutationLimits,
    ) -> Result<MutationSummary> {
        self.commit_mutations_internal(
            catalog,
            mutations,
            limits,
            MutationCommitOptions {
                relational: Some(transaction),
                ..MutationCommitOptions::default()
            },
        )
    }

    pub fn commit_kernel_write_batch(
        &mut self,
        catalog: &mut Catalog,
        batch: KernelWriteBatch,
        limits: MutationLimits,
    ) -> Result<MutationSummary> {
        self.commit_mutations_internal(
            catalog,
            batch.graph,
            limits,
            MutationCommitOptions {
                relational: Some(batch.relational),
                append: Some(batch.append),
                ..MutationCommitOptions::default()
            },
        )
    }

    pub(super) fn commit_mutations_internal(
        &mut self,
        catalog: &mut Catalog,
        mutations: Vec<GraphMutation>,
        limits: MutationLimits,
        options: MutationCommitOptions<'_>,
    ) -> Result<MutationSummary> {
        let mut staging = MutationBatchStaging::new(
            self,
            catalog,
            &mutations,
            limits,
            lazy_creation_clock(options.creation_clock),
        );

        for mutation in mutations {
            staging.stage_mutation(self, catalog, mutation)?;
            staging.check_limits()?;
        }

        // Statement writes become final WAL ops here, so creation defaults are
        // materialized before validation, capture and WAL encoding. Prepared
        // transaction commits replay these already-filled ops unchanged.
        let (working_catalog, ops, counters, rows) = staging.into_prepared_ops();
        let mut summary = self.commit_prepared_mutation_ops(
            catalog,
            working_catalog,
            ops,
            rows,
            limits,
            options,
        )?;
        summary.counters = counters;
        Ok(summary)
    }

    fn commit_prepared_mutation_ops(
        &mut self,
        catalog: &mut Catalog,
        working_catalog: Catalog,
        mut ops: Vec<WalOp>,
        rows: Vec<BTreeMap<String, Value>>,
        limits: MutationLimits,
        options: MutationCommitOptions<'_>,
    ) -> Result<MutationSummary> {
        let MutationCommitOptions {
            relational: relational_transaction,
            pending_relational,
            mut pre_staged_relational,
            capture_relational_mutation_rows,
            append: append_transaction,
            preserve_single_create_wal,
            mvcc_read_epoch,
            captured_graph_ops,
            prepared_wal,
            retain_on_live_headroom,
            creation_clock: _,
        } = options;
        let capture_relational_mutation_rows = capture_relational_mutation_rows.unwrap_or(true);
        self.ensure_usable()?;
        self.ensure_writes_allowed()?;
        ensure_mutation_commit_limits(&ops, &rows, limits)?;
        if let Some(captured_graph_ops) = captured_graph_ops {
            captured_graph_ops.extend(ops.iter().cloned());
        }
        // Graph operations are final here. Extend this same bounded set from
        // typed relational/append staging below, before encoding or WAL append.
        let mut version_writes = self.version_writes_for_ops(&ops)?;
        let mut staged_relational_state = None;
        let mut staged_relational_index_capture = None;
        let mut staged_relational_row_capture = None;
        let mut staged_relational_primary_key_changes = None;
        let mut relational_mutation_outcomes = Vec::new();
        let mut append_mutation_outcomes = Vec::new();
        let mut staged_append_state = None;
        let next_commit_epoch = self
            .commit_epoch
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("commit epoch overflow".to_string()))?;
        // Graph operations precede the relational and append records that a
        // live-overlay headroom shortfall removes again before retaining them.
        let graph_op_count = ops.len();
        let mut retained_relational = None;
        let mut retained_pending_relational = None;
        let mut retained_pre_staged_relational = None;
        let mut retained_append = None;
        if let Some(pending) = pending_relational.filter(|value| !value.is_empty()) {
            if self.relational_state.canonical_row_metadata_only() {
                let transaction = hawdb_storage::relational::RelationalTransaction {
                    writes: pending
                        .iter()
                        .cloned()
                        .map(|entry| entry.into_relational_write())
                        .collect(),
                };
                crate::relational::admit_transaction(&transaction, self.relational_mutation_limits)
                    .map_err(map_relational_staging_error)?;
                collect_relational_version_writes_with_history(
                    &mut version_writes,
                    &transaction,
                    &self.relational_state,
                    mvcc_read_epoch.map(|epoch| (&self.version_index, epoch)),
                )?;
                if let Some(read_epoch) = mvcc_read_epoch {
                    self.validate_version_writes(&version_writes, read_epoch)?;
                }
                let authoritative_index = self.authoritative_relational_constraint_index()?;
                let tracking = self.tracks_read_dependencies()
                    && !version_writes.contains_key(&VersionKey::Database);
                let index_limits = self
                    .relational_index_live_capture_limits()
                    .or_else(|| tracking.then(Default::default));
                let row_limits = self
                    .relational_row_live_capture_limits()
                    .or_else(|| tracking.then(Default::default));
                let index = authoritative_index.as_ref().ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "sparse relational live staging requires an authoritative constraint index"
                            .to_string(),
                    )
                })?;
                let index_limits = index_limits.ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "sparse relational live staging requires index capture limits".to_string(),
                    )
                })?;
                let row_limits = row_limits.ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "sparse relational live staging requires row capture limits".to_string(),
                    )
                })?;
                let hydrated_workspace = self
                    .hydrate_sparse_relational_live_workspace(
                        &transaction,
                        index_limits,
                        row_limits,
                        index,
                    )
                    .map_err(map_relational_staging_error)?;
                let proven_constraint_index =
                    crate::store::relational_row_pages::RelationalProvenAbsenceConstraintIndex::new(
                        index,
                        &hydrated_workspace.proven_absent_primary_keys,
                    );
                let staged = self
                    .relational_state
                    .stage_sparse_transaction_with_primary_key_changes_and_row_capture_ref(
                        &transaction,
                        hydrated_workspace.rows,
                        self.relational_mutation_limits,
                        self.relational_overflow_config,
                        index_limits,
                        row_limits,
                        &proven_constraint_index,
                        self.search_projection_primary_key_capture_limits,
                        capture_relational_mutation_rows,
                    )
                    .map_err(map_relational_staging_error)?;
                staged_relational_state = Some(staged.state);
                staged_relational_index_capture = staged.index_capture;
                staged_relational_row_capture = staged.row_capture;
                relational_mutation_outcomes = staged.mutation_outcomes;
                let replay_access = staged.replay_access.filter(|_| {
                    matches!(
                        staged_relational_row_capture.as_ref(),
                        Some(
                            hawdb_storage::relational::RelationalRowChangeCapture::Captured { .. }
                        )
                    )
                });
                let encoded =
                    hawdb_storage::relational::encode_relational_wal_batch_with_owned_captures(
                        next_commit_epoch,
                        &transaction,
                        replay_access.as_ref(),
                        staged.primary_key_changes,
                    )
                    .map_err(HawDBError::from_storage_error)?;
                staged_relational_primary_key_changes = Some(encoded.primary_key_changes);
                ops.push(WalOp::Relational {
                    record: Arc::from(encoded.record),
                });
                if retain_on_live_headroom.is_some() {
                    retained_pending_relational = Some(pending);
                }
            } else {
                crate::relational::admit_pending_writes(&pending, self.relational_mutation_limits)
                    .map_err(map_relational_staging_error)?;
                collect_pending_relational_version_writes(
                    &mut version_writes,
                    &pending,
                    &self.relational_state,
                    mvcc_read_epoch.map(|epoch| (&self.version_index, epoch)),
                )?;
                if let Some(read_epoch) = mvcc_read_epoch {
                    self.validate_version_writes(&version_writes, read_epoch)?;
                }
                let authoritative_index = self.authoritative_relational_constraint_index()?;
                let tracking = self.tracks_read_dependencies()
                    && !version_writes.contains_key(&VersionKey::Database);
                let index_limits = self
                    .relational_index_live_capture_limits()
                    .or_else(|| tracking.then(Default::default));
                let row_limits = self
                    .relational_row_live_capture_limits()
                    .or_else(|| tracking.then(Default::default));
                let can_fast_adopt = !capture_relational_mutation_rows
                    && ops.is_empty()
                    && authoritative_index.is_none()
                    && index_limits.is_none()
                    && row_limits.is_none()
                    && !tracking
                    && !self.relational_state.has_overflow_segments()
                    && mvcc_read_epoch == Some(self.commit_epoch)
                    && pre_staged_relational.as_ref().is_some_and(|pre| {
                        pre.mutation_outcomes.len() == pending.len()
                            && !pre.state.has_overflow_segments()
                    });
                if can_fast_adopt {
                    let pre = pre_staged_relational
                        .take()
                        .expect("pre-staged relational state checked");
                    let primary_key_changes =
                        hawdb_storage::relational::capture_primary_key_changes_from_owned_keys(
                            &self.relational_state,
                            &pre.state,
                            pre.changed_keys,
                            self.search_projection_primary_key_capture_limits,
                        );
                    let encoded =
                        hawdb_storage::relational::encode_relational_wal_batch_with_pending(
                            next_commit_epoch,
                            &pending,
                            None,
                            primary_key_changes,
                        )
                        .map_err(HawDBError::from_storage_error)?;
                    staged_relational_state = Some(pre.state);
                    relational_mutation_outcomes = pre.mutation_outcomes;
                    staged_relational_primary_key_changes = Some(encoded.primary_key_changes);
                    ops.push(WalOp::Relational {
                        record: Arc::from(encoded.record),
                    });
                    if retain_on_live_headroom.is_some() {
                        retained_pending_relational = Some(pending);
                    }
                } else {
                    let staged = self
                        .relational_state
                        .stage_pending_transaction_with_primary_key_changes_and_row_capture_ref(
                            &pending,
                            hawdb_storage::relational::RelationalPendingStageOptions {
                                limits: self.relational_mutation_limits,
                                overflow_config: self.relational_overflow_config,
                                index_capture_limits: index_limits,
                                row_capture_limits: row_limits,
                                primary_key_capture_limits: self
                                    .search_projection_primary_key_capture_limits,
                                constraint_index: authoritative_index.as_ref().map(|index| {
                                    index as &dyn hawdb_storage::relational::RelationalConstraintIndex
                                }),
                                capture_mutation_rows: capture_relational_mutation_rows,
                            },
                        )
                        .map_err(map_relational_staging_error)?;
                    staged_relational_state = Some(staged.state);
                    staged_relational_index_capture = staged.index_capture;
                    staged_relational_row_capture = staged.row_capture;
                    relational_mutation_outcomes = staged.mutation_outcomes;
                    let replay_access = staged.replay_access.filter(|_| {
                        matches!(
                            staged_relational_row_capture.as_ref(),
                            Some(
                                hawdb_storage::relational::RelationalRowChangeCapture::Captured { .. }
                            )
                        )
                    });
                    let encoded =
                        hawdb_storage::relational::encode_relational_wal_batch_with_pending(
                            next_commit_epoch,
                            &pending,
                            replay_access.as_ref(),
                            staged.primary_key_changes,
                        )
                        .map_err(HawDBError::from_storage_error)?;
                    staged_relational_primary_key_changes = Some(encoded.primary_key_changes);
                    ops.push(WalOp::Relational {
                        record: Arc::from(encoded.record),
                    });
                    if retain_on_live_headroom.is_some() {
                        retained_pending_relational = Some(pending);
                        retained_pre_staged_relational = pre_staged_relational.take();
                    }
                }
            }
        } else if let Some(transaction) =
            relational_transaction.filter(|value| !value.writes.is_empty())
        {
            crate::relational::admit_transaction(&transaction, self.relational_mutation_limits)
                .map_err(map_relational_staging_error)?;
            collect_relational_version_writes_with_history(
                &mut version_writes,
                &transaction,
                &self.relational_state,
                mvcc_read_epoch.map(|epoch| (&self.version_index, epoch)),
            )?;
            // Detect a stale explicit key before staging can turn its duplicate
            // INSERT into an ordinary constraint error. Staging is still private;
            // the complete mixed footprint is checked again before WAL append.
            if let Some(read_epoch) = mvcc_read_epoch {
                self.validate_version_writes(&version_writes, read_epoch)?;
            }
            let authoritative_index = self.authoritative_relational_constraint_index()?;
            // Old index membership and new row values supply read-only prefix
            // invalidation, including payload-only updates.
            let tracking = self.tracks_read_dependencies()
                && !version_writes.contains_key(&VersionKey::Database);
            let index_limits = self
                .relational_index_live_capture_limits()
                .or_else(|| tracking.then(Default::default));
            let row_limits = self
                .relational_row_live_capture_limits()
                .or_else(|| tracking.then(Default::default));
            let staged = if self.relational_state.canonical_row_metadata_only() {
                let index = authoritative_index.as_ref().ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "sparse relational live staging requires an authoritative constraint index"
                            .to_string(),
                    )
                })?;
                let index_limits = index_limits.ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "sparse relational live staging requires index capture limits".to_string(),
                    )
                })?;
                let row_limits = row_limits.ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "sparse relational live staging requires row capture limits".to_string(),
                    )
                })?;
                let hydrated_workspace = self
                    .hydrate_sparse_relational_live_workspace(
                        &transaction,
                        index_limits,
                        row_limits,
                        index,
                    )
                    .map_err(map_relational_staging_error)?;
                let proven_constraint_index =
                    crate::store::relational_row_pages::RelationalProvenAbsenceConstraintIndex::new(
                        index,
                        &hydrated_workspace.proven_absent_primary_keys,
                    );
                self.relational_state
                    .stage_sparse_transaction_with_primary_key_changes_and_row_capture_ref(
                        &transaction,
                        hydrated_workspace.rows,
                        self.relational_mutation_limits,
                        self.relational_overflow_config,
                        index_limits,
                        row_limits,
                        &proven_constraint_index,
                        self.search_projection_primary_key_capture_limits,
                        capture_relational_mutation_rows,
                    )
                    .map_err(map_relational_staging_error)?
            } else {
                self.relational_state
                    .stage_transaction_with_primary_key_changes_and_row_capture_ref(
                        &transaction,
                        self.relational_mutation_limits,
                        self.relational_overflow_config,
                        index_limits,
                        row_limits,
                        self.search_projection_primary_key_capture_limits,
                        authoritative_index.as_ref().map(|index| {
                            index as &dyn hawdb_storage::relational::RelationalConstraintIndex
                        }),
                        capture_relational_mutation_rows,
                    )
                    .map_err(map_relational_staging_error)?
            };
            staged_relational_state = Some(staged.state);
            staged_relational_index_capture = staged.index_capture;
            staged_relational_row_capture = staged.row_capture;
            relational_mutation_outcomes = staged.mutation_outcomes;
            let replay_access = staged.replay_access.filter(|_| {
                matches!(
                    staged_relational_row_capture.as_ref(),
                    Some(hawdb_storage::relational::RelationalRowChangeCapture::Captured { .. })
                )
            });
            let encoded =
                hawdb_storage::relational::encode_relational_wal_batch_with_owned_captures(
                    next_commit_epoch,
                    &transaction,
                    replay_access.as_ref(),
                    staged.primary_key_changes,
                )
                .map_err(HawDBError::from_storage_error)?;
            staged_relational_primary_key_changes = Some(encoded.primary_key_changes);
            ops.push(WalOp::Relational {
                record: Arc::from(encoded.record),
            });
            if retain_on_live_headroom.is_some() {
                retained_relational = Some(transaction);
            }
        }
        if let Some(transaction) = append_transaction.filter(|value| !value.writes.is_empty()) {
            let prepared = self
                .append_state
                .prepare_transaction(&transaction, self.append_mutation_limits)
                .map_err(map_append_staging_error)?;
            collect_append_version_writes(&mut version_writes, &prepared.materialized_transaction)?;
            let record =
                encode_append_wal_batch(next_commit_epoch, &prepared.materialized_transaction)
                    .map_err(HawDBError::from_storage_error)?;
            staged_append_state = Some(prepared.state);
            append_mutation_outcomes = prepared.mutation_outcomes;
            ops.push(WalOp::Append {
                record: Arc::from(record),
            });
            if retain_on_live_headroom.is_some() {
                retained_append = Some(transaction);
            }
        }
        if ops.is_empty() {
            return Ok(MutationSummary {
                rows,
                relational_mutation_outcomes,
                append_mutation_outcomes,
                counters: QueryCounters::default(),
            });
        }
        if let Some(read_epoch) = mvcc_read_epoch {
            self.validate_version_writes(&version_writes, read_epoch)?;
        }
        // Read-only summaries enter only after final writer validation.
        let mut with_read_summaries = self
            .tracks_read_dependencies()
            .then(|| version_writes.clone());
        let relational_summaries_fit = match with_read_summaries.as_mut() {
            Some(summaries) => self
                .extend_relational_read_invalidation_stamps(
                    staged_relational_state.as_ref(),
                    staged_relational_index_capture.as_ref(),
                    staged_relational_row_capture.as_ref(),
                    summaries,
                )
                .is_ok(),
            None => true,
        };
        let staged_relational_index_publication = self.stage_relational_index_live_publication(
            next_commit_epoch,
            staged_relational_index_capture,
        );
        let staged_relational_row_publication = self.stage_relational_row_live_publication(
            next_commit_epoch,
            staged_relational_row_capture,
        );
        if let Some(retain) = retain_on_live_headroom
            && let Some(shortfall) = self.relational_live_headroom_shortfall(
                &staged_relational_index_publication,
                &staged_relational_row_publication,
            )
        {
            // Rejected before WAL append with nothing applied, exactly like the
            // requirements below; the caller may retry the same inputs.
            let error = self
                .require_authoritative_relational_index_live_publication(
                    next_commit_epoch,
                    &staged_relational_index_publication,
                )
                .and_then(|()| {
                    self.require_relational_row_live_publication(
                        next_commit_epoch,
                        &staged_relational_row_publication,
                    )
                })
                .err()
                .unwrap_or_else(|| {
                    super::live_overlay_limit_or_storage(
                        Some(Box::new(shortfall.limit())),
                        shortfall.to_string(),
                    )
                });
            ops.truncate(graph_op_count);
            *retain = Some(RetainedLiveHeadroomCommit {
                shortfall,
                ops,
                rows,
                relational: retained_relational,
                pending_relational: retained_pending_relational,
                pre_staged_relational: retained_pre_staged_relational,
                append: retained_append,
            });
            return Err(error);
        }
        drop((retained_relational, retained_append));
        self.require_authoritative_relational_index_live_publication(
            next_commit_epoch,
            &staged_relational_index_publication,
        )?;
        let row_publication_requirement = self.require_relational_row_live_publication(
            next_commit_epoch,
            &staged_relational_row_publication,
        );
        self.poison_on_storage_error(&row_publication_requirement);
        row_publication_requirement?;
        self.validate_constraints_for_ops(&working_catalog, &ops)?;
        // Read-only summaries must never make an otherwise admissible writer
        // fail. If their bounded write set or retained history does not fit,
        // publish the permanently reserved ReadBarrier instead. The writer's
        // destination keys still require normal pre-WAL admission.
        let fine_summaries_fit = relational_summaries_fit
            && match with_read_summaries.as_mut() {
                Some(summaries) => self
                    .extend_read_invalidation_stamps(&working_catalog, &ops, summaries)
                    .is_ok(),
                None => true,
            };
        let (staged_versions, collapsed_read_summaries) = if fine_summaries_fit {
            match with_read_summaries {
                Some(summaries) => {
                    let staged =
                        match self.stage_version_index_owned(summaries, next_commit_epoch, false) {
                            StageVersionOutcome::Staged(versions) => Some(versions),
                            StageVersionOutcome::Refused(_, summaries) => {
                                self.reclaim_version_history();
                                match self.stage_version_index_owned(
                                    summaries,
                                    next_commit_epoch,
                                    false,
                                ) {
                                    StageVersionOutcome::Staged(versions) => Some(versions),
                                    StageVersionOutcome::Refused(_, _) => None,
                                }
                            }
                        };
                    match staged {
                        Some(versions) => (versions, false),
                        None => (
                            match self.stage_version_index_owned(
                                version_writes,
                                next_commit_epoch,
                                true,
                            ) {
                                StageVersionOutcome::Staged(versions) => versions,
                                StageVersionOutcome::Refused(err, _) => return Err(err),
                            },
                            true,
                        ),
                    }
                }
                None => {
                    match self.stage_version_index_owned(version_writes, next_commit_epoch, false) {
                        StageVersionOutcome::Staged(versions) => (versions, false),
                        StageVersionOutcome::Refused(_, version_writes) => {
                            self.reclaim_version_history();
                            match self.stage_version_index_owned(
                                version_writes,
                                next_commit_epoch,
                                false,
                            ) {
                                StageVersionOutcome::Staged(versions) => (versions, false),
                                StageVersionOutcome::Refused(_, version_writes) => (
                                    match self.stage_version_index_owned(
                                        version_writes,
                                        next_commit_epoch,
                                        true,
                                    ) {
                                        StageVersionOutcome::Staged(versions) => versions,
                                        StageVersionOutcome::Refused(err, _) => return Err(err),
                                    },
                                    true,
                                ),
                            }
                        }
                    }
                }
            }
        } else {
            self.reclaim_version_history();
            (
                match self.stage_version_index_owned(version_writes, next_commit_epoch, true) {
                    StageVersionOutcome::Staged(versions) => versions,
                    StageVersionOutcome::Refused(err, _) => return Err(err),
                },
                true,
            )
        };
        let staged_projection_change = self.prepare_search_projection_changes_for_ops(
            catalog,
            next_commit_epoch,
            &ops,
            staged_relational_primary_key_changes,
        )?;
        let staged_relationship_change =
            self.prepare_relationship_search_changes_for_ops(catalog, next_commit_epoch, &ops)?;
        let wal_result =
            if preserve_single_create_wal && let [op @ WalOp::CreateNode { .. }] = ops.as_slice() {
                self.append_durable_wal_single(op)
            } else {
                self.append_durable_wal_batch_prepared(&ops, prepared_wal)
            };
        self.poison_on_storage_error(&wal_result);
        wal_result?;
        *catalog = working_catalog;
        self.install_search_projection_change(staged_projection_change);
        self.install_relationship_search_change(staged_relationship_change);
        // Consume the appended record's classification so it cannot outlive
        // this commit.
        let changes_graph = std::mem::take(&mut self.pending_commit_changes_graph);
        let changes_graph_data = std::mem::take(&mut self.pending_commit_changes_graph_data);
        let changes_property_projection =
            std::mem::take(&mut self.pending_commit_changes_property_projection);
        let changes_adjacency = std::mem::take(&mut self.pending_commit_changes_adjacency);
        for op in ops {
            if matches!(op, WalOp::Relational { .. }) {
                self.relational_state = staged_relational_state
                    .take()
                    .expect("relational WAL operation must have staged state");
            } else if matches!(op, WalOp::Append { .. }) {
                self.append_state = staged_append_state
                    .take()
                    .expect("append WAL operation must have staged state");
            } else {
                self.apply_wal_op(catalog, op)?;
            }
        }
        self.commit_epoch = next_commit_epoch;
        if changes_graph {
            self.graph_change_commit_epoch = next_commit_epoch;
        }
        if changes_graph_data {
            self.graph_data_change_commit_epoch = next_commit_epoch;
        }
        if changes_property_projection {
            self.property_projection_change_commit_epoch = next_commit_epoch;
        }
        if changes_adjacency {
            self.adjacency_change_commit_epoch = next_commit_epoch;
        }
        self.version_index = staged_versions;
        if collapsed_read_summaries {
            let _ = self.read_summary_collapses.try_update(
                AtomicOrdering::Relaxed,
                AtomicOrdering::Relaxed,
                |value| Some(value.saturating_add(1)),
            );
        }
        self.publish_relational_index_live_view(staged_relational_index_publication);
        self.publish_relational_row_live_view(staged_relational_row_publication);
        Ok(MutationSummary {
            rows,
            relational_mutation_outcomes,
            append_mutation_outcomes,
            counters: QueryCounters::default(),
        })
    }

    // When every usable snapshot is at the current epoch, earlier stamps
    // cannot affect validation. Prepare from a constant baseline instead of
    // copying obsolete pages; publish it only after the WAL accepts the commit.
    fn stage_version_index_owned(
        &self,
        writes: VersionWriteSet,
        epoch: u64,
        read_barrier: bool,
    ) -> StageVersionOutcome {
        // The commit's exclusive store borrow excludes fresh canonical captures.
        // Writable sources retain their inherited protection while registering
        // descendants. Late upgrades from unregistered read sources are fenced
        // by the baseline's history floor if their required stamps were retired.
        let baseline = self
            .version_snapshot_pins
            .oldest_epoch()
            .is_none_or(|oldest| oldest >= self.commit_epoch)
            .then(|| self.version_index.read_baseline(self.commit_epoch));
        let versions = baseline.as_ref().unwrap_or(&self.version_index);
        let admitted = if read_barrier {
            versions.admits_after_read_summary_collapse(&writes)
        } else {
            versions.admits(&writes)
        };
        if !admitted {
            return StageVersionOutcome::Refused(
                HawDBError::Storage(
                    "MVCC version index estimated payload budget exhausted; release old snapshots and checkpoint before retrying".into(),
                ),
                writes,
            );
        }
        let staged = if read_barrier {
            versions.stage_with_read_barrier_owned(writes, epoch)
        } else {
            versions.stage_owned(writes, epoch)
        };
        match staged {
            Ok(versions) => StageVersionOutcome::Staged(versions),
            Err(writes) => StageVersionOutcome::Refused(
                HawDBError::Storage(
                    "MVCC retained version history budget exhausted; release old snapshots before retrying".into(),
                ),
                writes,
            ),
        }
    }

    fn validate_version_writes(&self, writes: &VersionWriteSet, read_epoch: u64) -> Result<()> {
        if let Some(conflict) = self.version_index.first_conflict(writes, read_epoch) {
            if self.version_index.history_reclaimed_after(read_epoch) {
                return Err(HawDBError::TransactionConflict {
                    read_epoch,
                    committed_epoch: conflict.committed_epoch,
                    key: "reclaimed_history".into(),
                });
            }
            return Err(transaction_conflict_error(read_epoch, conflict));
        }
        for key in [VersionKey::Database, VersionKey::Schema] {
            if writes.contains_key(&key) && self.commit_epoch > read_epoch {
                return Err(transaction_conflict_error(
                    read_epoch,
                    VersionConflict {
                        key,
                        committed_epoch: self.commit_epoch,
                    },
                ));
            }
            if let Some(stamp) = self.version_index.stamp(&key)
                && stamp.commit_epoch > read_epoch
            {
                return Err(transaction_conflict_error(
                    read_epoch,
                    VersionConflict {
                        key,
                        committed_epoch: stamp.commit_epoch,
                    },
                ));
            }
        }
        Ok(())
    }

    fn version_writes_for_ops(&self, ops: &[WalOp]) -> Result<VersionWriteSet> {
        let mut writes = VersionWriteSet::default();
        let mut created_relationships = BTreeMap::new();
        collect_version_writes(
            &mut writes,
            ops,
            &mut created_relationships,
            &self.relationships,
        )?;
        Ok(writes)
    }

    /// Folds `assignments` into a node this batch created earlier; each
    /// folded write counts as executed.
    fn apply_pending_node_assignments(
        ops: &mut CountedOps,
        pending_nodes: &mut PendingNodes,
        id: NodeId,
        assignments: &[NodeSetAssignment],
    ) -> Result<()> {
        let Some(index) = pending_node_index(pending_nodes, id) else {
            return Ok(());
        };
        for assignment in assignments {
            let value = evaluate_node_set_value(&pending_nodes[index].2, assignment)?;
            pending_nodes.set_property(index, assignment.property.clone(), value.clone());
            ops.count_folded_property_writes(1);
            for op in ops.ops_for_fold().iter_mut() {
                if let WalOp::CreateNode {
                    id: create_id,
                    properties,
                    ..
                } = op
                    && *create_id == id
                {
                    properties.insert(assignment.property.clone(), value.clone());
                    break;
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_set_node_properties_mutation(
        &self,
        indexed_catalog: &Catalog,
        ops: &mut CountedOps,
        rows: &mut Vec<BTreeMap<String, Value>>,
        pending_nodes: &mut PendingNodes,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
        assignments: &[NodeSetAssignment],
        limits: MutationLimits,
    ) -> Result<()> {
        let remaining_rows = remaining_mutation_affected_rows(rows.len(), limits)?;
        let committed_ids = self.matching_node_ids_bounded_indexed(
            Some(indexed_catalog),
            label_id,
            filter,
            remaining_rows,
            "max_mutation_affected_rows",
        )?;
        let pending_ids = Self::pending_node_ids_matching(label_id, filter, pending_nodes);
        ensure_additional_mutation_limits(
            ops.len(),
            rows.len(),
            committed_ids.len().saturating_mul(assignments.len()),
            committed_ids.len().saturating_add(pending_ids.len()),
            limits,
        )?;
        ops.extend(self.node_set_property_ops(&committed_ids, assignments)?);
        for id in &pending_ids {
            Self::apply_pending_node_assignments(ops, pending_nodes, *id, assignments)?;
        }
        rows.extend(
            committed_ids
                .into_iter()
                .chain(pending_ids)
                .map(|id| BTreeMap::from([("node_id".to_string(), Value::Int(id.0 as i64))])),
        );
        Ok(())
    }

    pub(super) fn append_durable_wal_single(&mut self, op: &WalOp) -> Result<()> {
        self.ensure_writes_allowed()?;
        // Only a successful append leaves a classification for its commit.
        self.pending_commit_changes_graph = false;
        self.pending_commit_changes_graph_data = false;
        self.pending_commit_changes_property_projection = false;
        self.pending_commit_changes_adjacency = false;
        let changes_graph = op.changes_graph();
        let changes_graph_data = op.changes_graph_data();
        let changes_property_projection = op.changes_property_projection();
        let changes_adjacency = op.changes_adjacency();
        let rebuild =
            search_projection_capture::projection_wal_requires_rebuild(std::slice::from_ref(op));
        let result = (|| {
            if self.durable.is_none() {
                return Ok(());
            }
            let pressure_signals = self.wal_admission_signals(std::slice::from_ref(op))?;
            self.durable
                .as_mut()
                .expect("durable store presence was checked")
                .append_single(op, pressure_signals)
        })();
        self.poison_on_storage_error(&result);
        result?;
        self.pending_commit_changes_graph = changes_graph;
        self.pending_commit_changes_graph_data = changes_graph_data;
        self.pending_commit_changes_property_projection = changes_property_projection;
        self.pending_commit_changes_adjacency = changes_adjacency;
        if rebuild {
            self.install_search_projection_change(
                search_projection_capture::PreparedSearchProjectionChange::Gap(
                    self.commit_epoch + 1,
                ),
            );
            if self.capture_relationship_search_changes {
                self.install_relationship_search_change(
                    search_projection_capture::PreparedRelationshipSearchChange::Gap(
                        self.commit_epoch + 1,
                    ),
                );
            }
        }
        Ok(())
    }

    pub(super) fn append_durable_wal_batch(&mut self, ops: &[WalOp]) -> Result<()> {
        self.append_durable_wal_batch_prepared(ops, None)
    }

    fn append_durable_wal_batch_prepared(
        &mut self,
        ops: &[WalOp],
        prepared: Option<crate::wal::binary::PreparedWalBatch>,
    ) -> Result<()> {
        self.ensure_writes_allowed()?;
        // Only a successful append leaves a classification for its commit.
        self.pending_commit_changes_graph = false;
        self.pending_commit_changes_graph_data = false;
        self.pending_commit_changes_property_projection = false;
        self.pending_commit_changes_adjacency = false;
        let changes_graph = ops.iter().any(WalOp::changes_graph);
        let changes_graph_data = ops.iter().any(WalOp::changes_graph_data);
        let changes_property_projection = ops.iter().any(WalOp::changes_property_projection);
        let changes_adjacency = prepared.as_ref().map_or_else(
            || ops.iter().any(WalOp::changes_adjacency),
            crate::wal::binary::PreparedWalBatch::changes_adjacency,
        );
        let rebuild = search_projection_capture::projection_wal_requires_rebuild(ops);
        let result = (|| {
            if self.durable.is_none() {
                return Ok(());
            }
            let pressure_signals = self.wal_admission_signals(ops)?;
            let durable = self
                .durable
                .as_mut()
                .expect("durable store presence was checked");
            match prepared {
                Some(prepared) => durable.append_prepared_batch(prepared, pressure_signals),
                None => durable.append_batch(ops, pressure_signals),
            }
        })();
        self.poison_on_storage_error(&result);
        result?;
        self.pending_commit_changes_graph = changes_graph;
        self.pending_commit_changes_graph_data = changes_graph_data;
        self.pending_commit_changes_property_projection = changes_property_projection;
        self.pending_commit_changes_adjacency = changes_adjacency;
        if rebuild {
            self.install_search_projection_change(
                search_projection_capture::PreparedSearchProjectionChange::Gap(
                    self.commit_epoch + 1,
                ),
            );
            if self.capture_relationship_search_changes {
                self.install_relationship_search_change(
                    search_projection_capture::PreparedRelationshipSearchChange::Gap(
                        self.commit_epoch + 1,
                    ),
                );
            }
        }
        Ok(())
    }

    pub(super) fn wal_admission_signals(&self, ops: &[WalOp]) -> Result<StoragePressureSignals> {
        // DurableStore owns the persisted reader watermark and generation files, so it
        // fills those signals immediately before admission without duplicating a directory scan.
        let mut signals = self.storage_pressure_signals(None, None);
        signals.current_commit_epoch = self.commit_epoch.saturating_add(1);
        signals.estimated_checkpoint_temporary_bytes = self
            .estimated_logical_record_bytes()
            .saturating_add(self.relational_state.estimated_checkpoint_bytes())
            .saturating_mul(CHECKPOINT_TEMPORARY_SPACE_MULTIPLIER)
            .max(MIN_CHECKPOINT_TEMPORARY_SPACE_BYTES);
        if self.canonical_base_out_of_core {
            let mut touched_nodes = BTreeSet::new();
            let mut touched_relationships = BTreeSet::new();
            let additional = self.estimated_mutation_delta_bytes(
                ops,
                &mut touched_nodes,
                &mut touched_relationships,
            )?;
            signals.delta_bytes = self
                .estimated_delta_resident_bytes()
                .saturating_add(additional);
            signals.max_delta_bytes = self.max_out_of_core_delta_bytes;
        }
        Ok(signals)
    }

    pub(super) fn ensure_out_of_core_delta_admission(&self, ops: &[WalOp]) -> Result<()> {
        self.ensure_out_of_core_delta_admission_mode(ops, true)
    }

    pub(super) fn ensure_out_of_core_delta_replay_admission(&self, ops: &[WalOp]) -> Result<()> {
        self.ensure_out_of_core_delta_admission_mode(ops, false)
    }

    fn ensure_out_of_core_delta_admission_mode(
        &self,
        ops: &[WalOp],
        apply_live_backpressure: bool,
    ) -> Result<()> {
        if !self.canonical_base_out_of_core {
            return Ok(());
        }
        let Some(limit) = self.max_out_of_core_delta_bytes else {
            return Ok(());
        };
        let current = self.estimated_delta_resident_bytes();
        let mut touched_nodes = BTreeSet::new();
        let mut touched_relationships = BTreeSet::new();
        let additional = self.estimated_mutation_delta_bytes(
            ops,
            &mut touched_nodes,
            &mut touched_relationships,
        )?;
        let projected = current.saturating_add(additional);
        // Once a checkpoint empties the delta, the same live mutation projects
        // to `additional` and is admitted below the deferral threshold. A
        // replay refusal (at open) is never retryable: the host cannot
        // checkpoint first, and reopening replays the same WAL (#2093).
        let fits_after_checkpoint = apply_live_backpressure
            && additional < hawdb_storage::pressure::storage_pressure_defer_bytes(limit);
        if projected > limit {
            return Err(HawDBError::out_of_core_delta_limit_exceeded(
                OutOfCoreDeltaLimitError::new(
                    OutOfCoreDeltaLimitCause::OverLimit,
                    current,
                    additional,
                    limit,
                    fits_after_checkpoint,
                ),
            ));
        }
        let pressure = StorageDebtController.evaluate(StoragePressureSignals {
            delta_bytes: projected,
            max_delta_bytes: Some(limit),
            ..StoragePressureSignals::default()
        });
        if apply_live_backpressure && pressure.state == StoragePressureState::DeferMutation {
            return Err(HawDBError::out_of_core_delta_limit_exceeded(
                OutOfCoreDeltaLimitError::new(
                    OutOfCoreDeltaLimitCause::StoragePressure,
                    current,
                    additional,
                    limit,
                    fits_after_checkpoint,
                ),
            ));
        }
        Ok(())
    }

    fn estimated_mutation_delta_bytes(
        &self,
        ops: &[WalOp],
        touched_nodes: &mut BTreeSet<NodeId>,
        touched_relationships: &mut BTreeSet<RelId>,
    ) -> Result<u64> {
        let mut bytes = 0u64;
        for op in ops {
            match op {
                WalOp::CreateNode { id, properties, .. } => {
                    if touched_nodes.insert(*id) && !self.nodes.contains_key(id) {
                        bytes = bytes.saturating_add(64).saturating_add(
                            estimated_properties_bytes(properties).saturating_mul(2),
                        );
                    }
                }
                WalOp::SetNodeProperty {
                    id,
                    property,
                    value,
                } => {
                    if touched_nodes.insert(*id)
                        && !self.nodes.contains_key(id)
                        && let Some(node) = self.node_owned(*id)?
                    {
                        bytes = bytes.saturating_add(estimated_node_record_bytes(&node));
                    }
                    bytes = bytes
                        .saturating_add(64)
                        .saturating_add(property.len() as u64)
                        .saturating_add(estimated_value_bytes(value).saturating_mul(2));
                }
                WalOp::DeleteNode { id } => {
                    if touched_nodes.insert(*id)
                        && !self.nodes.contains_key(id)
                        && let Some(node) = self.node_owned(*id)?
                    {
                        bytes = bytes
                            .saturating_add(estimated_node_record_bytes(&node))
                            .saturating_add(32);
                    }
                }
                WalOp::CreateRelationship { id, properties, .. } => {
                    if touched_relationships.insert(*id) && !self.relationships.contains_key(id) {
                        bytes = bytes.saturating_add(160).saturating_add(
                            estimated_properties_bytes(properties).saturating_mul(2),
                        );
                    }
                }
                WalOp::SetRelationshipProperty {
                    id,
                    property,
                    value,
                } => {
                    if touched_relationships.insert(*id)
                        && !self.relationships.contains_key(id)
                        && let Some(relationship) = self.relationship_owned(*id)?
                    {
                        bytes = bytes
                            .saturating_add(estimated_relationship_record_bytes(&relationship))
                            .saturating_add(96);
                    }
                    bytes = bytes
                        .saturating_add(64)
                        .saturating_add(property.len() as u64)
                        .saturating_add(estimated_value_bytes(value).saturating_mul(2));
                }
                WalOp::DeleteRelationship { id } => {
                    if touched_relationships.insert(*id)
                        && !self.relationships.contains_key(id)
                        && let Some(relationship) = self.relationship_owned(*id)?
                    {
                        bytes = bytes
                            .saturating_add(estimated_relationship_record_bytes(&relationship))
                            .saturating_add(128);
                    }
                }
                WalOp::Batch(batch) => {
                    bytes = bytes.saturating_add(self.estimated_mutation_delta_bytes(
                        batch,
                        touched_nodes,
                        touched_relationships,
                    )?);
                }
                WalOp::CreateNodeLabel { .. }
                | WalOp::CreateRelationshipType { .. }
                | WalOp::CreateNodeTable { .. }
                | WalOp::CreateRelationshipTable { .. }
                | WalOp::CreateProperty { .. }
                | WalOp::AlterTableState { .. }
                | WalOp::AlterPropertyState { .. }
                | WalOp::AdvancePropertyBackfillCursor { .. }
                | WalOp::SetPropertyDefault { .. }
                | WalOp::GcTableDescriptor { .. }
                | WalOp::GcPropertyDescriptor { .. }
                | WalOp::CreateIndex { .. }
                | WalOp::CreateCompositeIndex { .. }
                | WalOp::CreateRangeIndex { .. }
                | WalOp::CreateFullTextIndex { .. }
                | WalOp::CreateUniqueConstraint { .. }
                | WalOp::CreateNodePropertyExistsConstraint { .. }
                | WalOp::CreateRelationshipUniqueConstraint { .. }
                | WalOp::CreateRelationshipPropertyExistsConstraint { .. }
                | WalOp::ProjectGraph { .. }
                | WalOp::MarkInitialImportSource { .. }
                | WalOp::Relational { .. }
                | WalOp::RelationalSnapshot { .. }
                | WalOp::Append { .. } => {}
            }
        }
        Ok(bytes)
    }

    pub(super) fn validate_out_of_core_record_changes(
        &self,
        catalog: &Catalog,
        ops: &[WalOp],
    ) -> Result<()> {
        let mut node_changes = BTreeMap::<NodeId, Option<NodeRecord>>::new();
        let mut relationship_changes = BTreeMap::<RelId, Option<RelRecord>>::new();
        let mut unique_hints = OutOfCoreUniqueChangeHints::default();
        self.collect_out_of_core_record_changes(
            catalog,
            ops,
            &mut node_changes,
            &mut relationship_changes,
            &mut unique_hints,
        )?;

        for node in node_changes.values().flatten() {
            validate_node_record_constraints(catalog, node)?;
        }
        for relationship in relationship_changes.values().flatten() {
            validate_relationship_record_constraints(catalog, relationship)?;
        }
        if !wal_ops_are_pure_data(ops) {
            self.validate_out_of_core_ddl_constraints(
                catalog,
                &node_changes,
                &relationship_changes,
            )?;
            Ok(())
        } else {
            validate_changed_node_uniqueness(self, catalog, &node_changes, &unique_hints)?;
            validate_changed_relationship_uniqueness(
                self,
                catalog,
                &relationship_changes,
                &unique_hints,
            )
        }
    }

    fn validate_out_of_core_ddl_constraints(
        &self,
        catalog: &Catalog,
        node_changes: &BTreeMap<NodeId, Option<NodeRecord>>,
        relationship_changes: &BTreeMap<RelId, Option<RelRecord>>,
    ) -> Result<()> {
        // When a batch introduces constraints or property descriptors in the
        // same commit as data writes, validate all existing (overlaid with
        // batch changes) records against every active constraint in `catalog`.
        for constraint in catalog.unique_constraints() {
            let crate::schema::ConstraintSubject::Node(label_id) = constraint.subject else {
                continue;
            };
            validate_unique_property_streaming_with_changes(
                self,
                catalog,
                label_id,
                &constraint.property,
                node_changes,
            )?;
        }
        for constraint in catalog.relationship_unique_constraints() {
            let crate::schema::ConstraintSubject::Relationship(rel_type_id) = constraint.subject
            else {
                continue;
            };
            validate_unique_relationship_property_streaming_with_changes(
                self,
                catalog,
                rel_type_id,
                &constraint.property,
                relationship_changes,
            )?;
        }
        for constraint in catalog.node_property_exists_constraints() {
            let crate::schema::ConstraintSubject::Node(label_id) = constraint.subject else {
                continue;
            };
            let mut violation = None;
            self.visit_nodes_owned(Some(label_id), |node| {
                let effective = match node_changes.get(&node.id) {
                    Some(Some(updated)) => updated,
                    Some(None) => return GraphScanControl::Continue,
                    None => &node,
                };
                if effective.labels.contains(&label_id)
                    && !effective
                        .properties
                        .get(&constraint.property)
                        .is_some_and(|value| value != &Value::Null)
                {
                    violation = Some(effective.id);
                    GraphScanControl::Stop
                } else {
                    GraphScanControl::Continue
                }
            })?;
            if let Some(id) = violation {
                let label = catalog.label_name(label_id).unwrap_or("<unknown>");
                return Err(HawDBError::Storage(format!(
                    "node property exists constraint violation on :{label}({}) for node {}",
                    constraint.property, id.0
                )));
            }
        }
        for constraint in catalog.relationship_property_exists_constraints() {
            let crate::schema::ConstraintSubject::Relationship(rel_type_id) = constraint.subject
            else {
                continue;
            };
            let mut violation = None;
            self.visit_relationships_owned(Some(rel_type_id), |rel| {
                let effective = match relationship_changes.get(&rel.id) {
                    Some(Some(updated)) => updated,
                    Some(None) => return GraphScanControl::Continue,
                    None => &rel,
                };
                if effective.rel_type == rel_type_id
                    && !effective
                        .properties
                        .get(&constraint.property)
                        .is_some_and(|value| value != &Value::Null)
                {
                    violation = Some(effective.id);
                    GraphScanControl::Stop
                } else {
                    GraphScanControl::Continue
                }
            })?;
            if let Some(id) = violation {
                let rel_type = catalog.rel_type_name(rel_type_id).unwrap_or("<unknown>");
                return Err(HawDBError::Storage(format!(
                    "relationship property exists constraint violation on :{rel_type}({}) for relationship {}",
                    constraint.property, id.0
                )));
            }
        }
        for property in catalog.property_descriptors() {
            if property.state != SchemaObjectState::Public {
                continue;
            }
            let Some(table) = catalog.table_descriptor(property.table_id) else {
                continue;
            };
            if table.state != SchemaObjectState::Public {
                continue;
            }
            match table.kind {
                TableKind::Node => {
                    let Some(label_id) = catalog.label_id(&table.name) else {
                        continue;
                    };
                    let mut violation: Option<HawDBError> = None;
                    self.visit_nodes_owned(Some(label_id), |node| {
                        let effective = match node_changes.get(&node.id) {
                            Some(Some(updated)) => updated,
                            Some(None) => return GraphScanControl::Continue,
                            None => &node,
                        };
                        if effective.labels.contains(&label_id)
                            && let Err(error) = validate_property_schema_value(
                                &table.name,
                                &property.name,
                                property.value_type,
                                property.nullable,
                                effective.properties.get(&property.name),
                                &format!("node {}", effective.id.0),
                            )
                        {
                            violation = Some(error);
                            GraphScanControl::Stop
                        } else {
                            GraphScanControl::Continue
                        }
                    })?;
                    if let Some(error) = violation {
                        return Err(error);
                    }
                }
                TableKind::Relationship => {
                    let Some(rel_type_id) = catalog.rel_type_id(&table.name) else {
                        continue;
                    };
                    let mut violation: Option<HawDBError> = None;
                    self.visit_relationships_owned(Some(rel_type_id), |rel| {
                        let effective = match relationship_changes.get(&rel.id) {
                            Some(Some(updated)) => updated,
                            Some(None) => return GraphScanControl::Continue,
                            None => &rel,
                        };
                        if effective.rel_type == rel_type_id
                            && let Err(error) = validate_property_schema_value(
                                &table.name,
                                &property.name,
                                property.value_type,
                                property.nullable,
                                effective.properties.get(&property.name),
                                &format!("relationship {}", effective.id.0),
                            )
                        {
                            violation = Some(error);
                            GraphScanControl::Stop
                        } else {
                            GraphScanControl::Continue
                        }
                    })?;
                    if let Some(error) = violation {
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    }

    fn collect_out_of_core_record_changes(
        &self,
        catalog: &Catalog,
        ops: &[WalOp],
        nodes: &mut BTreeMap<NodeId, Option<NodeRecord>>,
        relationships: &mut BTreeMap<RelId, Option<RelRecord>>,
        unique_hints: &mut OutOfCoreUniqueChangeHints,
    ) -> Result<()> {
        for op in ops {
            match op {
                WalOp::CreateNode {
                    id,
                    label,
                    properties,
                } => {
                    let label_id = catalog.label_id(label).ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "node label '{label}' is missing during out-of-core validation"
                        ))
                    })?;
                    unique_hints.created_nodes.insert(*id);
                    nodes.insert(
                        *id,
                        Some(NodeRecord {
                            id: *id,
                            labels: BTreeSet::from([label_id]),
                            properties: properties.clone(),
                        }),
                    );
                }
                WalOp::SetNodeProperty {
                    id,
                    property,
                    value,
                } => {
                    if !nodes.contains_key(id) {
                        nodes.insert(*id, self.node_owned(*id)?);
                    }
                    if let Some(node) = nodes.get_mut(id).and_then(Option::as_mut) {
                        if !unique_hints.created_nodes.contains(id)
                            && catalog
                                .unique_constraints()
                                .any(|constraint| constraint.property == *property)
                        {
                            unique_hints
                                .before_node_properties
                                .entry(*id)
                                .or_default()
                                .entry(property.clone())
                                .or_insert_with(|| node.properties.get(property).cloned());
                        }
                        node.properties.insert(property.clone(), value.clone());
                    }
                }
                WalOp::DeleteNode { id } => {
                    nodes.insert(*id, None);
                }
                WalOp::CreateRelationship {
                    id,
                    source,
                    target,
                    rel_type,
                    properties,
                } => {
                    let rel_type = catalog.rel_type_id(rel_type).ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "relationship type '{rel_type}' is missing during out-of-core validation"
                        ))
                    })?;
                    unique_hints.created_relationships.insert(*id);
                    relationships.insert(
                        *id,
                        Some(RelRecord {
                            id: *id,
                            source: *source,
                            target: *target,
                            rel_type,
                            properties: properties.clone(),
                        }),
                    );
                }
                WalOp::SetRelationshipProperty {
                    id,
                    property,
                    value,
                } => {
                    if !relationships.contains_key(id) {
                        relationships.insert(*id, self.relationship_owned(*id)?);
                    }
                    if let Some(relationship) = relationships.get_mut(id).and_then(Option::as_mut) {
                        if !unique_hints.created_relationships.contains(id)
                            && catalog
                                .relationship_unique_constraints()
                                .any(|constraint| constraint.property == *property)
                        {
                            unique_hints
                                .before_relationship_properties
                                .entry(*id)
                                .or_default()
                                .entry(property.clone())
                                .or_insert_with(|| relationship.properties.get(property).cloned());
                        }
                        relationship
                            .properties
                            .insert(property.clone(), value.clone());
                    }
                }
                WalOp::DeleteRelationship { id } => {
                    relationships.insert(*id, None);
                }
                WalOp::Batch(ops) => self.collect_out_of_core_record_changes(
                    catalog,
                    ops,
                    nodes,
                    relationships,
                    unique_hints,
                )?,
                _ => {}
            }
        }
        Ok(())
    }
}

struct CreatePropertyInput {
    table_kind: TableKind,
    table: String,
    property: String,
    value_type: PropertyType,
    nullable: bool,
    default: Option<hawdb_core::PropertyDefault>,
}

struct MergeNodeInput {
    label: String,
    match_properties: BTreeMap<String, Value>,
    on_create_properties: BTreeMap<String, Value>,
    on_match_assignments: Vec<NodeSetAssignment>,
    post_merge_assignments: Vec<NodeSetAssignment>,
}

struct DeleteRelationshipInput {
    source_label: String,
    filter: Option<PropertyFilter>,
    rel_type: String,
    target_label: String,
    target_filter: Option<PropertyFilter>,
    rel_filter: Option<PropertyFilter>,
}

struct MergeRelationshipPairSpec<'a> {
    rel_type: &'a str,
    rel_type_id: RelTypeId,
    match_properties: &'a BTreeMap<String, Value>,
    on_create_properties: &'a BTreeMap<String, Value>,
}

struct MutationBatchStaging<F> {
    next_node_id: u64,
    next_rel_id: u64,
    working_catalog: Catalog,
    ops: CountedOps,
    rows: Vec<BTreeMap<String, Value>>,
    limit_tracker: crate::mutation::MutationCommitLimitTracker,
    pending_nodes: PendingNodes,
    pending_relationships: Vec<PendingRelationship>,
    creation_clock: F,
    // Per-record default filling stays off the hot path until a default
    // is declared (before or within this batch).
    defaults_declared: bool,
    // A uniform MERGE batch only appends pending edges, so their positions
    // stay stable. Mixed writes may update/delete them and keep the scan.
    index_pending_merges: bool,
    pending_merge_index: std::collections::HashMap<(NodeId, NodeId, RelTypeId), Vec<usize>>,
    committed_relationship_properties: BTreeMap<RelId, BTreeMap<String, Value>>,
    limits: MutationLimits,
}

impl<F: FnMut() -> hawdb_core::temporal::PlainDateTime> MutationBatchStaging<F> {
    fn new(
        store: &GraphStore,
        catalog: &Catalog,
        mutations: &[GraphMutation],
        limits: MutationLimits,
        creation_clock: F,
    ) -> Self {
        let working_catalog = catalog.clone();
        let defaults_declared = working_catalog.has_property_defaults();
        let index_pending_merges = mutations
            .iter()
            .all(|mutation| matches!(mutation, GraphMutation::MergeRelationshipsBetweenMatches(_)));
        Self {
            next_node_id: store.next_node_id,
            next_rel_id: store.next_rel_id,
            working_catalog,
            ops: CountedOps::default(),
            rows: Vec::new(),
            limit_tracker: crate::mutation::MutationCommitLimitTracker::default(),
            pending_nodes: PendingNodes::default(),
            pending_relationships: Vec::new(),
            creation_clock,
            defaults_declared,
            index_pending_merges,
            pending_merge_index: std::collections::HashMap::new(),
            committed_relationship_properties: BTreeMap::new(),
            limits,
        }
    }

    fn check_limits(&mut self) -> Result<()> {
        self.limit_tracker
            .check_appended(&self.ops, &self.rows, self.limits)
    }

    fn into_prepared_ops(
        mut self,
    ) -> (
        Catalog,
        Vec<WalOp>,
        QueryCounters,
        Vec<BTreeMap<String, Value>>,
    ) {
        let (mut ops, counters) = self.ops.into_parts();
        fill_creation_defaults(&self.working_catalog, &mut ops, &mut self.creation_clock);
        (self.working_catalog, ops, counters, self.rows)
    }

    fn stage_mutation(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        mutation: GraphMutation,
    ) -> Result<()> {
        match mutation {
            GraphMutation::CreateNodeLabel { label } => {
                self.stage_create_node_label(label);
                Ok(())
            }
            GraphMutation::CreateRelationshipType { rel_type } => {
                self.stage_create_relationship_type(rel_type);
                Ok(())
            }
            GraphMutation::CreateNodeTable { name } => {
                self.stage_create_node_table(name);
                Ok(())
            }
            GraphMutation::CreateNodeTableWithSchema {
                name,
                if_not_exists,
                columns,
                primary_key,
            } => self.stage_create_node_table_with_schema(
                store,
                name,
                if_not_exists,
                columns,
                primary_key,
            ),
            GraphMutation::CreateRelationshipTable { name } => {
                self.stage_create_relationship_table(name);
                Ok(())
            }
            GraphMutation::CreateProperty {
                table_kind,
                table,
                property,
                value_type,
                nullable,
                default,
            } => self.stage_create_property(
                store,
                CreatePropertyInput {
                    table_kind,
                    table,
                    property,
                    value_type,
                    nullable,
                    default,
                },
            ),
            GraphMutation::AlterTableState {
                table_kind,
                table,
                state,
            } => self.stage_alter_table_state(table_kind, table, state),
            GraphMutation::AlterPropertyState {
                table_kind,
                table,
                property,
                state,
            } => self.stage_alter_property_state(store, table_kind, table, property, state),
            GraphMutation::AlterPropertyDefault {
                table_kind,
                table,
                property,
                default,
            } => self.stage_alter_property_default(store, table_kind, table, property, default),
            GraphMutation::CreateIndex { label, property } => {
                self.stage_create_index(label, property);
                Ok(())
            }
            GraphMutation::CreateCompositeIndex { label, properties } => {
                self.stage_create_composite_index(label, properties);
                Ok(())
            }
            GraphMutation::CreateRangeIndex { label, property } => {
                self.stage_create_typed_index(label, property, IndexKind::Range);
                Ok(())
            }
            GraphMutation::CreateFullTextIndex { label, property } => {
                self.stage_create_typed_index(label, property, IndexKind::FullText);
                Ok(())
            }
            GraphMutation::CreateUniqueConstraint { label, property } => {
                self.stage_create_unique_constraint(store, label, property)
            }
            GraphMutation::CreateNodePropertyExistsConstraint { label, property } => {
                self.stage_create_node_property_exists_constraint(store, label, property)
            }
            GraphMutation::CreateRelationshipUniqueConstraint { rel_type, property } => {
                self.stage_create_relationship_unique_constraint(store, rel_type, property)
            }
            GraphMutation::CreateRelationshipPropertyExistsConstraint { rel_type, property } => {
                self.stage_create_relationship_property_exists_constraint(store, rel_type, property)
            }
            GraphMutation::CreateNode { label, properties } => {
                self.stage_create_node(label, properties);
                Ok(())
            }
            GraphMutation::MergeNode {
                label,
                match_properties,
                on_create_properties,
                on_match_assignments,
                post_merge_assignments,
            } => self.stage_merge_node(
                store,
                catalog,
                MergeNodeInput {
                    label,
                    match_properties,
                    on_create_properties,
                    on_match_assignments,
                    post_merge_assignments,
                },
            ),
            GraphMutation::MergeConnectedNodes(request) => {
                self.stage_merge_connected_nodes(store, catalog, request)
            }
            GraphMutation::SetNodeProperty {
                label,
                filter,
                property,
                value,
            } => {
                let assignment = [NodeSetAssignment {
                    property,
                    value: NodeSetValue::Value(value),
                }];
                self.stage_set_node_properties(store, catalog, &label, filter.as_ref(), &assignment)
            }
            GraphMutation::SetNodePropertyAddInt {
                label,
                filter,
                property,
                amount,
            } => {
                let assignment = [NodeSetAssignment {
                    property,
                    value: NodeSetValue::AddInt { amount },
                }];
                self.stage_set_node_properties(store, catalog, &label, filter.as_ref(), &assignment)
            }
            GraphMutation::SetMatchedNodes(nodes) => {
                self.stage_set_matched_nodes(store, catalog, nodes)
            }
            GraphMutation::SetEntityProperties(updates) => {
                self.stage_set_entity_properties(store, updates)
            }
            GraphMutation::SetNodeProperties {
                label,
                filter,
                assignments,
            } => self.stage_set_node_properties(
                store,
                catalog,
                &label,
                filter.as_ref(),
                &assignments,
            ),
            GraphMutation::SetRelationshipProperty {
                source_label,
                filter,
                rel_type,
                target_label,
                target_filter,
                rel_filter,
                property,
                value,
            } => self.stage_set_relationship_properties(
                store,
                RelationshipPropertiesUpdate {
                    source_label,
                    filter,
                    rel_type,
                    target_label,
                    target_filter,
                    rel_filter,
                    assignments: vec![RelationshipSetAssignment { property, value }],
                },
            ),
            GraphMutation::SetRelationshipProperties {
                source_label,
                filter,
                rel_type,
                target_label,
                target_filter,
                rel_filter,
                assignments,
            } => self.stage_set_relationship_properties(
                store,
                RelationshipPropertiesUpdate {
                    source_label,
                    filter,
                    rel_type,
                    target_label,
                    target_filter,
                    rel_filter,
                    assignments,
                },
            ),
            GraphMutation::DeleteNode {
                label,
                filter,
                detach,
            } => self.stage_delete_node(store, catalog, &label, filter.as_ref(), detach),
            GraphMutation::DeleteRelationship {
                source_label,
                filter,
                rel_type,
                target_label,
                target_filter,
                rel_filter,
            } => self.stage_delete_relationship(
                store,
                catalog,
                DeleteRelationshipInput {
                    source_label,
                    filter,
                    rel_type,
                    target_label,
                    target_filter,
                    rel_filter,
                },
            ),
            GraphMutation::DeleteRelationshipTargetNodes(request) => {
                self.stage_delete_relationship_target_nodes(store, request)
            }
            GraphMutation::CreateRelationshipsBetweenMatches(request) => {
                self.stage_create_relationships_between_matches(store, catalog, request)
            }
            GraphMutation::MergeRelationshipsBetweenMatches(request) => {
                self.stage_merge_relationships_between_matches(store, catalog, request)
            }
            GraphMutation::MergeRelationshipsToMatchedTarget(request) => {
                self.stage_merge_relationships_to_matched_target(store, catalog, request)
            }
            GraphMutation::MergeRelationshipsFromMatchedTarget(request) => {
                self.stage_merge_relationships_from_matched_target(store, catalog, request)
            }
            GraphMutation::MergeRelationshipsFromMatchedRelationships(request) => {
                self.stage_merge_relationships_from_matched_relationships(store, request)
            }
            GraphMutation::CreateConnectedNodes(request) => {
                self.stage_create_connected_nodes(request);
                Ok(())
            }
        }
    }

    fn stage_create_node_label(&mut self, label: String) {
        if let Some(id) = self.working_catalog.label_id(&label) {
            self.rows.push(BTreeMap::from([
                ("label_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            self.ops.push(WalOp::CreateNodeLabel {
                label: label.clone(),
            });
            let id = self.working_catalog.get_or_create_label(&label);
            self.rows.push(BTreeMap::from([
                ("label_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
    }

    fn stage_create_relationship_type(&mut self, rel_type: String) {
        if let Some(id) = self.working_catalog.rel_type_id(&rel_type) {
            self.rows.push(BTreeMap::from([
                ("rel_type_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            self.ops.push(WalOp::CreateRelationshipType {
                rel_type: rel_type.clone(),
            });
            let id = self.working_catalog.get_or_create_rel_type(&rel_type);
            self.rows.push(BTreeMap::from([
                ("rel_type_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
    }

    fn stage_create_node_table(&mut self, name: String) {
        if let Some(id) = self.working_catalog.table_id(TableKind::Node, &name) {
            self.rows.push(BTreeMap::from([
                ("table_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            self.ops.push(WalOp::CreateNodeTable { name: name.clone() });
            self.working_catalog.get_or_create_label(&name);
            let id = self
                .working_catalog
                .get_or_create_table(TableKind::Node, &name);
            self.rows.push(BTreeMap::from([
                ("table_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
    }

    fn stage_create_node_table_with_schema(
        &mut self,
        store: &GraphStore,
        name: String,
        if_not_exists: bool,
        columns: Vec<hawdb_storage_contracts::mutation::NodeTableColumnSpec>,
        primary_key: Option<String>,
    ) -> Result<()> {
        let existing_table = self.working_catalog.table_id(TableKind::Node, &name);
        if existing_table.is_some() && !if_not_exists {
            return Err(HawDBError::Schema {
                surface: hawdb_core::RelationalErrorSurface::Storage,
                message: format!("node table '{name}' already exists"),
            });
        }
        // If the table already exists with IF NOT EXISTS, verify that any
        // declared PK and column definitions do not conflict with existing ones.
        if let Some(table_id) = existing_table {
            let label_id = self.working_catalog.label_id(&name);
            if let Some(ref pk) = primary_key
                && let Some(label_id) = label_id
            {
                let existing_pks: Vec<String> = self
                    .working_catalog
                    .unique_constraints()
                    .filter(|c| c.subject == crate::schema::ConstraintSubject::Node(label_id))
                    .map(|c| c.property.clone())
                    .collect();
                if !existing_pks.is_empty() && !existing_pks.iter().any(|p| p == pk) {
                    return Err(HawDBError::Schema {
                        surface: hawdb_core::RelationalErrorSurface::Storage,
                        message: format!(
                            "node table '{name}' already has unique/primary key constraint(s) {:?}, conflicting with PRIMARY KEY({pk})",
                            existing_pks
                        ),
                    });
                }
            }
            for col in &columns {
                if let Some(prop_id) = self
                    .working_catalog
                    .property_descriptor_id(table_id, &col.name)
                    && let Some(existing) = self.working_catalog.property_descriptor(prop_id)
                {
                    ensure_property_declaration_matches(
                        &name,
                        &col.name,
                        existing,
                        col.value_type,
                        col.nullable,
                        col.default.as_ref(),
                        "CREATE NODE TABLE IF NOT EXISTS",
                    )?;
                }
            }
        }

        let created = existing_table.is_none();
        let table_id = if let Some(id) = existing_table {
            id
        } else {
            self.ops.push(WalOp::CreateNodeTable { name: name.clone() });
            self.working_catalog.get_or_create_label(&name);
            self.working_catalog
                .get_or_create_table(TableKind::Node, &name)
        };
        let label_id = self.working_catalog.get_or_create_label(&name);

        // Register all declared columns using the same validation/default model
        // as CREATE PROPERTY. PK columns have already been marked nullable=false.
        for col in columns {
            if self
                .working_catalog
                .property_descriptor_id(table_id, &col.name)
                .is_some()
            {
                continue;
            }
            let (declaration, declared, state) = property_declaration_ops(
                &self.working_catalog,
                store,
                &PropertyDeclaration {
                    table_kind: TableKind::Node,
                    table: &name,
                    table_id,
                    property: &col.name,
                    value_type: col.value_type,
                    nullable: col.nullable,
                    default: col.default,
                },
            )?;
            self.defaults_declared |= declared.is_some();
            self.ops.extend(declaration);
            self.working_catalog.get_or_create_property_with_default(
                table_id,
                &col.name,
                col.value_type,
                col.nullable,
                declared,
                state,
            );
        }

        // For PRIMARY KEY(pk), atomically ensure:
        //   1. NodePropertyUnique constraint (rejects duplicates, incl. existing data)
        //   2. NodePropertyExists constraint (rejects NULL/missing PK)
        //   3. Equality index on (label, pk) (gives IndexNodeSeek + fast uniqueness checks)
        if let Some(pk) = primary_key {
            if self
                .working_catalog
                .unique_constraint_id(label_id, &pk)
                .is_none()
            {
                store.validate_unique_constraint(&self.working_catalog, label_id, &pk)?;
                self.ops.push(WalOp::CreateUniqueConstraint {
                    label: name.clone(),
                    property: pk.clone(),
                });
                self.working_catalog
                    .get_or_create_unique_constraint(label_id, &pk);
            }
            if self
                .working_catalog
                .node_property_exists_constraint_id(label_id, &pk)
                .is_none()
            {
                store.validate_node_property_exists_constraint(
                    &self.working_catalog,
                    label_id,
                    &pk,
                )?;
                self.ops.push(WalOp::CreateNodePropertyExistsConstraint {
                    label: name.clone(),
                    property: pk.clone(),
                });
                self.working_catalog
                    .get_or_create_node_property_exists_constraint(label_id, &pk);
            }
            if self
                .working_catalog
                .property_index_id(label_id, &pk)
                .is_none()
            {
                self.ops.push(WalOp::CreateIndex {
                    label: name.clone(),
                    property: pk.clone(),
                });
                self.working_catalog
                    .get_or_create_property_index(label_id, &pk);
            }
        }

        self.rows.push(BTreeMap::from([
            ("table_id".to_string(), Value::Int(table_id.0 as i64)),
            ("created".to_string(), Value::Bool(created)),
        ]));
        Ok(())
    }

    fn stage_create_relationship_table(&mut self, name: String) {
        if let Some(id) = self
            .working_catalog
            .table_id(TableKind::Relationship, &name)
        {
            self.rows.push(BTreeMap::from([
                ("table_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            self.ops
                .push(WalOp::CreateRelationshipTable { name: name.clone() });
            self.working_catalog.get_or_create_rel_type(&name);
            let id = self
                .working_catalog
                .get_or_create_table(TableKind::Relationship, &name);
            self.rows.push(BTreeMap::from([
                ("table_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
    }

    fn stage_create_property(
        &mut self,
        store: &GraphStore,
        input: CreatePropertyInput,
    ) -> Result<()> {
        let CreatePropertyInput {
            table_kind,
            table,
            property,
            value_type,
            nullable,
            default,
        } = input;
        let table_id = ensure_table_descriptor(&mut self.working_catalog, table_kind, &table);
        if let Some(id) = self
            .working_catalog
            .property_descriptor_id(table_id, &property)
        {
            // Re-declaring an identical descriptor is idempotent;
            // a declaration that differs must not be dropped
            // silently (a DEFAULT would never be attached).
            if let Some(existing) = self.working_catalog.property_descriptor(id) {
                ensure_property_declaration_matches(
                    &table,
                    &property,
                    existing,
                    value_type,
                    nullable,
                    default.as_ref(),
                    "CREATE PROPERTY",
                )?;
            }
            self.rows.push(BTreeMap::from([
                ("property_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            let (declaration, declared, state) = property_declaration_ops(
                &self.working_catalog,
                store,
                &PropertyDeclaration {
                    table_kind,
                    table: &table,
                    table_id,
                    property: &property,
                    value_type,
                    nullable,
                    default,
                },
            )?;
            self.defaults_declared |= declared.is_some();
            self.ops.extend(declaration);
            let id = self.working_catalog.get_or_create_property_with_default(
                table_id, &property, value_type, nullable, declared, state,
            );
            self.rows.push(BTreeMap::from([
                ("property_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
        Ok(())
    }

    fn stage_alter_table_state(
        &mut self,
        table_kind: TableKind,
        table: String,
        state: SchemaObjectState,
    ) -> Result<()> {
        let Some(id) = self.working_catalog.table_id(table_kind, &table) else {
            return Err(HawDBError::Storage(format!(
                "schema table '{table}' does not exist"
            )));
        };
        let Some(descriptor) = self.working_catalog.table_descriptor(id) else {
            return Err(HawDBError::Storage(format!(
                "schema table '{table}' does not exist"
            )));
        };
        let changed = descriptor.state != state;
        if changed {
            self.ops.push(WalOp::AlterTableState {
                table_kind,
                table: table.clone(),
                state,
            });
            self.working_catalog.set_table_state(id, state);
        }
        self.rows.push(BTreeMap::from([
            ("table_id".to_string(), Value::Int(id.0 as i64)),
            ("changed".to_string(), Value::Bool(changed)),
        ]));
        Ok(())
    }

    fn stage_alter_property_state(
        &mut self,
        store: &GraphStore,
        table_kind: TableKind,
        table: String,
        property: String,
        state: SchemaObjectState,
    ) -> Result<()> {
        let Some(table_id) = self.working_catalog.table_id(table_kind, &table) else {
            return Err(HawDBError::Semantic(format!(
                "schema table '{table}' does not exist"
            )));
        };
        let Some(id) = self
            .working_catalog
            .property_descriptor_id(table_id, &property)
        else {
            return Err(HawDBError::Semantic(format!(
                "schema property '{table}.{property}' does not exist"
            )));
        };
        let Some(descriptor) = self.working_catalog.property_descriptor(id) else {
            return Err(HawDBError::Semantic(format!(
                "schema property '{table}.{property}' does not exist"
            )));
        };
        let changed = descriptor.state != state;
        if changed {
            if state == SchemaObjectState::Public {
                validate_property_descriptor(
                    &self.working_catalog,
                    store,
                    table_id,
                    &property,
                    descriptor.value_type,
                    descriptor.nullable,
                )?;
            }
            self.ops.push(WalOp::AlterPropertyState {
                table_kind,
                table: table.clone(),
                property: property.clone(),
                state,
            });
            self.working_catalog.set_property_state(id, state);
        }
        self.rows.push(BTreeMap::from([
            ("property_id".to_string(), Value::Int(id.0 as i64)),
            ("changed".to_string(), Value::Bool(changed)),
        ]));
        Ok(())
    }

    fn stage_alter_property_default(
        &mut self,
        store: &GraphStore,
        table_kind: TableKind,
        table: String,
        property: String,
        default: hawdb_core::PropertyDefault,
    ) -> Result<()> {
        let Some(table_id) = self.working_catalog.table_id(table_kind, &table) else {
            return Err(HawDBError::Semantic(format!(
                "schema table '{table}' does not exist"
            )));
        };
        let Some(id) = self
            .working_catalog
            .property_descriptor_id(table_id, &property)
        else {
            return Err(HawDBError::Semantic(format!(
                "schema property '{table}.{property}' does not exist"
            )));
        };
        let Some(descriptor) = self.working_catalog.property_descriptor(id) else {
            return Err(HawDBError::Semantic(format!(
                "schema property '{table}.{property}' does not exist"
            )));
        };
        if descriptor.state != SchemaObjectState::Public {
            return Err(HawDBError::Semantic(format!(
                "cannot SET DEFAULT on property '{table}.{property}' in state {:?}; expected Public",
                descriptor.state
            )));
        }
        if let Some(existing) = &descriptor.default {
            return Err(HawDBError::Semantic(format!(
                "property '{table}.{property}' already declares a default: {}",
                existing.value
            )));
        }
        let value_type = descriptor.value_type;
        let nullable = descriptor.nullable;
        validate_property_default(&table, &property, value_type, nullable, &default)?;
        let declared = hawdb_core::DeclaredPropertyDefault::declare(default);
        let needs_backfill =
            self.working_catalog
                .table_descriptor(table_id)
                .is_some_and(|table_desc| {
                    !property_backfill_ops(
                        &self.working_catalog,
                        store,
                        table_desc,
                        &property,
                        &declared.backfill_value,
                        Some(1),
                    )
                    .0
                    .is_empty()
                });
        self.ops.push(WalOp::SetPropertyDefault {
            table_kind,
            table: table.clone(),
            property: property.clone(),
            default: Box::new(declared.clone()),
        });
        self.working_catalog
            .set_property_default(id, Some(declared));
        self.defaults_declared = true;
        if needs_backfill {
            self.ops.push(WalOp::AlterPropertyState {
                table_kind,
                table: table.clone(),
                property: property.clone(),
                state: SchemaObjectState::Backfill,
            });
            self.working_catalog
                .set_property_state(id, SchemaObjectState::Backfill);
        }
        self.rows.push(BTreeMap::from([
            ("property_id".to_string(), Value::Int(id.0 as i64)),
            ("changed".to_string(), Value::Bool(true)),
        ]));
        Ok(())
    }

    fn stage_create_index(&mut self, label: String, property: String) {
        let label_id = self.working_catalog.get_or_create_label(&label);
        if let Some(id) = self.working_catalog.property_index_id(label_id, &property) {
            self.rows.push(BTreeMap::from([
                ("index_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            self.ops.push(WalOp::CreateIndex {
                label: label.clone(),
                property: property.clone(),
            });
            let id = self
                .working_catalog
                .get_or_create_property_index(label_id, &property);
            self.rows.push(BTreeMap::from([
                ("index_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
    }

    fn stage_create_composite_index(&mut self, label: String, properties: Vec<String>) {
        let label_id = self.working_catalog.get_or_create_label(&label);
        if let Some(id) = self
            .working_catalog
            .composite_property_index_id(label_id, &properties)
        {
            self.rows.push(BTreeMap::from([
                ("index_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            self.ops.push(WalOp::CreateCompositeIndex {
                label: label.clone(),
                properties: properties.clone(),
            });
            let id = self
                .working_catalog
                .get_or_create_composite_property_index(label_id, &properties);
            self.rows.push(BTreeMap::from([
                ("index_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
    }

    fn stage_create_typed_index(&mut self, label: String, property: String, kind: IndexKind) {
        let label_id = self.working_catalog.get_or_create_label(&label);
        if let Some(id) = self
            .working_catalog
            .property_index_id_with_kind(label_id, &property, kind)
        {
            self.rows.push(BTreeMap::from([
                ("index_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            let wal_op = match kind {
                IndexKind::Range => WalOp::CreateRangeIndex {
                    label: label.clone(),
                    property: property.clone(),
                },
                IndexKind::FullText => WalOp::CreateFullTextIndex {
                    label: label.clone(),
                    property: property.clone(),
                },
                IndexKind::Equality => WalOp::CreateIndex {
                    label: label.clone(),
                    property: property.clone(),
                },
            };
            self.ops.push(wal_op);
            let id = self
                .working_catalog
                .get_or_create_property_index_with_kind(label_id, &property, kind);
            self.rows.push(BTreeMap::from([
                ("index_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
    }

    fn stage_create_unique_constraint(
        &mut self,
        store: &GraphStore,
        label: String,
        property: String,
    ) -> Result<()> {
        let label_id = self.working_catalog.get_or_create_label(&label);
        if let Some(id) = self
            .working_catalog
            .unique_constraint_id(label_id, &property)
        {
            self.rows.push(BTreeMap::from([
                ("constraint_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            store.validate_unique_constraint(&self.working_catalog, label_id, &property)?;
            self.ops.push(WalOp::CreateUniqueConstraint {
                label: label.clone(),
                property: property.clone(),
            });
            let id = self
                .working_catalog
                .get_or_create_unique_constraint(label_id, &property);
            self.rows.push(BTreeMap::from([
                ("constraint_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
        Ok(())
    }

    fn stage_create_node_property_exists_constraint(
        &mut self,
        store: &GraphStore,
        label: String,
        property: String,
    ) -> Result<()> {
        let label_id = self.working_catalog.get_or_create_label(&label);
        if let Some(id) = self
            .working_catalog
            .node_property_exists_constraint_id(label_id, &property)
        {
            self.rows.push(BTreeMap::from([
                ("constraint_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            store.validate_node_property_exists_constraint(
                &self.working_catalog,
                label_id,
                &property,
            )?;
            self.ops.push(WalOp::CreateNodePropertyExistsConstraint {
                label: label.clone(),
                property: property.clone(),
            });
            let id = self
                .working_catalog
                .get_or_create_node_property_exists_constraint(label_id, &property);
            self.rows.push(BTreeMap::from([
                ("constraint_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
        Ok(())
    }

    fn stage_create_relationship_unique_constraint(
        &mut self,
        store: &GraphStore,
        rel_type: String,
        property: String,
    ) -> Result<()> {
        let rel_type_id = self.working_catalog.get_or_create_rel_type(&rel_type);
        if let Some(id) = self
            .working_catalog
            .relationship_unique_constraint_id(rel_type_id, &property)
        {
            self.rows.push(BTreeMap::from([
                ("constraint_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            store.validate_relationship_unique_constraint(
                &self.working_catalog,
                rel_type_id,
                &property,
            )?;
            self.ops.push(WalOp::CreateRelationshipUniqueConstraint {
                rel_type: rel_type.clone(),
                property: property.clone(),
            });
            let id = self
                .working_catalog
                .get_or_create_relationship_unique_constraint(rel_type_id, &property);
            self.rows.push(BTreeMap::from([
                ("constraint_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
        Ok(())
    }

    fn stage_create_relationship_property_exists_constraint(
        &mut self,
        store: &GraphStore,
        rel_type: String,
        property: String,
    ) -> Result<()> {
        let rel_type_id = self.working_catalog.get_or_create_rel_type(&rel_type);
        if let Some(id) = self
            .working_catalog
            .relationship_property_exists_constraint_id(rel_type_id, &property)
        {
            self.rows.push(BTreeMap::from([
                ("constraint_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            store.validate_relationship_property_exists_constraint(
                &self.working_catalog,
                rel_type_id,
                &property,
            )?;
            self.ops
                .push(WalOp::CreateRelationshipPropertyExistsConstraint {
                    rel_type: rel_type.clone(),
                    property: property.clone(),
                });
            let id = self
                .working_catalog
                .get_or_create_relationship_property_exists_constraint(rel_type_id, &property);
            self.rows.push(BTreeMap::from([
                ("constraint_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
        Ok(())
    }

    fn stage_create_node(&mut self, label: String, mut properties: BTreeMap<String, Value>) {
        let given_properties = properties.len();
        if self.defaults_declared {
            self.working_catalog.fill_creation_defaults(
                TableKind::Node,
                &label,
                &mut properties,
                &mut self.creation_clock,
            );
        }
        let id = NodeId(self.next_node_id);
        self.next_node_id += 1;
        let label_id = self.working_catalog.get_or_create_label(&label);
        self.ops.push_create(
            WalOp::CreateNode {
                id,
                label,
                properties: properties.clone(),
            },
            given_properties,
        );
        self.pending_nodes.push((id, label_id, properties));
        self.rows.push(BTreeMap::from([(
            "node_id".to_string(),
            Value::Int(id.0 as i64),
        )]));
    }

    fn stage_merge_node(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        input: MergeNodeInput,
    ) -> Result<()> {
        let MergeNodeInput {
            label,
            match_properties,
            on_create_properties,
            on_match_assignments,
            post_merge_assignments,
        } = input;
        let label_id = self.working_catalog.get_or_create_label(&label);
        // Newly staged indexes have not been backfilled yet.
        let current =
            store.find_node_by_label_and_properties(catalog, label_id, &match_properties)?;
        if let Some(id) = current {
            if !on_match_assignments.is_empty() || !post_merge_assignments.is_empty() {
                let mut assignments =
                    Vec::with_capacity(on_match_assignments.len() + post_merge_assignments.len());
                assignments.extend(on_match_assignments);
                assignments.extend(post_merge_assignments);
                let set_ops = store.node_set_property_ops(&[id], &assignments)?;
                self.ops.extend(set_ops);
            }
            self.rows.push(BTreeMap::from([
                ("node_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else if let Some(id) =
            self.pending_nodes
                .find_by_properties(label_id, &match_properties, PendingMatch::Subset)
        {
            if !on_match_assignments.is_empty() || !post_merge_assignments.is_empty() {
                let mut assignments =
                    Vec::with_capacity(on_match_assignments.len() + post_merge_assignments.len());
                assignments.extend(on_match_assignments);
                assignments.extend(post_merge_assignments);
                GraphStore::apply_pending_node_assignments(
                    &mut self.ops,
                    &mut self.pending_nodes,
                    id,
                    &assignments,
                )?;
            }
            self.rows.push(BTreeMap::from([
                ("node_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(false)),
            ]));
        } else {
            // The pattern, ON CREATE SET and post-merge SET items
            // each count, even when they name the same property.
            let given_properties =
                match_properties.len() + on_create_properties.len() + post_merge_assignments.len();
            let mut properties = match_properties;
            for (property, value) in on_create_properties {
                properties.insert(property, value);
            }
            // Defaults fill first; ON CREATE SET (already merged)
            // and post-merge SET override them, so an explicit
            // `ON CREATE SET p = NULL` stays NULL.
            if self.defaults_declared {
                self.working_catalog.fill_creation_defaults(
                    TableKind::Node,
                    &label,
                    &mut properties,
                    &mut self.creation_clock,
                );
            }
            apply_node_assignments_to_properties(&mut properties, &post_merge_assignments)?;
            let id = NodeId(self.next_node_id);
            self.next_node_id += 1;
            self.ops.push_create(
                WalOp::CreateNode {
                    id,
                    label,
                    properties: properties.clone(),
                },
                given_properties,
            );
            self.pending_nodes.push((id, label_id, properties));
            self.rows.push(BTreeMap::from([
                ("node_id".to_string(), Value::Int(id.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
        Ok(())
    }

    fn stage_merge_connected_nodes(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        request: ConnectedNodesCreate,
    ) -> Result<()> {
        let source_label_id = self
            .working_catalog
            .get_or_create_label(&request.source_label);
        let target_label_id = self
            .working_catalog
            .get_or_create_label(&request.target_label);
        let rel_type_id = self
            .working_catalog
            .get_or_create_rel_type(&request.rel_type);
        let current_source = store.find_node_by_label_and_properties(
            catalog,
            source_label_id,
            &request.source_properties,
        )?;
        let current_target = store.find_node_by_label_and_properties(
            catalog,
            target_label_id,
            &request.target_properties,
        )?;
        let source = current_source.or_else(|| {
            self.pending_nodes.find_by_properties(
                source_label_id,
                &request.source_properties,
                PendingMatch::Exact,
            )
        });
        let target = current_target.or_else(|| {
            self.pending_nodes.find_by_properties(
                target_label_id,
                &request.target_properties,
                PendingMatch::Exact,
            )
        });
        if let (Some(source), Some(target)) = (source, target) {
            let current_relationship = store.find_relationship_by_properties(
                source,
                target,
                rel_type_id,
                &request.rel_properties,
            )?;
            let pending_relationship = self.find_pending_relationship_exact(
                source,
                target,
                rel_type_id,
                &request.rel_properties,
            );
            if let Some(relationship) = current_relationship.or(pending_relationship) {
                self.rows
                    .push(merge_relationship_row(source, relationship, target, false));
                return Ok(());
            }
        }

        let source_created = source.is_none();
        let source = source.unwrap_or(NodeId(self.next_node_id));
        if source.0 == self.next_node_id {
            self.next_node_id += 1;
            self.pending_nodes
                .push((source, source_label_id, request.source_properties.clone()));
        }
        let target_created = target.is_none();
        let target = target.unwrap_or(NodeId(self.next_node_id));
        if target.0 == self.next_node_id {
            self.next_node_id += 1;
            self.pending_nodes
                .push((target, target_label_id, request.target_properties.clone()));
        }
        let relationship = RelId(self.next_rel_id);
        self.next_rel_id += 1;
        if source_created {
            self.ops.push(WalOp::CreateNode {
                id: source,
                label: request.source_label.clone(),
                properties: request.source_properties.clone(),
            });
        }
        if target_created {
            self.ops.push(WalOp::CreateNode {
                id: target,
                label: request.target_label.clone(),
                properties: request.target_properties.clone(),
            });
        }
        self.ops.push(WalOp::CreateRelationship {
            id: relationship,
            source,
            target,
            rel_type: request.rel_type.clone(),
            properties: request.rel_properties.clone(),
        });
        self.pending_relationships.push((
            relationship,
            source,
            target,
            rel_type_id,
            request.rel_properties.clone(),
        ));
        self.rows
            .push(merge_relationship_row(source, relationship, target, true));
        Ok(())
    }

    fn stage_create_connected_nodes(&mut self, request: ConnectedNodesCreate) {
        let source_label_id = self
            .working_catalog
            .get_or_create_label(&request.source_label);
        let target_label_id = self
            .working_catalog
            .get_or_create_label(&request.target_label);
        let rel_type_id = self
            .working_catalog
            .get_or_create_rel_type(&request.rel_type);
        let source_properties = request.source_properties.clone();
        let target_properties = request.target_properties.clone();
        let rel_properties = request.rel_properties.clone();
        let source = NodeId(self.next_node_id);
        let target = NodeId(self.next_node_id + 1);
        let relationship = RelId(self.next_rel_id);
        self.next_node_id += 2;
        self.next_rel_id += 1;
        self.ops.push(WalOp::CreateNode {
            id: source,
            label: request.source_label,
            properties: request.source_properties,
        });
        self.ops.push(WalOp::CreateNode {
            id: target,
            label: request.target_label,
            properties: request.target_properties,
        });
        self.ops.push(WalOp::CreateRelationship {
            id: relationship,
            source,
            target,
            rel_type: request.rel_type,
            properties: request.rel_properties,
        });
        self.pending_relationships.push((
            relationship,
            source,
            target,
            rel_type_id,
            rel_properties,
        ));
        self.pending_nodes
            .push((source, source_label_id, source_properties));
        self.pending_nodes
            .push((target, target_label_id, target_properties));
        self.rows.push(BTreeMap::from([
            ("source_node_id".to_string(), Value::Int(source.0 as i64)),
            ("target_node_id".to_string(), Value::Int(target.0 as i64)),
            ("rel_id".to_string(), Value::Int(relationship.0 as i64)),
        ]));
    }

    fn stage_set_node_properties(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        label: &str,
        filter: Option<&PropertyFilter>,
        assignments: &[NodeSetAssignment],
    ) -> Result<()> {
        let label_id = optional_label_id(&self.working_catalog, label);
        if label.is_empty() || label_id.is_some() {
            store.apply_set_node_properties_mutation(
                catalog,
                &mut self.ops,
                &mut self.rows,
                &mut self.pending_nodes,
                label_id,
                filter,
                assignments,
                self.limits,
            )?;
        }
        Ok(())
    }

    fn stage_set_matched_nodes(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        nodes: Vec<MatchedNodeSet>,
    ) -> Result<()> {
        let mut selected: Vec<std::sync::Arc<Vec<NodeId>>> = Vec::with_capacity(nodes.len());
        for (index, node) in nodes.iter().enumerate() {
            // Resolve identical selectors once against the pre-write
            // snapshot. Share ID storage across ordered SET groups.
            if let Some(previous) = nodes[..index]
                .iter()
                .position(|previous| previous.label == node.label && previous.filter == node.filter)
            {
                selected.push(std::sync::Arc::clone(&selected[previous]));
                continue;
            }
            let label = optional_label_id(&self.working_catalog, &node.label);
            if !node.label.is_empty() && label.is_none() {
                selected.clear();
                break;
            }
            let mut ids = store.matching_node_ids_bounded_indexed(
                Some(catalog),
                label,
                node.filter.as_ref(),
                self.limits.max_affected_rows.get(),
                "max_mutation_affected_rows",
            )?;
            ids.extend(GraphStore::pending_node_ids_matching(
                label,
                node.filter.as_ref(),
                &self.pending_nodes,
            ));
            if ids.is_empty() {
                selected.clear();
                break;
            }
            selected.push(std::sync::Arc::new(ids));
        }
        if selected.len() == nodes.len() {
            for (node, ids) in nodes.iter().zip(selected) {
                if node.assignments.is_empty() {
                    continue;
                }
                let assignments = node
                    .assignments
                    .iter()
                    .map(|(property, value)| NodeSetAssignment {
                        property: property.clone(),
                        value: NodeSetValue::Value(value.clone()),
                    })
                    .collect::<Vec<_>>();
                store.apply_set_node_properties_mutation(
                    catalog,
                    &mut self.ops,
                    &mut self.rows,
                    &mut self.pending_nodes,
                    None,
                    Some(&PropertyFilter::IdIn {
                        values: ids.iter().map(|id| Value::Int(id.0 as i64)).collect(),
                    }),
                    &assignments,
                    self.limits,
                )?;
            }
        }
        Ok(())
    }

    fn stage_set_entity_properties(
        &mut self,
        store: &GraphStore,
        updates: Vec<EntityPropertyUpdate>,
    ) -> Result<()> {
        for update in updates {
            ensure_additional_mutation_limits(
                self.ops.len(),
                self.rows.len(),
                update.assignments.len(),
                1,
                self.limits,
            )?;
            match update.entity {
                MutationEntity::Node(id) => {
                    let assignments = update
                        .assignments
                        .into_iter()
                        .map(|(property, value)| NodeSetAssignment {
                            property,
                            value: NodeSetValue::Value(value),
                        })
                        .collect::<Vec<_>>();
                    if pending_node_index(&self.pending_nodes, id).is_some() {
                        GraphStore::apply_pending_node_assignments(
                            &mut self.ops,
                            &mut self.pending_nodes,
                            id,
                            &assignments,
                        )?;
                    } else {
                        self.ops
                            .extend(store.node_set_property_ops(&[id], &assignments)?);
                    }
                    self.rows.push(BTreeMap::from([(
                        "node_id".to_string(),
                        Value::Int(id.0 as i64),
                    )]));
                }
                MutationEntity::Relationship(id) => {
                    if let Some(pending) = self
                        .pending_relationships
                        .iter_mut()
                        .find(|pending| pending.0 == id)
                    {
                        for (property, value) in update.assignments {
                            pending.4.insert(property.clone(), value.clone());
                            apply_pending_relationship_property(
                                &mut self.ops,
                                id,
                                &property,
                                value,
                            );
                        }
                    } else {
                        if !relationship_exists_for_update(store, id)? {
                            return Err(HawDBError::Storage(format!(
                                "relationship {} disappeared during property update",
                                id.0
                            )));
                        }
                        self.ops
                            .extend(update.assignments.into_iter().map(|(property, value)| {
                                WalOp::SetRelationshipProperty {
                                    id,
                                    property,
                                    value,
                                }
                            }));
                    }
                    self.rows.push(BTreeMap::from([(
                        "rel_id".to_string(),
                        Value::Int(id.0 as i64),
                    )]));
                }
            }
        }
        Ok(())
    }

    fn stage_set_relationship_properties(
        &mut self,
        store: &GraphStore,
        update: RelationshipPropertiesUpdate,
    ) -> Result<()> {
        apply_set_relationship_properties_mutation(
            store,
            &self.working_catalog,
            &mut self.ops,
            &mut self.rows,
            &self.pending_nodes,
            &mut self.pending_relationships,
            update,
            self.limits,
        )
    }

    fn stage_delete_node(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        label: &str,
        filter: Option<&PropertyFilter>,
        detach: bool,
    ) -> Result<()> {
        let label_id = optional_label_id(&self.working_catalog, label);
        if label.is_empty() || label_id.is_some() {
            let committed_ids = store.matching_node_ids_bounded_indexed(
                Some(catalog),
                label_id,
                filter,
                remaining_mutation_affected_rows(self.rows.len(), self.limits)?,
                "max_mutation_affected_rows",
            )?;
            let pending_ids =
                GraphStore::pending_node_ids_matching(label_id, filter, &self.pending_nodes);
            let mut delete_ids = committed_ids.clone();
            delete_ids.extend(pending_ids.iter().copied());
            let incident_pending_relationship_ids =
                pending_relationship_ids_for_nodes(&self.pending_relationships, &delete_ids);
            if !detach && !incident_pending_relationship_ids.is_empty() {
                let id = delete_ids.first().copied().unwrap_or(NodeId(0));
                return Err(HawDBError::Storage(format!(
                    "node {} has relationships; use DETACH DELETE",
                    id.0
                )));
            }
            ensure_additional_mutation_limits(
                self.ops.len(),
                self.rows.len(),
                0,
                delete_ids.len(),
                self.limits,
            )?;
            let delete_ops = store.delete_node_ops_bounded(
                &committed_ids,
                detach,
                remaining_mutation_operations(self.ops.len(), self.limits)?,
            )?;
            if detach {
                for relationship_id in incident_pending_relationship_ids {
                    remove_pending_relationship(
                        &mut self.ops,
                        &mut self.pending_relationships,
                        relationship_id,
                    );
                }
            }
            for id in &pending_ids {
                remove_pending_node(&mut self.ops, &mut self.pending_nodes, *id);
            }
            for id in delete_ids {
                self.rows.push(BTreeMap::from([(
                    "node_id".to_string(),
                    Value::Int(id.0 as i64),
                )]));
            }
            self.ops.extend(delete_ops);
        }
        Ok(())
    }

    fn stage_delete_relationship(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        input: DeleteRelationshipInput,
    ) -> Result<()> {
        let DeleteRelationshipInput {
            source_label,
            filter,
            rel_type,
            target_label,
            target_filter,
            rel_filter,
        } = input;
        let (Some(source_label_id), Some(target_label_id), Some(rel_type_id)) = (
            endpoint_label_id(&self.working_catalog, &source_label),
            endpoint_label_id(&self.working_catalog, &target_label),
            self.working_catalog.rel_type_id(&rel_type),
        ) else {
            return Ok(());
        };
        // `None`: an unconstrained source matches every relationship.
        let source_ids = (source_label_id.is_some() || filter.is_some())
            .then(|| {
                store.matching_node_ids_with_pending_bounded_indexed(
                    Some(catalog),
                    source_label_id,
                    filter.as_ref(),
                    &self.pending_nodes,
                    remaining_mutation_affected_rows(self.rows.len(), self.limits)?,
                    "max_mutation_affected_rows",
                )
            })
            .transpose()?
            .map(|ids| ids.into_iter().collect::<BTreeSet<_>>());
        let source_matches =
            |source: &NodeId| source_ids.as_ref().is_none_or(|ids| ids.contains(source));
        let target_ids = target_filter
            .as_ref()
            .map(|filter| {
                store
                    .matching_node_ids_with_pending_bounded_indexed(
                        Some(catalog),
                        target_label_id,
                        Some(filter),
                        &self.pending_nodes,
                        remaining_mutation_affected_rows(self.rows.len(), self.limits)?,
                        "max_mutation_affected_rows",
                    )
                    .map(|ids| ids.into_iter().collect::<BTreeSet<_>>())
            })
            .transpose()?;
        if target_ids.as_ref().is_some_and(BTreeSet::is_empty) {
            return Ok(());
        }
        for relationship in store.relationship_records_owned() {
            let relationship = relationship?;
            if relationship.rel_type != rel_type_id || !source_matches(&relationship.source) {
                continue;
            }
            if rel_filter
                .as_ref()
                .map(|filter| {
                    !property_filter_matches(filter, relationship.id.0, &relationship.properties)
                })
                .unwrap_or(false)
            {
                continue;
            }
            let target_matches = store
                .node_owned(relationship.target)?
                .map(|target| {
                    target_label_id.is_none_or(|label| target.labels.contains(&label))
                        && target_ids
                            .as_ref()
                            .map(|ids| ids.contains(&relationship.target))
                            .unwrap_or(true)
                })
                .unwrap_or(false);
            if target_matches {
                ensure_additional_mutation_limits(
                    self.ops.len(),
                    self.rows.len(),
                    1,
                    1,
                    self.limits,
                )?;
                self.ops.push(WalOp::DeleteRelationship {
                    id: relationship.id,
                });
                self.rows.push(BTreeMap::from([(
                    "rel_id".to_string(),
                    Value::Int(relationship.id.0 as i64),
                )]));
            }
        }
        let mut pending_delete_ids = Vec::new();
        for (relationship_id, source, target, pending_rel_type_id, properties) in
            &self.pending_relationships
        {
            if *pending_rel_type_id != rel_type_id
                || !source_matches(source)
                || rel_filter.as_ref().is_some_and(|filter| {
                    !property_filter_matches(filter, relationship_id.0, properties)
                })
                || !node_matches_label_and_filter(
                    store,
                    &self.pending_nodes,
                    *target,
                    target_label_id,
                    target_filter.as_ref(),
                )?
            {
                continue;
            }
            pending_delete_ids.push(*relationship_id);
        }
        for relationship_id in pending_delete_ids {
            ensure_additional_mutation_limits(self.ops.len(), self.rows.len(), 0, 1, self.limits)?;
            remove_pending_relationship(
                &mut self.ops,
                &mut self.pending_relationships,
                relationship_id,
            );
            self.rows.push(BTreeMap::from([(
                "rel_id".to_string(),
                Value::Int(relationship_id.0 as i64),
            )]));
        }
        Ok(())
    }

    fn stage_delete_relationship_target_nodes(
        &mut self,
        store: &GraphStore,
        request: RelationshipTargetNodeDelete,
    ) -> Result<()> {
        let ids = store.relationship_target_node_ids_with_pending_bounded(
            &self.working_catalog,
            &request,
            &self.pending_nodes,
            &self.pending_relationships,
            remaining_mutation_affected_rows(self.rows.len(), self.limits)?,
        )?;
        let mut committed_ids = Vec::new();
        for id in &ids {
            if store.contains_node(*id)? {
                committed_ids.push(*id);
            }
        }
        let pending_ids = ids
            .iter()
            .copied()
            .filter(|id| pending_node_index(&self.pending_nodes, *id).is_some())
            .collect::<Vec<_>>();
        let incident_pending_relationship_ids =
            pending_relationship_ids_for_nodes(&self.pending_relationships, &ids);
        if !request.detach && !incident_pending_relationship_ids.is_empty() {
            let id = ids.first().copied().unwrap_or(NodeId(0));
            return Err(HawDBError::Storage(format!(
                "node {} has relationships; use DETACH DELETE",
                id.0
            )));
        }
        ensure_additional_mutation_limits(
            self.ops.len(),
            self.rows.len(),
            0,
            ids.len(),
            self.limits,
        )?;
        let delete_ops = store.delete_node_ops_bounded(
            &committed_ids,
            request.detach,
            remaining_mutation_operations(self.ops.len(), self.limits)?,
        )?;
        if request.detach {
            for relationship_id in incident_pending_relationship_ids {
                remove_pending_relationship(
                    &mut self.ops,
                    &mut self.pending_relationships,
                    relationship_id,
                );
            }
        }
        for id in &pending_ids {
            remove_pending_node(&mut self.ops, &mut self.pending_nodes, *id);
        }
        self.ops.extend(delete_ops);
        self.rows.extend(
            ids.into_iter()
                .map(|id| BTreeMap::from([("node_id".to_string(), Value::Int(id.0 as i64))])),
        );
        Ok(())
    }

    fn stage_create_relationships_between_matches(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        request: MatchedRelationshipCreate,
    ) -> Result<()> {
        let source_label_id = optional_label_id(&self.working_catalog, &request.source_label);
        let target_label_id = optional_label_id(&self.working_catalog, &request.target_label);
        if (!request.source_label.is_empty() && source_label_id.is_none())
            || (!request.target_label.is_empty() && target_label_id.is_none())
        {
            return Ok(());
        }
        let rel_type_id = self
            .working_catalog
            .get_or_create_rel_type(&request.rel_type);
        let remaining_rows = remaining_mutation_affected_rows(self.rows.len(), self.limits)?;
        let sources = store.matching_node_ids_with_pending_bounded_indexed(
            Some(catalog),
            source_label_id,
            request.source_filter.as_ref(),
            &self.pending_nodes,
            remaining_rows,
            "max_mutation_affected_rows",
        )?;
        let targets = store.matching_node_ids_with_pending_bounded_indexed(
            Some(catalog),
            target_label_id,
            request.target_filter.as_ref(),
            &self.pending_nodes,
            remaining_rows,
            "max_mutation_affected_rows",
        )?;
        let pair_count = sources.len().checked_mul(targets.len()).ok_or_else(|| {
            HawDBError::Execution("mutation Cartesian product overflow".to_string())
        })?;
        ensure_additional_mutation_limits(
            self.ops.len(),
            self.rows.len(),
            pair_count,
            pair_count,
            self.limits,
        )?;
        for source in sources {
            for target in &targets {
                let relationship = RelId(self.next_rel_id);
                self.next_rel_id += 1;
                self.ops.push(WalOp::CreateRelationship {
                    id: relationship,
                    source,
                    target: *target,
                    rel_type: request.rel_type.clone(),
                    properties: request.rel_properties.clone(),
                });
                self.pending_relationships.push((
                    relationship,
                    source,
                    *target,
                    rel_type_id,
                    request.rel_properties.clone(),
                ));
                self.rows.push(BTreeMap::from([
                    ("source_node_id".to_string(), Value::Int(source.0 as i64)),
                    ("target_node_id".to_string(), Value::Int(target.0 as i64)),
                    ("rel_id".to_string(), Value::Int(relationship.0 as i64)),
                ]));
            }
        }
        Ok(())
    }

    fn stage_merge_relationships_between_matches(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        request: MatchedRelationshipMerge,
    ) -> Result<()> {
        let source_label_id = optional_label_id(&self.working_catalog, &request.source_label);
        let target_label_id = optional_label_id(&self.working_catalog, &request.target_label);
        if (!request.source_label.is_empty() && source_label_id.is_none())
            || (!request.target_label.is_empty() && target_label_id.is_none())
        {
            return Ok(());
        }
        let rel_type_id = self
            .working_catalog
            .get_or_create_rel_type(&request.rel_type);
        let remaining_rows = remaining_mutation_affected_rows(self.rows.len(), self.limits)?;
        let sources = store.matching_node_ids_with_pending_bounded_indexed(
            Some(catalog),
            source_label_id,
            request.source_filter.as_ref(),
            &self.pending_nodes,
            remaining_rows,
            "max_mutation_affected_rows",
        )?;
        let targets = store.matching_node_ids_with_pending_bounded_indexed(
            Some(catalog),
            target_label_id,
            request.target_filter.as_ref(),
            &self.pending_nodes,
            remaining_rows,
            "max_mutation_affected_rows",
        )?;
        let pair_count = sources.len().checked_mul(targets.len()).ok_or_else(|| {
            HawDBError::Execution("mutation Cartesian product overflow".to_string())
        })?;
        ensure_additional_mutation_limits(
            self.ops.len(),
            self.rows.len(),
            pair_count,
            pair_count,
            self.limits,
        )?;
        for source in sources {
            for target in &targets {
                let current = store.find_relationships_by_property_subset(
                    source,
                    *target,
                    rel_type_id,
                    &request.rel_match_properties,
                    &self.committed_relationship_properties,
                )?;
                let pending = if self.index_pending_merges {
                    self.pending_merge_index
                        .get(&(source, *target, rel_type_id))
                        .map(|indices| {
                            indices
                                .iter()
                                .filter_map(|index| {
                                    let (id, _, _, _, properties) =
                                        &self.pending_relationships[*index];
                                    properties_contain_all(
                                        properties,
                                        &request.rel_match_properties,
                                    )
                                    .then_some(*id)
                                })
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default()
                } else {
                    self.find_pending_relationships_subset(
                        source,
                        *target,
                        rel_type_id,
                        &request.rel_match_properties,
                    )
                };
                if !current.is_empty() || !pending.is_empty() {
                    let matched = current
                        .into_iter()
                        .map(|id| (id, true))
                        .chain(pending.into_iter().map(|id| (id, false)));
                    for (relationship, committed) in matched {
                        ensure_additional_mutation_limits(
                            self.ops.len(),
                            self.rows.len(),
                            request.on_match_assignments.len(),
                            1,
                            self.limits,
                        )?;
                        if !request.on_match_assignments.is_empty() {
                            self.apply_relationship_on_match_assignments(
                                store,
                                relationship,
                                committed,
                                &request.on_match_assignments,
                            )?;
                        }
                        self.rows.push(BTreeMap::from([
                            ("source_node_id".to_string(), Value::Int(source.0 as i64)),
                            ("target_node_id".to_string(), Value::Int(target.0 as i64)),
                            ("rel_id".to_string(), Value::Int(relationship.0 as i64)),
                            ("created".to_string(), Value::Bool(false)),
                        ]));
                    }
                    continue;
                }
                let relationship = RelId(self.next_rel_id);
                self.next_rel_id += 1;
                let mut properties = request.rel_match_properties.clone();
                for (property, value) in &request.on_create_properties {
                    properties.insert(property.clone(), value.clone());
                }
                if self.defaults_declared {
                    self.working_catalog.fill_creation_defaults(
                        TableKind::Relationship,
                        &request.rel_type,
                        &mut properties,
                        &mut self.creation_clock,
                    );
                }
                self.ops.push_create(
                    WalOp::CreateRelationship {
                        id: relationship,
                        source,
                        target: *target,
                        rel_type: request.rel_type.clone(),
                        properties: properties.clone(),
                    },
                    request.rel_match_properties.len() + request.on_create_properties.len(),
                );
                self.pending_relationships.push((
                    relationship,
                    source,
                    *target,
                    rel_type_id,
                    properties,
                ));
                if self.index_pending_merges {
                    self.pending_merge_index
                        .entry((source, *target, rel_type_id))
                        .or_default()
                        .push(self.pending_relationships.len() - 1);
                }
                self.rows.push(BTreeMap::from([
                    ("source_node_id".to_string(), Value::Int(source.0 as i64)),
                    ("target_node_id".to_string(), Value::Int(target.0 as i64)),
                    ("rel_id".to_string(), Value::Int(relationship.0 as i64)),
                    ("created".to_string(), Value::Bool(true)),
                ]));
            }
        }
        Ok(())
    }

    fn stage_merge_relationships_to_matched_target(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        request: MatchedRelationshipRetargetMerge,
    ) -> Result<()> {
        let source_label_id = optional_label_id(&self.working_catalog, &request.source_label);
        if !request.source_label.is_empty() && source_label_id.is_none() {
            return Ok(());
        }
        let Some(old_target_label_id) =
            endpoint_label_id(&self.working_catalog, &request.old_target_label)
        else {
            return Ok(());
        };
        let Some(new_target_label_id) =
            endpoint_label_id(&self.working_catalog, &request.new_target_label)
        else {
            return Ok(());
        };
        let Some(old_rel_type_id) = self.working_catalog.rel_type_id(&request.old_rel_type) else {
            return Ok(());
        };
        let new_rel_type_id = self
            .working_catalog
            .get_or_create_rel_type(&request.new_rel_type);
        let remaining_rows = remaining_mutation_affected_rows(self.rows.len(), self.limits)?;
        let source_ids = relationships_with_pending_matching_bounded(
            store,
            &self.pending_nodes,
            &self.pending_relationships,
            RelationshipMatchRequest {
                rel_type_id: old_rel_type_id,
                source_label_id,
                source_filter: request.source_filter.as_ref(),
                target_label_id: old_target_label_id,
                target_filter: request.old_target_filter.as_ref(),
                rel_properties: &request.old_rel_filter,
            },
            remaining_rows,
        )?
        .into_iter()
        .map(|relationship| relationship.source)
        .collect::<BTreeSet<_>>();
        let target_ids = store.matching_node_ids_with_pending_bounded_indexed(
            Some(catalog),
            new_target_label_id,
            request.new_target_filter.as_ref(),
            &self.pending_nodes,
            remaining_rows,
            "max_mutation_affected_rows",
        )?;
        self.stage_merge_relationship_pairs(
            store,
            source_ids,
            target_ids.iter().copied(),
            MergeRelationshipPairSpec {
                rel_type: &request.new_rel_type,
                rel_type_id: new_rel_type_id,
                match_properties: &request.new_rel_match_properties,
                on_create_properties: &request.on_create_properties,
            },
        )
    }

    fn stage_merge_relationships_from_matched_target(
        &mut self,
        store: &GraphStore,
        catalog: &Catalog,
        request: MatchedRelationshipSourceRetargetMerge,
    ) -> Result<()> {
        let old_source_label_id =
            optional_label_id(&self.working_catalog, &request.old_source_label);
        if !request.old_source_label.is_empty() && old_source_label_id.is_none() {
            return Ok(());
        }
        let Some(old_target_label_id) =
            endpoint_label_id(&self.working_catalog, &request.old_target_label)
        else {
            return Ok(());
        };
        let new_source_label_id =
            optional_label_id(&self.working_catalog, &request.new_source_label);
        if !request.new_source_label.is_empty() && new_source_label_id.is_none() {
            return Ok(());
        }
        let Some(old_rel_type_id) = self.working_catalog.rel_type_id(&request.old_rel_type) else {
            return Ok(());
        };
        let new_rel_type_id = self
            .working_catalog
            .get_or_create_rel_type(&request.new_rel_type);
        let remaining_rows = remaining_mutation_affected_rows(self.rows.len(), self.limits)?;
        let target_ids = relationships_with_pending_matching_bounded(
            store,
            &self.pending_nodes,
            &self.pending_relationships,
            RelationshipMatchRequest {
                rel_type_id: old_rel_type_id,
                source_label_id: old_source_label_id,
                source_filter: request.old_source_filter.as_ref(),
                target_label_id: old_target_label_id,
                target_filter: request.old_target_filter.as_ref(),
                rel_properties: &request.old_rel_filter,
            },
            remaining_rows,
        )?
        .into_iter()
        .map(|relationship| relationship.target)
        .collect::<BTreeSet<_>>();
        let source_ids = store.matching_node_ids_with_pending_bounded_indexed(
            Some(catalog),
            new_source_label_id,
            request.new_source_filter.as_ref(),
            &self.pending_nodes,
            remaining_rows,
            "max_mutation_affected_rows",
        )?;
        self.stage_merge_relationship_pairs(
            store,
            source_ids,
            target_ids.iter().copied(),
            MergeRelationshipPairSpec {
                rel_type: &request.new_rel_type,
                rel_type_id: new_rel_type_id,
                match_properties: &request.new_rel_match_properties,
                on_create_properties: &request.on_create_properties,
            },
        )
    }

    fn stage_merge_relationship_pairs<S, T>(
        &mut self,
        store: &GraphStore,
        sources: S,
        targets: T,
        spec: MergeRelationshipPairSpec<'_>,
    ) -> Result<()>
    where
        S: IntoIterator<Item = NodeId>,
        S::IntoIter: ExactSizeIterator,
        T: IntoIterator<Item = NodeId>,
        T::IntoIter: ExactSizeIterator + Clone,
    {
        let sources = sources.into_iter();
        let targets = targets.into_iter();
        let pair_count = sources.len().checked_mul(targets.len()).ok_or_else(|| {
            HawDBError::Execution("mutation Cartesian product overflow".to_string())
        })?;
        ensure_additional_mutation_limits(
            self.ops.len(),
            self.rows.len(),
            pair_count,
            pair_count,
            self.limits,
        )?;
        for source in sources {
            for target in targets.clone() {
                let current = store.find_relationship_by_property_subset(
                    source,
                    target,
                    spec.rel_type_id,
                    spec.match_properties,
                )?;
                let pending = self.find_pending_relationship_subset(
                    source,
                    target,
                    spec.rel_type_id,
                    spec.match_properties,
                );
                if let Some(relationship) = current.or(pending) {
                    self.rows.push(BTreeMap::from([
                        ("source_node_id".to_string(), Value::Int(source.0 as i64)),
                        ("target_node_id".to_string(), Value::Int(target.0 as i64)),
                        ("rel_id".to_string(), Value::Int(relationship.0 as i64)),
                        ("created".to_string(), Value::Bool(false)),
                    ]));
                    continue;
                }
                let relationship = RelId(self.next_rel_id);
                self.next_rel_id += 1;
                let mut properties = spec.match_properties.clone();
                properties.extend(spec.on_create_properties.clone());
                self.ops.push_create(
                    WalOp::CreateRelationship {
                        id: relationship,
                        source,
                        target,
                        rel_type: spec.rel_type.to_string(),
                        properties: properties.clone(),
                    },
                    spec.match_properties.len() + spec.on_create_properties.len(),
                );
                self.pending_relationships.push((
                    relationship,
                    source,
                    target,
                    spec.rel_type_id,
                    properties,
                ));
                self.rows.push(BTreeMap::from([
                    ("source_node_id".to_string(), Value::Int(source.0 as i64)),
                    ("target_node_id".to_string(), Value::Int(target.0 as i64)),
                    ("rel_id".to_string(), Value::Int(relationship.0 as i64)),
                    ("created".to_string(), Value::Bool(true)),
                ]));
            }
        }
        Ok(())
    }

    fn stage_merge_relationships_from_matched_relationships(
        &mut self,
        store: &GraphStore,
        request: MatchedRelationshipCopyMerge,
    ) -> Result<()> {
        let source_label_id = optional_label_id(&self.working_catalog, &request.source_label);
        let target_label_id = optional_label_id(&self.working_catalog, &request.target_label);
        if (!request.source_label.is_empty() && source_label_id.is_none())
            || (!request.target_label.is_empty() && target_label_id.is_none())
        {
            return Ok(());
        }
        let Some(old_rel_type_id) = self.working_catalog.rel_type_id(&request.old_rel_type) else {
            return Ok(());
        };
        let new_rel_type_id = self
            .working_catalog
            .get_or_create_rel_type(&request.new_rel_type);
        let old_relationships = relationships_with_pending_matching_bounded(
            store,
            &self.pending_nodes,
            &self.pending_relationships,
            RelationshipMatchRequest {
                rel_type_id: old_rel_type_id,
                source_label_id,
                source_filter: request.source_filter.as_ref(),
                target_label_id,
                target_filter: request.target_filter.as_ref(),
                rel_properties: &request.old_rel_filter,
            },
            remaining_mutation_affected_rows(self.rows.len(), self.limits)?,
        )?;
        ensure_additional_mutation_limits(
            self.ops.len(),
            self.rows.len(),
            old_relationships.len(),
            old_relationships.len(),
            self.limits,
        )?;
        for old_relationship in old_relationships {
            let current = store.find_relationship_by_property_subset(
                old_relationship.source,
                old_relationship.target,
                new_rel_type_id,
                &request.new_rel_match_properties,
            )?;
            let pending = self.find_pending_relationship_subset(
                old_relationship.source,
                old_relationship.target,
                new_rel_type_id,
                &request.new_rel_match_properties,
            );
            if let Some(relationship) = current.or(pending) {
                self.rows.push(BTreeMap::from([
                    (
                        "source_node_id".to_string(),
                        Value::Int(old_relationship.source.0 as i64),
                    ),
                    (
                        "target_node_id".to_string(),
                        Value::Int(old_relationship.target.0 as i64),
                    ),
                    ("rel_id".to_string(), Value::Int(relationship.0 as i64)),
                    ("created".to_string(), Value::Bool(false)),
                ]));
                continue;
            }
            let relationship = RelId(self.next_rel_id);
            self.next_rel_id += 1;
            let mut properties = request.new_rel_match_properties.clone();
            for (property, value) in &request.on_create_properties {
                let value = match value {
                    RelationshipOnCreatePropertyValue::Value(value) => value.clone(),
                    RelationshipOnCreatePropertyValue::MatchedRelationshipProperty { property } => {
                        old_relationship
                            .properties
                            .get(property)
                            .cloned()
                            .unwrap_or(Value::Null)
                    }
                };
                properties.insert(property.clone(), value);
            }
            self.ops.push_create(
                WalOp::CreateRelationship {
                    id: relationship,
                    source: old_relationship.source,
                    target: old_relationship.target,
                    rel_type: request.new_rel_type.clone(),
                    properties: properties.clone(),
                },
                request.new_rel_match_properties.len() + request.on_create_properties.len(),
            );
            self.pending_relationships.push((
                relationship,
                old_relationship.source,
                old_relationship.target,
                new_rel_type_id,
                properties,
            ));
            self.rows.push(BTreeMap::from([
                (
                    "source_node_id".to_string(),
                    Value::Int(old_relationship.source.0 as i64),
                ),
                (
                    "target_node_id".to_string(),
                    Value::Int(old_relationship.target.0 as i64),
                ),
                ("rel_id".to_string(), Value::Int(relationship.0 as i64)),
                ("created".to_string(), Value::Bool(true)),
            ]));
        }
        Ok(())
    }

    fn find_pending_relationship_exact(
        &self,
        source: NodeId,
        target: NodeId,
        rel_type_id: RelTypeId,
        match_properties: &BTreeMap<String, Value>,
    ) -> Option<RelId> {
        self.pending_relationships
            .iter()
            .find(
                |(_, pending_source, pending_target, pending_type, properties)| {
                    *pending_source == source
                        && *pending_target == target
                        && *pending_type == rel_type_id
                        && properties == match_properties
                },
            )
            .map(|(id, _, _, _, _)| *id)
    }

    fn find_pending_relationship_subset(
        &self,
        source: NodeId,
        target: NodeId,
        rel_type_id: RelTypeId,
        match_properties: &BTreeMap<String, Value>,
    ) -> Option<RelId> {
        self.pending_relationships
            .iter()
            .find(
                |(_, pending_source, pending_target, pending_type, properties)| {
                    *pending_source == source
                        && *pending_target == target
                        && *pending_type == rel_type_id
                        && properties_contain_all(properties, match_properties)
                },
            )
            .map(|(id, _, _, _, _)| *id)
    }

    fn find_pending_relationships_subset(
        &self,
        source: NodeId,
        target: NodeId,
        rel_type_id: RelTypeId,
        match_properties: &BTreeMap<String, Value>,
    ) -> Vec<RelId> {
        self.pending_relationships
            .iter()
            .filter_map(
                |(id, pending_source, pending_target, pending_type, properties)| {
                    (*pending_source == source
                        && *pending_target == target
                        && *pending_type == rel_type_id
                        && properties_contain_all(properties, match_properties))
                    .then_some(*id)
                },
            )
            .collect()
    }

    /// Applies relationship `ON MATCH SET` items, in order, to a relationship a
    /// MERGE found: committed relationships receive property operations,
    /// relationships created earlier in this batch are updated in place.
    fn apply_relationship_on_match_assignments(
        &mut self,
        store: &GraphStore,
        relationship: RelId,
        committed: bool,
        assignments: &[NodeSetAssignment],
    ) -> Result<()> {
        ensure_additional_mutation_limits(self.ops.len(), 0, assignments.len(), 0, self.limits)?;
        if committed {
            let properties = match self.committed_relationship_properties.entry(relationship) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let properties = store
                        .relationship_owned(relationship)?
                        .ok_or_else(|| {
                            HawDBError::Storage(format!(
                                "merged relationship {} is missing",
                                relationship.0
                            ))
                        })?
                        .properties;
                    entry.insert(properties)
                }
            };
            for assignment in assignments {
                let value = evaluate_node_set_value(properties, assignment)?;
                properties.insert(assignment.property.clone(), value.clone());
                self.ops.push(WalOp::SetRelationshipProperty {
                    id: relationship,
                    property: assignment.property.clone(),
                    value,
                });
            }
            return Ok(());
        }
        let (_, _, _, _, properties) = self
            .pending_relationships
            .iter_mut()
            .find(|(id, ..)| *id == relationship)
            .ok_or_else(|| {
                HawDBError::Storage(format!(
                    "pending merged relationship {} is missing",
                    relationship.0
                ))
            })?;
        for assignment in assignments {
            let value = evaluate_node_set_value(properties, assignment)?;
            properties.insert(assignment.property.clone(), value.clone());
            apply_pending_relationship_property(
                &mut self.ops,
                relationship,
                &assignment.property,
                value,
            );
        }
        Ok(())
    }
}

fn transaction_conflict_error(read_epoch: u64, conflict: VersionConflict) -> HawDBError {
    HawDBError::TransactionConflict {
        read_epoch,
        committed_epoch: conflict.committed_epoch,
        key: version_key_kind(&conflict.key).to_string(),
    }
}

fn version_key_kind(key: &VersionKey) -> &'static str {
    match key {
        VersionKey::Database => "database",
        VersionKey::Schema => "schema",
        VersionKey::ReadBarrier => "read_barrier",
        VersionKey::ReadNodeDomain(_) => "read_node_domain",
        VersionKey::ReadRelationshipDomain(_) => "read_relationship_domain",
        VersionKey::ReadRelationalTableDomain(_) => "read_relational_table_domain",
        VersionKey::ReadNodeProperty { .. } => "read_node_property",
        VersionKey::ReadRelationalPointColumn { .. } => "read_relational_point_column",
        VersionKey::ReadRelationalPrimaryPrefix { .. } => "read_relational_primary_prefix",
        VersionKey::ReadRelationalIndexPrefix { .. } => "read_relational_index_prefix",
        VersionKey::GraphNode(_) => "graph_node",
        VersionKey::GraphRelationship(_) => "graph_relationship",
        VersionKey::GraphAdjacency { .. } => "graph_adjacency",
        VersionKey::RelationalRow { .. } => "relational_row",
        VersionKey::RelationalIndex { .. } => "relational_index",
        VersionKey::ForeignKey { .. } => "foreign_key",
        VersionKey::AppendTable(_) => "append_table",
    }
}

fn collect_version_writes(
    writes: &mut VersionWriteSet,
    ops: &[WalOp],
    created_relationships: &mut BTreeMap<RelId, (NodeId, NodeId)>,
    relationships: &crate::cow::CowRelMap,
) -> Result<()> {
    for op in ops {
        match op {
            WalOp::CreateNode { id, .. } | WalOp::SetNodeProperty { id, .. } => {
                record_live_version(writes, VersionKey::GraphNode(*id))?;
            }
            WalOp::DeleteNode { id } => {
                record_tombstone_version(writes, VersionKey::GraphNode(*id))?;
            }
            WalOp::CreateRelationship {
                id, source, target, ..
            } => {
                created_relationships.insert(*id, (*source, *target));
                record_live_version(writes, VersionKey::GraphRelationship(*id))?;
                record_live_version(
                    writes,
                    VersionKey::GraphAdjacency {
                        node_id: *source,
                        direction: AdjacencyDirection::Outgoing,
                    },
                )?;
                record_live_version(
                    writes,
                    VersionKey::GraphAdjacency {
                        node_id: *target,
                        direction: AdjacencyDirection::Incoming,
                    },
                )?;
            }
            WalOp::SetRelationshipProperty { id, .. } => {
                record_live_version(writes, VersionKey::GraphRelationship(*id))?;
            }
            WalOp::DeleteRelationship { id } => {
                record_tombstone_version(writes, VersionKey::GraphRelationship(*id))?;
                let endpoints = created_relationships.remove(id).or_else(|| {
                    relationships
                        .get(id)
                        .map(|relationship| (relationship.source, relationship.target))
                });
                if let Some((source, target)) = endpoints {
                    record_live_version(
                        writes,
                        VersionKey::GraphAdjacency {
                            node_id: source,
                            direction: AdjacencyDirection::Outgoing,
                        },
                    )?;
                    record_live_version(
                        writes,
                        VersionKey::GraphAdjacency {
                            node_id: target,
                            direction: AdjacencyDirection::Incoming,
                        },
                    )?;
                } else {
                    // A cold out-of-core relationship has not been hydrated at
                    // validation time, so its endpoint footprint is unknown.
                    // The coarse stamp preserves correctness until the exact
                    // durable identity map is available.
                    record_live_version(writes, VersionKey::Database)?;
                }
            }
            WalOp::CreateNodeLabel { .. }
            | WalOp::CreateRelationshipType { .. }
            | WalOp::CreateNodeTable { .. }
            | WalOp::CreateRelationshipTable { .. }
            | WalOp::CreateProperty { .. }
            | WalOp::AlterTableState { .. }
            | WalOp::AlterPropertyState { .. }
            | WalOp::AdvancePropertyBackfillCursor { .. }
            | WalOp::SetPropertyDefault { .. }
            | WalOp::GcTableDescriptor { .. }
            | WalOp::GcPropertyDescriptor { .. }
            | WalOp::CreateIndex { .. }
            | WalOp::CreateCompositeIndex { .. }
            | WalOp::CreateRangeIndex { .. }
            | WalOp::CreateFullTextIndex { .. }
            | WalOp::CreateUniqueConstraint { .. }
            | WalOp::CreateNodePropertyExistsConstraint { .. }
            | WalOp::CreateRelationshipUniqueConstraint { .. }
            | WalOp::CreateRelationshipPropertyExistsConstraint { .. } => {
                record_live_version(writes, VersionKey::Schema)?;
            }
            WalOp::ProjectGraph { .. }
            | WalOp::MarkInitialImportSource { .. }
            | WalOp::Relational { .. }
            | WalOp::RelationalSnapshot { .. }
            | WalOp::Append { .. } => {
                record_live_version(writes, VersionKey::Database)?;
            }
            WalOp::Batch(ops) => {
                collect_version_writes(writes, ops, created_relationships, relationships)?;
            }
        }
    }
    Ok(())
}

// Intent keys must come from explicit writes, not a net-change capture: a
// replace followed by restoration, or deletion of an absent key, still has an
// MVCC write intent. Pure inserts may claim unique values without mutating
// another row. Complete primary-key predicates bound row-local replay; other
// predicates and destructive constrained writes stay broad.
enum StageVersionOutcome {
    Staged(VersionIndex),
    Refused(HawDBError, VersionWriteSet),
}

const SMALL_PK_POSITIONS: usize = 4;

enum SmallPkPositions {
    Inline {
        positions: [usize; SMALL_PK_POSITIONS],
        len: usize,
    },
    Heap(Vec<usize>),
}

impl SmallPkPositions {
    fn from_schema(schema: &hawdb_storage::relational::RelationalTableSchema) -> Option<Self> {
        if schema.primary_key.len() <= SMALL_PK_POSITIONS {
            let mut positions = [0usize; SMALL_PK_POSITIONS];
            for (slot, column) in positions.iter_mut().zip(&schema.primary_key) {
                *slot = schema.column_position(column)?;
            }
            Some(Self::Inline {
                positions,
                len: schema.primary_key.len(),
            })
        } else {
            schema
                .primary_key
                .iter()
                .map(|column| schema.column_position(column))
                .collect::<Option<Vec<_>>>()
                .map(Self::Heap)
        }
    }

    #[cfg(test)]
    fn from_slice(slice: &[usize]) -> Self {
        if slice.len() <= SMALL_PK_POSITIONS {
            let mut positions = [0usize; SMALL_PK_POSITIONS];
            positions[..slice.len()].copy_from_slice(slice);
            Self::Inline {
                positions,
                len: slice.len(),
            }
        } else {
            Self::Heap(slice.to_vec())
        }
    }

    fn as_slice(&self) -> &[usize] {
        match self {
            Self::Inline { positions, len } => &positions[..*len],
            Self::Heap(vec) => vec.as_slice(),
        }
    }

    fn len(&self) -> usize {
        self.as_slice().len()
    }

    fn iter(&self) -> std::slice::Iter<'_, usize> {
        self.as_slice().iter()
    }
}

struct RelationalVersionTable<'a> {
    columns: usize,
    primary_positions: SmallPkPositions,
    unique_indexes: Vec<(
        std::borrow::Cow<'a, str>,
        Vec<usize>,
        Option<&'a hawdb_storage::relational::RelationalPredicate>,
    )>,
    cross_row_constraints: bool,
    preserves_constraint_keys: bool,
}

fn relational_numeric_expression_references_column(
    expression: &hawdb_storage::relational::RelationalNumericExpression,
    column: &str,
) -> bool {
    use hawdb_storage::relational::RelationalNumericExpression;
    match expression {
        RelationalNumericExpression::Value(_) => false,
        RelationalNumericExpression::Column(name) => name == column,
        RelationalNumericExpression::Binary { left, right, .. } => {
            relational_numeric_expression_references_column(left, column)
                || relational_numeric_expression_references_column(right, column)
        }
        RelationalNumericExpression::Negate(inner)
        | RelationalNumericExpression::Cast {
            expression: inner, ..
        } => relational_numeric_expression_references_column(inner, column),
    }
}

fn relational_predicate_references_column(
    predicate: &hawdb_storage::relational::RelationalPredicate,
    column: &str,
) -> bool {
    use hawdb_storage::relational::RelationalPredicate;
    match predicate {
        RelationalPredicate::NumericCompare { left, right, .. } => {
            relational_numeric_expression_references_column(left, column)
                || relational_numeric_expression_references_column(right, column)
        }
        RelationalPredicate::NumericIsNull { expression, .. } => {
            relational_numeric_expression_references_column(expression, column)
        }
        RelationalPredicate::RowCompare { fields, .. } => fields.iter().any(|field| {
            relational_predicate_references_column(&field.equality, column)
                || field.ordering.as_ref().is_some_and(|ordering| {
                    relational_predicate_references_column(ordering, column)
                })
        }),
        RelationalPredicate::And(left, right) | RelationalPredicate::Or(left, right) => {
            relational_predicate_references_column(left, column)
                || relational_predicate_references_column(right, column)
        }
        RelationalPredicate::Not(inner) => relational_predicate_references_column(inner, column),
        RelationalPredicate::Compare { column: name, .. }
        | RelationalPredicate::IsNull { column: name, .. } => name == column,
    }
}

// An equality under only AND ancestors is necessary for a row to match.
// Never extract through OR/NOT: that would turn a possible key into a bound.
// Use schema primary-key order and the stager's exact scalar types.
fn collect_relational_predicate_primary_key_values<'a>(
    schema: &hawdb_storage::relational::RelationalTableSchema,
    predicate: &'a hawdb_storage::relational::RelationalPredicate,
    out: &mut [Option<&'a hawdb_storage::relational::RelationalValue>],
) -> bool {
    use hawdb_storage::relational::{RelationalComparisonOp, RelationalPredicate};

    if schema.primary_key.is_empty() {
        return false;
    }
    const INLINE_PENDING: usize = 8;
    let mut inline_pending = [predicate; INLINE_PENDING];
    let mut inline_len = 1usize;
    let mut spill_pending: Option<Vec<&RelationalPredicate>> = None;
    let pop = |inline_pending: &[&'a RelationalPredicate; INLINE_PENDING],
               inline_len: &mut usize,
               spill_pending: &mut Option<Vec<&'a RelationalPredicate>>| {
        if let Some(spill) = spill_pending.as_mut() {
            spill.pop()
        } else if *inline_len > 0 {
            *inline_len -= 1;
            Some(inline_pending[*inline_len])
        } else {
            None
        }
    };
    let push = |inline_pending: &mut [&'a RelationalPredicate; INLINE_PENDING],
                inline_len: &mut usize,
                spill_pending: &mut Option<Vec<&'a RelationalPredicate>>,
                node: &'a RelationalPredicate| {
        if let Some(spill) = spill_pending.as_mut() {
            spill.push(node);
        } else if *inline_len < INLINE_PENDING {
            inline_pending[*inline_len] = node;
            *inline_len += 1;
        } else {
            let mut spill = Vec::with_capacity(INLINE_PENDING * 2);
            spill.extend_from_slice(&inline_pending[..*inline_len]);
            spill.push(node);
            *inline_len = 0;
            *spill_pending = Some(spill);
        }
    };
    while let Some(part) = pop(&inline_pending, &mut inline_len, &mut spill_pending) {
        match part {
            RelationalPredicate::And(left, right) => {
                push(
                    &mut inline_pending,
                    &mut inline_len,
                    &mut spill_pending,
                    right,
                );
                push(
                    &mut inline_pending,
                    &mut inline_len,
                    &mut spill_pending,
                    left,
                );
            }
            RelationalPredicate::RowCompare {
                fields,
                op: RelationalComparisonOp::Eq,
            } => {
                for field in fields.iter().rev() {
                    push(
                        &mut inline_pending,
                        &mut inline_len,
                        &mut spill_pending,
                        &field.equality,
                    );
                }
            }
            RelationalPredicate::Compare {
                column,
                op: RelationalComparisonOp::Eq,
                value,
            } => {
                if let Some(position) = schema.primary_key.iter().position(|key| key == column) {
                    let Some(column_pos) = schema.column_position(column) else {
                        return false;
                    };
                    let column = &schema.columns[column_pos];
                    if !column.scalar_type.value_type_matches(value.scalar_type()) {
                        return false;
                    }
                    if out[position].is_some_and(|previous| previous != value) {
                        return false;
                    }
                    out[position] = Some(value);
                }
            }
            _ => {}
        }
    }
    out.iter().all(Option::is_some)
}

fn relational_predicate_has_primary_key(
    schema: &hawdb_storage::relational::RelationalTableSchema,
    predicate: &hawdb_storage::relational::RelationalPredicate,
) -> bool {
    const INLINE_PK: usize = 4;
    let len = schema.primary_key.len();
    if len == 0 {
        return false;
    }
    if len <= INLINE_PK {
        let mut inline = [None; INLINE_PK];
        collect_relational_predicate_primary_key_values(schema, predicate, &mut inline[..len])
    } else {
        let mut spill = vec![None; len];
        collect_relational_predicate_primary_key_values(schema, predicate, &mut spill)
    }
}

fn relational_predicate_primary_key(
    schema: &hawdb_storage::relational::RelationalTableSchema,
    predicate: &hawdb_storage::relational::RelationalPredicate,
) -> Option<RelationalKey> {
    const INLINE_PK: usize = 4;
    let len = schema.primary_key.len();
    if len == 0 {
        return None;
    }
    if len <= INLINE_PK {
        let mut inline = [None; INLINE_PK];
        let slice = &mut inline[..len];
        if !collect_relational_predicate_primary_key_values(schema, predicate, slice) {
            return None;
        }
        let mut out = Vec::with_capacity(len);
        for value in slice.iter() {
            out.push((*value)?.clone());
        }
        Some(RelationalKey(out))
    } else {
        let mut spill = vec![None; len];
        if !collect_relational_predicate_primary_key_values(schema, predicate, &mut spill) {
            return None;
        }
        let mut out = Vec::with_capacity(len);
        for value in spill {
            out.push(value?.clone());
        }
        Some(RelationalKey(out))
    }
}

// Intentional: keeping up to 6 table entries inline avoids heap allocation on OLTP commits.
#[allow(clippy::large_enum_variant)]
enum VersionTables<'a> {
    Inline {
        entries: [Option<(&'a str, RelationalVersionTable<'a>)>; 6],
        len: usize,
    },
    Map(BTreeMap<&'a str, RelationalVersionTable<'a>>),
}

impl<'a> VersionTables<'a> {
    fn new() -> Self {
        Self::Inline {
            entries: std::array::from_fn(|_| None),
            len: 0,
        }
    }

    fn get(&self, table: &str) -> Option<&RelationalVersionTable<'a>> {
        match self {
            Self::Inline { entries, len } => entries[..*len]
                .iter()
                .filter_map(Option::as_ref)
                .find(|(name, _)| *name == table)
                .map(|(_, meta)| meta),
            Self::Map(map) => map.get(table),
        }
    }

    fn get_mut(&mut self, table: &str) -> Option<&mut RelationalVersionTable<'a>> {
        match self {
            Self::Inline { entries, len } => entries[..*len]
                .iter_mut()
                .filter_map(Option::as_mut)
                .find(|(name, _)| *name == table)
                .map(|(_, meta)| meta),
            Self::Map(map) => map.get_mut(table),
        }
    }

    fn contains_key(&self, table: &str) -> bool {
        self.get(table).is_some()
    }

    fn insert(&mut self, table: &'a str, metadata: RelationalVersionTable<'a>) {
        match self {
            Self::Inline { entries, len } => {
                if let Some((_, existing)) = entries[..*len]
                    .iter_mut()
                    .filter_map(Option::as_mut)
                    .find(|(name, _)| *name == table)
                {
                    *existing = metadata;
                    return;
                }
                if *len < entries.len() {
                    entries[*len] = Some((table, metadata));
                    *len += 1;
                    return;
                }
                let mut map = BTreeMap::new();
                for slot in &mut entries[..*len] {
                    if let Some((k, v)) = slot.take() {
                        map.insert(k, v);
                    }
                }
                map.insert(table, metadata);
                *self = Self::Map(map);
            }
            Self::Map(map) => {
                map.insert(table, metadata);
            }
        }
    }
}

fn collect_bound_predicate_primary_key_values<'a>(
    schema: &hawdb_storage::relational::RelationalTableSchema,
    predicate: &'a hawdb_storage::relational::BoundPredicate,
    params: &'a hawdb_storage::relational::BoundParams,
    out: &mut [Option<&'a hawdb_storage::relational::RelationalValue>],
) -> bool {
    use hawdb_storage::relational::{BoundPredicate as P, RelationalComparisonOp};
    if schema.primary_key.is_empty() {
        return false;
    }
    const INLINE_PENDING: usize = 8;
    let mut inline_pending = [predicate; INLINE_PENDING];
    let mut inline_len = 1usize;
    let mut spill_pending: Option<Vec<&P>> = None;
    let pop = |inline_pending: &[&'a P; INLINE_PENDING],
               inline_len: &mut usize,
               spill_pending: &mut Option<Vec<&'a P>>| {
        if let Some(spill) = spill_pending.as_mut() {
            spill.pop()
        } else if *inline_len > 0 {
            *inline_len -= 1;
            Some(inline_pending[*inline_len])
        } else {
            None
        }
    };
    let push = |inline_pending: &mut [&'a P; INLINE_PENDING],
                inline_len: &mut usize,
                spill_pending: &mut Option<Vec<&'a P>>,
                node: &'a P| {
        if let Some(spill) = spill_pending.as_mut() {
            spill.push(node);
        } else if *inline_len < INLINE_PENDING {
            inline_pending[*inline_len] = node;
            *inline_len += 1;
        } else {
            let mut spill = Vec::with_capacity(INLINE_PENDING * 2);
            spill.extend_from_slice(&inline_pending[..*inline_len]);
            spill.push(node);
            *inline_len = 0;
            *spill_pending = Some(spill);
        }
    };
    while let Some(part) = pop(&inline_pending, &mut inline_len, &mut spill_pending) {
        match part {
            P::And(left, right) => {
                push(
                    &mut inline_pending,
                    &mut inline_len,
                    &mut spill_pending,
                    right,
                );
                push(
                    &mut inline_pending,
                    &mut inline_len,
                    &mut spill_pending,
                    left,
                );
            }
            P::CompareConst {
                column,
                op: RelationalComparisonOp::Eq,
                value,
            } if !matches!(value, hawdb_storage::relational::RelationalValue::Null) => {
                if let Some(position) = schema
                    .primary_key
                    .iter()
                    .position(|name| name.as_str() == column.as_ref())
                    && schema
                        .column_position(column.as_ref())
                        .is_some_and(|col_pos| {
                            schema.columns[col_pos]
                                .scalar_type
                                .same_value_domain(value.scalar_type())
                        })
                {
                    out[position] = Some(value);
                }
            }
            P::CompareParam {
                column,
                op: RelationalComparisonOp::Eq,
                slot,
            } => {
                let value = params.get(*slot);
                if !matches!(value, hawdb_storage::relational::RelationalValue::Null)
                    && let Some(position) = schema
                        .primary_key
                        .iter()
                        .position(|name| name.as_str() == column.as_ref())
                    && schema
                        .column_position(column.as_ref())
                        .is_some_and(|col_pos| {
                            schema.columns[col_pos]
                                .scalar_type
                                .same_value_domain(value.scalar_type())
                        })
                {
                    out[position] = Some(value);
                }
            }
            _ => {}
        }
    }
    out.iter().all(Option::is_some)
}

fn collect_pending_relational_version_writes(
    writes: &mut VersionWriteSet,
    pending: &[hawdb_storage::relational::PendingRelationalWrite],
    state: &RelationalState,
    validation: Option<(&VersionIndex, u64)>,
) -> Result<()> {
    use hawdb_storage::relational::{
        relational_unique_index_name, BoundWritePlan, PendingRelationalWrite, RelationalInsertMode,
    };
    let mut tables = VersionTables::new();
    let mut prefixes = prefix_updates::PrefixUpdates::default();
    for (position, entry) in pending.iter().enumerate() {
        let table = match entry {
            PendingRelationalWrite::Write(write) => match write {
                RelationalWrite::Insert { table, .. }
                | RelationalWrite::DeleteByPrimaryKey { table, .. }
                | RelationalWrite::DeleteWhere { table, .. }
                | RelationalWrite::UpdateWhere { table, .. } => table.as_str(),
                _ => return record_live_version(writes, VersionKey::Database),
            },
            PendingRelationalWrite::Bound(bound) => bound.table(),
        };
        let Some(schema) = state.table_schema(table) else {
            return record_live_version(writes, VersionKey::Database);
        };
        if state.table_schemas().any(|schema| {
            schema
                .materialized_view
                .as_ref()
                .is_some_and(|view| view.source == table && view.search.is_none())
        }) {
            return record_live_version(writes, VersionKey::Database);
        }
        let preserves_constraint_keys = match entry {
            PendingRelationalWrite::Write(RelationalWrite::Insert {
                mode: RelationalInsertMode::Error,
                ..
            }) => true,
            PendingRelationalWrite::Bound(bound)
                if matches!(
                    bound.plan.as_ref(),
                    BoundWritePlan::Insert {
                        mode: RelationalInsertMode::Error,
                        ..
                    }
                ) =>
            {
                true
            }
            PendingRelationalWrite::Write(RelationalWrite::UpdateWhere { assignments, .. }) => {
                assignments.iter().all(|assignment| {
                    let column = &assignment.column;
                    !schema.primary_key.contains(column)
                        && !schema
                            .unique_constraints
                            .iter()
                            .any(|columns| columns.contains(column))
                        && !schema.indexes.iter().any(|index| {
                            index.unique
                                && (index.columns.contains(column)
                                    || index.predicate.as_ref().is_some_and(|predicate| {
                                        relational_predicate_references_column(predicate, column)
                                    }))
                        })
                        && !schema
                            .foreign_keys
                            .iter()
                            .any(|key| key.columns.contains(column))
                })
            }
            PendingRelationalWrite::Bound(bound) => match bound.plan.as_ref() {
                BoundWritePlan::UpdateWhere { assignments, .. } => {
                    assignments.iter().all(|assignment| {
                        let column = assignment.column.as_ref();
                        !schema.primary_key.iter().any(|c| c == column)
                            && !schema
                                .unique_constraints
                                .iter()
                                .any(|columns| columns.iter().any(|c| c == column))
                            && !schema.indexes.iter().any(|index| {
                                index.unique
                                    && (index.columns.iter().any(|c| c == column)
                                        || index.predicate.as_ref().is_some_and(|predicate| {
                                            relational_predicate_references_column(
                                                predicate, column,
                                            )
                                        }))
                            })
                            && !schema
                                .foreign_keys
                                .iter()
                                .any(|key| key.columns.iter().any(|c| c == column))
                    })
                }
                _ => false,
            },
            _ => false,
        };
        if !tables.contains_key(table) {
            let cross_row_constraints = !schema.unique_constraints.is_empty()
                || !schema.foreign_keys.is_empty()
                || schema.indexes.iter().any(|index| index.unique);
            if schema.primary_key.is_empty()
                || (cross_row_constraints && !preserves_constraint_keys)
            {
                return record_live_version(writes, VersionKey::Database);
            }
            let Some(positions) = SmallPkPositions::from_schema(schema) else {
                return record_live_version(writes, VersionKey::Database);
            };
            let mut unique_indexes = Vec::new();
            let unique_columns = schema
                .unique_constraints
                .iter()
                .enumerate()
                .map(|(ordinal, columns)| {
                    (
                        std::borrow::Cow::Owned(relational_unique_index_name(ordinal)),
                        columns,
                        None,
                    )
                })
                .chain(
                    schema
                        .indexes
                        .iter()
                        .filter(|index| index.unique)
                        .map(|index| {
                            (
                                std::borrow::Cow::Borrowed(index.name.as_str()),
                                &index.columns,
                                index.predicate.as_ref(),
                            )
                        }),
                );
            for (name, columns, predicate) in unique_columns {
                let Some(positions) = columns
                    .iter()
                    .map(|column| schema.column_position(column))
                    .collect::<Option<Vec<_>>>()
                else {
                    return record_live_version(writes, VersionKey::Database);
                };
                unique_indexes.push((name, positions, predicate));
            }
            tables.insert(
                table,
                RelationalVersionTable {
                    columns: schema.columns.len(),
                    primary_positions: positions,
                    unique_indexes,
                    cross_row_constraints,
                    preserves_constraint_keys,
                },
            );
        }
        let metadata = tables.get_mut(table).expect("classified table");
        metadata.preserves_constraint_keys &= preserves_constraint_keys;
        if metadata.cross_row_constraints && !preserves_constraint_keys {
            return record_live_version(writes, VersionKey::Database);
        }
        let valid_shape = match entry {
            PendingRelationalWrite::Write(RelationalWrite::Insert { rows, .. }) => rows
                .iter()
                .all(|row| row.values().len() == metadata.columns),
            PendingRelationalWrite::Bound(bound) => match bound.plan.as_ref() {
                BoundWritePlan::Insert { .. } => bound
                    .insert_row
                    .as_ref()
                    .is_none_or(|row| row.values().len() == metadata.columns),
                BoundWritePlan::DeleteWhere { predicate, .. } => {
                    let mut inline = [None; SMALL_PK_POSITIONS];
                    let len = schema.primary_key.len();
                    len <= SMALL_PK_POSITIONS
                        && collect_bound_predicate_primary_key_values(
                            schema,
                            predicate,
                            &bound.params,
                            &mut inline[..len],
                        )
                }
                BoundWritePlan::UpdateWhere {
                    assignments,
                    predicate,
                    ..
                } => {
                    let preserves_primary = assignments
                        .iter()
                        .all(|a| !schema.primary_key.iter().any(|c| c == a.column.as_ref()));
                    let mut inline = [None; SMALL_PK_POSITIONS];
                    let len = schema.primary_key.len();
                    preserves_primary
                        && len <= SMALL_PK_POSITIONS
                        && collect_bound_predicate_primary_key_values(
                            schema,
                            predicate,
                            &bound.params,
                            &mut inline[..len],
                        )
                }
            },
            PendingRelationalWrite::Write(RelationalWrite::DeleteByPrimaryKey { keys, .. }) => keys
                .iter()
                .all(|key| key.0.len() == metadata.primary_positions.len()),
            PendingRelationalWrite::Write(
                RelationalWrite::DeleteWhere { predicate, .. }
                | RelationalWrite::UpdateWhere { predicate, .. },
            ) => {
                let preserves_primary = match entry {
                    PendingRelationalWrite::Write(RelationalWrite::UpdateWhere {
                        assignments,
                        ..
                    }) => assignments
                        .iter()
                        .all(|assignment| !schema.primary_key.contains(&assignment.column)),
                    _ => true,
                };
                preserves_primary && relational_predicate_has_primary_key(schema, predicate)
            }
            _ => unreachable!("explicit operation was selected above"),
        };
        if !valid_shape
            && !(preserves_constraint_keys
                && prefixes.admit(position, state, validation, schema, entry.into()))
        {
            return record_live_version(writes, VersionKey::Database);
        }
    }
    if state.table_schemas().any(|schema| {
        schema.foreign_keys.iter().any(|key| {
            tables
                .get(key.referenced_table.as_str())
                .is_some_and(|metadata| !metadata.preserves_constraint_keys)
        })
    }) {
        return record_live_version(writes, VersionKey::Database);
    }
    let mut expected_keys = 0usize;
    for entry in pending {
        let add = match entry {
            PendingRelationalWrite::Write(RelationalWrite::Insert { table, rows, .. }) => {
                let metadata = tables.get(table.as_str()).expect("classified table");
                rows.len()
                    .saturating_mul(1usize.saturating_add(metadata.unique_indexes.len()))
            }
            PendingRelationalWrite::Bound(bound) => match bound.plan.as_ref() {
                BoundWritePlan::Insert { table, .. } => {
                    let metadata = tables.get(table.as_ref()).expect("classified table");
                    bound
                        .estimated_mutation_rows()
                        .saturating_mul(1usize.saturating_add(metadata.unique_indexes.len()))
                }
                BoundWritePlan::DeleteWhere { .. } | BoundWritePlan::UpdateWhere { .. } => 1,
            },
            PendingRelationalWrite::Write(RelationalWrite::DeleteByPrimaryKey { keys, .. }) => {
                keys.len()
            }
            PendingRelationalWrite::Write(
                RelationalWrite::DeleteWhere { .. } | RelationalWrite::UpdateWhere { .. },
            ) => 1,
            _ => 0,
        };
        expected_keys = expected_keys.saturating_add(add);
    }
    writes.reserve(expected_keys);
    let mut cached_tables: [Option<Arc<str>>; 8] = Default::default();
    let mut table_arc = |name: &str| -> Arc<str> {
        for existing in cached_tables.iter().flatten() {
            if existing.as_ref() == name {
                return Arc::clone(existing);
            }
        }
        let arc = state
            .table_name_arc(name)
            .map(Arc::clone)
            .unwrap_or_else(|| Arc::from(name));
        if let Some(slot) = cached_tables.iter_mut().find(|slot| slot.is_none()) {
            *slot = Some(Arc::clone(&arc));
        }
        arc
    };
    let record_row_insert = |writes: &mut VersionWriteSet,
                             table: &str,
                             table_handle: &Arc<str>,
                             metadata: &RelationalVersionTable<'_>,
                             row: &hawdb_storage::relational::RelationalRow|
     -> Result<()> {
        if metadata.primary_positions.len() <= SMALL_PK_POSITIONS {
            let mut refs = [&RelationalValue::Null; SMALL_PK_POSITIONS];
            let len = metadata.primary_positions.len();
            for (slot, position) in refs[..len]
                .iter_mut()
                .zip(metadata.primary_positions.iter())
            {
                *slot = &row.values()[*position];
            }
            writes
                .record_relational_row_arc(table_handle, &refs[..len], VersionDisposition::Live)
                .map_err(HawDBError::from_execution_error)?;
        } else {
            record_live_version(
                writes,
                VersionKey::RelationalRow {
                    table: Arc::clone(table_handle),
                    primary_key: RelationalKey(
                        metadata
                            .primary_positions
                            .iter()
                            .map(|position| row.values()[*position].clone())
                            .collect(),
                    ),
                },
            )?;
        }
        let schema = state.table_schema(table).expect("classified schema");
        for (index, positions, predicate) in &metadata.unique_indexes {
            if let Some(predicate) = predicate {
                match hawdb_storage::relational::predicate_truth(schema, row, predicate) {
                    Ok(Some(true)) => {}
                    Ok(Some(false) | None) => continue,
                    Err(_) => {
                        return record_live_version(writes, VersionKey::Database);
                    }
                }
            }
            let key = RelationalKey(
                positions
                    .iter()
                    .map(|position| row.values()[*position].clone())
                    .collect(),
            );
            if key
                .0
                .iter()
                .any(|value| matches!(value, RelationalValue::Null))
            {
                continue;
            }
            record_live_version(
                writes,
                VersionKey::RelationalIndex {
                    table: table.to_string(),
                    index: index.as_ref().to_owned(),
                    key,
                },
            )?;
        }
        Ok(())
    };
    for (position, entry) in pending.iter().enumerate() {
        if prefixes.record(position, writes)? {
            continue;
        }
        match entry {
            PendingRelationalWrite::Bound(bound) => match bound.plan.as_ref() {
                BoundWritePlan::Insert { table, .. } => {
                    if let Some(row) = bound.insert_row.as_ref() {
                        let metadata = tables.get(table.as_ref()).expect("classified table");
                        record_row_insert(writes, table.as_ref(), table, metadata, row)?;
                    }
                }
                BoundWritePlan::DeleteWhere { table, predicate }
                | BoundWritePlan::UpdateWhere {
                    table, predicate, ..
                } => {
                    let schema = state
                        .table_schema(table.as_ref())
                        .expect("classified schema");
                    let disposition =
                        if matches!(bound.plan.as_ref(), BoundWritePlan::DeleteWhere { .. }) {
                            VersionDisposition::Tombstone
                        } else {
                            VersionDisposition::Live
                        };
                    let len = schema.primary_key.len();
                    let mut inline = [None; SMALL_PK_POSITIONS];
                    let collected = collect_bound_predicate_primary_key_values(
                        schema,
                        predicate,
                        &bound.params,
                        &mut inline[..len],
                    );
                    debug_assert!(collected, "classified bound primary-key predicate");
                    let mut refs = [&RelationalValue::Null; SMALL_PK_POSITIONS];
                    for (slot, value) in refs[..len].iter_mut().zip(inline[..len].iter()) {
                        *slot = value.expect("classified bound primary-key predicate");
                    }
                    writes
                        .record_relational_row_arc(table, &refs[..len], disposition)
                        .map_err(HawDBError::from_execution_error)?;
                }
            },
            PendingRelationalWrite::Write(RelationalWrite::Insert { table, rows, .. }) => {
                let metadata = tables.get(table.as_str()).expect("classified table");
                let table_handle = table_arc(table.as_str());
                for row in rows {
                    record_row_insert(writes, table.as_str(), &table_handle, metadata, row)?;
                }
            }
            PendingRelationalWrite::Write(RelationalWrite::DeleteByPrimaryKey { table, keys }) => {
                let table_handle = table_arc(table.as_str());
                for key in keys {
                    if key.0.len() <= SMALL_PK_POSITIONS {
                        let mut refs = [&RelationalValue::Null; SMALL_PK_POSITIONS];
                        let len = key.0.len();
                        for (slot, value) in refs[..len].iter_mut().zip(key.0.iter()) {
                            *slot = value;
                        }
                        writes
                            .record_relational_row_arc(
                                &table_handle,
                                &refs[..len],
                                VersionDisposition::Tombstone,
                            )
                            .map_err(HawDBError::from_execution_error)?;
                    } else {
                        record_tombstone_version(
                            writes,
                            VersionKey::RelationalRow {
                                table: Arc::clone(&table_handle),
                                primary_key: key.clone(),
                            },
                        )?;
                    }
                }
            }
            PendingRelationalWrite::Write(
                RelationalWrite::DeleteWhere { table, predicate }
                | RelationalWrite::UpdateWhere {
                    table, predicate, ..
                },
            ) => {
                let table_handle = table_arc(table.as_str());
                let schema = state.table_schema(table).expect("classified schema");
                let disposition = if matches!(
                    entry,
                    PendingRelationalWrite::Write(RelationalWrite::DeleteWhere { .. })
                ) {
                    VersionDisposition::Tombstone
                } else {
                    VersionDisposition::Live
                };
                if schema.primary_key.len() <= SMALL_PK_POSITIONS {
                    let len = schema.primary_key.len();
                    let mut inline = [None; SMALL_PK_POSITIONS];
                    let collected = collect_relational_predicate_primary_key_values(
                        schema,
                        predicate,
                        &mut inline[..len],
                    );
                    debug_assert!(collected, "classified primary-key predicate");
                    let mut refs = [&RelationalValue::Null; SMALL_PK_POSITIONS];
                    for (slot, value) in refs[..len].iter_mut().zip(inline[..len].iter()) {
                        *slot = value.expect("classified primary-key predicate");
                    }
                    writes
                        .record_relational_row_arc(&table_handle, &refs[..len], disposition)
                        .map_err(HawDBError::from_execution_error)?;
                } else {
                    let key = VersionKey::RelationalRow {
                        table: Arc::clone(&table_handle),
                        primary_key: relational_predicate_primary_key(schema, predicate)
                            .expect("classified primary-key predicate"),
                    };
                    if disposition == VersionDisposition::Tombstone {
                        record_tombstone_version(writes, key)?;
                    } else {
                        record_live_version(writes, key)?;
                    }
                }
            }
            _ => unreachable!("explicit operation was selected above"),
        }
    }
    Ok(())
}

#[cfg(test)]
fn collect_relational_version_writes(
    writes: &mut VersionWriteSet,
    transaction: &RelationalTransaction,
    state: &RelationalState,
) -> Result<()> {
    collect_relational_version_writes_with_history(writes, transaction, state, None)
}

fn collect_relational_version_writes_with_history(
    writes: &mut VersionWriteSet,
    transaction: &RelationalTransaction,
    state: &RelationalState,
    validation: Option<(&VersionIndex, u64)>,
) -> Result<()> {
    use hawdb_storage::relational::{relational_unique_index_name, RelationalInsertMode};

    let mut tables = VersionTables::new();
    let mut prefixes = prefix_updates::PrefixUpdates::default();
    for (position, write) in transaction.writes.iter().enumerate() {
        let table = match write {
            RelationalWrite::Insert { table, .. }
            | RelationalWrite::DeleteByPrimaryKey { table, .. }
            | RelationalWrite::DeleteWhere { table, .. }
            | RelationalWrite::UpdateWhere { table, .. } => table,
            RelationalWrite::CreateTable(_)
            | RelationalWrite::CreateSearchIndexDeferred(_)
            | RelationalWrite::BackfillSearchIndexChunk { .. }
            | RelationalWrite::DropMaterializedView { .. }
            | RelationalWrite::DropTable { .. }
            | RelationalWrite::DropIndex { .. }
            | RelationalWrite::AdvanceIdentity { .. }
            | RelationalWrite::AddColumn { .. }
            | RelationalWrite::RenameTable { .. }
            | RelationalWrite::RenameColumn { .. }
            | RelationalWrite::DropColumn { .. }
            | RelationalWrite::CreateIndex { .. }
            | RelationalWrite::Upsert { .. } => {
                return record_live_version(writes, VersionKey::Database);
            }
        };
        let Some(schema) = state.table_schema(table) else {
            return record_live_version(writes, VersionKey::Database);
        };
        // Materialized views are read like tables, so their maintained rows
        // need the database barrier. A search index is read only by
        // `text_search`, which records the source table's domain, and its
        // postings are derived at commit from the latest committed state, so
        // the source rows' own keys are the complete writer footprint.
        if state.table_schemas().any(|schema| {
            schema
                .materialized_view
                .as_ref()
                .is_some_and(|view| view.source == *table && view.search.is_none())
        }) {
            return record_live_version(writes, VersionKey::Database);
        }
        let preserves_constraint_keys = match write {
            RelationalWrite::Insert {
                mode: RelationalInsertMode::Error,
                ..
            } => true,
            RelationalWrite::UpdateWhere { assignments, .. } => {
                assignments.iter().all(|assignment| {
                    let column = &assignment.column;
                    !schema.primary_key.contains(column)
                        && !schema
                            .unique_constraints
                            .iter()
                            .any(|columns| columns.contains(column))
                        && !schema.indexes.iter().any(|index| {
                            index.unique
                                && (index.columns.contains(column)
                                    || index.predicate.as_ref().is_some_and(|predicate| {
                                        relational_predicate_references_column(predicate, column)
                                    }))
                        })
                        && !schema
                            .foreign_keys
                            .iter()
                            .any(|key| key.columns.contains(column))
                })
            }
            _ => false,
        };
        if !tables.contains_key(table.as_str()) {
            let cross_row_constraints = !schema.unique_constraints.is_empty()
                || !schema.foreign_keys.is_empty()
                || schema.indexes.iter().any(|index| index.unique);
            if schema.primary_key.is_empty()
                || (cross_row_constraints && !preserves_constraint_keys)
            {
                return record_live_version(writes, VersionKey::Database);
            }
            let Some(positions) = SmallPkPositions::from_schema(schema) else {
                return record_live_version(writes, VersionKey::Database);
            };
            let mut unique_indexes = Vec::new();
            let unique_columns = schema
                .unique_constraints
                .iter()
                .enumerate()
                .map(|(ordinal, columns)| {
                    (
                        std::borrow::Cow::Owned(relational_unique_index_name(ordinal)),
                        columns,
                        None,
                    )
                })
                .chain(
                    schema
                        .indexes
                        .iter()
                        .filter(|index| index.unique)
                        .map(|index| {
                            (
                                std::borrow::Cow::Borrowed(index.name.as_str()),
                                &index.columns,
                                index.predicate.as_ref(),
                            )
                        }),
                );
            for (name, columns, predicate) in unique_columns {
                let Some(positions) = columns
                    .iter()
                    .map(|column| schema.column_position(column))
                    .collect::<Option<Vec<_>>>()
                else {
                    return record_live_version(writes, VersionKey::Database);
                };
                unique_indexes.push((name, positions, predicate));
            }
            tables.insert(
                table.as_str(),
                RelationalVersionTable {
                    columns: schema.columns.len(),
                    primary_positions: positions,
                    unique_indexes,
                    cross_row_constraints,
                    preserves_constraint_keys,
                },
            );
        }
        // Leave malformed row/key diagnostics with the existing stager. Do not
        // index unvalidated input, even for this private footprint calculation.
        let metadata = tables.get_mut(table.as_str()).expect("classified table");
        metadata.preserves_constraint_keys &= preserves_constraint_keys;
        if metadata.cross_row_constraints && !preserves_constraint_keys {
            return record_live_version(writes, VersionKey::Database);
        }
        let valid_shape = match write {
            RelationalWrite::Insert { rows, .. } => rows
                .iter()
                .all(|row| row.values().len() == metadata.columns),
            RelationalWrite::DeleteByPrimaryKey { keys, .. } => keys
                .iter()
                .all(|key| key.0.len() == metadata.primary_positions.len()),
            RelationalWrite::DeleteWhere { predicate, .. }
            | RelationalWrite::UpdateWhere { predicate, .. } => {
                let schema = state.table_schema(table).expect("classified schema");
                let preserves_primary = match write {
                    RelationalWrite::UpdateWhere { assignments, .. } => assignments
                        .iter()
                        .all(|assignment| !schema.primary_key.contains(&assignment.column)),
                    _ => true,
                };
                preserves_primary && relational_predicate_has_primary_key(schema, predicate)
            }
            _ => unreachable!("explicit operation was selected above"),
        };
        if !valid_shape
            && !(preserves_constraint_keys
                && prefixes.admit(
                    position,
                    state,
                    validation,
                    schema,
                    prefix_updates::Update::Owned(write),
                ))
        {
            return record_live_version(writes, VersionKey::Database);
        }
    }
    // One catalog pass, rather than one scan per touched table. Incoming
    // references make deletion/replacement broad because they can cascade.
    // Pure inserts and updates preserving primary/unique/FK columns cannot
    // invalidate references: valid FK targets must be primary/unique keys.
    // Other destructive operations keep Database barriers in both directions.
    if state.table_schemas().any(|schema| {
        schema.foreign_keys.iter().any(|key| {
            tables
                .get(key.referenced_table.as_str())
                .is_some_and(|metadata| !metadata.preserves_constraint_keys)
        })
    }) {
        return record_live_version(writes, VersionKey::Database);
    }
    // Admission/classification above completes before any per-key insertion.
    // Unsupported shapes therefore retain the old one-key Database fallback.
    let mut expected_keys = 0usize;
    for write in &transaction.writes {
        let add = match write {
            RelationalWrite::Insert { table, rows, .. } => {
                let metadata = tables.get(table.as_str()).expect("classified table");
                rows.len()
                    .saturating_mul(1usize.saturating_add(metadata.unique_indexes.len()))
            }
            RelationalWrite::DeleteByPrimaryKey { keys, .. } => keys.len(),
            RelationalWrite::DeleteWhere { .. } | RelationalWrite::UpdateWhere { .. } => 1,
            _ => 0,
        };
        expected_keys = expected_keys.saturating_add(add);
    }
    writes.reserve(expected_keys);
    // Reuse Arc<str> table handles across repeated writes to the same table
    // within a transaction without allocating a heap cache (#2163).
    let mut cached_tables: [Option<Arc<str>>; 8] = Default::default();
    let mut table_arc = |name: &str| -> Arc<str> {
        for existing in cached_tables.iter().flatten() {
            if existing.as_ref() == name {
                return Arc::clone(existing);
            }
        }
        let arc = state
            .table_name_arc(name)
            .map(Arc::clone)
            .unwrap_or_else(|| Arc::from(name));
        if let Some(slot) = cached_tables.iter_mut().find(|slot| slot.is_none()) {
            *slot = Some(Arc::clone(&arc));
        }
        arc
    };
    for (position, write) in transaction.writes.iter().enumerate() {
        if prefixes.record(position, writes)? {
            continue;
        }
        match write {
            RelationalWrite::Insert { table, rows, .. } => {
                let metadata = tables.get(table.as_str()).expect("classified table");
                let table_handle = table_arc(table.as_str());
                for row in rows {
                    if metadata.primary_positions.len() <= SMALL_PK_POSITIONS {
                        let mut refs = [&RelationalValue::Null; SMALL_PK_POSITIONS];
                        let len = metadata.primary_positions.len();
                        for (slot, position) in refs[..len]
                            .iter_mut()
                            .zip(metadata.primary_positions.iter())
                        {
                            *slot = &row.values()[*position];
                        }
                        writes
                            .record_relational_row_arc(
                                &table_handle,
                                &refs[..len],
                                VersionDisposition::Live,
                            )
                            .map_err(HawDBError::from_execution_error)?;
                    } else {
                        record_live_version(
                            writes,
                            VersionKey::RelationalRow {
                                table: Arc::clone(&table_handle),
                                primary_key: RelationalKey(
                                    metadata
                                        .primary_positions
                                        .iter()
                                        .map(|position| row.values()[*position].clone())
                                        .collect(),
                                ),
                            },
                        )?;
                    }
                    let schema = state.table_schema(table).expect("classified schema");
                    for (index, positions, predicate) in &metadata.unique_indexes {
                        if let Some(predicate) = predicate {
                            match hawdb_storage::relational::predicate_truth(schema, row, predicate)
                            {
                                Ok(Some(true)) => {}
                                Ok(Some(false) | None) => continue,
                                Err(_) => {
                                    return record_live_version(writes, VersionKey::Database);
                                }
                            }
                        }
                        let key = RelationalKey(
                            positions
                                .iter()
                                .map(|position| row.values()[*position].clone())
                                .collect(),
                        );
                        // Match the authoritative unique-index NULL semantics:
                        // any NULL component exempts this row from uniqueness.
                        if key
                            .0
                            .iter()
                            .any(|value| matches!(value, RelationalValue::Null))
                        {
                            continue;
                        }
                        record_live_version(
                            writes,
                            VersionKey::RelationalIndex {
                                table: table.clone(),
                                index: index.as_ref().to_owned(),
                                key,
                            },
                        )?;
                    }
                }
            }
            RelationalWrite::DeleteByPrimaryKey { table, keys } => {
                let table_handle = table_arc(table.as_str());
                for key in keys {
                    if key.0.len() <= SMALL_PK_POSITIONS {
                        let mut refs = [&RelationalValue::Null; SMALL_PK_POSITIONS];
                        let len = key.0.len();
                        for (slot, value) in refs[..len].iter_mut().zip(key.0.iter()) {
                            *slot = value;
                        }
                        writes
                            .record_relational_row_arc(
                                &table_handle,
                                &refs[..len],
                                VersionDisposition::Tombstone,
                            )
                            .map_err(HawDBError::from_execution_error)?;
                    } else {
                        record_tombstone_version(
                            writes,
                            VersionKey::RelationalRow {
                                table: Arc::clone(&table_handle),
                                primary_key: key.clone(),
                            },
                        )?;
                    }
                }
            }
            RelationalWrite::DeleteWhere { table, predicate }
            | RelationalWrite::UpdateWhere {
                table, predicate, ..
            } => {
                let table_handle = table_arc(table.as_str());
                let schema = state.table_schema(table).expect("classified schema");
                // Keep the intent even for absent rows and false residuals.
                // Concurrent insertion/update at that key must reject replay.
                let disposition = if matches!(write, RelationalWrite::DeleteWhere { .. }) {
                    VersionDisposition::Tombstone
                } else {
                    VersionDisposition::Live
                };
                if schema.primary_key.len() <= SMALL_PK_POSITIONS {
                    let len = schema.primary_key.len();
                    let mut inline = [None; SMALL_PK_POSITIONS];
                    let collected = collect_relational_predicate_primary_key_values(
                        schema,
                        predicate,
                        &mut inline[..len],
                    );
                    debug_assert!(collected, "classified primary-key predicate");
                    let mut refs = [&RelationalValue::Null; SMALL_PK_POSITIONS];
                    for (slot, value) in refs[..len].iter_mut().zip(inline[..len].iter()) {
                        *slot = value.expect("classified primary-key predicate");
                    }
                    writes
                        .record_relational_row_arc(&table_handle, &refs[..len], disposition)
                        .map_err(HawDBError::from_execution_error)?;
                } else {
                    let key = VersionKey::RelationalRow {
                        table: Arc::clone(&table_handle),
                        primary_key: relational_predicate_primary_key(schema, predicate)
                            .expect("classified primary-key predicate"),
                    };
                    if disposition == VersionDisposition::Tombstone {
                        record_tombstone_version(writes, key)?;
                    } else {
                        record_live_version(writes, key)?;
                    }
                }
            }
            _ => unreachable!("unsupported transaction returned a Database barrier"),
        }
    }
    Ok(())
}

// The prepared transaction is the same one encoded into the canonical WAL
// record. Do not infer a narrow footprint from an opaque WalOp::Append: the
// generic operation collector intentionally retains its database fallback.
fn collect_append_version_writes(
    writes: &mut VersionWriteSet,
    transaction: &AppendTransaction,
) -> Result<()> {
    for write in &transaction.writes {
        match write {
            AppendWrite::CreateTable { .. } => {
                record_live_version(writes, VersionKey::Schema)?;
            }
            AppendWrite::Append { table, .. } | AppendWrite::AppendGenerated { table, .. } => {
                // Caller-provided watermarks are partition-local, while generated
                // order is table-wide. A table identity safely covers both.
                record_live_version(writes, VersionKey::AppendTable(table.clone()))?;
            }
        }
    }
    Ok(())
}

fn record_live_version(writes: &mut VersionWriteSet, key: VersionKey) -> Result<()> {
    writes
        .record_live(key)
        .map_err(HawDBError::from_execution_error)
}

fn record_tombstone_version(writes: &mut VersionWriteSet, key: VersionKey) -> Result<()> {
    writes
        .record_tombstone(key)
        .map_err(HawDBError::from_execution_error)
}

fn map_relational_staging_error(error: RelationalError) -> HawDBError {
    match error {
        RelationalError::UnsupportedFormat(error) => HawDBError::UnsupportedStorageFormat(error),
        RelationalError::FileDescriptors(error) => HawDBError::FileDescriptors(error),
        RelationalError::Corruption(_) => HawDBError::StorageIntegrity(error.to_string()),
        RelationalError::Stopped(reason) => HawDBError::RuntimeTaskStopped(reason),
        RelationalError::Admission(_)
        | RelationalError::LiveOverlayLimit { .. }
        | RelationalError::Schema(_)
        | RelationalError::Constraint(_)
        | RelationalError::Durability(_) => HawDBError::from_storage_error(error),
    }
}

fn map_append_staging_error(error: hawdb_storage::append_table::AppendTableError) -> HawDBError {
    match error {
        hawdb_storage::append_table::AppendTableError::Stopped(reason) => {
            HawDBError::RuntimeTaskStopped(reason)
        }
        hawdb_storage::append_table::AppendTableError::PublishOutcomeUnknown(error) => *error,
        hawdb_storage::append_table::AppendTableError::SequenceExhausted {
            table,
            watermark,
            requested,
        } => HawDBError::AppendSequenceExhausted {
            table,
            watermark,
            requested,
        },
        error @ hawdb_storage::append_table::AppendTableError::Admission(_) => {
            HawDBError::ResourceBudgetExceeded(Box::new(
                error
                    .admission_budget_error()
                    .expect("admission variant produces budget error"),
            ))
        }
        error => HawDBError::from_storage_error(error),
    }
}

/// Checks relationship visibility without cloning resident properties or
/// decoding canonical property maps.
fn relationship_exists_for_update(store: &GraphStore, id: RelId) -> Result<bool> {
    ensure_graph_read_flags_usable(&store.integrity_poisoned, &store.post_wal_apply_poisoned)?;
    if store.relationship_tombstones.contains(&id) {
        return Ok(false);
    }
    if store.relationships.contains_key(&id) {
        return Ok(true);
    }
    store
        .canonical_base
        .as_ref()
        .map(|reader| {
            reader
                .relationship_identity(id)
                .map_err(canonical_segment_error)
        })
        .transpose()
        .map(|found| found.flatten().is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incremental_result_payload_refusal_preserves_state_and_allows_retry() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::default();
        let mutations = || {
            (0..2)
                .map(|_| GraphMutation::CreateNode {
                    label: "Budgeted".to_string(),
                    properties: BTreeMap::new(),
                })
                .collect()
        };
        let before = (store.commit_epoch(), store.next_node_id, store.next_rel_id);
        let mut limits = MutationLimits {
            max_result_payload_bytes: std::num::NonZeroUsize::new(29).unwrap(),
            ..MutationLimits::default()
        };
        let error = store
            .commit_mutations_with_limits(&mut catalog, mutations(), limits)
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("max_mutation_result_payload_bytes 29"));
        assert_eq!(catalog.label_id("Budgeted"), None);
        assert_eq!(store.node_count_for_label(None), 0);
        assert_eq!(
            (store.commit_epoch(), store.next_node_id, store.next_rel_id,),
            before
        );
        // Each node result contains a seven-byte key and an eight-byte value.
        limits.max_result_payload_bytes = std::num::NonZeroUsize::new(30).unwrap();
        let result = store
            .commit_mutations_with_limits(&mut catalog, mutations(), limits)
            .unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0]["node_id"], Value::Int(0));
        assert_eq!(result.rows[1]["node_id"], Value::Int(1));
        assert_eq!(store.node_count_for_label(None), 2);
    }

    fn relational_mvcc_fixture() -> (Catalog, GraphStore) {
        use hawdb_storage::relational::{
            RelationalColumnSchema, RelationalScalarType, RelationalTableSchema,
        };
        let mut catalog = Catalog::default();
        let mut store = GraphStore::default();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                        materialized_view: None,
                        name: "rows".into(),
                        columns: vec![
                            RelationalColumnSchema {
                                name: "id".into(),
                                scalar_type: RelationalScalarType::BigInt,
                                nullable: false,
                                default: None,
                            },
                            RelationalColumnSchema {
                                name: "body".into(),
                                scalar_type: RelationalScalarType::Text,
                                nullable: false,
                                default: None,
                            },
                        ],
                        primary_key: vec!["id".into()],
                        unique_constraints: Vec::new(),
                        foreign_keys: Vec::new(),
                        indexes: Vec::new(),
                    })],
                },
            )
            .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        relational_mvcc_insert(1, "original"),
                        relational_mvcc_insert(2, "original"),
                    ],
                },
            )
            .unwrap();
        (catalog, store)
    }

    fn relational_mvcc_insert(id: i64, body: &str) -> RelationalWrite {
        RelationalWrite::Insert {
            table: "rows".into(),
            rows: vec![hawdb_storage::relational::RelationalRow::new(vec![
                RelationalValue::BigInt(id),
                RelationalValue::Text(body.into()),
            ])],
            mode: hawdb_storage::relational::RelationalInsertMode::Replace,
        }
    }

    fn relational_mvcc_delete(id: i64) -> RelationalWrite {
        RelationalWrite::DeleteByPrimaryKey {
            table: "rows".into(),
            keys: vec![RelationalKey(vec![RelationalValue::BigInt(id)])],
        }
    }

    #[test]
    fn relational_mvcc_primary_key_predicate_bounds_and_fallbacks() {
        use hawdb_storage::relational::{
            RelationalComparisonOp, RelationalPredicate, RelationalUpdateAssignment,
            RelationalUpdateValue,
        };
        let (_, store) = relational_mvcc_fixture();
        let schema = store.relational_state.table_schema("rows").unwrap();
        let equal = |column: &str, value| RelationalPredicate::Compare {
            column: column.into(),
            op: RelationalComparisonOp::Eq,
            value,
        };
        let point = equal("id", RelationalValue::BigInt(1));
        let other = equal("id", RelationalValue::BigInt(2));
        let residual = equal("body", RelationalValue::Text("missing".into()));
        let and = |left, right| RelationalPredicate::And(Box::new(left), Box::new(right));
        let or = |left, right| RelationalPredicate::Or(Box::new(left), Box::new(right));
        for predicate in [
            point.clone(),
            and(point.clone(), point.clone()),
            and(residual.clone(), point.clone()),
            and(point.clone(), or(residual.clone(), other.clone())),
        ] {
            assert_eq!(
                relational_predicate_primary_key(schema, &predicate),
                Some(RelationalKey(vec![RelationalValue::BigInt(1)]))
            );
        }
        for predicate in [
            residual.clone(),
            or(point.clone(), other.clone()),
            RelationalPredicate::Not(Box::new(point.clone())),
            and(point.clone(), other),
            equal("id", RelationalValue::Null),
            equal("id", RelationalValue::Text("1".into())),
            RelationalPredicate::Compare {
                column: "id".into(),
                op: RelationalComparisonOp::Lt,
                value: RelationalValue::BigInt(2),
            },
        ] {
            assert_eq!(relational_predicate_primary_key(schema, &predicate), None);
        }
        let mut composite = schema.clone();
        composite.primary_key = vec!["body".into(), "id".into()];
        assert_eq!(relational_predicate_primary_key(&composite, &point), None);
        assert_eq!(
            relational_predicate_primary_key(&composite, &and(point.clone(), residual)),
            Some(RelationalKey(vec![
                RelationalValue::Text("missing".into()),
                RelationalValue::BigInt(1)
            ]))
        );
        for (column, broad) in [("id", true), ("body", false)] {
            let transaction = RelationalTransaction {
                writes: vec![RelationalWrite::UpdateWhere {
                    table: "rows".into(),
                    assignments: vec![RelationalUpdateAssignment {
                        column: column.into(),
                        value: RelationalUpdateValue::Column(column.into()),
                    }],
                    predicate: point.clone(),
                }],
            };
            let mut writes = VersionWriteSet::default();
            collect_relational_version_writes(&mut writes, &transaction, &store.relational_state)
                .unwrap();
            assert_eq!(writes.len(), 1);
            assert_eq!(writes.contains_key(&VersionKey::Database), broad);
        }
    }

    #[test]
    fn relational_mvcc_unique_insert_intents_are_bounded_and_mixed_writes_stay_broad() {
        use hawdb_storage::relational::{
            relational_unique_index_name, RelationalColumnSchema, RelationalIndexSchema,
            RelationalInsertMode, RelationalRow, RelationalScalarType, RelationalTableSchema,
        };
        let mut catalog = Catalog::default();
        let mut store = GraphStore::default();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                        materialized_view: None,
                        name: "rows".into(),
                        columns: vec![
                            RelationalColumnSchema {
                                name: "id".into(),
                                scalar_type: RelationalScalarType::BigInt,
                                nullable: false,
                                default: None,
                            },
                            RelationalColumnSchema {
                                name: "body".into(),
                                scalar_type: RelationalScalarType::Text,
                                nullable: true,
                                default: None,
                            },
                        ],
                        primary_key: vec!["id".into()],
                        unique_constraints: vec![vec!["body".into()]],
                        foreign_keys: Vec::new(),
                        indexes: vec![RelationalIndexSchema {
                            name: "declared_unique".into(),
                            columns: vec!["body".into()],
                            included_columns: Vec::new(),
                            unique: true,
                            predicate: None,
                        }],
                    })],
                },
            )
            .unwrap();
        let insert = |value| RelationalWrite::Insert {
            table: "rows".into(),
            rows: vec![RelationalRow::new(vec![RelationalValue::BigInt(1), value])],
            mode: RelationalInsertMode::Error,
        };
        let transaction = RelationalTransaction {
            writes: vec![insert(RelationalValue::Text("key".into()))],
        };
        let collect = |writes: &mut VersionWriteSet, transaction: &RelationalTransaction| {
            collect_relational_version_writes(writes, transaction, &store.relational_state)
        };
        let mut writes = VersionWriteSet::default();
        collect(&mut writes, &transaction).unwrap();
        assert_eq!(writes.len(), 3);
        assert!(!writes.contains_key(&VersionKey::Database));
        for index in [relational_unique_index_name(0), "declared_unique".into()] {
            assert!(writes.contains_key(&VersionKey::RelationalIndex {
                table: "rows".into(),
                index,
                key: RelationalKey(vec![RelationalValue::Text("key".into())]),
            }));
        }
        let mut bounded = VersionWriteSet::new(2);
        assert!(collect(&mut bounded, &transaction)
            .unwrap_err()
            .to_string()
            .contains("2-entry limit"));
        assert_eq!(bounded.len(), 2);
        let mut byte_bounded = VersionWriteSet::with_limits(100, 1);
        assert!(collect(&mut byte_bounded, &transaction).is_err());
        assert!(byte_bounded.is_empty());
        let mut nullable = VersionWriteSet::default();
        collect(
            &mut nullable,
            &RelationalTransaction {
                writes: vec![insert(RelationalValue::Null)],
            },
        )
        .unwrap();
        assert_eq!(nullable.len(), 1);
        for destructive in [
            relational_mvcc_insert(1, "replacement"),
            relational_mvcc_delete(1),
        ] {
            for first in [false, true] {
                let pure = insert(RelationalValue::Text("new".into()));
                let transaction = RelationalTransaction {
                    writes: if first {
                        vec![destructive.clone(), pure]
                    } else {
                        vec![pure, destructive.clone()]
                    },
                };
                let mut broad = VersionWriteSet::default();
                collect(&mut broad, &transaction).unwrap();
                assert_eq!(broad.len(), 1);
                assert!(broad.contains_key(&VersionKey::Database));
            }
        }
    }

    #[test]
    fn relational_mvcc_incoming_foreign_keys_keep_destructive_writes_broad() {
        use hawdb_storage::relational::{
            RelationalForeignKeySchema, RelationalInsertMode, RelationalReferentialAction,
        };
        let (mut catalog, mut store) = relational_mvcc_fixture();
        let mut child = store.relational_state.table_schema("rows").unwrap().clone();
        child.name = "children".into();
        child.foreign_keys.push(RelationalForeignKeySchema {
            columns: vec!["id".into()],
            referenced_table: "rows".into(),
            referenced_columns: vec!["id".into()],
            on_delete: RelationalReferentialAction::Cascade,
            on_update: RelationalReferentialAction::Cascade,
        });
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(child)],
                },
            )
            .unwrap();
        let mut pure = relational_mvcc_insert(3, "new");
        if let RelationalWrite::Insert { mode, .. } = &mut pure {
            *mode = RelationalInsertMode::Error;
        }
        let mut writes = VersionWriteSet::default();
        collect_relational_version_writes(
            &mut writes,
            &RelationalTransaction {
                writes: vec![pure.clone()],
            },
            &store.relational_state,
        )
        .unwrap();
        assert_eq!(writes.len(), 1);
        assert!(!writes.contains_key(&VersionKey::Database));
        for destructive in [
            relational_mvcc_delete(1),
            relational_mvcc_insert(1, "replacement"),
        ] {
            for first in [false, true] {
                let transaction = RelationalTransaction {
                    writes: if first {
                        vec![destructive.clone(), pure.clone()]
                    } else {
                        vec![pure.clone(), destructive.clone()]
                    },
                };
                let mut broad = VersionWriteSet::default();
                collect_relational_version_writes(
                    &mut broad,
                    &transaction,
                    &store.relational_state,
                )
                .unwrap();
                assert_eq!(broad.len(), 1);
                assert!(broad.contains_key(&VersionKey::Database));
            }
        }
    }

    #[test]
    fn relational_mvcc_unique_identity_budget_rejects_before_publication() {
        use hawdb_storage::relational::{
            RelationalIndexSchema, RelationalInsertMode, RelationalRow,
        };
        let (mut catalog, mut store) = relational_mvcc_fixture();
        let mut schema = store.relational_state.table_schema("rows").unwrap().clone();
        schema.name = "indexed_rows".into();
        schema.indexes.push(RelationalIndexSchema {
            name: "i".repeat(4096),
            columns: vec!["body".into()],
            included_columns: Vec::new(),
            unique: true,
            predicate: None,
        });
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(schema)],
                },
            )
            .unwrap();
        let epoch = store.commit_epoch();
        let stamps = store.version_index.len();
        let error = store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "indexed_rows".into(),
                        rows: (0..4096)
                            .map(|id| {
                                RelationalRow::new(vec![
                                    RelationalValue::BigInt(id),
                                    RelationalValue::Text(format!("key-{id}")),
                                ])
                            })
                            .collect(),
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("16777216-byte estimated payload limit"),
            "{error}"
        );
        assert_eq!(store.commit_epoch(), epoch);
        assert_eq!(store.version_index.len(), stamps);
        assert!(store
            .relational_state
            .row(
                "indexed_rows",
                &RelationalKey(vec![RelationalValue::BigInt(0)])
            )
            .is_none());
    }

    #[test]
    fn relational_mvcc_intents_survive_net_zero_changes_and_absent_deletion() {
        for absent in [false, true] {
            let (mut catalog, mut store) = relational_mvcc_fixture();
            let first = store.begin_mutation_transaction(&catalog);
            let stale = store.begin_mutation_transaction(&catalog);
            let id = if absent { 7 } else { 1 };
            let writes = if absent {
                vec![relational_mvcc_delete(id)]
            } else {
                vec![
                    relational_mvcc_insert(id, "temporary"),
                    relational_mvcc_insert(id, "original"),
                ]
            };
            store
                .commit_mutation_transaction_and_relational(
                    &mut catalog,
                    first,
                    RelationalTransaction { writes },
                    MutationLimits::default(),
                )
                .unwrap();
            let epoch = store.commit_epoch();
            let version_key = VersionKey::RelationalRow {
                table: "rows".into(),
                primary_key: RelationalKey(vec![RelationalValue::BigInt(id)]),
            };
            let stamp = store.version_index.stamp(&version_key).unwrap();
            assert_eq!(stamp.commit_epoch, epoch);
            assert_eq!(
                stamp.disposition,
                if absent {
                    hawdb_storage::version::VersionDisposition::Tombstone
                } else {
                    hawdb_storage::version::VersionDisposition::Live
                }
            );
            let error = store
                .commit_mutation_transaction_and_relational(
                    &mut catalog,
                    stale,
                    RelationalTransaction {
                        writes: vec![relational_mvcc_insert(id, "must-not-publish")],
                    },
                    MutationLimits::default(),
                )
                .unwrap_err();
            assert!(error.is_retryable_transaction_conflict());
            assert_eq!(store.commit_epoch(), epoch);
            let row = store
                .relational_state
                .row("rows", &RelationalKey(vec![RelationalValue::BigInt(id)]));
            if absent {
                assert!(row.is_none());
            } else {
                assert_eq!(
                    row.unwrap().values()[1],
                    RelationalValue::Text("original".into())
                );
            }
        }
    }

    #[test]
    fn relational_mvcc_disjoint_explicit_deletes_and_bounded_intent_collection() {
        let (mut catalog, mut store) = relational_mvcc_fixture();
        let first = store.begin_mutation_transaction(&catalog);
        let second = store.begin_mutation_transaction(&catalog);
        for (tx, id) in [(first, 1), (second, 2)] {
            store
                .commit_mutation_transaction_and_relational(
                    &mut catalog,
                    tx,
                    RelationalTransaction {
                        writes: vec![relational_mvcc_delete(id)],
                    },
                    MutationLimits::default(),
                )
                .unwrap();
        }
        for id in [1, 2] {
            assert!(store
                .relational_state
                .row("rows", &RelationalKey(vec![RelationalValue::BigInt(id)]))
                .is_none());
        }
        let mut bounded = VersionWriteSet::new(1);
        let error = collect_relational_version_writes(
            &mut bounded,
            &RelationalTransaction {
                writes: vec![
                    relational_mvcc_insert(1, "a"),
                    relational_mvcc_delete(1),
                    relational_mvcc_insert(2, "b"),
                ],
            },
            &store.relational_state,
        )
        .unwrap_err();
        assert!(error.to_string().contains("1-entry limit"));
        assert_eq!(bounded.len(), 1);
        assert_eq!(
            bounded.iter().next().unwrap().1.disposition,
            hawdb_storage::version::VersionDisposition::Tombstone
        );
        let mut byte_bounded = VersionWriteSet::with_limits(100, 1);
        let error = collect_relational_version_writes(
            &mut byte_bounded,
            &RelationalTransaction {
                writes: vec![relational_mvcc_insert(3, "a")],
            },
            &store.relational_state,
        )
        .unwrap_err();
        assert!(error.to_string().contains("1-byte estimated payload limit"));
        assert!(byte_bounded.is_empty());
        let epoch = store.commit_epoch();
        store.relational_mutation_limits.max_rows = NonZeroUsize::new(1).unwrap();
        let error = store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        relational_mvcc_insert(3, "a"),
                        relational_mvcc_insert(4, "b"),
                    ],
                },
            )
            .unwrap_err();
        assert!(error.to_string().contains("max_rows 1"));
        assert_eq!(store.commit_epoch(), epoch);
        assert!(store
            .relational_state
            .row("rows", &RelationalKey(vec![RelationalValue::BigInt(3)]))
            .is_none());
    }

    #[test]
    fn relational_mvcc_default_byte_budget_rejects_before_publication() {
        let (mut catalog, mut store) = relational_mvcc_fixture();
        // Repeated table identity dominates the footprint while row count and
        // relational payload remain comfortably within their own admissions.
        let table = "t".repeat(4096);
        let mut schema = store.relational_state.table_schema("rows").unwrap().clone();
        schema.name = table.clone();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(schema)],
                },
            )
            .unwrap();
        let epoch = store.commit_epoch();
        let stamps = store.version_index.len();
        let rows = (0..4096)
            .map(|id| {
                hawdb_storage::relational::RelationalRow::new(vec![
                    RelationalValue::BigInt(id),
                    RelationalValue::Text("a".into()),
                ])
            })
            .collect();
        let error = store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: table.clone(),
                        rows,
                        mode: hawdb_storage::relational::RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("16777216-byte estimated payload limit"),
            "{error}"
        );
        assert_eq!(store.commit_epoch(), epoch);
        assert_eq!(store.version_index.len(), stamps);
        assert!(store
            .relational_state
            .row(&table, &RelationalKey(vec![RelationalValue::BigInt(0)]))
            .is_none());
    }

    #[test]
    fn append_version_footprint_is_deduplicated_bounded_and_opaque_safe() {
        let transaction = AppendTransaction {
            writes: vec![
                AppendWrite::Append {
                    table: "a".into(),
                    rows: Vec::new(),
                },
                AppendWrite::AppendGenerated {
                    table: "a".into(),
                    rows: Vec::new(),
                },
                AppendWrite::Append {
                    table: "b".into(),
                    rows: Vec::new(),
                },
            ],
        };
        let mut writes = VersionWriteSet::new(2);
        collect_append_version_writes(&mut writes, &transaction).unwrap();
        assert_eq!(writes.len(), 2);
        assert!(writes.contains_key(&VersionKey::AppendTable("a".into())));
        assert!(writes.contains_key(&VersionKey::AppendTable("b".into())));
        let mut bounded = VersionWriteSet::new(1);
        assert!(collect_append_version_writes(&mut bounded, &transaction)
            .unwrap_err()
            .to_string()
            .contains("1-entry limit"));
        assert_eq!(bounded.len(), 1);
        let mut opaque = VersionWriteSet::default();
        collect_version_writes(
            &mut opaque,
            &[WalOp::Append {
                record: Arc::from([]),
            }],
            &mut BTreeMap::new(),
            &crate::cow::CowRelMap::default(),
        )
        .unwrap();
        assert!(opaque.contains_key(&VersionKey::Database));
    }

    #[test]
    fn append_sequence_exhaustion_remains_structured_at_the_facade_boundary() {
        let error = map_append_staging_error(
            hawdb_storage::append_table::AppendTableError::SequenceExhausted {
                table: "events".to_string(),
                watermark: i64::MAX,
                requested: 1,
            },
        );

        assert!(matches!(
            error,
            HawDBError::AppendSequenceExhausted {
                table,
                watermark: i64::MAX,
                requested: 1,
            } if table == "events"
        ));
    }

    #[test]
    fn append_constraint_schema_and_admission_errors_remain_typed_on_autocommit() {
        use hawdb_storage::append_table::AppendTableError;

        let constraint =
            map_append_staging_error(AppendTableError::Constraint("duplicate key".into()));
        assert!(matches!(
            constraint,
            HawDBError::Constraint {
                surface: hawdb_core::RelationalErrorSurface::Storage,
                ref message,
            } if message == "append constraint violation: duplicate key"
        ));
        assert!(!constraint.is_retryable());

        let schema = map_append_staging_error(AppendTableError::Schema("wrong type".into()));
        assert!(matches!(
            schema,
            HawDBError::Schema {
                surface: hawdb_core::RelationalErrorSurface::Storage,
                ref message,
            } if message == "append schema error: wrong type"
        ));
        assert!(!schema.is_retryable());

        let admission = map_append_staging_error(AppendTableError::Admission(
            "transaction contains 5 rows, exceeding max_rows 4".into(),
        ));
        assert!(matches!(
            admission,
            HawDBError::ResourceBudgetExceeded(ref budget)
                if !budget.retryable
                    && budget.resource == hawdb_core::ResourceBudgetKind::WorkUnits
                    && budget.message == "append admission failed: transaction contains 5 rows, exceeding max_rows 4"
        ));
    }

    #[test]
    fn relational_predicate_pk_and_version_tables_handle_inline_and_spill() {
        use hawdb_storage::relational::{
            RelationalColumnSchema, RelationalComparisonOp, RelationalPredicate,
            RelationalScalarType, RelationalTableSchema, RelationalValue,
        };
        let make_schema = |pk_count: usize| RelationalTableSchema {
            name: "t".into(),
            columns: (0..pk_count)
                .map(|i| RelationalColumnSchema {
                    name: format!("c{i}"),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                })
                .collect(),
            primary_key: (0..pk_count).map(|i| format!("c{i}")).collect(),
            unique_constraints: Vec::new(),
            indexes: Vec::new(),
            foreign_keys: Vec::new(),
            materialized_view: None,
        };
        let eq_pred = |i: usize| RelationalPredicate::Compare {
            column: format!("c{i}"),
            op: RelationalComparisonOp::Eq,
            value: RelationalValue::BigInt(i as i64),
        };
        let and_chain = |n: usize| {
            let mut pred = eq_pred(0);
            for i in 1..n {
                pred = RelationalPredicate::And(Box::new(pred), Box::new(eq_pred(i)));
            }
            pred
        };

        // Inline PK (<= 4) and deep AND chain (> 8) spilling pending stack.
        let schema_small = make_schema(2);
        let pred_small = and_chain(2);
        assert!(relational_predicate_has_primary_key(
            &schema_small,
            &pred_small
        ));
        assert_eq!(
            relational_predicate_primary_key(&schema_small, &pred_small),
            Some(RelationalKey(vec![
                RelationalValue::BigInt(0),
                RelationalValue::BigInt(1),
            ]))
        );

        // OR never yields a bound key.
        let or_pred = RelationalPredicate::Or(Box::new(eq_pred(0)), Box::new(eq_pred(1)));
        assert!(!relational_predicate_has_primary_key(
            &schema_small,
            &or_pred
        ));
        assert_eq!(
            relational_predicate_primary_key(&schema_small, &or_pred),
            None
        );

        // Spill PK (> 4) and pending stack (> 8).
        let schema_wide = make_schema(10);
        let pred_wide = and_chain(10);
        assert!(relational_predicate_has_primary_key(
            &schema_wide,
            &pred_wide
        ));
        assert_eq!(
            relational_predicate_primary_key(&schema_wide, &pred_wide),
            Some(RelationalKey(
                (0..10).map(|i| RelationalValue::BigInt(i as i64)).collect()
            ))
        );

        // VersionTables inline -> BTreeMap spill past 6 tables.
        let mut tables = VersionTables::new();
        let names = ["t0", "t1", "t2", "t3", "t4", "t5", "t6", "t7"];
        for (i, name) in names.iter().enumerate() {
            tables.insert(
                name,
                RelationalVersionTable {
                    columns: i + 1,
                    primary_positions: SmallPkPositions::from_slice(&[0]),
                    unique_indexes: Vec::new(),
                    cross_row_constraints: false,
                    preserves_constraint_keys: true,
                },
            );
        }
        assert!(matches!(tables, VersionTables::Map(_)));
        for (i, name) in names.iter().enumerate() {
            assert_eq!(tables.get(name).unwrap().columns, i + 1);
        }
        tables.get_mut("t0").unwrap().preserves_constraint_keys = false;
        assert!(!tables.get("t0").unwrap().preserves_constraint_keys);

        let small_pk = SmallPkPositions::from_schema(&make_schema(4)).unwrap();
        assert!(matches!(small_pk, SmallPkPositions::Inline { len: 4, .. }));
        assert_eq!(small_pk.as_slice(), &[0, 1, 2, 3]);
        let wide_pk = SmallPkPositions::from_schema(&make_schema(6)).unwrap();
        assert!(matches!(wide_pk, SmallPkPositions::Heap(_)));
        assert_eq!(wide_pk.as_slice(), &[0, 1, 2, 3, 4, 5]);
    }

    #[test]
    fn collect_relational_version_writes_deduplicates_and_enforces_limits_with_borrowed_rows() {
        use hawdb_storage::relational::{
            RelationalColumnSchema, RelationalComparisonOp, RelationalInsertMode,
            RelationalPredicate, RelationalRow, RelationalScalarType, RelationalState,
            RelationalTableSchema, RelationalTransaction, RelationalWrite,
        };

        let mut state = RelationalState::default();
        let make_table = |name: &str, pk_cols: usize| RelationalTableSchema {
            name: name.to_owned(),
            columns: (0..pk_cols.max(2))
                .map(|i| RelationalColumnSchema {
                    name: format!("c{i}"),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                })
                .collect(),
            primary_key: (0..pk_cols).map(|i| format!("c{i}")).collect(),
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
            materialized_view: None,
        };
        let create = RelationalTransaction {
            writes: vec![
                RelationalWrite::CreateTable(make_table("narrow", 2)),
                RelationalWrite::CreateTable(make_table("wide", 6)),
            ],
        };
        state = state
            .stage_transaction(create, Default::default(), Default::default())
            .unwrap();

        let pk_pred = |n: usize| {
            let mut iter = (0..n).map(|i| RelationalPredicate::Compare {
                column: format!("c{i}"),
                op: RelationalComparisonOp::Eq,
                value: RelationalValue::BigInt(i as i64),
            });
            let first = iter.next().unwrap();
            iter.fold(first, |left, right| {
                RelationalPredicate::And(Box::new(left), Box::new(right))
            })
        };

        // Insert + UpdateWhere + DeleteWhere on the exact same narrow PK deduplicate
        // to one entry whose final disposition is Tombstone.
        let dup_tx = RelationalTransaction {
            writes: vec![
                RelationalWrite::Insert {
                    table: "narrow".to_owned(),
                    mode: RelationalInsertMode::Error,
                    rows: vec![RelationalRow::new(vec![
                        RelationalValue::BigInt(0),
                        RelationalValue::BigInt(1),
                    ])],
                },
                RelationalWrite::UpdateWhere {
                    table: "narrow".to_owned(),
                    predicate: pk_pred(2),
                    assignments: Vec::new(),
                },
                RelationalWrite::DeleteWhere {
                    table: "narrow".to_owned(),
                    predicate: pk_pred(2),
                },
            ],
        };
        let mut writes = VersionWriteSet::new(1);
        collect_relational_version_writes(&mut writes, &dup_tx, &state).unwrap();
        assert_eq!(writes.len(), 1);
        let (narrow_key, narrow_entry) = writes.iter().next().unwrap();
        assert_eq!(narrow_entry.disposition, VersionDisposition::Tombstone);
        let VersionKey::RelationalRow { table, .. } = narrow_key else {
            panic!("expected VersionKey::RelationalRow");
        };
        assert!(Arc::ptr_eq(table, state.table_name_arc("narrow").unwrap()));
        assert!(state.table_name_arc("missing").is_none());

        // Wide PK (> 4 columns) falls back cleanly and enforces duplicate handling too.
        let wide_tx = RelationalTransaction {
            writes: vec![
                RelationalWrite::Insert {
                    table: "wide".to_owned(),
                    mode: RelationalInsertMode::Error,
                    rows: vec![RelationalRow::new(
                        (0..6).map(|i| RelationalValue::BigInt(i as i64)).collect(),
                    )],
                },
                RelationalWrite::DeleteByPrimaryKey {
                    table: "wide".to_owned(),
                    keys: vec![RelationalKey(
                        (0..6).map(|i| RelationalValue::BigInt(i as i64)).collect(),
                    )],
                },
            ],
        };
        let mut wide_writes = VersionWriteSet::new(1);
        collect_relational_version_writes(&mut wide_writes, &wide_tx, &state).unwrap();
        assert_eq!(wide_writes.len(), 1);
        let (wide_key, wide_entry) = wide_writes.iter().next().unwrap();
        assert_eq!(wide_entry.disposition, VersionDisposition::Tombstone);
        let VersionKey::RelationalRow { table, .. } = wide_key else {
            panic!("expected VersionKey::RelationalRow");
        };
        assert!(Arc::ptr_eq(table, state.table_name_arc("wide").unwrap()));

        // Second distinct narrow row fails atomically on max_entries = 1.
        let two_distinct = RelationalTransaction {
            writes: vec![RelationalWrite::DeleteByPrimaryKey {
                table: "narrow".to_owned(),
                keys: vec![
                    RelationalKey(vec![RelationalValue::BigInt(0), RelationalValue::BigInt(1)]),
                    RelationalKey(vec![RelationalValue::BigInt(2), RelationalValue::BigInt(3)]),
                ],
            }],
        };
        let mut bounded = VersionWriteSet::new(1);
        assert!(collect_relational_version_writes(&mut bounded, &two_distinct, &state).is_err());
        assert_eq!(bounded.len(), 1);

        // Tiny byte budget rejects without inserting.
        let mut byte_bounded = VersionWriteSet::with_limits(10, 1);
        assert!(collect_relational_version_writes(&mut byte_bounded, &dup_tx, &state).is_err());
        assert!(byte_bounded.is_empty());
        assert_eq!(byte_bounded.estimated_bytes(), 0);
    }

    #[test]
    fn graph_commit_existence_checks_skip_large_property_clones() {
        let dir = std::env::temp_dir().join(format!(
            "hawdb-graph-commit-exists-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnCheckpoint,
            WalReplayConfig {
                residency_mode: StorageResidencyMode::OutOfCore,
                ..WalReplayConfig::default()
            },
        )
        .unwrap();
        let big = "y".repeat(64 * 1024);
        let src = store
            .create_node(&mut catalog, "Src", BTreeMap::new())
            .unwrap();
        let dst = store
            .create_node(
                &mut catalog,
                "Dst",
                BTreeMap::from([("payload".into(), Value::String(big.clone()))]),
            )
            .unwrap();
        let rel = store
            .create_relationship(
                &mut catalog,
                src,
                dst,
                "LINK",
                BTreeMap::from([("payload".into(), Value::String(big))]),
            )
            .unwrap();

        // Resident relationship existence check skips cloning the 64 KiB payload.
        let obs = crate::test_allocator::AllocationObservation::start_all();
        assert!(relationship_exists_for_update(&store, rel).unwrap());
        let res_stats = obs.finish_stats();
        assert_eq!(
            res_stats.allocations, 0,
            "resident check allocated: {res_stats:?}"
        );
        assert!(!relationship_exists_for_update(&store, RelId(999_999)).unwrap());

        // Out-of-core canonical relationship check skips decoding the 64 KiB property map
        // compared to relationship_owned (only reading the cached segment buffer once).
        store.checkpoint(&catalog).unwrap();
        assert!(store.is_out_of_core());
        assert!(relationship_exists_for_update(&store, rel).unwrap());
        let obs = crate::test_allocator::AllocationObservation::start_all();
        assert!(relationship_exists_for_update(&store, rel).unwrap());
        let ooc_exists_stats = obs.finish_stats();
        let obs = crate::test_allocator::AllocationObservation::start_all();
        assert!(store.relationship_owned(rel).unwrap().is_some());
        let ooc_owned_stats = obs.finish_stats();
        assert!(
            ooc_exists_stats.allocations < ooc_owned_stats.allocations
                && ooc_exists_stats.allocated_bytes + 64 * 1024 <= ooc_owned_stats.allocated_bytes,
            "ooc check did not skip 64 KiB property decode: exists={ooc_exists_stats:?} owned={ooc_owned_stats:?}"
        );

        // Missing relationship still fails with the exact update error.
        let err = store
            .commit_mutations(
                &mut catalog,
                vec![GraphMutation::SetEntityProperties(vec![
                    EntityPropertyUpdate {
                        entity: MutationEntity::Relationship(RelId(999_999)),
                        assignments: vec![("k".into(), Value::Int(1))],
                    },
                ])],
            )
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("does not exist") || err.contains("disappeared"),
            "unexpected error: {err}"
        );

        // Tombstoned relationship reports absent.
        store
            .commit_mutations(
                &mut catalog,
                vec![GraphMutation::DeleteRelationshipTargetNodes(
                    RelationshipTargetNodeDelete {
                        source_label: "Src".into(),
                        source_filter: None,
                        rel_type: "LINK".into(),
                        rel_filter: None,
                        target_label: "Dst".into(),
                        target_filter: None,
                        detach: true,
                    },
                )],
            )
            .unwrap();
        assert!(!relationship_exists_for_update(&store, rel).unwrap());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
