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

//! Bounded, resumable chunked backfill for SQL search indexes on large tables.

use super::Database;
use crate::error::{HawDBError, Result};
use hawdb_sql::{prepare_postgres_sql, SqlStatement};
use hawdb_storage::relational::{
    search_index_backfill_key, RelationalMutationLimits, RelationalTransaction, RelationalWrite,
};

/// Default source rows processed per chunked search index backfill transaction.
pub const DEFAULT_SEARCH_INDEX_BACKFILL_CHUNK_ROWS: usize = 500;
/// Default deterministic per-chunk work budget (row/term units) recorded in WAL
/// so live execution and WAL replay stop at the exact same source key boundary.
pub const DEFAULT_SEARCH_INDEX_BACKFILL_CHUNK_WORK_UNITS: usize = 50_000;

/// Options controlling one chunk of a resumable search index backfill.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchIndexBackfillOptions {
    /// Maximum source rows to backfill in one committed transaction.
    pub chunk_rows: usize,
    /// Maximum deterministic work units (3 + 2 * distinct_terms per document)
    /// per committed chunk. Capped at half the default mutation row budget.
    pub chunk_work_units: usize,
}

impl Default for SearchIndexBackfillOptions {
    fn default() -> Self {
        Self {
            chunk_rows: DEFAULT_SEARCH_INDEX_BACKFILL_CHUNK_ROWS,
            chunk_work_units: DEFAULT_SEARCH_INDEX_BACKFILL_CHUNK_WORK_UNITS,
        }
    }
}

/// Progress reported by a chunked search index backfill step or full run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchIndexBackfillProgress {
    /// Search index relation name.
    pub index: String,
    /// Source rows backfilled by this call (or total across chunks for
    /// [`Database::create_search_index_chunked`]).
    pub rows_backfilled: usize,
    /// Number of backfill chunk transactions committed by this call.
    pub chunks_committed: usize,
    /// `true` once the backfill cursor has been removed and `text_search` can
    /// serve the index.
    pub completed: bool,
}

impl Database {
    /// Creates a SQL search index definition without running a single-transaction
    /// backfill over existing rows, seeding a persistent backfill cursor so
    /// [`Self::backfill_search_index_chunk`] can populate the index in bounded
    /// resumable chunks.
    ///
    /// Requires a writable database. Sparse authoritative row-page staging
    /// cannot apply this DDL. Create and advance the index in materialized mode.
    ///
    /// Returns the created (or existing, under `IF NOT EXISTS`) index name.
    pub fn create_search_index_deferred(&mut self, sql: &str) -> Result<String> {
        self.ensure_writable()?;
        let prepared = prepare_postgres_sql(sql)?;
        let SqlStatement::CreateSearchIndex(create) = &prepared.statement else {
            return Err(HawDBError::Semantic(
                "create_search_index_deferred requires a CREATE SEARCH INDEX statement".into(),
            ));
        };
        let index_name = create.name.name.clone();
        let compiled = {
            let runtime = self.runtime.get()?;
            hawdb_relational::compile_relational_statement_sql(
                sql,
                &[],
                runtime.store.relational_state(),
            )?
        };
        let mut writes = Vec::with_capacity(compiled.writes.len());
        for write in compiled.writes {
            match write {
                RelationalWrite::CreateTable(mut schema) if schema.search_index().is_some() => {
                    if let Some(view) = schema.materialized_view.as_deref_mut()
                        && let Some(spec) = view.search.as_mut()
                    {
                        spec.backfill_pending = true;
                    }
                    writes.push(RelationalWrite::CreateSearchIndexDeferred(schema));
                }
                other => writes.push(other),
            }
        }
        if writes.is_empty() {
            // `IF NOT EXISTS` matched an existing search index.
            return Ok(index_name);
        }
        let transaction = RelationalTransaction { writes };
        self.runtime
            .commit_with_live_headroom(transaction, None, false, |branch_runtime, tx| {
                branch_runtime
                    .store
                    .commit_relational_transaction_with_live_headroom(
                        &mut branch_runtime.catalog,
                        tx,
                    )
            })?
            .committed()?;
        self.complete_required_relational_row_checkpoint("deferred search index create")?;
        Ok(index_name)
    }

    /// Returns whether `index` has an unfinished chunked backfill cursor.
    pub fn search_index_backfill_pending(&mut self, index: &str) -> Result<bool> {
        let runtime = self.runtime.get()?;
        let state = runtime.store.relational_state();
        let Some(schema) = state.table_schema(index) else {
            return Err(HawDBError::Semantic(format!(
                "unknown search index {index}"
            )));
        };
        let Some(spec) = schema.search_index() else {
            return Err(HawDBError::Semantic(format!(
                "{index} is not a search index"
            )));
        };
        if spec.backfill_pending {
            return Ok(true);
        }
        let backfill_key = search_index_backfill_key();
        if !state.canonical_row_metadata_only() {
            return Ok(state.row(index, &backfill_key).is_some());
        }
        let reader = runtime
            .store
            .open_relational_row_snapshot_reader()?
            .ok_or_else(|| {
                HawDBError::StorageIntegrity(
                    "out-of-core search index backfill check requires a row snapshot".into(),
                )
            })?;
        let mut hydration = hawdb_storage::relational::RelationalHydrationBudget::default();
        let task = hawdb_core::RuntimeTaskContext::default();
        let (row, _) = reader
            .point_projected(
                index,
                &backfill_key,
                &[0],
                hawdb_storage::relational::RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &task,
            )
            .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
        Ok(row.is_some())
    }

    /// Advances an in-progress deferred search index backfill by one bounded,
    /// durable chunk. Safe to call repeatedly across restarts, checkpoints, and
    /// concurrent source writes. Use a writable, materialized handle to resume
    /// from a sparse authoritative checkpoint.
    pub fn backfill_search_index_chunk(
        &mut self,
        index: &str,
        options: SearchIndexBackfillOptions,
    ) -> Result<SearchIndexBackfillProgress> {
        if options.chunk_rows == 0 || options.chunk_work_units == 0 {
            return Err(HawDBError::Semantic(
                "search index backfill chunk_rows and chunk_work_units must be positive".into(),
            ));
        }
        self.ensure_writable()?;
        if !self.search_index_backfill_pending(index)? {
            return Ok(SearchIndexBackfillProgress {
                index: index.to_owned(),
                rows_backfilled: 0,
                chunks_committed: 0,
                completed: true,
            });
        }
        let max_safe_work = RelationalMutationLimits::default().max_rows.get() / 2;
        let max_work_units = options.chunk_work_units.min(max_safe_work).max(1);
        let transaction = RelationalTransaction {
            writes: vec![RelationalWrite::BackfillSearchIndexChunk {
                table: index.to_owned(),
                max_rows: options.chunk_rows,
                max_work_units,
            }],
        };
        let summary = self
            .runtime
            .commit_with_live_headroom(transaction, None, false, |branch_runtime, tx| {
                branch_runtime
                    .store
                    .commit_relational_transaction_with_live_headroom(
                        &mut branch_runtime.catalog,
                        tx,
                    )
            })?
            .committed()?;
        self.complete_required_relational_row_checkpoint("search index backfill chunk")?;
        let rows_backfilled = summary
            .relational_mutation_outcomes
            .first()
            .map_or(0, |outcome| outcome.affected_rows);
        let completed = !self.search_index_backfill_pending(index)?;
        Ok(SearchIndexBackfillProgress {
            index: index.to_owned(),
            rows_backfilled,
            chunks_committed: 1,
            completed,
        })
    }

    /// Creates a SQL search index and backfills all existing rows across bounded
    /// resumable chunks until completion. The same write and residency
    /// requirements as [`Self::create_search_index_deferred`] apply.
    pub fn create_search_index_chunked(
        &mut self,
        sql: &str,
        options: SearchIndexBackfillOptions,
    ) -> Result<SearchIndexBackfillProgress> {
        if options.chunk_rows == 0 || options.chunk_work_units == 0 {
            return Err(HawDBError::Semantic(
                "search index backfill chunk_rows and chunk_work_units must be positive".into(),
            ));
        }
        let index = self.create_search_index_deferred(sql)?;
        let mut total_rows = 0usize;
        let mut chunks_committed = 0usize;
        while self.search_index_backfill_pending(&index)? {
            let step = self.backfill_search_index_chunk(&index, options)?;
            total_rows = total_rows.saturating_add(step.rows_backfilled);
            chunks_committed = chunks_committed.saturating_add(step.chunks_committed);
            if step.completed {
                break;
            }
        }
        Ok(SearchIndexBackfillProgress {
            index,
            rows_backfilled: total_rows,
            chunks_committed,
            completed: true,
        })
    }
}
