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

//! Streaming relational physical bulk writer: overflow extents, packed row
//! pages, bounded-fan-in external PK merge-sort, bottom-up B-tree indexes, and
//! cached foreign-key validation.

use super::{
    with_tmp_extension, OrderIndependentDigest, PhysicalBulkImportOptions, PhysicalBulkImportStage,
    PhysicalTableImportSummary, ScratchFileCustody, BULK_IMPORT_COMMIT_EPOCH,
    BULK_IMPORT_GENERATION,
};
use crate::cache::{SegmentCache, StoreId};
use crate::file_io::File;
use crate::io::read_exact_at;
use crate::relational::{
    encode_ordered_relational_key, encoded_row_len, protected_column_positions,
    relational_index_shadow_artifact_file, relational_index_shadow_manifest_generation_file,
    relational_row_page_artifact_file, relational_schema_digest, BulkTableRootInput,
    ImmutableRelationalRowPage, RelationalIndexGenerationArtifacts, RelationalIndexReadLimits,
    RelationalIndexRowSource, RelationalIndexShadowConfig, RelationalIndexShadowError,
    RelationalIndexShadowReader, RelationalIndexShadowWriter, RelationalKey,
    RelationalOverflowConfig, RelationalOverflowGenerationArtifacts,
    RelationalOverflowPublicationConfig, RelationalOverflowRootReader, RelationalRow,
    RelationalRowPageEntry, RelationalRowPageGenerationArtifacts, RelationalRowPageId,
    RelationalRowPageLimits, RelationalRowPagePublicationConfig, RelationalRowPageRootDescriptor,
    RelationalRowPageRootReader, RelationalScalarType, RelationalState, RelationalTableSchema,
    RelationalValue, StreamingOverflowBulkWriter, StreamingRowPageBulkWriter,
    ROW_PAGE_HEADER_BYTES, ROW_SLOT_BYTES,
};
use hawdb_core::{HawDBError, Result};
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::io::{BufReader, BufWriter, Read, Write};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const SORT_RUN_SUBDIR_NAME: &str = ".bulk-sort-runs";
const SORT_RUN_IO_BUFFER_BYTES: usize = 64 * 1024;
const SORT_RUN_PAGE_TARGET_BYTES: usize = 64 * 1024;
const SORT_RUN_HEADER: &[u8; 8] = b"HWBSR002";
const MAX_SORT_MERGE_FAN_IN: usize = 32;
const FK_VALIDATION_CACHE_BYTES: u64 = 64 * 1024 * 1024;

/// Completed relational generation-1 physical artifacts ready for manifest sealing.
#[derive(Debug)]
pub struct RelationalBulkOutput {
    pub(crate) stage: Arc<PhysicalBulkImportStage>,
    pub(crate) overflow_artifacts: RelationalOverflowGenerationArtifacts,
    pub(crate) row_artifacts: RelationalRowPageGenerationArtifacts,
    pub(crate) index_artifacts: RelationalIndexGenerationArtifacts,
    pub(crate) overflow_extent_count: u64,
    pub(crate) overflow_extent_bytes: u64,
    pub(crate) index_root_count: usize,
    pub(crate) tables: BTreeMap<String, PhysicalTableImportSummary>,
}

struct RegisteredTableState {
    schema: RelationalTableSchema,
    schema_digest: Sha256Digest,
    column_count: NonZeroU32,
    primary_key_positions: Vec<usize>,
    protected_columns: BTreeSet<usize>,
    next_page_id: u64,
    last_row_id: i64,
    descriptors: Vec<RelationalRowPageRootDescriptor>,
    row_count: u64,
    digest: OrderIndependentDigest,
    written: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct PendingBulkPageSize {
    lower_key_bytes: usize,
    key_bytes: usize,
    row_bytes: usize,
    max_row_extent: usize,
}

impl PendingBulkPageSize {
    /// Exact encoded-page size check matching `ImmutableRelationalRowPage::encode`.
    /// Returns `None` when appending this row would violate codec/page limits or
    /// push a multi-row page past `target_page_bytes`.
    fn with_row(
        self,
        rows: usize,
        key_len: usize,
        row_len: usize,
        limits: RelationalRowPageLimits,
        target_page_bytes: usize,
    ) -> Option<Self> {
        if rows > limits.max_rows.get()
            || key_len > limits.max_key_bytes.get()
            || row_len > limits.max_row_bytes.get()
            || u32::try_from(rows).is_err()
            || u32::try_from(self.key_bytes).is_err()
            || u32::try_from(key_len).is_err()
            || u32::try_from(self.row_bytes).is_err()
            || u32::try_from(row_len).is_err()
            || limits.max_page_bytes.get() < ROW_PAGE_HEADER_BYTES
        {
            return None;
        }
        let lower_key_bytes = if rows == 1 {
            key_len
        } else {
            self.lower_key_bytes
        };
        let key_bytes = self.key_bytes.checked_add(key_len)?;
        let row_bytes = self.row_bytes.checked_add(row_len)?;
        let row_extent = key_len.checked_add(key_bytes)?.checked_add(row_bytes)?;
        let max_row_extent = self.max_row_extent.max(row_extent);
        let directory_bytes = rows.checked_mul(ROW_SLOT_BYTES)?;
        u32::try_from(directory_bytes).ok()?;
        let page_bytes = ROW_PAGE_HEADER_BYTES
            .checked_add(lower_key_bytes)?
            .checked_add(directory_bytes)?
            .checked_add(max_row_extent)?;
        let encoded_bytes = ROW_PAGE_HEADER_BYTES
            .checked_add(lower_key_bytes)?
            .checked_add(directory_bytes)?
            .checked_add(row_extent)?;
        if rows > 1 && encoded_bytes > target_page_bytes {
            return None;
        }
        (page_bytes <= limits.max_page_bytes.get()).then_some(Self {
            lower_key_bytes,
            key_bytes,
            row_bytes,
            max_row_extent,
        })
    }
}

/// Streams relational tables directly into generation-1 overflow, row-page, and
/// index artifacts with bounded memory and zero WAL / live-overlay overhead.
pub struct RelationalBulkWriter {
    directory: PathBuf,
    tables: BTreeMap<String, RegisteredTableState>,
    overflow_writer: StreamingOverflowBulkWriter,
    page_writer: StreamingRowPageBulkWriter,
    overflow_config: RelationalOverflowConfig,
    overflow_publication_config: RelationalOverflowPublicationConfig,
    row_page_config: RelationalRowPagePublicationConfig,
    index_shadow_config: RelationalIndexShadowConfig,
    sort_memory_bytes: usize,
    validate_foreign_keys: bool,
    table_ordinal: usize,
    poisoned: bool,
    // Declared last so `overflow_writer` and `page_writer` close their open
    // file handles before `PhysicalBulkImportStage::drop` runs on abort.
    stage: Arc<PhysicalBulkImportStage>,
}

impl RelationalBulkWriter {
    pub(crate) fn create(
        stage: Arc<PhysicalBulkImportStage>,
        schemas: &RelationalState,
        options: &PhysicalBulkImportOptions,
    ) -> Result<Self> {
        let directory = stage.staging_dir().to_path_buf();
        let mut tables = BTreeMap::new();
        for schema in schemas.table_schemas() {
            if schema.materialized_view.is_some() {
                return Err(HawDBError::Semantic(format!(
                    "physical bulk import does not support materialized view or search index table {}",
                    schema.name
                )));
            }
            if schema.name != "hawdb_schema_migrations"
                && schemas.rows(&schema.name).next().is_some()
            {
                return Err(HawDBError::Storage(format!(
                    "physical bulk import schema table {} must be empty",
                    schema.name
                )));
            }
            let schema_digest =
                relational_schema_digest(schema).map_err(HawDBError::from_storage_error)?;
            let column_count =
                NonZeroU32::new(u32::try_from(schema.columns.len()).map_err(|_| {
                    HawDBError::Storage(format!("table {} column count exceeds u32", schema.name))
                })?)
                .ok_or_else(|| {
                    HawDBError::Storage(format!("table {} has zero columns", schema.name))
                })?;
            let primary_key_positions = schema
                .primary_key
                .iter()
                .map(|name| {
                    schema.column_position(name).ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "table {} primary key references unknown column {name}",
                            schema.name
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let protected_columns =
                protected_column_positions(schema).map_err(HawDBError::from_storage_error)?;
            tables.insert(
                schema.name.clone(),
                RegisteredTableState {
                    schema: schema.clone(),
                    schema_digest,
                    column_count,
                    primary_key_positions,
                    protected_columns,
                    next_page_id: 1,
                    last_row_id: 0,
                    descriptors: Vec::new(),
                    row_count: 0,
                    digest: OrderIndependentDigest::default(),
                    written: false,
                },
            );
        }

        // Validate foreign-key schema shapes upfront so invalid DDL fails before
        // streaming rows.
        for schema in schemas.table_schemas() {
            for foreign in &schema.foreign_keys {
                validate_foreign_key_schema(schemas, schema, foreign)?;
            }
        }

        let overflow_writer = StreamingOverflowBulkWriter::create(
            &directory,
            Arc::clone(&stage),
            BULK_IMPORT_GENERATION,
            BULK_IMPORT_COMMIT_EPOCH,
            options.overflow_publication_config,
            options.overflow_config,
        )
        .map_err(HawDBError::from_storage_error)?;
        let page_writer = StreamingRowPageBulkWriter::create(
            &directory,
            Arc::clone(&stage),
            BULK_IMPORT_GENERATION,
            BULK_IMPORT_COMMIT_EPOCH,
            options.row_page_config,
        )
        .map_err(HawDBError::from_storage_error)?;
        Ok(Self {
            directory,
            tables,
            overflow_writer,
            page_writer,
            overflow_config: options.overflow_config,
            overflow_publication_config: options.overflow_publication_config,
            row_page_config: options.row_page_config,
            index_shadow_config: options.index_shadow_config,
            sort_memory_bytes: options.relational_sort_memory_bytes.get(),
            validate_foreign_keys: options.validate_foreign_keys,
            table_ordinal: 0,
            poisoned: false,
            stage,
        })
    }

    /// Returns the registered schema for `table`, if present.
    pub fn table_schema(&self, table: &str) -> Option<&RelationalTableSchema> {
        self.tables.get(table).map(|state| &state.schema)
    }

    fn ensure_not_poisoned(&self) -> Result<()> {
        if self.poisoned {
            return Err(HawDBError::Storage(
                "relational bulk writer was poisoned by a prior error or aborted table stream"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Begins streaming a table whose rows arrive in strictly ascending
    /// HawDB ordered-primary-key order (zero spill, immediate page writes).
    /// Out-of-order or duplicate primary keys fail closed.
    pub fn begin_table_presorted<'a>(
        &'a mut self,
        table: &str,
    ) -> Result<PresortedTableBulkWriter<'a>> {
        self.ensure_not_poisoned()?;
        let table_state = self.tables.get_mut(table).ok_or_else(|| {
            HawDBError::Storage(format!("unknown relational table {table} in bulk import"))
        })?;
        if table_state.written {
            return Err(HawDBError::Storage(format!(
                "relational table {table} was already imported"
            )));
        }
        table_state.written = true;
        Ok(PresortedTableBulkWriter {
            writer: self,
            table: table.to_string(),
            prev_ordered_pk: None,
            current_rows: Vec::new(),
            current_page_size: PendingBulkPageSize::default(),
            finished: false,
        })
    }

    /// Begins streaming a table whose rows may arrive in arbitrary order.
    /// Large values are externalized immediately to overflow extents before
    /// sorting; rows exceeding `relational_sort_memory_bytes` are externally
    /// merge-sorted with bounded RAM and bounded file descriptors. Duplicate
    /// primary keys fail closed.
    pub fn begin_table<'a>(&'a mut self, table: &str) -> Result<UnorderedTableBulkWriter<'a>> {
        self.ensure_not_poisoned()?;
        let table_state = self.tables.get_mut(table).ok_or_else(|| {
            HawDBError::Storage(format!("unknown relational table {table} in bulk import"))
        })?;
        if table_state.written {
            return Err(HawDBError::Storage(format!(
                "relational table {table} was already imported"
            )));
        }
        table_state.written = true;
        let hidden_rowid_only = table_state.primary_key_positions.is_empty();
        let ordinal = self.table_ordinal;
        self.table_ordinal += 1;
        Ok(UnorderedTableBulkWriter {
            writer: self,
            table: table.to_string(),
            table_ordinal: ordinal,
            hidden_rowid_only,
            direct_rows: Vec::new(),
            direct_page_size: PendingBulkPageSize::default(),
            chunk: Vec::new(),
            chunk_bytes: 0,
            max_entry_bytes: 0,
            spill_runs: Vec::new(),
            run_seq: 0,
            compact_seq: 0,
            finished: false,
        })
    }

    /// Seals overflow extents, row-page roots, bottom-up B-tree indexes, and
    /// optional foreign-key validation.
    pub fn finish(self) -> Result<RelationalBulkOutput> {
        self.ensure_not_poisoned()?;
        let stage = self.stage;
        let directory = self.directory;
        let overflow_pub_config = self.overflow_publication_config;
        let row_page_config = self.row_page_config;
        let index_shadow_config = self.index_shadow_config;
        let validate_fks = self.validate_foreign_keys;

        let overflow_report = self
            .overflow_writer
            .finish()
            .map_err(HawDBError::from_storage_error)?;
        let overflow_root = RelationalOverflowRootReader::open_generation(
            &directory,
            BULK_IMPORT_GENERATION,
            overflow_pub_config,
        )
        .map_err(HawDBError::from_storage_error)?;

        let mut table_inputs = BTreeMap::new();
        let mut table_summaries = BTreeMap::new();
        let mut raw_extents = BTreeMap::new();
        for (name, state) in self.tables {
            let page_count = state.descriptors.len() as u64;
            table_summaries.insert(
                name.clone(),
                PhysicalTableImportSummary {
                    row_count: state.row_count,
                    page_count,
                    order_independent_digest: state.digest.finish(),
                },
            );
            raw_extents.insert(
                name.clone(),
                state
                    .descriptors
                    .iter()
                    .map(|descriptor| PageExtent {
                        logical_page_id: descriptor.logical_page_id.get(),
                        physical_offset: descriptor.physical_offset,
                        encoded_len: descriptor.page_integrity.encoded_len,
                    })
                    .collect(),
            );
            table_inputs.insert(
                name,
                BulkTableRootInput {
                    schema: state.schema,
                    schema_digest: state.schema_digest,
                    column_count: state.column_count,
                    last_row_id: state.last_row_id,
                    next_page_id: NonZeroU64::new(state.next_page_id)
                        .expect("next_page_id starts at 1"),
                    descriptors: state.descriptors,
                },
            );
        }

        let row_page_file = relational_row_page_artifact_file(BULK_IMPORT_GENERATION);
        let row_report = self
            .page_writer
            .finish(table_inputs, &overflow_root)
            .map_err(HawDBError::from_storage_error)?;
        let row_root = RelationalRowPageRootReader::open_generation(
            &directory,
            BULK_IMPORT_GENERATION,
            row_page_config,
        )
        .map_err(HawDBError::from_storage_error)?;

        let relational_state = RelationalState::from_canonical_row_root(row_root.manifest())
            .map_err(HawDBError::from_storage_error)?;

        // Build all primary, unique, FK, and secondary B-tree indexes once
        // directly from packed row pages without hydrating overflow blobs
        // (indexed/predicate/include columns are never externalized).
        let page_file_path = directory.join(&row_page_file);
        let raw_source = RawRowPageIndexRowSource {
            page_file: File::open(&page_file_path)?,
            extents: raw_extents,
            page_limits: row_page_config.page_limits,
        };
        let index_file = relational_index_shadow_artifact_file(BULK_IMPORT_GENERATION);
        let index_manifest =
            relational_index_shadow_manifest_generation_file(BULK_IMPORT_GENERATION);
        let index_tmp = with_tmp_extension(&index_file);
        let index_manifest_tmp = with_tmp_extension(&index_manifest);
        let index_report = stage.run_tracked_artifacts(
            &[
                &index_file,
                &index_manifest,
                &index_tmp,
                &index_manifest_tmp,
            ],
            || {
                RelationalIndexShadowWriter::new(index_shadow_config)
                    .publish_generation_from_source(
                        &directory,
                        &relational_state,
                        &raw_source,
                        BULK_IMPORT_GENERATION,
                        BULK_IMPORT_COMMIT_EPOCH,
                    )
                    .map_err(HawDBError::from_storage_error)
            },
        )?;

        if validate_fks {
            validate_bulk_foreign_keys(
                &directory,
                &relational_state,
                &raw_source,
                index_report.generation_artifacts,
                index_shadow_config,
            )?;
        }

        stage.remove_session_subdir(SORT_RUN_SUBDIR_NAME)?;

        Ok(RelationalBulkOutput {
            stage,
            overflow_artifacts: overflow_report.generation_artifacts,
            row_artifacts: row_report.generation_artifacts,
            index_artifacts: index_report.generation_artifacts,
            overflow_extent_count: overflow_report.extent_count,
            overflow_extent_bytes: overflow_report.extent_artifact_bytes,
            index_root_count: index_report.index_roots,
            tables: table_summaries,
        })
    }

    /// Validates row schema, primary key non-nullability, and optional
    /// presorted PK ordering BEFORE writing any overflow extents or mutating
    /// table counters/digests.
    fn prepare_row(
        &mut self,
        table: &str,
        mut values: Vec<RelationalValue>,
        prev_ordered_pk: Option<&[u8]>,
    ) -> Result<(Vec<u8>, RelationalKey, RelationalRow, usize)> {
        self.ensure_not_poisoned()?;
        if values
            .iter()
            .any(|value| matches!(value, RelationalValue::Overflow(_)))
        {
            return Err(HawDBError::Storage(format!(
                "table {table} bulk import row must not contain pre-encoded Overflow references"
            )));
        }
        let state = self
            .tables
            .get(table)
            .expect("table writer references registered table");
        validate_row_values(&state.schema, &values)?;

        let (next_last_row_id, primary_key, has_explicit_pk) =
            if state.primary_key_positions.is_empty() {
                let next_id = state.last_row_id.checked_add(1).ok_or_else(|| {
                    HawDBError::Storage(format!("table {table} hidden row id overflow"))
                })?;
                (
                    Some(next_id),
                    RelationalKey(vec![RelationalValue::BigInt(next_id)]),
                    false,
                )
            } else {
                let mut key_values = Vec::with_capacity(state.primary_key_positions.len());
                for &pos in &state.primary_key_positions {
                    let value = values[pos].clone();
                    if matches!(value, RelationalValue::Null) {
                        return Err(HawDBError::Storage(format!(
                            "table {table} primary key contains NULL"
                        )));
                    }
                    key_values.push(value);
                }
                (None, RelationalKey(key_values), true)
            };
        let ordered_pk =
            encode_ordered_relational_key(&primary_key).map_err(HawDBError::from_storage_error)?;
        if let Some(prev) = prev_ordered_pk {
            match ordered_pk.as_slice().cmp(prev) {
                Ordering::Equal => {
                    return Err(HawDBError::Storage(format!(
                        "duplicate primary key in table {table}"
                    )));
                }
                Ordering::Less => {
                    return Err(HawDBError::Storage(format!(
                        "out-of-order primary key in presorted table {table}"
                    )));
                }
                Ordering::Greater => {}
            }
        }

        // Compute the logical order-independent digest BEFORE overflow
        // externalization so the digest is independent of overflow threshold or
        // compression configuration (and independent of synthetic hidden rowid).
        let row_digest =
            hash_relational_row(has_explicit_pk.then_some(ordered_pk.as_slice()), &values);

        let threshold = self.overflow_config.threshold_bytes;
        let column_count = state.column_count.get() as usize;
        // Externalize oversized columns directly in place so overflow rows never
        // allocate a throwaway `Arc<Vec<_>>` or deep-clone the full row.
        for (pos, (value, col)) in values.iter_mut().zip(&state.schema.columns).enumerate() {
            if state.protected_columns.contains(&pos) {
                continue;
            }
            let (scalar_type, raw) = match (&*value, col.scalar_type) {
                (RelationalValue::Text(text), RelationalScalarType::Text)
                    if text.len() >= threshold =>
                {
                    (RelationalScalarType::Text, text.as_bytes())
                }
                (RelationalValue::Bytea(bytes), RelationalScalarType::Bytea)
                    if bytes.len() >= threshold =>
                {
                    (RelationalScalarType::Bytea, bytes.as_slice())
                }
                _ => continue,
            };
            let reference = self
                .overflow_writer
                .write_value(scalar_type, raw)
                .map_err(HawDBError::from_storage_error)?;
            *value = RelationalValue::Overflow(reference);
        }
        let row = RelationalRow::new(values);

        let limits = self.row_page_config.page_limits;
        let encoded_len =
            encoded_row_len(&row, column_count, limits).map_err(HawDBError::from_storage_error)?;
        // Verify this row can fit in a single-row page before committing state.
        if PendingBulkPageSize::default()
            .with_row(1, ordered_pk.len(), encoded_len, limits, usize::MAX)
            .is_none()
        {
            return Err(HawDBError::Storage(format!(
                "table {table} row exceeds relational row page byte limits"
            )));
        }

        let state = self
            .tables
            .get_mut(table)
            .expect("table writer references registered table");
        let next_row_count = state
            .row_count
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage(format!("table {table} row count overflow")))?;
        if let Some(next_id) = next_last_row_id {
            state.last_row_id = next_id;
        }
        state.row_count = next_row_count;
        state.digest.add_digest(row_digest);

        Ok((ordered_pk, primary_key, row, encoded_len))
    }

    fn flush_page(&mut self, table: &str, rows: Vec<RelationalRowPageEntry>) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let state = self
            .tables
            .get_mut(table)
            .expect("table writer references registered table");
        let page_id = RelationalRowPageId::new(
            NonZeroU64::new(state.next_page_id).expect("page id is non-zero"),
        );
        state.next_page_id = state
            .next_page_id
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage(format!("table {table} page id overflow")))?;
        let page = ImmutableRelationalRowPage {
            generation: BULK_IMPORT_GENERATION,
            source_commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
            page_id,
            schema_digest: state.schema_digest,
            column_count: state.column_count.get() as usize,
            rows,
        };
        let descriptor = self
            .page_writer
            .write_page(page)
            .map_err(HawDBError::from_storage_error)?;
        state.descriptors.push(descriptor);
        Ok(())
    }
}

/// Streaming writer for a table whose rows arrive in strictly ascending
/// HawDB ordered-PK order.
pub struct PresortedTableBulkWriter<'a> {
    writer: &'a mut RelationalBulkWriter,
    table: String,
    prev_ordered_pk: Option<Vec<u8>>,
    current_rows: Vec<RelationalRowPageEntry>,
    current_page_size: PendingBulkPageSize,
    finished: bool,
}

impl PresortedTableBulkWriter<'_> {
    pub fn push_row(&mut self, values: Vec<RelationalValue>) -> Result<()> {
        let result = (|| -> Result<()> {
            let (ordered_pk, primary_key, row, row_len) =
                self.writer
                    .prepare_row(&self.table, values, self.prev_ordered_pk.as_deref())?;
            let target_bytes = self.writer.row_page_config.target_page_bytes.get();
            let limits = self.writer.row_page_config.page_limits;
            let next_rows = self.current_rows.len() + 1;
            let next_size = match self.current_page_size.with_row(
                next_rows,
                ordered_pk.len(),
                row_len,
                limits,
                target_bytes,
            ) {
                Some(size) => size,
                None => {
                    let batch = std::mem::take(&mut self.current_rows);
                    self.current_page_size = PendingBulkPageSize::default();
                    self.writer.flush_page(&self.table, batch)?;
                    PendingBulkPageSize::default()
                        .with_row(1, ordered_pk.len(), row_len, limits, target_bytes)
                        .ok_or_else(|| {
                            HawDBError::Storage(format!(
                                "table {} row exceeds relational row page byte limits",
                                self.table
                            ))
                        })?
                }
            };
            self.prev_ordered_pk = Some(ordered_pk);
            self.current_page_size = next_size;
            self.current_rows
                .push(RelationalRowPageEntry { primary_key, row });
            Ok(())
        })();
        if result.is_err() {
            self.writer.poisoned = true;
        }
        result
    }

    pub fn finish(mut self) -> Result<PhysicalTableImportSummary> {
        self.finished = true;
        self.writer.ensure_not_poisoned()?;
        let batch = std::mem::take(&mut self.current_rows);
        if let Err(error) = self.writer.flush_page(&self.table, batch) {
            self.writer.poisoned = true;
            return Err(error);
        }
        let state = &self.writer.tables[&self.table];
        Ok(PhysicalTableImportSummary {
            row_count: state.row_count,
            page_count: state.descriptors.len() as u64,
            order_independent_digest: state.digest.finish(),
        })
    }
}

impl Drop for PresortedTableBulkWriter<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.writer.poisoned = true;
        }
    }
}

struct SortBufferEntry {
    ordered_pk: Vec<u8>,
    row_len: usize,
    entry: RelationalRowPageEntry,
}

/// Streaming writer for a table whose rows may arrive in any order.
/// Tables without an explicit primary key assign monotonic hidden row IDs and
/// stream directly to row pages with zero sorting or spilling.
pub struct UnorderedTableBulkWriter<'a> {
    writer: &'a mut RelationalBulkWriter,
    table: String,
    table_ordinal: usize,
    hidden_rowid_only: bool,
    direct_rows: Vec<RelationalRowPageEntry>,
    direct_page_size: PendingBulkPageSize,
    chunk: Vec<SortBufferEntry>,
    chunk_bytes: usize,
    max_entry_bytes: usize,
    spill_runs: Vec<ScratchFileCustody>,
    run_seq: usize,
    compact_seq: usize,
    finished: bool,
}

impl UnorderedTableBulkWriter<'_> {
    pub fn push_row(&mut self, values: Vec<RelationalValue>) -> Result<()> {
        let result = (|| -> Result<()> {
            let (ordered_pk, primary_key, row, row_len) =
                self.writer.prepare_row(&self.table, values, None)?;
            if self.hidden_rowid_only {
                let target_bytes = self.writer.row_page_config.target_page_bytes.get();
                let limits = self.writer.row_page_config.page_limits;
                let next_size = match self.direct_page_size.with_row(
                    self.direct_rows.len() + 1,
                    ordered_pk.len(),
                    row_len,
                    limits,
                    target_bytes,
                ) {
                    Some(size) => size,
                    None => {
                        let batch = std::mem::take(&mut self.direct_rows);
                        self.direct_page_size = PendingBulkPageSize::default();
                        self.writer.flush_page(&self.table, batch)?;
                        PendingBulkPageSize::default()
                            .with_row(1, ordered_pk.len(), row_len, limits, target_bytes)
                            .ok_or_else(|| {
                                HawDBError::Storage(format!(
                                    "table {} row exceeds relational row page byte limits",
                                    self.table
                                ))
                            })?
                    }
                };
                self.direct_page_size = next_size;
                self.direct_rows
                    .push(RelationalRowPageEntry { primary_key, row });
                return Ok(());
            }
            let entry_bytes = ordered_pk
                .len()
                .saturating_add(row_len)
                .saturating_add(std::mem::size_of::<SortBufferEntry>())
                .saturating_add(64);
            if !self.chunk.is_empty()
                && self.chunk_bytes.saturating_add(entry_bytes) > self.writer.sort_memory_bytes
            {
                self.spill_chunk()?;
            }
            self.chunk_bytes = self.chunk_bytes.saturating_add(entry_bytes);
            self.max_entry_bytes = self
                .max_entry_bytes
                .max(ordered_pk.len().saturating_add(row_len));
            self.chunk.push(SortBufferEntry {
                ordered_pk,
                row_len,
                entry: RelationalRowPageEntry { primary_key, row },
            });
            Ok(())
        })();
        if result.is_err() {
            self.writer.poisoned = true;
        }
        result
    }

    fn spill_chunk(&mut self) -> Result<()> {
        if self.chunk.is_empty() {
            return Ok(());
        }
        self.chunk
            .sort_unstable_by(|a, b| a.ordered_pk.cmp(&b.ordered_pk));
        for pair in self.chunk.windows(2) {
            if pair[0].ordered_pk == pair[1].ordered_pk {
                return Err(HawDBError::Storage(format!(
                    "duplicate primary key in table {}",
                    self.table
                )));
            }
        }
        let run_name = format!("table_{}_run_{}.hawdb", self.table_ordinal, self.run_seq);
        self.run_seq += 1;
        let state = &self.writer.tables[&self.table];
        let schema_digest = state.schema_digest;
        let column_count = state.column_count.get() as usize;
        let limits = self.writer.row_page_config.page_limits;

        let mut spill_writer = SpillRunWriter::create(
            &self.writer.stage,
            &run_name,
            schema_digest,
            column_count,
            limits,
        )?;
        for item in self.chunk.drain(..) {
            spill_writer.push(item.ordered_pk.len(), item.row_len, item.entry)?;
        }
        let custody = spill_writer.finish()?;
        self.spill_runs.push(custody);
        self.chunk_bytes = 0;

        // Keep the active run list bounded even on massive tables by compacting
        // the oldest `fan_in` runs whenever the list grows past 4 * fan_in.
        let max_fan_in = merge_fan_in_budget(self.writer.sort_memory_bytes, self.max_entry_bytes);
        let compact_threshold = max_fan_in.saturating_mul(4).max(16);
        if self.spill_runs.len() >= compact_threshold {
            let batch: Vec<ScratchFileCustody> = self.spill_runs.drain(..max_fan_in).collect();
            let merged_name = format!(
                "table_{}_compact_{}.hawdb",
                self.table_ordinal, self.compact_seq
            );
            self.compact_seq += 1;
            let merged = merge_runs_to_file(
                &self.writer.stage,
                &self.table,
                &batch,
                &merged_name,
                schema_digest,
                column_count,
                limits,
            )?;
            drop(batch);
            self.spill_runs.push(merged);
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<PhysicalTableImportSummary> {
        self.finished = true;
        let result = self.finish_inner();
        if result.is_err() {
            self.writer.poisoned = true;
        }
        result
    }

    fn finish_inner(&mut self) -> Result<PhysicalTableImportSummary> {
        self.writer.ensure_not_poisoned()?;
        if self.hidden_rowid_only {
            let batch = std::mem::take(&mut self.direct_rows);
            self.writer.flush_page(&self.table, batch)?;
            let state = &self.writer.tables[&self.table];
            return Ok(PhysicalTableImportSummary {
                row_count: state.row_count,
                page_count: state.descriptors.len() as u64,
                order_independent_digest: state.digest.finish(),
            });
        }
        let target_bytes = self.writer.row_page_config.target_page_bytes.get();
        let limits = self.writer.row_page_config.page_limits;
        let state = &self.writer.tables[&self.table];
        let schema_digest = state.schema_digest;
        let column_count = state.column_count.get() as usize;

        if self.spill_runs.is_empty() {
            // Fast path: entire table fit in sort memory, zero disk spill!
            self.chunk
                .sort_unstable_by(|a, b| a.ordered_pk.cmp(&b.ordered_pk));
            let mut prev_pk: Option<Vec<u8>> = None;
            let mut page_rows = Vec::new();
            let mut page_size = PendingBulkPageSize::default();
            for item in self.chunk.drain(..) {
                if prev_pk.as_deref() == Some(item.ordered_pk.as_slice()) {
                    return Err(HawDBError::Storage(format!(
                        "duplicate primary key in table {}",
                        self.table
                    )));
                }
                let next_size = match page_size.with_row(
                    page_rows.len() + 1,
                    item.ordered_pk.len(),
                    item.row_len,
                    limits,
                    target_bytes,
                ) {
                    Some(size) => size,
                    None => {
                        let batch = std::mem::take(&mut page_rows);
                        self.writer.flush_page(&self.table, batch)?;
                        PendingBulkPageSize::default()
                            .with_row(1, item.ordered_pk.len(), item.row_len, limits, target_bytes)
                            .ok_or_else(|| {
                                HawDBError::Storage(format!(
                                    "table {} row exceeds relational row page byte limits",
                                    self.table
                                ))
                            })?
                    }
                };
                prev_pk = Some(item.ordered_pk);
                page_size = next_size;
                page_rows.push(item.entry);
            }
            if !page_rows.is_empty() {
                self.writer.flush_page(&self.table, page_rows)?;
            }
        } else {
            if !self.chunk.is_empty() {
                self.spill_chunk()?;
            }
            // Every `ScratchFileCustody` is an individual RAII guard bound to
            // the captured scratch directory and native file identity, so any
            // error in any batch or pass cleans up BOTH inputs AND already-
            // completed outputs of earlier batches in the same pass.
            let mut runs: Vec<ScratchFileCustody> = std::mem::take(&mut self.spill_runs);

            // Bounded-fan-in multi-pass merge prevents FD exhaustion (`EMFILE`)
            // and bounds reader + heap RAM on large or wide-row tables.
            let max_fan_in =
                merge_fan_in_budget(self.writer.sort_memory_bytes, self.max_entry_bytes);
            let mut pass = 0usize;
            while runs.len() > max_fan_in {
                let mut next_pass_runs: Vec<ScratchFileCustody> =
                    Vec::with_capacity(runs.len().div_ceil(max_fan_in));
                let mut chunk_idx = 0usize;
                while !runs.is_empty() {
                    let take = runs.len().min(max_fan_in);
                    let batch: Vec<ScratchFileCustody> = runs.drain(..take).collect();
                    if batch.len() == 1 {
                        next_pass_runs.push(batch.into_iter().next().expect("single spill run"));
                        continue;
                    }
                    let merged_name = format!(
                        "table_{}_merge_{pass}_{chunk_idx}.hawdb",
                        self.table_ordinal
                    );
                    chunk_idx += 1;
                    let merged = merge_runs_to_file(
                        &self.writer.stage,
                        &self.table,
                        &batch,
                        &merged_name,
                        schema_digest,
                        column_count,
                        limits,
                    )?;
                    // `batch` drops here, immediately removing consumed input runs.
                    drop(batch);
                    next_pass_runs.push(merged);
                }
                runs = next_pass_runs;
                pass += 1;
            }

            // Final k-way merge directly into generation-1 row pages.
            let mut readers = Vec::with_capacity(runs.len());
            for run in &runs {
                readers.push(SpillRunReader::open(run, column_count, limits)?);
            }
            let mut heap: BinaryHeap<Reverse<MergeHeapItem>> = BinaryHeap::new();
            for (run_idx, reader) in readers.iter_mut().enumerate() {
                if let Some((ordered_pk, row_len, entry)) = reader.next_entry()? {
                    heap.push(Reverse(MergeHeapItem {
                        ordered_pk,
                        row_len,
                        run_idx,
                        entry,
                    }));
                }
            }
            let mut prev_pk: Option<Vec<u8>> = None;
            let mut page_rows = Vec::new();
            let mut page_size = PendingBulkPageSize::default();
            while let Some(Reverse(item)) = heap.pop() {
                if prev_pk.as_deref() == Some(item.ordered_pk.as_slice()) {
                    return Err(HawDBError::Storage(format!(
                        "duplicate primary key in table {}",
                        self.table
                    )));
                }
                if let Some((next_pk, next_row_len, next_entry)) =
                    readers[item.run_idx].next_entry()?
                {
                    heap.push(Reverse(MergeHeapItem {
                        ordered_pk: next_pk,
                        row_len: next_row_len,
                        run_idx: item.run_idx,
                        entry: next_entry,
                    }));
                }
                let next_size = match page_size.with_row(
                    page_rows.len() + 1,
                    item.ordered_pk.len(),
                    item.row_len,
                    limits,
                    target_bytes,
                ) {
                    Some(size) => size,
                    None => {
                        let batch = std::mem::take(&mut page_rows);
                        self.writer.flush_page(&self.table, batch)?;
                        PendingBulkPageSize::default()
                            .with_row(1, item.ordered_pk.len(), item.row_len, limits, target_bytes)
                            .ok_or_else(|| {
                                HawDBError::Storage(format!(
                                    "table {} row exceeds relational row page byte limits",
                                    self.table
                                ))
                            })?
                    }
                };
                prev_pk = Some(item.ordered_pk);
                page_size = next_size;
                page_rows.push(item.entry);
            }
            if !page_rows.is_empty() {
                self.writer.flush_page(&self.table, page_rows)?;
            }
            drop(readers);
            drop(runs);
        }

        let state = &self.writer.tables[&self.table];
        Ok(PhysicalTableImportSummary {
            row_count: state.row_count,
            page_count: state.descriptors.len() as u64,
            order_independent_digest: state.digest.finish(),
        })
    }
}

impl Drop for UnorderedTableBulkWriter<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.writer.poisoned = true;
        }
        // `self.spill_runs` (`Vec<ScratchFileCustody>`) drops automatically,
        // unlinking each verified spill file through its captured directory.
    }
}

fn merge_fan_in_budget(sort_memory_bytes: usize, max_entry_bytes: usize) -> usize {
    // Each open spill reader holds a 64 KiB BufReader, one decoded spill page
    // (up to `SORT_RUN_PAGE_TARGET_BYTES`), plus one active heap item.
    let per_reader = SORT_RUN_IO_BUFFER_BYTES
        .saturating_add(SORT_RUN_PAGE_TARGET_BYTES)
        .saturating_add(max_entry_bytes)
        .saturating_add(64);
    let available = sort_memory_bytes.saturating_sub(
        SORT_RUN_IO_BUFFER_BYTES
            .saturating_add(SORT_RUN_PAGE_TARGET_BYTES)
            .saturating_add(max_entry_bytes),
    );
    (available / per_reader.max(1)).clamp(2, MAX_SORT_MERGE_FAN_IN)
}

fn merge_runs_to_file(
    stage: &Arc<PhysicalBulkImportStage>,
    table: &str,
    inputs: &[ScratchFileCustody],
    output_name: &str,
    schema_digest: Sha256Digest,
    column_count: usize,
    limits: RelationalRowPageLimits,
) -> Result<ScratchFileCustody> {
    let mut readers = Vec::with_capacity(inputs.len());
    for run in inputs {
        readers.push(SpillRunReader::open(run, column_count, limits)?);
    }
    let mut heap: BinaryHeap<Reverse<MergeHeapItem>> = BinaryHeap::new();
    for (run_idx, reader) in readers.iter_mut().enumerate() {
        if let Some((ordered_pk, row_len, entry)) = reader.next_entry()? {
            heap.push(Reverse(MergeHeapItem {
                ordered_pk,
                row_len,
                run_idx,
                entry,
            }));
        }
    }
    let mut writer =
        SpillRunWriter::create(stage, output_name, schema_digest, column_count, limits)?;
    let mut prev_pk: Option<Vec<u8>> = None;
    while let Some(Reverse(item)) = heap.pop() {
        if prev_pk.as_deref() == Some(item.ordered_pk.as_slice()) {
            return Err(HawDBError::Storage(format!(
                "duplicate primary key in table {table}"
            )));
        }
        if let Some((next_pk, next_row_len, next_entry)) = readers[item.run_idx].next_entry()? {
            heap.push(Reverse(MergeHeapItem {
                ordered_pk: next_pk,
                row_len: next_row_len,
                run_idx: item.run_idx,
                entry: next_entry,
            }));
        }
        writer.push(item.ordered_pk.len(), item.row_len, item.entry)?;
        prev_pk = Some(item.ordered_pk);
    }
    writer.finish()
}

struct SpillRunWriter {
    // Declared before `custody` so `out` closes its file handle BEFORE
    // `ScratchFileCustody::drop` unlinks the file on error (Windows safety).
    out: Option<BufWriter<File>>,
    custody: Option<ScratchFileCustody>,
    schema_digest: Sha256Digest,
    column_count: usize,
    limits: RelationalRowPageLimits,
    target_page_bytes: usize,
    page_rows: Vec<RelationalRowPageEntry>,
    page_size: PendingBulkPageSize,
    next_page_id: u64,
    total_rows: u64,
}

impl SpillRunWriter {
    fn create(
        stage: &Arc<PhysicalBulkImportStage>,
        file_name: &str,
        schema_digest: Sha256Digest,
        column_count: usize,
        limits: RelationalRowPageLimits,
    ) -> Result<Self> {
        let (file, custody) = stage.create_scratch_file(SORT_RUN_SUBDIR_NAME, file_name)?;
        let mut out = BufWriter::with_capacity(SORT_RUN_IO_BUFFER_BYTES, file);
        let mut writer = Self {
            out: None,
            custody: Some(custody),
            schema_digest,
            column_count,
            limits,
            target_page_bytes: SORT_RUN_PAGE_TARGET_BYTES.min(limits.max_page_bytes.get()),
            page_rows: Vec::new(),
            page_size: PendingBulkPageSize::default(),
            next_page_id: 1,
            total_rows: 0,
        };
        out.write_all(SORT_RUN_HEADER)?;
        writer.out = Some(out);
        Ok(writer)
    }

    fn push(
        &mut self,
        key_len: usize,
        row_len: usize,
        entry: RelationalRowPageEntry,
    ) -> Result<()> {
        let next_size = match self.page_size.with_row(
            self.page_rows.len() + 1,
            key_len,
            row_len,
            self.limits,
            self.target_page_bytes,
        ) {
            Some(size) => size,
            None => {
                self.flush_page()?;
                PendingBulkPageSize::default()
                    .with_row(1, key_len, row_len, self.limits, self.target_page_bytes)
                    .ok_or_else(|| {
                        HawDBError::Storage(
                            "bulk sort spill row exceeds relational row page limits".to_string(),
                        )
                    })?
            }
        };
        self.page_size = next_size;
        self.page_rows.push(entry);
        self.total_rows = self
            .total_rows
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("spill run row count overflow".to_string()))?;
        Ok(())
    }

    fn flush_page(&mut self) -> Result<()> {
        if self.page_rows.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.page_rows);
        self.page_size = PendingBulkPageSize::default();
        let page_id = self.next_page_id;
        self.next_page_id = self
            .next_page_id
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("spill run page id overflow".to_string()))?;
        let out = self.out.as_mut().expect("spill run writer open");
        write_spill_page(
            out,
            page_id,
            self.schema_digest,
            self.column_count,
            rows,
            self.limits,
        )
    }

    fn finish(mut self) -> Result<ScratchFileCustody> {
        self.flush_page()?;
        let mut out = self.out.take().expect("spill run writer open");
        // Write explicit EOF sentinel (0u32) + total_rows (u64) so torn or
        // truncated spill runs fail closed instead of dropping rows silently.
        out.write_all(&0u32.to_le_bytes())?;
        out.write_all(&self.total_rows.to_le_bytes())?;
        out.flush()?;
        drop(out);
        Ok(self.custody.take().expect("spill run custody present"))
    }
}

struct MergeHeapItem {
    ordered_pk: Vec<u8>,
    row_len: usize,
    run_idx: usize,
    entry: RelationalRowPageEntry,
}

impl PartialEq for MergeHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.ordered_pk == other.ordered_pk && self.run_idx == other.run_idx
    }
}

impl Eq for MergeHeapItem {}

impl PartialOrd for MergeHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MergeHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.ordered_pk
            .cmp(&other.ordered_pk)
            .then_with(|| self.run_idx.cmp(&other.run_idx))
    }
}

fn write_spill_page(
    out: &mut BufWriter<File>,
    page_id: u64,
    schema_digest: Sha256Digest,
    column_count: usize,
    rows: Vec<RelationalRowPageEntry>,
    limits: RelationalRowPageLimits,
) -> Result<()> {
    let page = ImmutableRelationalRowPage {
        generation: BULK_IMPORT_GENERATION,
        source_commit_epoch: BULK_IMPORT_COMMIT_EPOCH,
        page_id: RelationalRowPageId::new(NonZeroU64::new(page_id).expect("non-zero page id")),
        schema_digest,
        column_count,
        rows,
    };
    let encoded = page
        .encode(limits)
        .map_err(HawDBError::from_storage_error)?;
    let len = u32::try_from(encoded.len())
        .map_err(|_| HawDBError::Storage("spill page length exceeds u32".to_string()))?;
    if len == 0 {
        return Err(HawDBError::Storage(
            "encoded spill page length must be non-zero".to_string(),
        ));
    }
    out.write_all(&len.to_le_bytes())?;
    out.write_all(&encoded)?;
    Ok(())
}

struct SpillRunReader {
    reader: BufReader<File>,
    column_count: usize,
    limits: RelationalRowPageLimits,
    current_page: std::vec::IntoIter<RelationalRowPageEntry>,
    rows_read: u64,
    eof: bool,
}

impl SpillRunReader {
    fn open(
        custody: &ScratchFileCustody,
        column_count: usize,
        limits: RelationalRowPageLimits,
    ) -> Result<Self> {
        let file = custody.open_read()?;
        let mut reader = BufReader::with_capacity(SORT_RUN_IO_BUFFER_BYTES, file);
        let mut header = [0u8; 8];
        reader.read_exact(&mut header)?;
        if &header != SORT_RUN_HEADER {
            return Err(HawDBError::Storage(
                "corrupt bulk import sort run header".to_string(),
            ));
        }
        Ok(Self {
            reader,
            column_count,
            limits,
            current_page: Vec::new().into_iter(),
            rows_read: 0,
            eof: false,
        })
    }

    fn next_entry(&mut self) -> Result<Option<(Vec<u8>, usize, RelationalRowPageEntry)>> {
        loop {
            if let Some(entry) = self.current_page.next() {
                let ordered_pk = encode_ordered_relational_key(&entry.primary_key)
                    .map_err(HawDBError::from_storage_error)?;
                let row_len = encoded_row_len(&entry.row, self.column_count, self.limits)
                    .map_err(HawDBError::from_storage_error)?;
                self.rows_read = self.rows_read.checked_add(1).ok_or_else(|| {
                    HawDBError::Storage("spill run read row count overflow".to_string())
                })?;
                return Ok(Some((ordered_pk, row_len, entry)));
            }
            if self.eof {
                return Ok(None);
            }
            let mut len_bytes = [0u8; 4];
            self.reader.read_exact(&mut len_bytes).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "truncated bulk import sort run page length: {error}"
                    ))
                })
            })?;
            let len = u32::from_le_bytes(len_bytes) as usize;
            if len == 0 {
                let mut total_bytes = [0u8; 8];
                self.reader.read_exact(&mut total_bytes).map_err(|error| {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Storage(format!(
                            "truncated bulk import sort run trailer: {error}"
                        ))
                    })
                })?;
                let expected_rows = u64::from_le_bytes(total_bytes);
                if expected_rows != self.rows_read {
                    return Err(HawDBError::Storage(format!(
                        "corrupt bulk import sort run row count: expected {expected_rows}, read {}",
                        self.rows_read
                    )));
                }
                let mut trailing = [0u8; 1];
                if self.reader.read(&mut trailing)? != 0 {
                    return Err(HawDBError::Storage(
                        "corrupt bulk import sort run has trailing bytes after EOF trailer"
                            .to_string(),
                    ));
                }
                self.eof = true;
                return Ok(None);
            }
            if len > self.limits.max_page_bytes.get() {
                return Err(HawDBError::Storage(format!(
                    "corrupt bulk import sort run page length {len} exceeds max_page_bytes {}",
                    self.limits.max_page_bytes
                )));
            }
            let mut buf = vec![0u8; len];
            self.reader.read_exact(&mut buf)?;
            let page = ImmutableRelationalRowPage::decode(&buf, self.limits)
                .map_err(HawDBError::from_storage_error)?;
            self.current_page = page.rows.into_iter();
        }
    }
}

#[derive(Clone, Copy)]
struct PageExtent {
    logical_page_id: u64,
    physical_offset: u64,
    encoded_len: u32,
}

/// Zero-overflow-hydration sequential reader over freshly written generation-1
/// row pages. Because all indexed, unique, FK, predicate, and INCLUDE columns
/// are protected from overflow externalization, `RelationalIndexShadowWriter`
/// never needs to read or decompress overflow extents during index building.
struct RawRowPageIndexRowSource {
    page_file: File,
    extents: BTreeMap<String, Vec<PageExtent>>,
    page_limits: RelationalRowPageLimits,
}

impl RelationalIndexRowSource for RawRowPageIndexRowSource {
    fn visit_rows(
        &self,
        table: &str,
        visit: &mut dyn FnMut(
            &RelationalKey,
            &RelationalRow,
        ) -> std::result::Result<(), RelationalIndexShadowError>,
    ) -> std::result::Result<(), RelationalIndexShadowError> {
        let Some(extents) = self.extents.get(table) else {
            return Err(RelationalIndexShadowError::Corrupt(format!(
                "bulk index row source is missing table {table}"
            )));
        };
        let mut buf = Vec::new();
        for extent in extents {
            let len = extent.encoded_len as usize;
            buf.resize(len, 0);
            read_exact_at(&self.page_file, &mut buf, extent.physical_offset).map_err(|error| {
                RelationalIndexShadowError::Durability(format!(
                    "read bulk row page {}: {error}",
                    extent.logical_page_id
                ))
            })?;
            let page = ImmutableRelationalRowPage::decode(&buf, self.page_limits)
                .map_err(|error| RelationalIndexShadowError::Corrupt(error.to_string()))?;
            for entry in &page.rows {
                visit(&entry.primary_key, &entry.row)?;
            }
        }
        Ok(())
    }
}

fn validate_foreign_key_schema(
    state: &RelationalState,
    schema: &RelationalTableSchema,
    foreign: &crate::relational::RelationalForeignKeySchema,
) -> Result<(Vec<usize>, String)> {
    if foreign.columns.is_empty() || foreign.columns.len() != foreign.referenced_columns.len() {
        return Err(HawDBError::Storage(format!(
            "foreign key on {} has mismatched column count",
            schema.name
        )));
    }
    let parent_schema = state
        .table_schema(&foreign.referenced_table)
        .ok_or_else(|| {
            HawDBError::Storage(format!(
                "foreign key on {} references unknown table {}",
                schema.name, foreign.referenced_table
            ))
        })?;
    let mut local_positions = Vec::with_capacity(foreign.columns.len());
    for (local_name, referenced_name) in foreign.columns.iter().zip(&foreign.referenced_columns) {
        let local_pos = schema.column_position(local_name).ok_or_else(|| {
            HawDBError::Storage(format!(
                "foreign key on {} references unknown column {local_name}",
                schema.name
            ))
        })?;
        let parent_pos = parent_schema
            .column_position(referenced_name)
            .ok_or_else(|| {
                HawDBError::Storage(format!(
                    "foreign key on {} references unknown column {}.{}",
                    schema.name, foreign.referenced_table, referenced_name
                ))
            })?;
        if schema.columns[local_pos].scalar_type != parent_schema.columns[parent_pos].scalar_type {
            return Err(HawDBError::Storage(format!(
                "foreign key on {}.{} has incompatible type for {}.{}",
                schema.name, local_name, foreign.referenced_table, referenced_name
            )));
        }
        local_positions.push(local_pos);
    }
    let parent_index_name = parent_schema
        .unique_index_name(&foreign.referenced_columns)
        .ok_or_else(|| {
            HawDBError::Storage(format!(
                "foreign key from {} must reference a primary or unique key on {}",
                schema.name, foreign.referenced_table
            ))
        })?;
    Ok((local_positions, parent_index_name))
}

fn validate_bulk_foreign_keys(
    directory: &Path,
    state: &RelationalState,
    raw_source: &RawRowPageIndexRowSource,
    index_artifacts: RelationalIndexGenerationArtifacts,
    index_config: RelationalIndexShadowConfig,
) -> Result<()> {
    let has_fks = state
        .table_schemas()
        .any(|schema| !schema.foreign_keys.is_empty());
    if !has_fks {
        return Ok(());
    }
    // Use a bounded page cache and lift `max_file_bytes` so bulk index files
    // larger than the 16 MiB default OLTP read cap do not fail admission or
    // trigger uncached N+1 `pread` + SHA-256 verification storms.
    let cache = Arc::new(SegmentCache::new(FK_VALIDATION_CACHE_BYTES));
    let index_reader = RelationalIndexShadowReader::open_bound_generation_with_cache(
        directory,
        index_artifacts,
        index_config,
        cache,
        StoreId(1),
    )
    .map_err(HawDBError::from_storage_error)?;
    let read_limits = RelationalIndexReadLimits {
        max_file_bytes: usize::MAX,
        ..RelationalIndexReadLimits::default()
    };

    for schema in state.table_schemas() {
        for foreign in &schema.foreign_keys {
            let (local_positions, parent_index_name) =
                validate_foreign_key_schema(state, schema, foreign)?;
            let mut last_verified_key: Option<RelationalKey> = None;
            let mut validation_error: Option<HawDBError> = None;
            let visit_result = raw_source.visit_rows(&schema.name, &mut |_pk, row| {
                let mut fk_values = Vec::with_capacity(local_positions.len());
                for &pos in &local_positions {
                    let value = row.values()[pos].clone();
                    if matches!(value, RelationalValue::Null) {
                        return Ok(());
                    }
                    fk_values.push(value);
                }
                let key = RelationalKey(fk_values);
                if last_verified_key.as_ref() == Some(&key) {
                    return Ok(());
                }
                let (count, _) = index_reader.count_exact_postings(
                    &foreign.referenced_table,
                    &parent_index_name,
                    &key,
                    read_limits,
                )?;
                if count == 0 {
                    let message = format!(
                        "foreign key from {} to {} has no visible target",
                        schema.name, foreign.referenced_table
                    );
                    validation_error = Some(HawDBError::Storage(message.clone()));
                    return Err(RelationalIndexShadowError::Corrupt(message));
                }
                last_verified_key = Some(key);
                Ok(())
            });
            if let Some(error) = validation_error {
                return Err(error);
            }
            visit_result.map_err(HawDBError::from_storage_error)?;
        }
    }
    Ok(())
}

fn validate_row_values(schema: &RelationalTableSchema, values: &[RelationalValue]) -> Result<()> {
    if values.len() != schema.columns.len() {
        return Err(HawDBError::from_storage_error(
            crate::relational::RelationalError::Schema(format!(
                "table {} expects {} columns but row has {}",
                schema.name,
                schema.columns.len(),
                values.len()
            )),
        ));
    }
    for (column, value) in schema.columns.iter().zip(values.iter()) {
        if matches!(value, RelationalValue::Null) {
            if column.nullable {
                continue;
            }
            return Err(HawDBError::from_storage_error(
                crate::relational::RelationalError::Constraint(format!(
                    "column {} is NOT NULL",
                    column.name
                )),
            ));
        }
        if let RelationalValue::Overflow(reference) = value
            && !matches!(
                reference.scalar_type,
                RelationalScalarType::Text | RelationalScalarType::Bytea
            )
        {
            return Err(HawDBError::from_storage_error(
                crate::relational::RelationalError::Schema(
                    "overflow values require TEXT or BYTEA".into(),
                ),
            ));
        }
        if !column.scalar_type.accepts(value.as_ref()) {
            return Err(HawDBError::from_storage_error(
                crate::relational::RelationalError::Schema(format!(
                    "column {} expects {:?} but received {:?}",
                    column.name,
                    column.scalar_type,
                    value.scalar_type()
                )),
            ));
        }
    }
    Ok(())
}

fn hash_relational_row(ordered_pk: Option<&[u8]>, values: &[RelationalValue]) -> Sha256Digest {
    let mut hasher = IntegrityHasher::new();
    match ordered_pk {
        Some(pk) => {
            hasher.update(&[1]);
            hasher.update(&(pk.len() as u64).to_le_bytes());
            hasher.update(pk);
        }
        None => hasher.update(&[0]),
    }
    hasher.update(&(values.len() as u64).to_le_bytes());
    for value in values {
        match value {
            RelationalValue::Null => hasher.update(&[0]),
            RelationalValue::Boolean(v) => hasher.update(&[1, u8::from(*v)]),
            RelationalValue::BigInt(v) => {
                hasher.update(&[2]);
                hasher.update(&v.to_le_bytes());
            }
            RelationalValue::DoublePrecision(v) => {
                hasher.update(&[3]);
                hasher.update(&v.to_bits().to_le_bytes());
            }
            RelationalValue::Decimal(v) => {
                hasher.update(&[4]);
                hasher.update(&v.to_ordered_bytes());
            }
            RelationalValue::Text(v) => {
                hasher.update(&[5]);
                hasher.update(&(v.len() as u64).to_le_bytes());
                hasher.update(v.as_bytes());
            }
            RelationalValue::Bytea(v) => {
                hasher.update(&[6]);
                hasher.update(&(v.len() as u64).to_le_bytes());
                hasher.update(v);
            }
            RelationalValue::Vector(v) => {
                let encoded = v.encoded();
                hasher.update(&[7]);
                hasher.update(&(encoded.len() as u64).to_le_bytes());
                hasher.update(encoded);
            }
            RelationalValue::Uuid(v) => {
                hasher.update(&[8]);
                hasher.update(v.as_bytes());
            }
            RelationalValue::Timestamp(v) => {
                hasher.update(&[9]);
                hasher.update(&v.get().to_le_bytes());
            }
            RelationalValue::TimestampTz(v) => {
                hasher.update(&[10]);
                hasher.update(&v.get().to_le_bytes());
            }
            RelationalValue::Overflow(r) => {
                hasher.update(&[11]);
                hasher.update(r.digest.as_bytes());
                hasher.update(&r.uncompressed_bytes.to_le_bytes());
            }
        }
    }
    hasher.finish().sha256
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relational::{
        RelationalColumnSchema, RelationalMutationLimits, RelationalTransaction, RelationalWrite,
    };
    use hawdb_core::Catalog;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

    fn unique_dir(label: &str) -> PathBuf {
        let seq = TEST_DIR_SEQ.fetch_add(1, AtomicOrdering::Relaxed);
        std::env::temp_dir().join(format!(
            "hawdb-bulk-rel-{label}-{}-{seq}",
            std::process::id()
        ))
    }

    fn docs_schema() -> RelationalState {
        RelationalState::default()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                        materialized_view: None,
                        name: "docs".to_string(),
                        columns: vec![
                            RelationalColumnSchema {
                                name: "id".to_string(),
                                scalar_type: RelationalScalarType::BigInt,
                                nullable: false,
                                default: None,
                            },
                            RelationalColumnSchema {
                                name: "title".to_string(),
                                scalar_type: RelationalScalarType::Text,
                                nullable: false,
                                default: None,
                            },
                            RelationalColumnSchema {
                                name: "body".to_string(),
                                scalar_type: RelationalScalarType::Text,
                                nullable: false,
                                default: None,
                            },
                            RelationalColumnSchema {
                                name: "raw".to_string(),
                                scalar_type: RelationalScalarType::Bytea,
                                nullable: true,
                                default: None,
                            },
                        ],
                        primary_key: vec!["id".to_string()],
                        unique_constraints: Vec::new(),
                        foreign_keys: Vec::new(),
                        indexes: Vec::new(),
                    })],
                },
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("create docs schema")
    }

    fn expected_doc_digest(rows: &[(i64, String, String, Option<Vec<u8>>)]) -> Sha256Digest {
        let mut digest = OrderIndependentDigest::default();
        for (id, title, body, raw) in rows {
            let pk =
                encode_ordered_relational_key(&RelationalKey(vec![RelationalValue::BigInt(*id)]))
                    .unwrap();
            let row = RelationalRow::new(vec![
                RelationalValue::BigInt(*id),
                RelationalValue::Text(title.clone()),
                RelationalValue::Text(body.clone()),
                raw.clone()
                    .map_or(RelationalValue::Null, RelationalValue::Bytea),
            ]);
            digest.add_digest(hash_relational_row(Some(&pk), row.values()));
        }
        digest.finish()
    }

    fn make_session(
        dir: &Path,
        overflow_threshold: usize,
    ) -> super::super::PhysicalBulkImportSession {
        let _ = std::fs::remove_dir_all(dir);
        let mut options = PhysicalBulkImportOptions::default();
        options.overflow_config.threshold_bytes = overflow_threshold;
        super::super::PhysicalBulkImportSession::new(
            dir,
            docs_schema(),
            Catalog::default(),
            options,
        )
        .expect("create session")
    }

    #[test]
    fn presorted_overflow_empty_single_and_error_semantics() {
        // Empty table
        let empty_dir = unique_dir("empty");
        let (mut rel, _graph, _sealer) = make_session(&empty_dir, 64).into_writers().unwrap();
        let summary = rel.begin_table_presorted("docs").unwrap().finish().unwrap();
        assert_eq!(summary.row_count, 0);
        assert_eq!(summary.page_count, 0);
        drop(rel);
        let _ = std::fs::remove_dir_all(&empty_dir);

        // Single row with both Text and Bytea overflow columns
        let single_dir = unique_dir("single");
        let row_data = vec![(
            1_i64,
            "doc-1".to_string(),
            "t".repeat(512),
            Some(vec![0xabu8; 512]),
        )];
        let (mut rel, _graph, _sealer) = make_session(&single_dir, 64).into_writers().unwrap();
        let mut w = rel.begin_table_presorted("docs").unwrap();
        w.push_row(vec![
            RelationalValue::BigInt(row_data[0].0),
            RelationalValue::Text(row_data[0].1.clone()),
            RelationalValue::Text(row_data[0].2.clone()),
            RelationalValue::Bytea(row_data[0].3.clone().unwrap()),
        ])
        .unwrap();
        let summary = w.finish().unwrap();
        assert_eq!(summary.row_count, 1);
        assert_eq!(
            summary.order_independent_digest,
            expected_doc_digest(&row_data)
        );
        drop(rel);
        let _ = std::fs::remove_dir_all(&single_dir);

        // Multiple rows with mixed inline/overflow + exact digest
        let multi_dir = unique_dir("multi");
        let rows = (0..10_i64)
            .map(|id| {
                let body = if id % 2 == 0 {
                    "x".repeat(256)
                } else {
                    format!("short-{id}")
                };
                let raw = if id % 3 == 0 {
                    Some(vec![id as u8; 256])
                } else {
                    None
                };
                (id, format!("title-{id}"), body, raw)
            })
            .collect::<Vec<_>>();
        let (mut rel, _graph, _sealer) = make_session(&multi_dir, 64).into_writers().unwrap();
        let mut w = rel.begin_table_presorted("docs").unwrap();
        for (id, title, body, raw) in &rows {
            w.push_row(vec![
                RelationalValue::BigInt(*id),
                RelationalValue::Text(title.clone()),
                RelationalValue::Text(body.clone()),
                raw.clone()
                    .map_or(RelationalValue::Null, RelationalValue::Bytea),
            ])
            .unwrap();
        }
        let summary = w.finish().unwrap();
        assert_eq!(summary.row_count, rows.len() as u64);
        assert_eq!(summary.order_independent_digest, expected_doc_digest(&rows));
        drop(rel);
        let _ = std::fs::remove_dir_all(&multi_dir);

        // Duplicate PK error
        let dup_dir = unique_dir("dup");
        let (mut rel, _graph, _sealer) = make_session(&dup_dir, 64).into_writers().unwrap();
        let mut w = rel.begin_table_presorted("docs").unwrap();
        w.push_row(vec![
            RelationalValue::BigInt(5),
            RelationalValue::Text("a".into()),
            RelationalValue::Text("b".into()),
            RelationalValue::Null,
        ])
        .unwrap();
        let err = w
            .push_row(vec![
                RelationalValue::BigInt(5),
                RelationalValue::Text("c".into()),
                RelationalValue::Text("d".into()),
                RelationalValue::Null,
            ])
            .unwrap_err();
        assert!(err.to_string().contains("duplicate primary key"));
        drop(w);
        drop(rel);
        let _ = std::fs::remove_dir_all(&dup_dir);

        // Out-of-order PK error
        let ooo_dir = unique_dir("ooo");
        let (mut rel, _graph, _sealer) = make_session(&ooo_dir, 64).into_writers().unwrap();
        let mut w = rel.begin_table_presorted("docs").unwrap();
        w.push_row(vec![
            RelationalValue::BigInt(10),
            RelationalValue::Text("a".into()),
            RelationalValue::Text("b".into()),
            RelationalValue::Null,
        ])
        .unwrap();
        let err = w
            .push_row(vec![
                RelationalValue::BigInt(9),
                RelationalValue::Text("c".into()),
                RelationalValue::Text("d".into()),
                RelationalValue::Null,
            ])
            .unwrap_err();
        assert!(err.to_string().contains("out-of-order primary key"));
        drop(w);
        drop(rel);
        let _ = std::fs::remove_dir_all(&ooo_dir);

        // Type mismatch & NOT NULL errors
        let err_dir = unique_dir("typeerr");
        let (mut rel, _graph, _sealer) = make_session(&err_dir, 64).into_writers().unwrap();
        let mut w = rel.begin_table_presorted("docs").unwrap();
        let err = w
            .push_row(vec![
                RelationalValue::BigInt(1),
                RelationalValue::Null,
                RelationalValue::Text("b".into()),
                RelationalValue::Null,
            ])
            .unwrap_err();
        assert!(err.to_string().contains("NOT NULL"));
        drop(w);
        drop(rel);
        let _ = std::fs::remove_dir_all(&err_dir);

        // Defense-in-depth: validate_row_values must match validate_value_type by
        // rejecting non-TEXT/BYTEA Overflow references directly.
        let schema = docs_schema();
        let table_schema = schema.table_schemas().next().unwrap();
        let bad_overflow = RelationalValue::Overflow(crate::relational::RelationalOverflowRef {
            digest: Sha256Digest::from_bytes([0u8; 32]),
            scalar_type: RelationalScalarType::BigInt,
            compressed_bytes: 8,
            uncompressed_bytes: 8,
        });
        let err = validate_row_values(
            table_schema,
            &[
                bad_overflow,
                RelationalValue::Text("t".into()),
                RelationalValue::Text("b".into()),
                RelationalValue::Null,
            ],
        )
        .unwrap_err();
        assert!(err
            .to_string()
            .contains("overflow values require TEXT or BYTEA"));
    }
}
