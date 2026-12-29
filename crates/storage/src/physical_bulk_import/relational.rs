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
//! pages, external PK merge-sort, bottom-up B-tree indexes, and FK validation.

use super::{
    OrderIndependentDigest, PhysicalBulkImportOptions, PhysicalTableImportSummary,
    BULK_IMPORT_COMMIT_EPOCH, BULK_IMPORT_GENERATION,
};
use crate::file_io::{self as fs, File, OpenOptions};
use crate::io::read_exact_at;
use crate::relational::{
    encode_ordered_relational_key, protected_column_positions, relational_row_page_artifact_file,
    relational_schema_digest, validate_row, BulkTableRootInput, ImmutableRelationalRowPage,
    RelationalIndexGenerationArtifacts, RelationalIndexReadLimits, RelationalIndexRowSource,
    RelationalIndexShadowConfig, RelationalIndexShadowError, RelationalIndexShadowReader,
    RelationalIndexShadowWriter, RelationalKey, RelationalOverflowConfig,
    RelationalOverflowGenerationArtifacts, RelationalOverflowPublicationConfig,
    RelationalOverflowRootReader, RelationalRow, RelationalRowPageEntry,
    RelationalRowPageGenerationArtifacts, RelationalRowPageId, RelationalRowPageLimits,
    RelationalRowPagePublicationConfig, RelationalRowPageRootDescriptor,
    RelationalRowPageRootReader, RelationalScalarType, RelationalState, RelationalTableSchema,
    RelationalValue, StreamingOverflowBulkWriter, StreamingRowPageBulkWriter,
    RELATIONAL_PRIMARY_INDEX_NAME, RELATIONAL_UNIQUE_INDEX_PREFIX,
};
use hawdb_core::{HawDBError, Result};
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::io::{BufReader, BufWriter, Read, Write};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};

const SORT_RUN_IO_BUFFER_BYTES: usize = 64 * 1024;
const SORT_RUN_PAGE_TARGET_BYTES: usize = 64 * 1024;
const SORT_RUN_HEADER: &[u8; 8] = b"HWBSR001";

/// Completed relational generation-1 physical artifacts ready for manifest sealing.
#[derive(Debug)]
pub struct RelationalBulkOutput {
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

/// Streams relational tables directly into generation-1 overflow, row-page, and
/// index artifacts with bounded memory and zero WAL / live-overlay overhead.
pub struct RelationalBulkWriter {
    directory: PathBuf,
    spill_dir: PathBuf,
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
}

impl RelationalBulkWriter {
    pub(crate) fn create(
        directory: PathBuf,
        schemas: &RelationalState,
        options: &PhysicalBulkImportOptions,
    ) -> Result<Self> {
        let mut tables = BTreeMap::new();
        for schema in schemas.table_schemas() {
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

        let overflow_writer = StreamingOverflowBulkWriter::create(
            &directory,
            BULK_IMPORT_GENERATION,
            BULK_IMPORT_COMMIT_EPOCH,
            options.overflow_publication_config,
            options.overflow_config,
        )
        .map_err(HawDBError::from_storage_error)?;
        let page_writer = StreamingRowPageBulkWriter::create(
            &directory,
            BULK_IMPORT_GENERATION,
            BULK_IMPORT_COMMIT_EPOCH,
            options.row_page_config,
        )
        .map_err(HawDBError::from_storage_error)?;
        let spill_dir = directory.join(".bulk-sort-runs");

        Ok(Self {
            directory,
            spill_dir,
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
        })
    }

    /// Returns the registered schema for `table`, if present.
    pub fn table_schema(&self, table: &str) -> Option<&RelationalTableSchema> {
        self.tables.get(table).map(|state| &state.schema)
    }

    /// Begins streaming a table whose rows arrive in strictly ascending
    /// HawDB ordered-primary-key order (zero spill, immediate page writes).
    /// Out-of-order or duplicate primary keys fail closed.
    pub fn begin_table_presorted<'a>(
        &'a mut self,
        table: &str,
    ) -> Result<PresortedTableBulkWriter<'a>> {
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
            current_estimated_bytes: 0,
            finished: false,
        })
    }

    /// Begins streaming a table whose rows may arrive in arbitrary order.
    /// Large values are externalized immediately to overflow extents before
    /// sorting; rows exceeding `relational_sort_memory_bytes` are externally
    /// merge-sorted with bounded RAM. Duplicate primary keys fail closed.
    pub fn begin_table<'a>(&'a mut self, table: &str) -> Result<UnorderedTableBulkWriter<'a>> {
        let table_state = self.tables.get_mut(table).ok_or_else(|| {
            HawDBError::Storage(format!("unknown relational table {table} in bulk import"))
        })?;
        if table_state.written {
            return Err(HawDBError::Storage(format!(
                "relational table {table} was already imported"
            )));
        }
        table_state.written = true;
        let ordinal = self.table_ordinal;
        self.table_ordinal += 1;
        Ok(UnorderedTableBulkWriter {
            writer: self,
            table: table.to_string(),
            table_ordinal: ordinal,
            chunk: Vec::new(),
            chunk_bytes: 0,
            spill_runs: Vec::new(),
            finished: false,
        })
    }

    /// Seals overflow extents, row-page roots, bottom-up B-tree indexes, and
    /// optional foreign-key validation.
    pub fn finish(self) -> Result<RelationalBulkOutput> {
        let directory = self.directory;
        let spill_dir = self.spill_dir;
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
        let mut raw_descriptors = BTreeMap::new();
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
            raw_descriptors.insert(name.clone(), state.descriptors.clone());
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
        let page_file_path =
            directory.join(relational_row_page_artifact_file(BULK_IMPORT_GENERATION));
        let raw_source = RawRowPageIndexRowSource {
            page_file: File::open(&page_file_path)?,
            descriptors: raw_descriptors,
            page_limits: row_page_config.page_limits,
        };
        let index_report = RelationalIndexShadowWriter::new(index_shadow_config)
            .publish_generation_from_source(
                &directory,
                &relational_state,
                &raw_source,
                BULK_IMPORT_GENERATION,
                BULK_IMPORT_COMMIT_EPOCH,
            )
            .map_err(HawDBError::from_storage_error)?;

        if validate_fks {
            validate_bulk_foreign_keys(
                &directory,
                &relational_state,
                &raw_source,
                index_report.generation_artifacts,
                index_shadow_config,
            )?;
        }

        let _ = fs::remove_dir_all(&spill_dir);

        Ok(RelationalBulkOutput {
            overflow_artifacts: overflow_report.generation_artifacts,
            row_artifacts: row_report.generation_artifacts,
            index_artifacts: index_report.generation_artifacts,
            overflow_extent_count: overflow_report.extent_count,
            overflow_extent_bytes: overflow_report.extent_artifact_bytes,
            index_root_count: index_report.index_roots,
            tables: table_summaries,
        })
    }

    fn prepare_row(
        &mut self,
        table: &str,
        mut values: Vec<RelationalValue>,
    ) -> Result<(Vec<u8>, RelationalKey, RelationalRow)> {
        let state = self
            .tables
            .get_mut(table)
            .expect("table writer references registered table");
        // Validate schema shape & types before writing any overflow extent.
        let threshold = self.overflow_config.threshold_bytes;
        let has_overflow = values.iter().enumerate().any(|(pos, value)| {
            !state.protected_columns.contains(&pos)
                && match value {
                    RelationalValue::Text(text) => text.len() >= threshold,
                    RelationalValue::Bytea(bytes) => bytes.len() >= threshold,
                    _ => false,
                }
        });
        let row = if has_overflow {
            // Quick pre-validation of column count, nullability, and scalar types.
            if values.len() != state.schema.columns.len() {
                return Err(HawDBError::Storage(format!(
                    "table {table} expects {} columns, got {}",
                    state.schema.columns.len(),
                    values.len()
                )));
            }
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
            validate_row(&state.schema, &row).map_err(HawDBError::from_storage_error)?;
            row
        } else {
            let row = RelationalRow::new(values);
            validate_row(&state.schema, &row).map_err(HawDBError::from_storage_error)?;
            row
        };

        let primary_key = if state.primary_key_positions.is_empty() {
            state.last_row_id = state.last_row_id.checked_add(1).ok_or_else(|| {
                HawDBError::Storage(format!("table {table} hidden row id overflow"))
            })?;
            RelationalKey(vec![RelationalValue::BigInt(state.last_row_id)])
        } else {
            let mut key_values = Vec::with_capacity(state.primary_key_positions.len());
            for &pos in &state.primary_key_positions {
                let value = row.values()[pos].clone();
                if matches!(value, RelationalValue::Null) {
                    return Err(HawDBError::Storage(format!(
                        "table {table} primary key contains NULL"
                    )));
                }
                key_values.push(value);
            }
            RelationalKey(key_values)
        };
        let ordered_pk =
            encode_ordered_relational_key(&primary_key).map_err(HawDBError::from_storage_error)?;

        let row_digest = hash_relational_row(&ordered_pk, &row);
        state.digest.add_digest(row_digest);
        state.row_count = state
            .row_count
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage(format!("table {table} row count overflow")))?;

        Ok((ordered_pk, primary_key, row))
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
    current_estimated_bytes: usize,
    finished: bool,
}

impl PresortedTableBulkWriter<'_> {
    pub fn push_row(&mut self, values: Vec<RelationalValue>) -> Result<()> {
        let (ordered_pk, primary_key, row) = self.writer.prepare_row(&self.table, values)?;
        if let Some(prev) = self.prev_ordered_pk.as_ref() {
            match ordered_pk.cmp(prev) {
                Ordering::Equal => {
                    return Err(HawDBError::Storage(format!(
                        "duplicate primary key in table {}",
                        self.table
                    )));
                }
                Ordering::Less => {
                    return Err(HawDBError::Storage(format!(
                        "out-of-order primary key in presorted table {}",
                        self.table
                    )));
                }
                Ordering::Greater => {}
            }
        }
        let entry_bytes = estimate_entry_bytes(&ordered_pk, &row);
        let target_bytes = self.writer.row_page_config.target_page_bytes.get();
        let max_rows = self.writer.row_page_config.page_limits.max_rows.get();
        if !self.current_rows.is_empty()
            && (self.current_estimated_bytes.saturating_add(entry_bytes) > target_bytes
                || self.current_rows.len() >= max_rows)
        {
            let batch = std::mem::take(&mut self.current_rows);
            self.current_estimated_bytes = 0;
            self.writer.flush_page(&self.table, batch)?;
        }
        self.prev_ordered_pk = Some(ordered_pk);
        self.current_estimated_bytes = self.current_estimated_bytes.saturating_add(entry_bytes);
        self.current_rows
            .push(RelationalRowPageEntry { primary_key, row });
        Ok(())
    }

    pub fn finish(mut self) -> Result<PhysicalTableImportSummary> {
        self.finished = true;
        let batch = std::mem::take(&mut self.current_rows);
        self.writer.flush_page(&self.table, batch)?;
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
        if !self.finished && !self.current_rows.is_empty() {
            let batch = std::mem::take(&mut self.current_rows);
            let _ = self.writer.flush_page(&self.table, batch);
        }
    }
}

struct SortBufferEntry {
    ordered_pk: Vec<u8>,
    entry: RelationalRowPageEntry,
}

/// Streaming writer for a table whose rows may arrive in any order.
pub struct UnorderedTableBulkWriter<'a> {
    writer: &'a mut RelationalBulkWriter,
    table: String,
    table_ordinal: usize,
    chunk: Vec<SortBufferEntry>,
    chunk_bytes: usize,
    spill_runs: Vec<PathBuf>,
    finished: bool,
}

impl UnorderedTableBulkWriter<'_> {
    pub fn push_row(&mut self, values: Vec<RelationalValue>) -> Result<()> {
        let (ordered_pk, primary_key, row) = self.writer.prepare_row(&self.table, values)?;
        let entry_bytes =
            estimate_entry_bytes(&ordered_pk, &row) + std::mem::size_of::<SortBufferEntry>();
        if !self.chunk.is_empty()
            && self.chunk_bytes.saturating_add(entry_bytes) > self.writer.sort_memory_bytes
        {
            self.spill_chunk()?;
        }
        self.chunk_bytes = self.chunk_bytes.saturating_add(entry_bytes);
        self.chunk.push(SortBufferEntry {
            ordered_pk,
            entry: RelationalRowPageEntry { primary_key, row },
        });
        Ok(())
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
        fs::create_dir_all(&self.writer.spill_dir)?;
        let run_path = self.writer.spill_dir.join(format!(
            "table_{}_run_{}.hawdb",
            self.table_ordinal,
            self.spill_runs.len()
        ));
        let state = &self.writer.tables[&self.table];
        let schema_digest = state.schema_digest;
        let column_count = state.column_count.get() as usize;
        let limits = self.writer.row_page_config.page_limits;

        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&run_path)?;
        let mut out = BufWriter::with_capacity(SORT_RUN_IO_BUFFER_BYTES, file);
        out.write_all(SORT_RUN_HEADER)?;
        let mut page_rows = Vec::new();
        let mut page_bytes = 0usize;
        let mut run_page_id = 1u64;
        for item in self.chunk.drain(..) {
            let est = estimate_entry_bytes(&item.ordered_pk, &item.entry.row);
            if !page_rows.is_empty()
                && (page_bytes.saturating_add(est) > SORT_RUN_PAGE_TARGET_BYTES
                    || page_rows.len() >= limits.max_rows.get())
            {
                write_spill_page(
                    &mut out,
                    run_page_id,
                    schema_digest,
                    column_count,
                    std::mem::take(&mut page_rows),
                    limits,
                )?;
                run_page_id += 1;
                page_bytes = 0;
            }
            page_bytes = page_bytes.saturating_add(est);
            page_rows.push(item.entry);
        }
        if !page_rows.is_empty() {
            write_spill_page(
                &mut out,
                run_page_id,
                schema_digest,
                column_count,
                page_rows,
                limits,
            )?;
        }
        out.flush()?;
        self.spill_runs.push(run_path);
        self.chunk_bytes = 0;
        Ok(())
    }

    pub fn finish(mut self) -> Result<PhysicalTableImportSummary> {
        self.finished = true;
        let target_bytes = self.writer.row_page_config.target_page_bytes.get();
        let max_rows = self.writer.row_page_config.page_limits.max_rows.get();
        let limits = self.writer.row_page_config.page_limits;

        if self.spill_runs.is_empty() {
            // Fast path: entire table fit in sort memory, zero disk spill!
            self.chunk
                .sort_unstable_by(|a, b| a.ordered_pk.cmp(&b.ordered_pk));
            let mut prev_pk: Option<Vec<u8>> = None;
            let mut page_rows = Vec::new();
            let mut page_bytes = 0usize;
            for item in self.chunk.drain(..) {
                if prev_pk.as_deref() == Some(item.ordered_pk.as_slice()) {
                    return Err(HawDBError::Storage(format!(
                        "duplicate primary key in table {}",
                        self.table
                    )));
                }
                let est = estimate_entry_bytes(&item.ordered_pk, &item.entry.row);
                if !page_rows.is_empty()
                    && (page_bytes.saturating_add(est) > target_bytes
                        || page_rows.len() >= max_rows)
                {
                    let batch = std::mem::take(&mut page_rows);
                    page_bytes = 0;
                    self.writer.flush_page(&self.table, batch)?;
                }
                prev_pk = Some(item.ordered_pk);
                page_bytes = page_bytes.saturating_add(est);
                page_rows.push(item.entry);
            }
            if !page_rows.is_empty() {
                self.writer.flush_page(&self.table, page_rows)?;
            }
        } else {
            if !self.chunk.is_empty() {
                self.spill_chunk()?;
            }
            let run_paths = std::mem::take(&mut self.spill_runs);
            let mut readers = Vec::with_capacity(run_paths.len());
            for path in &run_paths {
                readers.push(SpillRunReader::open(path, limits)?);
            }
            let mut heap: BinaryHeap<Reverse<MergeHeapItem>> = BinaryHeap::new();
            for (run_idx, reader) in readers.iter_mut().enumerate() {
                if let Some((ordered_pk, entry)) = reader.next_entry()? {
                    heap.push(Reverse(MergeHeapItem {
                        ordered_pk,
                        run_idx,
                        entry,
                    }));
                }
            }
            let mut prev_pk: Option<Vec<u8>> = None;
            let mut page_rows = Vec::new();
            let mut page_bytes = 0usize;
            while let Some(Reverse(item)) = heap.pop() {
                if prev_pk.as_deref() == Some(item.ordered_pk.as_slice()) {
                    return Err(HawDBError::Storage(format!(
                        "duplicate primary key in table {}",
                        self.table
                    )));
                }
                if let Some((next_pk, next_entry)) = readers[item.run_idx].next_entry()? {
                    heap.push(Reverse(MergeHeapItem {
                        ordered_pk: next_pk,
                        run_idx: item.run_idx,
                        entry: next_entry,
                    }));
                }
                let est = estimate_entry_bytes(&item.ordered_pk, &item.entry.row);
                if !page_rows.is_empty()
                    && (page_bytes.saturating_add(est) > target_bytes
                        || page_rows.len() >= max_rows)
                {
                    let batch = std::mem::take(&mut page_rows);
                    page_bytes = 0;
                    self.writer.flush_page(&self.table, batch)?;
                }
                prev_pk = Some(item.ordered_pk);
                page_bytes = page_bytes.saturating_add(est);
                page_rows.push(item.entry);
            }
            if !page_rows.is_empty() {
                self.writer.flush_page(&self.table, page_rows)?;
            }
            drop(readers);
            for path in run_paths {
                let _ = fs::remove_file(path);
            }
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
        for path in self.spill_runs.drain(..) {
            let _ = fs::remove_file(path);
        }
    }
}

struct MergeHeapItem {
    ordered_pk: Vec<u8>,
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
    out.write_all(&len.to_le_bytes())?;
    out.write_all(&encoded)?;
    Ok(())
}

struct SpillRunReader {
    reader: BufReader<File>,
    limits: RelationalRowPageLimits,
    current_page: std::vec::IntoIter<RelationalRowPageEntry>,
    eof: bool,
}

impl SpillRunReader {
    fn open(path: &Path, limits: RelationalRowPageLimits) -> Result<Self> {
        let file = File::open(path)?;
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
            limits,
            current_page: Vec::new().into_iter(),
            eof: false,
        })
    }

    fn next_entry(&mut self) -> Result<Option<(Vec<u8>, RelationalRowPageEntry)>> {
        loop {
            if let Some(entry) = self.current_page.next() {
                let ordered_pk = encode_ordered_relational_key(&entry.primary_key)
                    .map_err(HawDBError::from_storage_error)?;
                return Ok(Some((ordered_pk, entry)));
            }
            if self.eof {
                return Ok(None);
            }
            let mut len_bytes = [0u8; 4];
            match self.reader.read_exact(&mut len_bytes) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                    self.eof = true;
                    return Ok(None);
                }
                Err(error) => return Err(error.into()),
            }
            let len = u32::from_le_bytes(len_bytes) as usize;
            let mut buf = vec![0u8; len];
            self.reader.read_exact(&mut buf)?;
            let page = ImmutableRelationalRowPage::decode(&buf, self.limits)
                .map_err(HawDBError::from_storage_error)?;
            self.current_page = page.rows.into_iter();
        }
    }
}

/// Zero-overflow-hydration sequential reader over freshly written generation-1
/// row pages. Because all indexed, unique, FK, predicate, and INCLUDE columns
/// are protected from overflow externalization, `RelationalIndexShadowWriter`
/// never needs to read or decompress overflow extents during index building.
struct RawRowPageIndexRowSource {
    page_file: File,
    descriptors: BTreeMap<String, Vec<RelationalRowPageRootDescriptor>>,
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
        let Some(descriptors) = self.descriptors.get(table) else {
            return Err(RelationalIndexShadowError::Corrupt(format!(
                "bulk index row source is missing table {table}"
            )));
        };
        let mut buf = Vec::new();
        for descriptor in descriptors {
            let len = descriptor.page_integrity.encoded_len as usize;
            buf.resize(len, 0);
            read_exact_at(&self.page_file, &mut buf, descriptor.physical_offset).map_err(
                |error| {
                    RelationalIndexShadowError::Durability(format!(
                        "read bulk row page {}: {error}",
                        descriptor.logical_page_id.get()
                    ))
                },
            )?;
            let page = ImmutableRelationalRowPage::decode(&buf, self.page_limits)
                .map_err(|error| RelationalIndexShadowError::Corrupt(error.to_string()))?;
            for entry in &page.rows {
                visit(&entry.primary_key, &entry.row)?;
            }
        }
        Ok(())
    }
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
    let index_reader = RelationalIndexShadowReader::open_bound_generation(
        directory,
        index_artifacts,
        index_config,
    )
    .map_err(HawDBError::from_storage_error)?;
    let read_limits = RelationalIndexReadLimits::default();

    for schema in state.table_schemas() {
        for foreign in &schema.foreign_keys {
            let local_positions = foreign
                .columns
                .iter()
                .map(|name| {
                    schema.column_position(name).ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "foreign key on {} references unknown column {name}",
                            schema.name
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let parent_schema = state
                .table_schema(&foreign.referenced_table)
                .ok_or_else(|| {
                    HawDBError::Storage(format!(
                        "foreign key on {} references unknown table {}",
                        schema.name, foreign.referenced_table
                    ))
                })?;
            let parent_index_name =
                find_parent_unique_index_name(parent_schema, &foreign.referenced_columns)
                    .ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "foreign key from {} must reference a primary or unique key on {}",
                            schema.name, foreign.referenced_table
                        ))
                    })?;

            let mut validation_error: Option<HawDBError> = None;
            raw_source
                .visit_rows(&schema.name, &mut |_pk, row| {
                    if validation_error.is_some() {
                        return Ok(());
                    }
                    let mut fk_values = Vec::with_capacity(local_positions.len());
                    for &pos in &local_positions {
                        let value = row.values()[pos].clone();
                        if matches!(value, RelationalValue::Null) {
                            return Ok(());
                        }
                        fk_values.push(value);
                    }
                    let key = RelationalKey(fk_values);
                    let (count, _) = index_reader.count_exact_postings(
                        &foreign.referenced_table,
                        &parent_index_name,
                        &key,
                        read_limits,
                    )?;
                    if count == 0 {
                        validation_error = Some(HawDBError::Storage(format!(
                            "foreign key from {} to {} has no visible target",
                            schema.name, foreign.referenced_table
                        )));
                    }
                    Ok(())
                })
                .map_err(HawDBError::from_storage_error)?;
            if let Some(error) = validation_error {
                return Err(error);
            }
        }
    }
    Ok(())
}

fn find_parent_unique_index_name(
    parent_schema: &RelationalTableSchema,
    referenced_columns: &[String],
) -> Option<String> {
    if parent_schema.primary_key == referenced_columns {
        return Some(RELATIONAL_PRIMARY_INDEX_NAME.to_string());
    }
    for (ordinal, columns) in parent_schema.unique_constraints.iter().enumerate() {
        if columns == referenced_columns {
            return Some(format!("{RELATIONAL_UNIQUE_INDEX_PREFIX}{ordinal}"));
        }
    }
    for index in &parent_schema.indexes {
        if index.unique && index.predicate.is_none() && index.columns == referenced_columns {
            return Some(index.name.clone());
        }
    }
    None
}

fn estimate_entry_bytes(ordered_pk: &[u8], row: &RelationalRow) -> usize {
    let mut bytes = 64 + ordered_pk.len() + row.values().len() * 16;
    for value in row.values() {
        bytes = bytes.saturating_add(match value {
            RelationalValue::Null => 1,
            RelationalValue::Boolean(_) => 2,
            RelationalValue::BigInt(_)
            | RelationalValue::DoublePrecision(_)
            | RelationalValue::Timestamp(_)
            | RelationalValue::TimestampTz(_) => 9,
            RelationalValue::Decimal(_) | RelationalValue::Uuid(_) => 17,
            RelationalValue::Text(text) => 8 + text.len(),
            RelationalValue::Bytea(raw) => 8 + raw.len(),
            RelationalValue::Vector(vec) => 8 + vec.encoded().len(),
            RelationalValue::Overflow(_) => 56,
        });
    }
    bytes
}

fn hash_relational_row(ordered_pk: &[u8], row: &RelationalRow) -> Sha256Digest {
    let mut hasher = IntegrityHasher::new();
    hasher.update(&(ordered_pk.len() as u64).to_le_bytes());
    hasher.update(ordered_pk);
    hasher.update(&(row.values().len() as u64).to_le_bytes());
    for value in row.values() {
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
                hasher.update(&v.to_le_bytes());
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
