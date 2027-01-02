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

//! Relational row execution over caller-pinned storage readers.

#[cfg(test)]
pub(crate) mod tests;

use crate::field_plan::RelationalFieldPlan;
use hawdb_core::RuntimeTaskContext;
use hawdb_core::{HawDBError, Result};
use hawdb_storage::{
    projection_generation::{
        decode_projection_relational_member, ProjectionGenerationError,
        ProjectionGenerationReadLimits, ProjectionGenerationReader,
    },
    relational::{
        encode_relational_primary_key, RelationalError, RelationalHydrationBudget, RelationalKey,
        RelationalPrimaryKeyRange, RelationalProjectedField, RelationalProjectedRow,
        RelationalProjectedRowView, RelationalRow, RelationalRowPageDemandReadError,
        RelationalRowPageProjectedFields, RelationalRowPageProjectedRangeFields,
        RelationalRowPageReadViewIdentity, RelationalRowPageSnapshotPointReport,
        RelationalRowPageSnapshotPointsReport, RelationalRowPageSnapshotRangeReport,
        RelationalRowPageSnapshotReadError, RelationalRowPageSnapshotReadLimits,
        RelationalRowPageSnapshotReader, RelationalRowPageSnapshotRowSource, RelationalState,
        RelationalValue, RelationalValueRef,
    },
};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::ops::Bound;
use std::sync::Arc;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelationalRowExecutionEvidence {
    pub runtime_path: &'static str,
    pub base_generation: Option<u64>,
    pub delta_generation: Option<u64>,
    pub base_commit_epoch: Option<u64>,
    pub visible_commit_epoch: Option<u64>,
    pub root_set_digest: Option<String>,
    pub descriptor_reads: usize,
    pub logical_pages: usize,
    pub logical_bytes: usize,
    pub file_pages: usize,
    pub file_bytes: usize,
    pub cache_hits: usize,
    pub cache_misses: usize,
    pub cache_admission_rejections: usize,
    pub rows_visited: usize,
    pub borrowed_rows_visited: usize,
    pub owned_rows_visited: usize,
    pub index_covered_rows: usize,
    /// Search postings whose payloads were decoded by an index-native ranker.
    pub postings_visited: usize,
    /// Search posting blocks whose headers and payloads were read.
    pub posting_blocks_read: usize,
    /// Search posting blocks excluded by safe block bounds without decoding.
    pub posting_blocks_skipped: usize,
    pub overlay_entries: usize,
    pub overlay_resident_bytes: usize,
    /// Recursive-term evaluations completed by bounded recursive unions.
    pub recursive_iterations: usize,
    /// Largest statement-scoped working table exposed to a recursive term.
    pub recursive_working_rows_peak: usize,
    /// Rows retained by recursive unions before the outer query tail.
    pub recursive_rows_emitted: usize,
    /// Cumulative recursive seed/term work admitted by the hard work ceiling.
    pub recursive_work: usize,
    pub projection_generation: Option<String>,
    pub projection_source_watermark: Option<u64>,
    pub projection_version: Option<u64>,
    pub projection_publication_commit_epoch: Option<u64>,
}

#[derive(Debug)]
pub(crate) struct MappedMemoryFields {
    sorted: bool,
    fields: Box<[usize]>,
}

#[derive(Debug, Clone)]
pub(crate) enum MemoryFieldSet {
    Prefix(usize),
    Bitmask(u64),
    Mapped(Arc<MappedMemoryFields>),
}

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(std::mem::size_of::<MemoryFieldSet>() <= 16);
    assert!(std::mem::size_of::<RelationalRowSource<'_>>() <= 32);
    assert!(std::mem::size_of::<Option<RelationalRowSource<'_>>>() <= 32);
};

impl MemoryFieldSet {
    fn inline_from_slice(fields: &[usize]) -> Option<Self> {
        if fields
            .iter()
            .enumerate()
            .all(|(position, &ordinal)| ordinal == position)
        {
            return Some(Self::Prefix(fields.len()));
        }
        if fields.windows(2).all(|window| window[0] < window[1])
            && fields.last().is_some_and(|&last| last < u64::BITS as usize)
        {
            let mut mask = 0u64;
            for &ordinal in fields {
                mask |= 1u64 << ordinal;
            }
            return Some(Self::Bitmask(mask));
        }
        None
    }

    fn mapped_from_slice(fields: &[usize]) -> Self {
        let sorted = fields.windows(2).all(|window| window[0] < window[1]);
        Self::Mapped(Arc::new(MappedMemoryFields {
            sorted,
            fields: fields.into(),
        }))
    }

    #[cfg(test)]
    fn from_slice(fields: &[usize]) -> Self {
        Self::inline_from_slice(fields).unwrap_or_else(|| Self::mapped_from_slice(fields))
    }

    #[inline]
    fn as_ref(&self) -> MemoryFieldRef<'_> {
        match self {
            Self::Prefix(len) => MemoryFieldRef::Prefix(*len),
            Self::Bitmask(mask) => MemoryFieldRef::Bitmask(*mask),
            Self::Mapped(mapped) => {
                if mapped.sorted {
                    MemoryFieldRef::Sorted(&mapped.fields)
                } else {
                    MemoryFieldRef::Unsorted(&mapped.fields)
                }
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Prefix(len) => *len,
            Self::Bitmask(mask) => mask.count_ones() as usize,
            Self::Mapped(mapped) => mapped.fields.len(),
        }
    }

    fn is_exact_prefix(&self, expected: usize) -> bool {
        match self {
            Self::Prefix(len) => *len == expected,
            Self::Bitmask(mask) => {
                expected <= u64::BITS as usize
                    && if expected == u64::BITS as usize {
                        *mask == u64::MAX
                    } else {
                        *mask == (1u64 << expected) - 1
                    }
            }
            Self::Mapped(mapped) => {
                mapped.sorted
                    && mapped.fields.len() == expected
                    && mapped
                        .fields
                        .iter()
                        .enumerate()
                        .all(|(position, &ordinal)| ordinal == position)
            }
        }
    }

    fn contains(&self, ordinal: usize) -> bool {
        self.as_ref().contains(ordinal)
    }

    fn iter_ordinals(&self) -> impl Iterator<Item = usize> + '_ {
        self.as_ref().iter_ordinals()
    }
}

#[derive(Debug, Clone, Copy)]
enum MemoryFieldRef<'a> {
    Prefix(usize),
    Bitmask(u64),
    Sorted(&'a [usize]),
    Unsorted(&'a [usize]),
}

impl<'a> MemoryFieldRef<'a> {
    fn from_slice(fields: &'a [usize]) -> Self {
        if fields
            .iter()
            .enumerate()
            .all(|(position, &ordinal)| ordinal == position)
        {
            return Self::Prefix(fields.len());
        }
        if fields.windows(2).all(|window| window[0] < window[1]) {
            if fields.last().is_some_and(|&last| last < u64::BITS as usize) {
                let mut mask = 0u64;
                for &ordinal in fields {
                    mask |= 1u64 << ordinal;
                }
                Self::Bitmask(mask)
            } else {
                Self::Sorted(fields)
            }
        } else {
            Self::Unsorted(fields)
        }
    }

    #[inline]
    fn contains(self, ordinal: usize) -> bool {
        match self {
            Self::Prefix(len) => ordinal < len,
            Self::Bitmask(mask) => ordinal < u64::BITS as usize && (mask & (1u64 << ordinal)) != 0,
            Self::Sorted(fields) => fields.binary_search(&ordinal).is_ok(),
            Self::Unsorted(fields) => fields.contains(&ordinal),
        }
    }

    fn iter_ordinals(self) -> impl Iterator<Item = usize> + 'a {
        let mut remaining = match self {
            Self::Bitmask(mask) => mask,
            Self::Prefix(_) | Self::Sorted(_) | Self::Unsorted(_) => 0,
        };
        let (range_end, slice) = match self {
            Self::Prefix(len) => (len, [].as_slice()),
            Self::Bitmask(_) => (0, [].as_slice()),
            Self::Sorted(fields) | Self::Unsorted(fields) => (0, fields),
        };
        (0..range_end)
            .chain(std::iter::from_fn(move || {
                if remaining == 0 {
                    return None;
                }
                let ordinal = remaining.trailing_zeros() as usize;
                remaining &= remaining - 1;
                Some(ordinal)
            }))
            .chain(slice.iter().copied())
    }
}

#[derive(Debug, Clone)]
enum RelationalReadRowInner {
    Projected(RelationalProjectedRow),
    Memory {
        primary_key: RelationalKey,
        row: RelationalRow,
        fields: MemoryFieldSet,
    },
}

#[derive(Debug, Clone)]
pub(crate) enum RelationalRowSource<'a> {
    Owned(RelationalReadRow),
    BorrowedMemory {
        primary_key: &'a RelationalKey,
        row: &'a RelationalRow,
        fields: MemoryFieldSet,
    },
}

fn projected_fields_bytes_memory(row: &RelationalRow, fields: &MemoryFieldSet) -> usize {
    let values = row.values();
    fields.iter_ordinals().fold(
        fields
            .len()
            .saturating_mul(std::mem::size_of::<RelationalProjectedField>()),
        |acc, ordinal| acc.saturating_add(values[ordinal].estimated_payload_bytes()),
    )
}

fn estimated_memory_bytes_for(primary_key: &RelationalKey, projected_fields_bytes: usize) -> usize {
    let key_values = &primary_key.0;
    let key_bytes = key_values.iter().fold(
        key_values
            .len()
            .saturating_mul(std::mem::size_of::<RelationalValue>()),
        |acc, value| acc.saturating_add(value.estimated_payload_bytes()),
    );
    std::mem::size_of::<RelationalProjectedRow>()
        .saturating_add(key_bytes)
        .saturating_add(projected_fields_bytes)
}

fn resident_bytes_for(primary_key: &RelationalKey, projected_fields_bytes: usize) -> usize {
    std::mem::size_of::<RelationalReadRow>()
        .saturating_add(std::mem::size_of::<RelationalProjectedRow>())
        .saturating_add(primary_key.0.iter().fold(0usize, |acc, value| {
            acc.saturating_add(value.estimated_payload_bytes())
        }))
        .saturating_add(projected_fields_bytes)
}

fn memory_row_value<'a>(
    row: &'a RelationalRow,
    fields: &MemoryFieldSet,
    ordinal: usize,
) -> Result<&'a RelationalValue> {
    if !fields.contains(ordinal) {
        return Err(HawDBError::StorageIntegrity(format!(
            "relational row projection omitted required field {ordinal}"
        )));
    }
    row.values().get(ordinal).ok_or_else(|| {
        HawDBError::StorageIntegrity(format!(
            "relational row projection omitted required field {ordinal}"
        ))
    })
}

impl<'a> RelationalRowSource<'a> {
    pub(crate) fn as_ref(&self) -> RelationalReadRowRef<'_> {
        match self {
            Self::Owned(row) => row.as_ref(),
            Self::BorrowedMemory {
                #[cfg(test)]
                primary_key,
                row,
                fields,
                ..
            } => RelationalReadRowRef {
                row: RelationalReadRowView::Memory {
                    #[cfg(test)]
                    primary_key,
                    row,
                    fields: fields.as_ref(),
                },
            },
        }
    }

    pub(crate) fn primary_key(&self) -> &RelationalKey {
        match self {
            Self::Owned(row) => row.primary_key(),
            Self::BorrowedMemory { primary_key, .. } => primary_key,
        }
    }

    fn projected_fields_bytes(&self) -> usize {
        match self {
            Self::Owned(row) => row.projected_fields_bytes(),
            Self::BorrowedMemory { row, fields, .. } => projected_fields_bytes_memory(row, fields),
        }
    }

    pub(crate) fn estimated_memory_bytes(&self) -> usize {
        estimated_memory_bytes_for(self.primary_key(), self.projected_fields_bytes())
    }

    pub(crate) fn value(&self, ordinal: usize) -> Result<&RelationalValue> {
        match self {
            Self::Owned(row) => row.value(ordinal),
            Self::BorrowedMemory { row, fields, .. } => memory_row_value(row, fields, ordinal),
        }
    }

    pub(crate) fn resident_bytes(&self) -> usize {
        resident_bytes_for(self.primary_key(), self.projected_fields_bytes())
    }

    pub(crate) fn into_owned(self) -> RelationalReadRow {
        match self {
            Self::Owned(row) => row,
            Self::BorrowedMemory {
                primary_key,
                row,
                fields,
            } => RelationalReadRow {
                inner: Arc::new(RelationalReadRowInner::Memory {
                    primary_key: primary_key.clone(),
                    row: row.clone(),
                    fields,
                }),
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn is_borrowed_memory(&self) -> bool {
        matches!(self, Self::BorrowedMemory { .. })
    }
}

#[derive(Debug, Clone)]
pub struct RelationalReadRow {
    inner: Arc<RelationalReadRowInner>,
}

impl RelationalReadRow {
    pub(crate) fn from_values(values: Vec<RelationalValue>) -> Self {
        let fields = values
            .into_iter()
            .enumerate()
            .map(|(ordinal, value)| RelationalProjectedField { ordinal, value })
            .collect();
        Self::from_projected(RelationalProjectedRow {
            primary_key: RelationalKey(Vec::new()),
            fields,
        })
    }

    fn from_projected(row: RelationalProjectedRow) -> Self {
        Self {
            inner: Arc::new(RelationalReadRowInner::Projected(row)),
        }
    }

    fn materialize_projected(
        primary_key: RelationalKey,
        row: &RelationalRow,
        fields: &MemoryFieldSet,
    ) -> RelationalProjectedRow {
        let values = row.values();
        let projected_fields = fields
            .iter_ordinals()
            .map(|ordinal| RelationalProjectedField {
                ordinal,
                value: values[ordinal].clone(),
            })
            .collect();
        RelationalProjectedRow {
            primary_key,
            fields: projected_fields,
        }
    }

    pub(crate) fn with_vector_distance(self, ordinal: usize, distance: f64) -> Self {
        let mut row = match Arc::unwrap_or_clone(self.inner) {
            RelationalReadRowInner::Projected(row) => row,
            RelationalReadRowInner::Memory {
                primary_key,
                row,
                fields,
            } => Self::materialize_projected(primary_key, &row, &fields),
        };
        row.fields.push(RelationalProjectedField {
            ordinal,
            value: hawdb_storage::relational::RelationalValue::DoublePrecision(distance),
        });
        Self::from_projected(row)
    }

    pub(crate) fn into_relational_row(self, expected_columns: usize) -> Result<RelationalRow> {
        match Arc::unwrap_or_clone(self.inner) {
            RelationalReadRowInner::Projected(projected) => {
                if projected.fields.len() != expected_columns {
                    return Err(HawDBError::StorageIntegrity(format!(
                        "relational row projection expected {expected_columns} fields, found {}",
                        projected.fields.len()
                    )));
                }
                let mut values = Vec::with_capacity(expected_columns);
                for (expected_ordinal, field) in projected.fields.into_iter().enumerate() {
                    if field.ordinal != expected_ordinal {
                        return Err(HawDBError::StorageIntegrity(format!(
                            "relational row projection omitted required field {expected_ordinal}"
                        )));
                    }
                    values.push(field.value);
                }
                Ok(RelationalRow::new(values))
            }
            RelationalReadRowInner::Memory { row, fields, .. } => {
                if fields.is_exact_prefix(expected_columns)
                    && row.values().len() == expected_columns
                {
                    return Ok(row);
                }
                if fields.len() != expected_columns {
                    return Err(HawDBError::StorageIntegrity(format!(
                        "relational row projection expected {expected_columns} fields, found {}",
                        fields.len()
                    )));
                }
                let source = row.values();
                let mut values = Vec::with_capacity(expected_columns);
                for (expected_ordinal, ordinal) in fields.iter_ordinals().enumerate() {
                    if ordinal != expected_ordinal {
                        return Err(HawDBError::StorageIntegrity(format!(
                            "relational row projection omitted required field {expected_ordinal}"
                        )));
                    }
                    values.push(source[ordinal].clone());
                }
                Ok(RelationalRow::new(values))
            }
        }
    }

    pub fn as_ref(&self) -> RelationalReadRowRef<'_> {
        match self.inner.as_ref() {
            RelationalReadRowInner::Projected(row) => RelationalReadRowRef {
                row: RelationalReadRowView::Projected(RelationalProjectedRowView::Owned(row)),
            },
            RelationalReadRowInner::Memory {
                #[cfg(test)]
                primary_key,
                row,
                fields,
                ..
            } => RelationalReadRowRef {
                row: RelationalReadRowView::Memory {
                    #[cfg(test)]
                    primary_key,
                    row,
                    fields: fields.as_ref(),
                },
            },
        }
    }

    pub fn primary_key(&self) -> &RelationalKey {
        match self.inner.as_ref() {
            RelationalReadRowInner::Projected(row) => &row.primary_key,
            RelationalReadRowInner::Memory { primary_key, .. } => primary_key,
        }
    }

    fn projected_fields_bytes(&self) -> usize {
        match self.inner.as_ref() {
            RelationalReadRowInner::Projected(row) => row.fields.iter().fold(
                row.fields
                    .len()
                    .saturating_mul(std::mem::size_of::<RelationalProjectedField>()),
                |acc, field| acc.saturating_add(field.value.estimated_payload_bytes()),
            ),
            RelationalReadRowInner::Memory { row, fields, .. } => {
                projected_fields_bytes_memory(row, fields)
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn estimated_memory_bytes(&self) -> usize {
        estimated_memory_bytes_for(self.primary_key(), self.projected_fields_bytes())
    }

    pub fn value(&self, ordinal: usize) -> Result<&hawdb_storage::relational::RelationalValue> {
        match self.inner.as_ref() {
            RelationalReadRowInner::Projected(row) => {
                let field = row
                    .fields
                    .binary_search_by_key(&ordinal, |field| field.ordinal)
                    .ok()
                    .map(|position| &row.fields[position])
                    .ok_or_else(|| {
                        HawDBError::StorageIntegrity(format!(
                            "relational row projection omitted required field {ordinal}"
                        ))
                    })?;
                Ok(&field.value)
            }
            RelationalReadRowInner::Memory { row, fields, .. } => {
                memory_row_value(row, fields, ordinal)
            }
        }
    }

    pub fn resident_bytes(&self) -> usize {
        resident_bytes_for(self.primary_key(), self.projected_fields_bytes())
    }
}

#[derive(Debug, Clone, Copy)]
enum RelationalReadRowView<'a> {
    Projected(RelationalProjectedRowView<'a>),
    Memory {
        #[cfg(test)]
        primary_key: &'a RelationalKey,
        row: &'a RelationalRow,
        fields: MemoryFieldRef<'a>,
    },
}

impl<'a> RelationalReadRowView<'a> {
    #[cfg(test)]
    fn primary_key(self) -> &'a RelationalKey {
        match self {
            Self::Projected(row) => row.primary_key(),
            Self::Memory { primary_key, .. } => primary_key,
        }
    }

    fn value(self, ordinal: usize) -> Option<RelationalValueRef<'a>> {
        match self {
            Self::Projected(row) => row.value(ordinal),
            Self::Memory { row, fields, .. } => {
                if !fields.contains(ordinal) {
                    return None;
                }
                row.values().get(ordinal).map(RelationalValue::as_ref)
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RelationalReadRowRef<'a> {
    row: RelationalReadRowView<'a>,
}

impl<'a> RelationalReadRowRef<'a> {
    pub fn from_projected(row: &'a RelationalProjectedRow) -> Self {
        Self {
            row: RelationalReadRowView::Projected(RelationalProjectedRowView::Owned(row)),
        }
    }

    pub fn value(self, ordinal: usize) -> Result<RelationalValueRef<'a>> {
        self.row.value(ordinal).ok_or_else(|| {
            HawDBError::StorageIntegrity(format!(
                "relational row projection omitted required field {ordinal}"
            ))
        })
    }
}

/// Internal static-dispatch seam to the facade-selected row-page readers.
/// Implementations pin the committed or transaction-private view before this
/// runtime begins reading, so all query paths share one caller-owned snapshot.
#[doc(hidden)]
pub trait RelationalRowStoreReader {
    type TransactionRows;

    fn open_relational_row_snapshot_reader(
        &self,
    ) -> Result<Option<RelationalRowPageSnapshotReader>>;

    fn open_relational_transaction_row_snapshot_reader(
        &self,
        rows: &Self::TransactionRows,
    ) -> Result<RelationalRowPageSnapshotReader>;
}

/// Caller-selected relational row source for one query execution.
#[doc(hidden)]
#[derive(Debug)]
pub enum RelationalRowReadMode<
    'a,
    R: RelationalRowStoreReader = crate::RelationalMaterializedReader,
> {
    CanonicalMemory,
    Store(&'a R),
    Transaction {
        store: &'a R,
        rows: &'a R::TransactionRows,
    },
    ProjectionGeneration {
        store: &'a R,
        reader: &'a ProjectionGenerationReader,
        tables: &'a BTreeSet<String>,
    },
    /// Statement-scoped relations resident only in the supplied state. All
    /// other tables continue through `base`, including its pinned snapshot.
    MemoryOverlay {
        base: &'a RelationalRowReadMode<'a, R>,
        tables: &'a BTreeSet<String>,
    },
}

impl<R: RelationalRowStoreReader> Copy for RelationalRowReadMode<'_, R> {}

impl<R: RelationalRowStoreReader> Clone for RelationalRowReadMode<'_, R> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, R: RelationalRowStoreReader> RelationalRowReadMode<'a, R> {
    pub fn is_memory_overlay_table(self, table: &str) -> bool {
        match self {
            Self::MemoryOverlay { base, tables } => {
                tables.contains(table) || base.is_memory_overlay_table(table)
            }
            _ => false,
        }
    }

    pub fn is_projection_table(self, table: &str) -> bool {
        match self {
            Self::ProjectionGeneration { tables, .. } => tables.contains(table),
            Self::MemoryOverlay { base, tables } => {
                !tables.contains(table) && base.is_projection_table(table)
            }
            _ => false,
        }
    }

    pub fn projection_estimated_rows(self, table: &str) -> Option<usize> {
        match self {
            Self::ProjectionGeneration { reader, tables, .. } if tables.contains(table) => {
                Some(usize::try_from(reader.manifest().member_count).unwrap_or(usize::MAX))
            }
            Self::MemoryOverlay { base, tables } if !tables.contains(table) => {
                base.projection_estimated_rows(table)
            }
            _ => None,
        }
    }

    pub fn open_runtime(
        self,
        state: &'a RelationalState,
        fields: RelationalFieldPlan,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: RelationalHydrationBudget,
        task: &'a RuntimeTaskContext,
    ) -> Result<RelationalRowRuntime<'a>> {
        let snapshot = self.open_snapshot_reader()?;
        self.open_runtime_with_snapshot(state, snapshot, fields, limits, hydration, task)
    }

    pub(crate) fn open_snapshot_reader(self) -> Result<Option<RelationalRowPageSnapshotReader>> {
        Ok(match self {
            Self::CanonicalMemory => None,
            Self::Store(store) | Self::ProjectionGeneration { store, .. } => {
                return store.open_relational_row_snapshot_reader();
            }
            Self::Transaction { store, rows } => {
                Some(store.open_relational_transaction_row_snapshot_reader(rows)?)
            }
            Self::MemoryOverlay { base, .. } => return base.open_snapshot_reader(),
        })
    }

    pub(crate) fn open_runtime_with_snapshot(
        self,
        state: &'a RelationalState,
        snapshot: Option<RelationalRowPageSnapshotReader>,
        fields: RelationalFieldPlan,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: RelationalHydrationBudget,
        task: &'a RuntimeTaskContext,
    ) -> Result<RelationalRowRuntime<'a>> {
        let projection = self.projection_generation();
        let mut memory_tables = BTreeSet::new();
        self.collect_memory_overlay_tables(&mut memory_tables);
        Ok(RelationalRowRuntime::new_with_sources(
            state,
            RelationalRowRuntimeSources {
                snapshot,
                projection,
                memory_tables,
            },
            fields,
            limits,
            hydration,
            task,
        ))
    }

    fn projection_generation(
        self,
    ) -> Option<(&'a ProjectionGenerationReader, &'a BTreeSet<String>)> {
        match self {
            Self::ProjectionGeneration { reader, tables, .. } => Some((reader, tables)),
            Self::MemoryOverlay { base, .. } => base.projection_generation(),
            _ => None,
        }
    }

    fn collect_memory_overlay_tables(self, output: &mut BTreeSet<String>) {
        if let Self::MemoryOverlay { base, tables } = self {
            base.collect_memory_overlay_tables(output);
            output.extend(tables.iter().cloned());
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MemoryFieldPlanKind {
    Scan,
    Output,
}

pub struct RelationalRowRuntime<'a> {
    state: &'a RelationalState,
    backend: Option<RelationalRowPageSnapshotReader>,
    fields: RelationalFieldPlan,
    limits: RelationalRowPageSnapshotReadLimits,
    hydration: RefCell<RelationalHydrationBudget>,
    evidence: RefCell<RelationalRowExecutionEvidence>,
    recorded_identity: Cell<Option<RelationalRowPageReadViewIdentity>>,
    projection_pages: Cell<usize>,
    task: &'a RuntimeTaskContext,
    projection: Option<ProjectionRelationalRuntime<'a>>,
    memory_tables: BTreeSet<String>,
    memory_field_sets: RefCell<Vec<(String, MemoryFieldPlanKind, MemoryFieldSet)>>,
}

struct ProjectionRelationalRuntime<'a> {
    reader: &'a ProjectionGenerationReader,
    tables: &'a BTreeSet<String>,
}

struct RelationalRowRuntimeSources<'a> {
    snapshot: Option<RelationalRowPageSnapshotReader>,
    projection: Option<(&'a ProjectionGenerationReader, &'a BTreeSet<String>)>,
    memory_tables: BTreeSet<String>,
}

impl<'a> RelationalRowRuntime<'a> {
    pub fn new(
        state: &'a RelationalState,
        snapshot: Option<RelationalRowPageSnapshotReader>,
        projection: Option<(&'a ProjectionGenerationReader, &'a BTreeSet<String>)>,
        fields: RelationalFieldPlan,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: RelationalHydrationBudget,
        task: &'a RuntimeTaskContext,
    ) -> Self {
        Self::new_with_sources(
            state,
            RelationalRowRuntimeSources {
                snapshot,
                projection,
                memory_tables: BTreeSet::new(),
            },
            fields,
            limits,
            hydration,
            task,
        )
    }

    fn new_with_sources(
        state: &'a RelationalState,
        sources: RelationalRowRuntimeSources<'a>,
        fields: RelationalFieldPlan,
        limits: RelationalRowPageSnapshotReadLimits,
        hydration: RelationalHydrationBudget,
        task: &'a RuntimeTaskContext,
    ) -> Self {
        let projection = sources
            .projection
            .filter(|(_, tables)| fields.uses_any_table(tables))
            .map(|(reader, tables)| ProjectionRelationalRuntime { reader, tables });
        let backend = sources.snapshot;
        let runtime_path = match (&backend, &projection) {
            (_, Some(_)) => "projection_generation",
            (None, None) => "canonical_memory",
            (Some(_), None) => "snapshot_rows",
        };
        let projection_evidence = projection.as_ref().map(|projection| {
            (
                projection
                    .reader
                    .manifest()
                    .begin
                    .identity
                    .generation
                    .clone(),
                projection.reader.manifest().begin.source_watermark,
                projection.reader.manifest().begin.projection_version,
                projection.reader.publication_commit_epoch(),
            )
        });
        Self {
            state,
            backend,
            fields,
            limits,
            hydration: RefCell::new(hydration),
            evidence: RefCell::new(RelationalRowExecutionEvidence {
                runtime_path,
                projection_generation: projection_evidence
                    .as_ref()
                    .map(|evidence| evidence.0.clone()),
                projection_source_watermark: projection_evidence
                    .as_ref()
                    .map(|evidence| evidence.1),
                projection_version: projection_evidence.as_ref().map(|evidence| evidence.2),
                projection_publication_commit_epoch: projection_evidence
                    .as_ref()
                    .map(|evidence| evidence.3),
                ..RelationalRowExecutionEvidence::default()
            }),
            recorded_identity: Cell::new(None),
            projection_pages: Cell::new(0),
            task,
            projection,
            memory_tables: sources.memory_tables,
            memory_field_sets: RefCell::new(Vec::new()),
        }
    }

    fn memory_field_set(
        &self,
        table: &str,
        kind: MemoryFieldPlanKind,
        fields: &[usize],
    ) -> MemoryFieldSet {
        if let Some(inline) = MemoryFieldSet::inline_from_slice(fields) {
            return inline;
        }
        let mut cache = self.memory_field_sets.borrow_mut();
        if let Some((_, _, cached)) = cache
            .iter()
            .find(|(cached_table, cached_kind, _)| cached_table == table && *cached_kind == kind)
        {
            return cached.clone();
        }
        let built = MemoryFieldSet::mapped_from_slice(fields);
        cache.push((table.to_owned(), kind, built.clone()));
        built
    }

    fn uses_memory_table(&self, table: &str) -> bool {
        self.backend.is_none() || self.memory_tables.contains(table)
    }

    pub fn hydration(&self) -> RelationalHydrationBudget {
        *self.hydration.borrow()
    }

    pub fn evidence(&self) -> RelationalRowExecutionEvidence {
        let mut evidence = self.evidence.borrow().clone();
        if let Some(reader) = &self.backend
            && let Some(report) = reader.cumulative_read_report()
        {
            let identity = reader.identity();
            evidence.base_generation = Some(identity.base_generation);
            evidence.delta_generation = identity.delta_generation;
            evidence.base_commit_epoch = Some(identity.base_commit_epoch);
            evidence.visible_commit_epoch = Some(identity.visible_commit_epoch);
            evidence.root_set_digest = Some(identity.root_set_digest.to_string());
            // At overflow the visible counter stays exhausted, so admission
            // cannot mistake a wrapped counter for unused budget.
            macro_rules! add {
                ($target:ident, $source:ident) => {
                    evidence.$target = evidence.$target.saturating_add(report.demand.$source);
                };
            }
            add!(descriptor_reads, descriptor_reads);
            add!(logical_pages, pages_read);
            add!(logical_bytes, bytes_read);
            add!(file_pages, file_pages_read);
            add!(file_bytes, file_bytes_read);
            add!(cache_hits, cache_hits);
            add!(cache_misses, cache_misses);
            add!(cache_admission_rejections, cache_admission_rejections);
            add!(rows_visited, rows_emitted);
            add!(borrowed_rows_visited, borrowed_rows_emitted);
            add!(owned_rows_visited, owned_rows_emitted);
            evidence.overlay_entries = evidence
                .overlay_entries
                .saturating_add(report.overlay_entries);
            evidence.overlay_resident_bytes = evidence
                .overlay_resident_bytes
                .saturating_add(report.overlay_resident_bytes);
        }
        evidence
    }

    pub fn read_point(
        &self,
        table: &str,
        key: &RelationalKey,
    ) -> Result<Option<RelationalReadRow>> {
        let fields = self.fields.scan_fields(table)?;
        let hydration_fields = self.fields.scan_hydration_fields(table)?;
        self.read_point_with_fields_for_kind(
            table,
            key,
            fields,
            hydration_fields,
            Some(MemoryFieldPlanKind::Scan),
        )
    }

    /// Reads one row as a borrowed source when backed by a canonical memory
    /// table without overflow fields; otherwise returns an owned row using the
    /// same admission, checkpoint, and snapshot semantics as `read_point`
    /// (#2341).
    pub(crate) fn read_point_source(
        &self,
        table: &str,
        key: &RelationalKey,
    ) -> Result<Option<RelationalRowSource<'a>>> {
        let fields = self.fields.scan_fields(table)?;
        let hydration_fields = self.fields.scan_hydration_fields(table)?;
        self.read_point_source_with_fields(
            table,
            key,
            fields,
            hydration_fields,
            MemoryFieldPlanKind::Scan,
        )
    }

    /// Output-field counterpart to [`Self::read_point_source`] for ordered
    /// index projections that consume each row immediately (#2341).
    pub(crate) fn read_output_point_source_for_projection(
        &self,
        table: &str,
        key: &RelationalKey,
    ) -> Result<Option<RelationalRowSource<'a>>> {
        let fields = self.fields.output_fields(table)?;
        let hydration_fields = self.fields.output_hydration_fields(table)?;
        self.read_point_source_with_fields(
            table,
            key,
            fields,
            hydration_fields,
            MemoryFieldPlanKind::Output,
        )
    }

    fn read_point_source_with_fields(
        &self,
        table: &str,
        key: &RelationalKey,
        fields: &[usize],
        hydration_fields: &[usize],
        kind: MemoryFieldPlanKind,
    ) -> Result<Option<RelationalRowSource<'a>>> {
        if self
            .projection
            .as_ref()
            .is_some_and(|projection| projection.tables.contains(table))
        {
            return self
                .read_projection_point(table, key, fields, hydration_fields)
                .map(|row| row.map(RelationalRowSource::Owned));
        }
        match &self.backend {
            _ if self.uses_memory_table(table) => {
                self.task
                    .checkpoint()
                    .map_err(HawDBError::RuntimeTaskStopped)?;
                let Some((entry_key, row)) = self.state.row_entry(table, key) else {
                    return Ok(None);
                };
                self.admit_memory_row()?;
                if Self::validate_memory_row_for_zero_copy(table, row, fields)? {
                    let field_set = self.memory_field_set(table, kind, fields);
                    Ok(Some(RelationalRowSource::BorrowedMemory {
                        primary_key: entry_key,
                        row,
                        fields: field_set,
                    }))
                } else {
                    self.project_memory_row_projected(
                        table,
                        entry_key,
                        row,
                        fields,
                        hydration_fields,
                    )
                    .map(|row| Some(RelationalRowSource::Owned(row)))
                }
            }
            Some(reader) => self
                .read_snapshot_point_with_fields(reader, table, key, fields, hydration_fields)
                .map(|row| row.map(RelationalRowSource::Owned)),
            None => unreachable!("memory row mode handled before snapshot dispatch"),
        }
    }

    /// Retains admission for canonical point decoding through row consumption.
    pub(crate) fn read_point_admitted(
        &self,
        table: &str,
        key: &RelationalKey,
    ) -> Result<(
        Option<RelationalReadRow>,
        hawdb_storage::relational::RelationalPointAllocation,
    )> {
        if self.projection.is_some() {
            return Err(HawDBError::Semantic(
                "admitted vector point reads require canonical row storage".into(),
            ));
        }
        let fields = self.fields.scan_fields(table)?;
        let limits = self.remaining_limits()?;
        if self.backend.is_none() && self.state.row_entry(table, key).is_some() {
            self.admit_memory_row()?;
        }
        let point = self.state.read_point_with_admission(
            self.backend.as_ref(),
            hawdb_storage::relational::RelationalPointReadRequest {
                table,
                primary_key: key,
                fields,
                limits,
                // The row runtime serves foreground queries.
                cache_use: hawdb_storage::relational::ReadCacheUse::Serving,
            },
            &mut self.hydration.borrow_mut(),
            self.task,
        )?;
        let (row, report, allocation) = point.into_parts();
        if let Some(report) = report {
            self.record_point(&report)?;
        }
        Ok((row.map(RelationalReadRow::from_projected), allocation))
    }

    pub fn read_output_point(
        &self,
        table: &str,
        key: &RelationalKey,
    ) -> Result<Option<RelationalReadRow>> {
        let fields = self.fields.output_fields(table)?;
        self.read_point_with_fields_for_kind(
            table,
            key,
            fields,
            fields,
            Some(MemoryFieldPlanKind::Output),
        )
    }

    /// SQL projection may need only a field's NULL marker or byte length.
    /// Explicit output reads above retain their full-hydration contract.
    pub(crate) fn read_output_point_for_projection(
        &self,
        table: &str,
        key: &RelationalKey,
    ) -> Result<Option<RelationalReadRow>> {
        let fields = self.fields.output_fields(table)?;
        let hydration_fields = self.fields.output_hydration_fields(table)?;
        self.read_point_with_fields_for_kind(
            table,
            key,
            fields,
            hydration_fields,
            Some(MemoryFieldPlanKind::Output),
        )
    }

    /// Reads each distinct key once while retaining the caller-owned mapping
    /// from duplicate input keys to their output rows.
    pub fn read_points(
        &self,
        table: &str,
        keys: &[RelationalKey],
    ) -> Result<BTreeMap<RelationalKey, RelationalReadRow>> {
        let fields = self.fields.scan_fields(table)?;
        let hydration_fields = self.fields.scan_hydration_fields(table)?;
        self.read_points_with_fields(table, keys, fields, hydration_fields)
    }

    /// Reads `keys` aligned with their input indices while walking
    /// `sorted_key_ids` (indices into `keys` sorted by key order) so
    /// checkpoints, admission, and snapshot multi-point reads keep exact
    /// sorted-dedup order. Memory tables without overflow fields return
    /// `RelationalRowSource::BorrowedMemory` directly without cloning keys,
    /// rows, or `BTreeMap` nodes (#2341).
    pub(crate) fn read_points_sources(
        &self,
        table: &str,
        keys: &[RelationalKey],
        sorted_key_ids: &[usize],
    ) -> Result<Vec<Option<RelationalRowSource<'a>>>> {
        debug_assert_eq!(keys.len(), sorted_key_ids.len());
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let fields = self.fields.scan_fields(table)?;
        let hydration_fields = self.fields.scan_hydration_fields(table)?;
        let mut out: Vec<Option<RelationalRowSource<'a>>> = (0..keys.len()).map(|_| None).collect();
        if self
            .projection
            .as_ref()
            .is_some_and(|projection| projection.tables.contains(table))
        {
            let mut last: Option<(&RelationalKey, usize)> = None;
            for &id in sorted_key_ids {
                let key = &keys[id];
                if let Some((prev_key, prev_id)) = last
                    && prev_key == key
                {
                    out[id] = out[prev_id].clone();
                    continue;
                }
                if let Some(row) =
                    self.read_projection_point(table, key, fields, hydration_fields)?
                {
                    out[id] = Some(RelationalRowSource::Owned(row));
                }
                last = Some((key, id));
            }
            return Ok(out);
        }
        match &self.backend {
            _ if self.uses_memory_table(table) => {
                let field_set = self.memory_field_set(table, MemoryFieldPlanKind::Scan, fields);
                let mut last: Option<(&RelationalKey, usize)> = None;
                for &id in sorted_key_ids {
                    let key = &keys[id];
                    if let Some((prev_key, prev_id)) = last
                        && prev_key == key
                    {
                        out[id] = out[prev_id].clone();
                        continue;
                    }
                    self.task
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)?;
                    last = Some((key, id));
                    let Some((entry_key, row)) = self.state.row_entry(table, key) else {
                        continue;
                    };
                    self.admit_memory_row()?;
                    let source = if Self::validate_memory_row_for_zero_copy(table, row, fields)? {
                        RelationalRowSource::BorrowedMemory {
                            primary_key: entry_key,
                            row,
                            fields: field_set.clone(),
                        }
                    } else {
                        RelationalRowSource::Owned(self.project_memory_row_projected(
                            table,
                            entry_key,
                            row,
                            fields,
                            hydration_fields,
                        )?)
                    };
                    out[id] = Some(source);
                }
                Ok(out)
            }
            Some(reader) => {
                let mut snapshot_keys = Vec::with_capacity(sorted_key_ids.len());
                for &id in sorted_key_ids {
                    let key = &keys[id];
                    if snapshot_keys.last() != Some(key) {
                        snapshot_keys.push(key.clone());
                    }
                }
                let mut remaining = self.remaining_limits()?;
                // The batch key window is a configured input bound, not
                // remaining decoded rows. Actual selected rows still require
                // admission by the attached shared owner before decoding.
                remaining.demand.max_rows = self.limits.demand.max_rows;
                let mut hydration = self.hydration.borrow_mut();
                let (mut rows, report) = reader
                    .points_projected_fields(
                        table,
                        &snapshot_keys,
                        RelationalRowPageProjectedFields {
                            requested_fields: fields,
                            hydration_fields,
                        },
                        remaining,
                        &mut hydration,
                        self.task,
                    )
                    .map_err(map_snapshot_error)?;
                for key in &report.unbound_overlay_keys {
                    let row = rows.get_mut(key).ok_or_else(|| {
                        HawDBError::StorageIntegrity(
                            "snapshot multi-point resolver lost an overlay row".to_string(),
                        )
                    })?;
                    self.state
                        .hydrate_projected_row_fields_with_context(
                            table,
                            row,
                            hydration_fields,
                            &mut hydration,
                            Some(self.task),
                        )
                        .map_err(map_state_error)?;
                }
                drop(hydration);
                self.record_points(&report)?;
                let mut last: Option<(&RelationalKey, usize)> = None;
                for &id in sorted_key_ids {
                    let key = &keys[id];
                    if let Some((prev_key, prev_id)) = last
                        && prev_key == key
                    {
                        out[id] = out[prev_id].clone();
                        continue;
                    }
                    out[id] = rows.remove(key).map(|row| {
                        RelationalRowSource::Owned(RelationalReadRow::from_projected(row))
                    });
                    last = Some((key, id));
                }
                Ok(out)
            }
            None => unreachable!("memory row mode handled before snapshot dispatch"),
        }
    }

    /// Builds a scan projection directly from a secondary-index key and its
    /// primary-key locator. It is valid only when the query field plan is
    /// completely covered by those two key tuples.
    pub fn read_index_covered(
        &self,
        table: &str,
        index_name: &str,
        index_columns: &[String],
        index_key: &RelationalKey,
        primary_key: &RelationalKey,
    ) -> Result<Option<RelationalReadRow>> {
        let schema = self
            .state
            .table_schema(table)
            .ok_or_else(|| HawDBError::Semantic(format!("unknown relational table {table}")))?;
        let included_columns = schema
            .indexes
            .iter()
            .find(|index| index.name == index_name && index.columns == index_columns)
            .map_or(&[][..], |index| index.included_columns.as_slice());
        if !self.fields.index_covers_table_with_included(
            table,
            schema,
            index_columns,
            included_columns,
        )? {
            return Ok(None);
        }
        let expected_values = index_columns
            .len()
            .checked_add(included_columns.len())
            .ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "relational index {index_name} coverage width overflows on table {table}"
                ))
            })?;
        if index_key.0.len() != expected_values {
            return Err(HawDBError::StorageIntegrity(format!(
                "relational index key for table {table} has {} values but its descriptor has {expected_values} key and INCLUDE columns",
                index_key.0.len(),
            )));
        }
        if primary_key.0.len() != schema.primary_key.len().max(1) {
            return Err(HawDBError::StorageIntegrity(format!(
                "relational primary-key locator for table {table} has {} values but the schema has {} primary-key columns",
                primary_key.0.len(),
                schema.primary_key.len()
            )));
        }
        // Covering index values still belong to the pinned row snapshot.
        self.bind_snapshot_identity()?;

        // `RelationalFieldPlan::scan_fields` is guaranteed strictly sorted and deduplicated.
        let scan_fields = self.fields.scan_fields(table)?;
        let slot_of = |ordinal: usize| {
            if scan_fields.len() <= 8 {
                scan_fields.iter().position(|&field| field == ordinal)
            } else {
                scan_fields.binary_search(&ordinal).ok()
            }
        };
        let mut slots = CoveredSlotSink::new(scan_fields);
        for (column, value) in index_columns.iter().zip(&index_key.0) {
            let ordinal = schema.column_position(column).ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "relational index coverage references unknown column {column} on table {table}"
                ))
            })?;
            if let Some(slot) = slot_of(ordinal) {
                slots.set(slot, value.clone());
            }
        }
        for (column, payload) in included_columns
            .iter()
            .zip(&index_key.0[index_columns.len()..])
        {
            let RelationalValue::Bytea(payload) = payload else {
                return Err(HawDBError::StorageIntegrity(format!(
                    "relational index {index_name} on table {table} has a non-payload INCLUDE value"
                )));
            };
            let value = hawdb_storage::relational::decode_relational_index_included_value(
                payload,
                payload.len().max(1),
            )
            .map_err(|error| {
                HawDBError::StorageIntegrity(format!(
                    "relational index {index_name} on table {table} has a corrupt INCLUDE payload: {error}"
                ))
            })?;
            let ordinal = schema.column_position(column).ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "relational index coverage references unknown INCLUDE column {column} on table {table}"
                ))
            })?;
            let declared = &schema.columns[ordinal];
            if matches!(value, RelationalValue::Null) {
                if !declared.nullable {
                    return Err(HawDBError::StorageIntegrity(format!(
                        "relational index {index_name} has NULL for NOT NULL INCLUDE column {column}"
                    )));
                }
            } else if !declared.scalar_type.accepts(value.as_ref()) {
                return Err(HawDBError::StorageIntegrity(format!(
                    "relational index {index_name} has an invalid INCLUDE value type for column {column}"
                )));
            }
            if let Some(slot) = slot_of(ordinal) {
                slots.set(slot, value);
            }
        }
        for (column, value) in schema.primary_key.iter().zip(&primary_key.0) {
            let ordinal = schema.column_position(column).ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "relational primary-key coverage references unknown column {column} on table {table}"
                ))
            })?;
            if let Some(slot) = slot_of(ordinal) {
                slots.set_if_empty(slot, || value.clone());
            }
        }
        let fields = slots.finish(table, scan_fields)?;
        let mut projected = RelationalProjectedRow {
            primary_key: primary_key.clone(),
            fields,
        };
        let hydration_fields = self.fields.scan_hydration_fields(table)?;
        self.state
            .hydrate_projected_row_fields_with_context(
                table,
                &mut projected,
                hydration_fields,
                &mut self.hydration.borrow_mut(),
                Some(self.task),
            )
            .map_err(map_state_error)?;
        let mut evidence = self.evidence.borrow_mut();
        add_counter(
            &mut evidence.index_covered_rows,
            1,
            "relational index-covered row",
        )?;
        Ok(Some(RelationalReadRow::from_projected(projected)))
    }

    fn read_snapshot_point_with_fields(
        &self,
        reader: &RelationalRowPageSnapshotReader,
        table: &str,
        key: &RelationalKey,
        fields: &[usize],
        hydration_fields: &[usize],
    ) -> Result<Option<RelationalReadRow>> {
        let remaining = self.remaining_limits()?;
        let mut hydration = self.hydration.borrow_mut();
        let (mut row, report) = reader
            .point_projected_fields(
                table,
                key,
                RelationalRowPageProjectedFields {
                    requested_fields: fields,
                    hydration_fields,
                },
                remaining,
                &mut hydration,
                self.task,
            )
            .map_err(map_snapshot_error)?;
        let requires_state_resolution = report.source == RelationalRowPageSnapshotRowSource::Live
            || (report.source == RelationalRowPageSnapshotRowSource::Recovery
                && !reader.has_overlay_overflow_root());
        if requires_state_resolution && let Some(row) = &mut row {
            self.state
                .hydrate_projected_row_fields_with_context(
                    table,
                    row,
                    hydration_fields,
                    &mut hydration,
                    Some(self.task),
                )
                .map_err(map_state_error)?;
        }
        drop(hydration);
        self.record_point(&report)?;
        Ok(row.map(RelationalReadRow::from_projected))
    }

    #[cfg(test)]
    fn read_point_with_fields(
        &self,
        table: &str,
        key: &RelationalKey,
        fields: &[usize],
        hydration_fields: &[usize],
    ) -> Result<Option<RelationalReadRow>> {
        self.read_point_with_fields_for_kind(table, key, fields, hydration_fields, None)
    }

    fn read_point_with_fields_for_kind(
        &self,
        table: &str,
        key: &RelationalKey,
        fields: &[usize],
        hydration_fields: &[usize],
        kind: Option<MemoryFieldPlanKind>,
    ) -> Result<Option<RelationalReadRow>> {
        if self
            .projection
            .as_ref()
            .is_some_and(|projection| projection.tables.contains(table))
        {
            return self.read_projection_point(table, key, fields, hydration_fields);
        }
        match &self.backend {
            _ if self.uses_memory_table(table) => {
                let Some((key, row)) = self.state.row_entry(table, key) else {
                    return Ok(None);
                };
                self.admit_memory_row()?;
                if Self::validate_memory_row_for_zero_copy(table, row, fields)? {
                    let field_set = match kind {
                        Some(kind) => self.memory_field_set(table, kind, fields),
                        None => MemoryFieldSet::inline_from_slice(fields)
                            .unwrap_or_else(|| MemoryFieldSet::mapped_from_slice(fields)),
                    };
                    return Ok(Some(RelationalReadRow {
                        inner: Arc::new(RelationalReadRowInner::Memory {
                            primary_key: key.clone(),
                            row: row.clone(),
                            fields: field_set,
                        }),
                    }));
                }
                self.project_memory_row_projected(table, key, row, fields, hydration_fields)
                    .map(Some)
            }
            Some(reader) => {
                self.read_snapshot_point_with_fields(reader, table, key, fields, hydration_fields)
            }
            None => unreachable!("memory row mode handled before snapshot dispatch"),
        }
    }

    fn read_points_with_fields(
        &self,
        table: &str,
        keys: &[RelationalKey],
        fields: &[usize],
        hydration_fields: &[usize],
    ) -> Result<BTreeMap<RelationalKey, RelationalReadRow>> {
        let keys = keys.iter().cloned().collect::<BTreeSet<_>>();
        if self
            .projection
            .as_ref()
            .is_some_and(|projection| projection.tables.contains(table))
        {
            let mut rows = BTreeMap::new();
            for key in keys {
                if let Some(row) =
                    self.read_projection_point(table, &key, fields, hydration_fields)?
                {
                    rows.insert(key, row);
                }
            }
            return Ok(rows);
        }
        match &self.backend {
            _ if self.uses_memory_table(table) => {
                let field_set = self.memory_field_set(table, MemoryFieldPlanKind::Scan, fields);
                let mut rows = BTreeMap::new();
                for key in keys {
                    self.task
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)?;
                    let Some((key, row)) = self.state.row_entry(table, &key) else {
                        continue;
                    };
                    self.admit_memory_row()?;
                    rows.insert(
                        key.clone(),
                        self.project_memory_row_shared(
                            table,
                            key,
                            row,
                            fields,
                            &field_set,
                            hydration_fields,
                        )?,
                    );
                }
                Ok(rows)
            }
            Some(reader) => {
                let mut remaining = self.remaining_limits()?;
                // The batch key window is a configured input bound, not
                // remaining decoded rows. Actual selected rows still require
                // admission by the attached shared owner before decoding.
                remaining.demand.max_rows = self.limits.demand.max_rows;
                let mut hydration = self.hydration.borrow_mut();
                let (mut rows, report) = reader
                    .points_projected_fields(
                        table,
                        &keys.into_iter().collect::<Vec<_>>(),
                        RelationalRowPageProjectedFields {
                            requested_fields: fields,
                            hydration_fields,
                        },
                        remaining,
                        &mut hydration,
                        self.task,
                    )
                    .map_err(map_snapshot_error)?;
                for key in &report.unbound_overlay_keys {
                    let row = rows.get_mut(key).ok_or_else(|| {
                        HawDBError::StorageIntegrity(
                            "snapshot multi-point resolver lost an overlay row".to_string(),
                        )
                    })?;
                    self.state
                        .hydrate_projected_row_fields_with_context(
                            table,
                            row,
                            hydration_fields,
                            &mut hydration,
                            Some(self.task),
                        )
                        .map_err(map_state_error)?;
                }
                drop(hydration);
                self.record_points(&report)?;
                Ok(rows
                    .into_iter()
                    .map(|(key, row)| (key, RelationalReadRow::from_projected(row)))
                    .collect())
            }
            None => unreachable!("memory row mode handled before snapshot dispatch"),
        }
    }

    pub fn visit_all(
        &self,
        table: &str,
        visit: impl FnMut(RelationalReadRow) -> Result<bool>,
    ) -> Result<bool> {
        self.visit_key_range(table, None, visit)
    }

    /// Visits the rows of one primary-key interval in key order. Row-page
    /// snapshots seek the interval and merge their live overlay inside it.
    pub fn visit_primary_key_range(
        &self,
        table: &str,
        range: &RelationalPrimaryKeyRange,
        visit: impl FnMut(RelationalReadRow) -> Result<bool>,
    ) -> Result<bool> {
        if range.is_empty() {
            return Ok(true);
        }
        self.visit_key_range(table, Some(range), visit)
    }

    pub(crate) fn visit_all_source(
        &self,
        table: &str,
        visit: impl FnMut(RelationalRowSource<'a>) -> Result<bool>,
    ) -> Result<bool> {
        self.visit_key_range_source(table, None, visit)
    }

    pub(crate) fn visit_primary_key_range_source(
        &self,
        table: &str,
        range: &RelationalPrimaryKeyRange,
        visit: impl FnMut(RelationalRowSource<'a>) -> Result<bool>,
    ) -> Result<bool> {
        if range.is_empty() {
            return Ok(true);
        }
        self.visit_key_range_source(table, Some(range), visit)
    }

    fn visit_key_range(
        &self,
        table: &str,
        range: Option<&RelationalPrimaryKeyRange>,
        mut visit: impl FnMut(RelationalReadRow) -> Result<bool>,
    ) -> Result<bool> {
        self.visit_key_range_source(table, range, |row| visit(row.into_owned()))
    }

    fn visit_key_range_source(
        &self,
        table: &str,
        range: Option<&RelationalPrimaryKeyRange>,
        mut visit: impl FnMut(RelationalRowSource<'a>) -> Result<bool>,
    ) -> Result<bool> {
        let fields = self.fields.scan_fields(table)?;
        let hydration_fields = self.fields.scan_hydration_fields(table)?;
        let (lower, upper) = range.map_or((Bound::Unbounded, Bound::Unbounded), |range| {
            (range.lower.as_ref(), range.upper.as_ref())
        });
        if self
            .projection
            .as_ref()
            .is_some_and(|projection| projection.tables.contains(table))
        {
            // Projection generations are planned as full scans; keep any
            // interval exact rather than assuming their member order.
            return self.visit_projection_rows(table, fields, hydration_fields, &mut |row| {
                if std::ops::RangeBounds::contains(&(lower, upper), row.primary_key()) {
                    visit(RelationalRowSource::Owned(row))
                } else {
                    Ok(true)
                }
            });
        }
        match &self.backend {
            _ if self.uses_memory_table(table) => {
                let field_set = self.memory_field_set(table, MemoryFieldPlanKind::Scan, fields);
                let mut visit_pair = |key: &'a RelationalKey,
                                      row: &'a RelationalRow|
                 -> Result<bool> {
                    self.task
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)?;
                    self.admit_memory_row()?;
                    let source = if Self::validate_memory_row_for_zero_copy(table, row, fields)? {
                        RelationalRowSource::BorrowedMemory {
                            primary_key: key,
                            row,
                            fields: field_set.clone(),
                        }
                    } else {
                        RelationalRowSource::Owned(self.project_memory_row_projected(
                            table,
                            key,
                            row,
                            fields,
                            hydration_fields,
                        )?)
                    };
                    visit(source)
                };
                match range {
                    None => {
                        for (key, row) in self.state.rows(table) {
                            if !visit_pair(key, row)? {
                                return Ok(false);
                            }
                        }
                    }
                    Some(range) => {
                        for (key, row) in self.state.rows_in_range(table, range) {
                            if !visit_pair(key, row)? {
                                return Ok(false);
                            }
                        }
                    }
                }
                Ok(true)
            }
            Some(reader) => {
                let remaining = self.remaining_limits()?;
                let mut hydration = *self.hydration.borrow();
                let state = self.state;
                let task = self.task;
                let mut callback_error = None;
                let read_result = reader
                    .visit_projected_range_fields_resolving(
                        RelationalRowPageProjectedRangeFields {
                            range: hawdb_storage::relational::RelationalRowPageProjectedRange {
                                table,
                                lower,
                                upper,
                                requested_fields: fields,
                            },
                            hydration_fields,
                        },
                        remaining,
                        &mut hydration,
                        task,
                        |row, budget, task| {
                            state
                                .hydrate_projected_row_fields_with_context(
                                    table,
                                    row,
                                    hydration_fields,
                                    budget,
                                    Some(task),
                                )
                                .map_err(map_state_to_demand_error)
                        },
                        |row, range_hydration| {
                            self.hydration.replace(*range_hydration);
                            let keep_going = match visit(RelationalRowSource::Owned(
                                RelationalReadRow::from_projected(row),
                            )) {
                                Ok(keep_going) => keep_going,
                                Err(error) => {
                                    callback_error = Some(error);
                                    false
                                }
                            };
                            *range_hydration = *self.hydration.borrow();
                            keep_going
                        },
                    )
                    .map_err(map_snapshot_error);
                self.hydration.replace(hydration);
                let report = read_result?;
                self.record_range(&report)?;
                match callback_error {
                    Some(error) => Err(error),
                    None => Ok(!report.demand.stopped_early),
                }
            }
            None => unreachable!("memory row mode handled before snapshot dispatch"),
        }
    }

    pub fn visit_all_ref(
        &self,
        table: &str,
        mut visit: impl for<'row> FnMut(RelationalReadRowRef<'row>) -> Result<bool>,
    ) -> Result<bool> {
        let fields = self.fields.scan_fields(table)?;
        let hydration_fields = self.fields.scan_hydration_fields(table)?;
        if self
            .projection
            .as_ref()
            .is_some_and(|projection| projection.tables.contains(table))
        {
            return self.visit_projection_rows(table, fields, hydration_fields, &mut |row| {
                visit(row.as_ref())
            });
        }
        match &self.backend {
            _ if self.uses_memory_table(table) => {
                let field_ref = MemoryFieldRef::from_slice(fields);
                for (key, row) in self.state.rows(table) {
                    self.task
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)?;
                    self.admit_memory_row()?;
                    let keep_going = if Self::validate_memory_row_for_zero_copy(table, row, fields)?
                    {
                        visit(RelationalReadRowRef {
                            row: RelationalReadRowView::Memory {
                                #[cfg(test)]
                                primary_key: key,
                                row,
                                fields: field_ref,
                            },
                        })?
                    } else {
                        let projected = self.project_memory_row_projected(
                            table,
                            key,
                            row,
                            fields,
                            hydration_fields,
                        )?;
                        visit(projected.as_ref())?
                    };
                    if !keep_going {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Some(reader) => {
                let remaining = self.remaining_limits()?;
                let mut hydration = *self.hydration.borrow();
                let state = self.state;
                let task = self.task;
                let mut callback_error = None;
                let read_result = reader
                    .visit_projected_range_fields_resolving_ref(
                        RelationalRowPageProjectedRangeFields {
                            range: hawdb_storage::relational::RelationalRowPageProjectedRange {
                                table,
                                lower: Bound::Unbounded,
                                upper: Bound::Unbounded,
                                requested_fields: fields,
                            },
                            hydration_fields,
                        },
                        remaining,
                        &mut hydration,
                        task,
                        |row, budget, task| {
                            state
                                .hydrate_projected_row_fields_with_context(
                                    table,
                                    row,
                                    hydration_fields,
                                    budget,
                                    Some(task),
                                )
                                .map_err(map_state_to_demand_error)
                        },
                        |row, range_hydration| {
                            self.hydration.replace(*range_hydration);
                            let keep_going = match visit(RelationalReadRowRef {
                                row: RelationalReadRowView::Projected(row),
                            }) {
                                Ok(keep_going) => keep_going,
                                Err(error) => {
                                    callback_error = Some(error);
                                    false
                                }
                            };
                            *range_hydration = *self.hydration.borrow();
                            keep_going
                        },
                    )
                    .map_err(map_snapshot_error);
                self.hydration.replace(hydration);
                let report = read_result?;
                self.record_range(&report)?;
                match callback_error {
                    Some(error) => Err(error),
                    None => Ok(!report.demand.stopped_early),
                }
            }
            None => unreachable!("memory row mode handled before snapshot dispatch"),
        }
    }

    fn read_projection_point(
        &self,
        table: &str,
        key: &RelationalKey,
        fields: &[usize],
        hydration_fields: &[usize],
    ) -> Result<Option<RelationalReadRow>> {
        let encoded_key = encode_relational_primary_key(key).map_err(|error| {
            HawDBError::StorageIntegrity(format!(
                "projection lookup key for {table} cannot be encoded: {error}"
            ))
        })?;
        let mut found = None;
        let cursor = self
            .projection
            .as_ref()
            .ok_or_else(|| {
                HawDBError::StorageIntegrity(
                    "projection row path was selected without a pinned generation".to_string(),
                )
            })?
            .reader
            .seek_cursor(table, &encoded_key)
            .map_err(map_projection_read_error)?;
        self.visit_projection_members_from(table, Some(cursor), &mut |member| match member
            .key
            .as_slice()
            .cmp(encoded_key.as_slice())
        {
            std::cmp::Ordering::Less => Ok(true),
            std::cmp::Ordering::Equal => {
                found = Some(self.project_projection_member(
                    table,
                    member,
                    fields,
                    hydration_fields,
                )?);
                Ok(false)
            }
            std::cmp::Ordering::Greater => Ok(false),
        })?;
        Ok(found)
    }

    fn visit_projection_rows(
        &self,
        table: &str,
        fields: &[usize],
        hydration_fields: &[usize],
        visit: &mut dyn FnMut(RelationalReadRow) -> Result<bool>,
    ) -> Result<bool> {
        self.visit_projection_members(table, &mut |member| {
            visit(self.project_projection_member(table, member, fields, hydration_fields)?)
        })
    }

    fn visit_projection_members(
        &self,
        table: &str,
        visit: &mut dyn FnMut(
            &hawdb_storage::projection_generation::ProjectionGenerationMember,
        ) -> Result<bool>,
    ) -> Result<bool> {
        let projection = self.projection.as_ref().ok_or_else(|| {
            HawDBError::StorageIntegrity(
                "projection row path was selected without a pinned generation".to_string(),
            )
        })?;
        let cursor = projection
            .reader
            .seek_prefix_cursor(table, &[])
            .map_err(map_projection_read_error)?;
        self.visit_projection_members_from(table, Some(cursor), visit)
    }

    fn visit_projection_members_from(
        &self,
        table: &str,
        mut cursor: Option<hawdb_storage::projection_generation::ProjectionGenerationCursor>,
        visit: &mut dyn FnMut(
            &hawdb_storage::projection_generation::ProjectionGenerationMember,
        ) -> Result<bool>,
    ) -> Result<bool> {
        let projection = self.projection.as_ref().ok_or_else(|| {
            HawDBError::StorageIntegrity(
                "projection row path was selected without a pinned generation".to_string(),
            )
        })?;
        loop {
            self.task
                .checkpoint()
                .map_err(HawDBError::RuntimeTaskStopped)?;
            let page = projection
                .reader
                .read_page(cursor.as_ref(), self.projection_page_limits()?)
                .map_err(map_projection_read_error)?;
            self.record_projection_page(&page.report)?;
            for member in &page.members {
                if !projection.tables.contains(&member.collection) {
                    return Err(HawDBError::StorageIntegrity(format!(
                        "projection generation contains unbound collection {}",
                        member.collection
                    )));
                }
                match member.collection.as_str().cmp(table) {
                    std::cmp::Ordering::Less => continue,
                    std::cmp::Ordering::Equal => {
                        if !visit(member)? {
                            return Ok(false);
                        }
                    }
                    std::cmp::Ordering::Greater => return Ok(true),
                }
            }
            let Some(next) = page.next else {
                return Ok(true);
            };
            cursor = Some(next);
        }
    }

    fn project_projection_member(
        &self,
        table: &str,
        member: &hawdb_storage::projection_generation::ProjectionGenerationMember,
        fields: &[usize],
        hydration_fields: &[usize],
    ) -> Result<RelationalReadRow> {
        let schema = self
            .state
            .table_schema(table)
            .ok_or_else(|| HawDBError::Semantic(format!("unknown relational table {table}")))?;
        let (primary_key, row) =
            decode_projection_relational_member(schema, member, member.payload.len())
                .map_err(map_projection_read_error)?;
        let mut required = fields.iter().copied().collect::<BTreeSet<_>>();
        required.extend(hydration_fields.iter().copied());
        let projected = required
            .into_iter()
            .map(|ordinal| {
                row.values()
                    .get(ordinal)
                    .cloned()
                    .map(|value| RelationalProjectedField { ordinal, value })
                    .ok_or_else(|| {
                        HawDBError::StorageIntegrity(format!(
                            "projection row field {ordinal} is outside table {table}"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RelationalReadRow::from_projected(RelationalProjectedRow {
            primary_key,
            fields: projected,
        }))
    }

    fn projection_page_limits(&self) -> Result<ProjectionGenerationReadLimits> {
        let [_, bytes_remaining, rows_remaining, _, _] = self.remaining_budget()?;
        let rows = NonZeroUsize::new(rows_remaining).ok_or_else(|| {
            HawDBError::Execution(format!(
                "projection generation row budget is exhausted at {}",
                self.limits.demand.max_rows
            ))
        })?;
        let bytes = NonZeroUsize::new(bytes_remaining).ok_or_else(|| {
            HawDBError::Execution(format!(
                "projection generation payload budget is exhausted at {} bytes",
                self.limits.demand.max_bytes
            ))
        })?;
        Ok(ProjectionGenerationReadLimits {
            max_rows: NonZeroUsize::new(rows.get().min(256)).expect("bounded rows are non-zero"),
            max_payload_bytes: bytes,
            max_record_bytes: bytes,
        })
    }

    fn record_projection_page(
        &self,
        report: &hawdb_storage::projection_generation::ProjectionGenerationReadReport,
    ) -> Result<()> {
        let mut evidence = self.evidence.borrow_mut();
        if evidence.projection_generation.as_deref() != Some(report.generation.as_str())
            || evidence.projection_source_watermark != Some(report.source_watermark)
            || evidence.projection_version != Some(report.projection_version)
            || evidence.projection_publication_commit_epoch != Some(report.publication_commit_epoch)
        {
            return Err(HawDBError::StorageIntegrity(
                "projection generation identity changed within one SQL transaction".to_string(),
            ));
        }
        if let Some(reader) = &self.backend {
            reader
                .admit_cumulative_external_work(0, report.payload_bytes, report.rows_returned)
                .map_err(map_snapshot_error)?;
        }
        let projection_pages =
            self.projection_pages.get().checked_add(1).ok_or_else(|| {
                HawDBError::Execution("projection page counter overflow".to_string())
            })?;
        add_counter(&mut evidence.logical_pages, 1, "projection page")?;
        add_counter(
            &mut evidence.logical_bytes,
            report.payload_bytes,
            "projection payload byte",
        )?;
        add_counter(
            &mut evidence.rows_visited,
            report.rows_returned,
            "projection row",
        )?;
        add_counter(
            &mut evidence.owned_rows_visited,
            report.rows_returned,
            "projection owned row",
        )?;
        self.projection_pages.set(projection_pages);
        Ok(())
    }

    fn validate_memory_row_for_zero_copy(
        table: &str,
        row: &RelationalRow,
        fields: &[usize],
    ) -> Result<bool> {
        let values = row.values();
        let mut has_overflow = false;
        for &ordinal in fields {
            let value = values.get(ordinal).ok_or_else(|| {
                HawDBError::StorageIntegrity(format!(
                    "relational field {ordinal} is outside row shape for table {table}"
                ))
            })?;
            if matches!(value, RelationalValue::Overflow(_)) {
                has_overflow = true;
            }
        }
        Ok(!has_overflow)
    }

    fn project_memory_row_shared(
        &self,
        table: &str,
        key: &RelationalKey,
        row: &RelationalRow,
        fields: &[usize],
        field_set: &MemoryFieldSet,
        hydration_fields: &[usize],
    ) -> Result<RelationalReadRow> {
        if Self::validate_memory_row_for_zero_copy(table, row, fields)? {
            return Ok(RelationalReadRow {
                inner: Arc::new(RelationalReadRowInner::Memory {
                    primary_key: key.clone(),
                    row: row.clone(),
                    fields: field_set.clone(),
                }),
            });
        }
        self.project_memory_row_projected(table, key, row, fields, hydration_fields)
    }

    fn project_memory_row_projected(
        &self,
        table: &str,
        key: &RelationalKey,
        row: &RelationalRow,
        fields: &[usize],
        hydration_fields: &[usize],
    ) -> Result<RelationalReadRow> {
        let mut projected = RelationalProjectedRow {
            primary_key: key.clone(),
            fields: fields
                .iter()
                .map(|ordinal| {
                    row.values()
                        .get(*ordinal)
                        .cloned()
                        .map(|value| RelationalProjectedField {
                            ordinal: *ordinal,
                            value,
                        })
                        .ok_or_else(|| {
                            HawDBError::StorageIntegrity(format!(
                                "relational field {ordinal} is outside row shape for table {table}"
                            ))
                        })
                })
                .collect::<Result<Vec<_>>>()?,
        };
        self.state
            .hydrate_projected_row_fields_with_context(
                table,
                &mut projected,
                hydration_fields,
                &mut self.hydration.borrow_mut(),
                Some(self.task),
            )
            .map_err(map_state_error)?;
        Ok(RelationalReadRow::from_projected(projected))
    }

    fn admit_memory_row(&self) -> Result<()> {
        let mut evidence = self.evidence.borrow_mut();
        let next_rows = evidence
            .rows_visited
            .checked_add(1)
            .ok_or_else(|| HawDBError::Execution("relational row count overflow".to_string()))?;
        if next_rows > self.limits.demand.max_rows.get() {
            return Err(HawDBError::Execution(format!(
                "relational row scan exceeds row limit {}",
                self.limits.demand.max_rows
            )));
        }
        let next_owned_rows = evidence.owned_rows_visited.checked_add(1).ok_or_else(|| {
            HawDBError::Execution("relational owned row count overflow".to_string())
        })?;
        evidence.rows_visited = next_rows;
        evidence.owned_rows_visited = next_owned_rows;
        Ok(())
    }

    fn remaining_limits(&self) -> Result<RelationalRowPageSnapshotReadLimits> {
        let [pages, bytes, rows, overlay_entries, overlay_bytes] = self.remaining_budget()?;
        // The attached owner retains true zero and admits each actual action.
        // Legacy NonZero per-call envelopes cannot encode that zero: a floor
        // of one lets a point miss or overlay-only read select its source, but
        // the owner still rejects any exhausted resource before consuming it.
        let attached_owner = self.backend.is_some();
        let remaining = |limit: NonZeroUsize, available: usize, name: &str| {
            let envelope = if attached_owner {
                available.max(1)
            } else {
                available
            };
            NonZeroUsize::new(envelope).ok_or_else(|| {
                HawDBError::Execution(format!(
                    "relational row {name} budget is exhausted at {}",
                    limit.get()
                ))
            })
        };
        Ok(RelationalRowPageSnapshotReadLimits {
            demand: hawdb_storage::relational::RelationalRowPageDemandReadLimits {
                max_pages: remaining(self.limits.demand.max_pages, pages, "page")?,
                max_rows: remaining(self.limits.demand.max_rows, rows, "row")?,
                max_bytes: remaining(self.limits.demand.max_bytes, bytes, "byte")?,
                max_pins: self.limits.demand.max_pins,
                max_tree_height: self.limits.demand.max_tree_height,
            },
            max_overlay_entries: remaining(
                self.limits.max_overlay_entries,
                overlay_entries,
                "overlay-entry",
            )?,
            max_overlay_bytes: remaining(
                self.limits.max_overlay_bytes,
                overlay_bytes,
                "overlay-byte",
            )?,
        })
    }

    fn record_point(&self, report: &RelationalRowPageSnapshotPointReport) -> Result<()> {
        let overlay_entries = usize::from(matches!(
            report.source,
            RelationalRowPageSnapshotRowSource::Recovery
                | RelationalRowPageSnapshotRowSource::Live
                | RelationalRowPageSnapshotRowSource::Deleted
        ));
        self.record_snapshot(
            report.identity,
            &report.demand,
            overlay_entries,
            report.overlay_resident_bytes,
        )
    }

    fn record_range(&self, report: &RelationalRowPageSnapshotRangeReport) -> Result<()> {
        self.record_snapshot(
            report.identity,
            &report.demand,
            report.overlay_entries,
            report.overlay_resident_bytes,
        )
    }

    fn record_points(&self, report: &RelationalRowPageSnapshotPointsReport) -> Result<()> {
        self.record_snapshot(
            report.identity,
            &report.demand,
            report.overlay_entries,
            report.overlay_resident_bytes,
        )
    }

    fn bind_snapshot_identity(&self) -> Result<()> {
        let Some(reader) = &self.backend else {
            return Ok(());
        };
        self.record(reader.identity(), &Default::default(), 0, 0)
    }

    fn attach_cumulative_budget(&self) -> Result<()> {
        if let Some(reader) = &self.backend {
            reader
                .restrict_cumulative_read_limits(self.limits)
                .map_err(map_snapshot_error)?;
        }
        Ok(())
    }

    fn remaining_budget(&self) -> Result<[usize; 5]> {
        self.attach_cumulative_budget()?;
        let observed = self.observed_budget_usage();
        let mut remaining = [
            self.limits.demand.max_pages.get(),
            self.limits.demand.max_bytes.get(),
            self.limits.demand.max_rows.get(),
            self.limits.max_overlay_entries.get(),
            self.limits.max_overlay_bytes.get(),
        ];
        for (allowance, used) in remaining.iter_mut().zip(observed) {
            *allowance = allowance.saturating_sub(used);
        }
        if let Some(admitted) = self
            .backend
            .as_ref()
            .and_then(|reader| reader.cumulative_read_remaining())
        {
            // Admission includes failed hydration and externally charged
            // projection rows. Intersect allowances rather than summing them:
            // emission evidence remains separate and projection is not doubled.
            for (allowance, shared) in remaining.iter_mut().zip([
                admitted.pages,
                admitted.bytes,
                admitted.rows,
                admitted.overlay_entries,
                admitted.overlay_resident_bytes,
            ]) {
                *allowance = (*allowance).min(shared);
            }
        }
        Ok(remaining)
    }

    fn observed_budget_usage(&self) -> [usize; 5] {
        let evidence = self.evidence.borrow();
        let snapshot = self
            .backend
            .as_ref()
            .and_then(|reader| reader.cumulative_read_report())
            .unwrap_or_default();
        [
            evidence
                .logical_pages
                .saturating_sub(self.projection_pages.get())
                .saturating_add(snapshot.demand.pages_read),
            evidence
                .logical_bytes
                .saturating_add(snapshot.demand.bytes_read),
            evidence
                .rows_visited
                .saturating_add(snapshot.demand.rows_emitted),
            evidence
                .overlay_entries
                .saturating_add(snapshot.overlay_entries),
            evidence
                .overlay_resident_bytes
                .saturating_add(snapshot.overlay_resident_bytes),
        ]
    }

    fn record_snapshot(
        &self,
        identity: RelationalRowPageReadViewIdentity,
        demand: &hawdb_storage::relational::RelationalRowPageDemandReadReport,
        overlay_entries: usize,
        overlay_resident_bytes: usize,
    ) -> Result<()> {
        if self
            .backend
            .as_ref()
            .and_then(|reader| reader.cumulative_read_report())
            .is_some()
        {
            // The reader has already published this work before callbacks.
            // Record only identity; settling an operation must not count it twice.
            self.record(identity, &Default::default(), 0, 0)
        } else {
            self.record(identity, demand, overlay_entries, overlay_resident_bytes)
        }
    }

    fn record(
        &self,
        identity: RelationalRowPageReadViewIdentity,
        demand: &hawdb_storage::relational::RelationalRowPageDemandReadReport,
        overlay_entries: usize,
        overlay_resident_bytes: usize,
    ) -> Result<()> {
        let mut evidence = self.evidence.borrow_mut();
        match self.recorded_identity.get() {
            Some(expected) if expected == identity => {}
            Some(_) => {
                return Err(HawDBError::StorageIntegrity(
                    "relational row view identity changed within one SQL statement".to_string(),
                ));
            }
            None => {
                self.recorded_identity.set(Some(identity));
                evidence.base_generation = Some(identity.base_generation);
                evidence.delta_generation = identity.delta_generation;
                evidence.base_commit_epoch = Some(identity.base_commit_epoch);
                evidence.visible_commit_epoch = Some(identity.visible_commit_epoch);
                evidence.root_set_digest = Some(identity.root_set_digest.to_string());
            }
        }
        add_counter(
            &mut evidence.descriptor_reads,
            demand.descriptor_reads,
            "descriptor",
        )?;
        add_counter(
            &mut evidence.logical_pages,
            demand.pages_read,
            "logical page",
        )?;
        add_counter(
            &mut evidence.logical_bytes,
            demand.bytes_read,
            "logical byte",
        )?;
        add_counter(
            &mut evidence.file_pages,
            demand.file_pages_read,
            "file page",
        )?;
        add_counter(
            &mut evidence.file_bytes,
            demand.file_bytes_read,
            "file byte",
        )?;
        add_counter(&mut evidence.cache_hits, demand.cache_hits, "cache hit")?;
        add_counter(
            &mut evidence.cache_misses,
            demand.cache_misses,
            "cache miss",
        )?;
        add_counter(
            &mut evidence.cache_admission_rejections,
            demand.cache_admission_rejections,
            "cache rejection",
        )?;
        add_counter(&mut evidence.rows_visited, demand.rows_emitted, "row")?;
        add_counter(
            &mut evidence.borrowed_rows_visited,
            demand.borrowed_rows_emitted,
            "borrowed row",
        )?;
        add_counter(
            &mut evidence.owned_rows_visited,
            demand.owned_rows_emitted,
            "owned row",
        )?;
        add_counter(
            &mut evidence.overlay_entries,
            overlay_entries,
            "overlay entry",
        )?;
        add_counter(
            &mut evidence.overlay_resident_bytes,
            overlay_resident_bytes,
            "overlay byte",
        )?;
        Ok(())
    }
}

fn map_projection_read_error(error: ProjectionGenerationError) -> HawDBError {
    match error {
        ProjectionGenerationError::Admission(message) => HawDBError::Execution(message),
        ProjectionGenerationError::UnsupportedFormat(error) => {
            HawDBError::UnsupportedStorageFormat(error)
        }
        ProjectionGenerationError::Io(error) => HawDBError::StorageIntegrity(error.to_string()),
        error @ (ProjectionGenerationError::Conflict(_)
        | ProjectionGenerationError::Corruption(_)
        | ProjectionGenerationError::NotFound(_)) => {
            HawDBError::StorageIntegrity(error.to_string())
        }
    }
}

fn map_state_to_demand_error(error: RelationalError) -> RelationalRowPageDemandReadError {
    match error {
        RelationalError::UnsupportedFormat(error) => {
            RelationalRowPageDemandReadError::UnsupportedFormat(error)
        }
        RelationalError::FileDescriptors(error) => {
            RelationalRowPageDemandReadError::FileDescriptors(error)
        }
        RelationalError::Admission(message) | RelationalError::LiveOverlayLimit { message, .. } => {
            RelationalRowPageDemandReadError::Admission(message)
        }
        RelationalError::Stopped(reason) => RelationalRowPageDemandReadError::Stopped(reason),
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

fn map_state_error(error: RelationalError) -> HawDBError {
    match error {
        RelationalError::UnsupportedFormat(error) => HawDBError::UnsupportedStorageFormat(error),
        RelationalError::FileDescriptors(error) => HawDBError::FileDescriptors(error),
        RelationalError::Admission(message) | RelationalError::LiveOverlayLimit { message, .. } => {
            HawDBError::Execution(message)
        }
        RelationalError::Stopped(reason) => HawDBError::RuntimeTaskStopped(reason),
        RelationalError::Durability(message)
        | RelationalError::Schema(message)
        | RelationalError::Constraint(message)
        | RelationalError::Corruption(message) => HawDBError::StorageIntegrity(message),
    }
}

pub(crate) fn map_snapshot_error(error: RelationalRowPageSnapshotReadError) -> HawDBError {
    match error {
        RelationalRowPageSnapshotReadError::UnsupportedFormat(error) => {
            HawDBError::UnsupportedStorageFormat(error)
        }
        RelationalRowPageSnapshotReadError::FileDescriptors(error) => {
            HawDBError::FileDescriptors(error)
        }
        RelationalRowPageSnapshotReadError::Admission(message) => HawDBError::Execution(message),
        RelationalRowPageSnapshotReadError::Stopped(reason) => {
            HawDBError::RuntimeTaskStopped(reason)
        }
        RelationalRowPageSnapshotReadError::Corrupt(message)
        | RelationalRowPageSnapshotReadError::Durability(message)
        | RelationalRowPageSnapshotReadError::MissingTable(message) => {
            HawDBError::StorageIntegrity(message)
        }
    }
}

fn add_counter(counter: &mut usize, value: usize, name: &str) -> Result<()> {
    *counter = counter.checked_add(value).ok_or_else(|| {
        HawDBError::StorageIntegrity(format!("relational row {name} counter overflow"))
    })?;
    Ok(())
}

#[cfg(test)]
mod memory_field_set_tests {
    use super::*;

    #[test]
    fn compact_memory_field_set_preserves_size_bounds_and_variant_equivalence() {
        assert!(std::mem::size_of::<MemoryFieldSet>() <= 16);
        assert!(std::mem::size_of::<RelationalRowSource<'_>>() <= 32);
        assert!(std::mem::size_of::<Option<RelationalRowSource<'_>>>() <= 32);

        let cases: &[(&[usize], &str)] = &[
            (&[], "prefix"),
            (&[0], "prefix"),
            (&[0, 1, 2], "prefix"),
            (&[1, 3, 5], "bitmask"),
            (&[0, 1, 3], "bitmask"),
            (&[1, 2, 3, 4, 5, 6, 7], "bitmask"),
            (&[0, 63], "bitmask"),
            (&[63], "bitmask"),
            (&[64], "mapped_sorted"),
            (&[0, 2, 4, 6, 8, u16::MAX as usize], "mapped_sorted"),
            (&[3, 1, 2], "mapped_unsorted"),
            (&[5, 0, 5], "mapped_unsorted"),
            (&[7, 1, 4, 2, 8, 3, 5], "mapped_unsorted"),
            (&[usize::from(u16::MAX) + 1], "mapped_sorted"),
        ];

        for &(expected, kind) in cases {
            let set = MemoryFieldSet::from_slice(expected);
            match kind {
                "prefix" => assert!(matches!(set, MemoryFieldSet::Prefix(_))),
                "bitmask" => assert!(matches!(set, MemoryFieldSet::Bitmask(_))),
                "mapped_sorted" => assert!(matches!(
                    set,
                    MemoryFieldSet::Mapped(ref mapped) if mapped.sorted
                )),
                "mapped_unsorted" => assert!(matches!(
                    set,
                    MemoryFieldSet::Mapped(ref mapped) if !mapped.sorted
                )),
                other => panic!("unexpected case kind {other}"),
            }
            let borrowed = MemoryFieldRef::from_slice(expected);
            assert_eq!(
                borrowed.iter_ordinals().collect::<Vec<_>>(),
                expected.to_vec(),
                "borrowed ordinal order mismatch for {expected:?}"
            );
            assert_eq!(set.len(), expected.len());
            assert_eq!(
                set.iter_ordinals().collect::<Vec<_>>(),
                expected.to_vec(),
                "ordinal order mismatch for {expected:?}"
            );
            let is_prefix = expected
                .iter()
                .enumerate()
                .all(|(position, &ordinal)| ordinal == position);
            assert_eq!(set.is_exact_prefix(expected.len()), is_prefix);
            assert!(!set.is_exact_prefix(expected.len() + 1));

            for probe in [
                0,
                1,
                2,
                3,
                4,
                5,
                6,
                7,
                8,
                9,
                63,
                64,
                u16::MAX as usize,
                usize::from(u16::MAX) + 1,
                usize::from(u16::MAX) + 2,
            ] {
                assert_eq!(
                    set.contains(probe),
                    expected.contains(&probe),
                    "contains({probe}) mismatch for {expected:?}"
                );
                assert_eq!(
                    borrowed.contains(probe),
                    expected.contains(&probe),
                    "borrowed contains({probe}) mismatch for {expected:?}"
                );
            }
        }
    }

    #[test]
    fn read_point_source_borrows_caches_mapped_fields_and_falls_back_on_overflow() {
        use hawdb_storage::relational::{RelationalMutationLimits, RelationalOverflowConfig};

        let big = "payload-".repeat(2048);
        let mut state = RelationalState::default();
        for sql in [
            "CREATE TABLE rf_test (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, body TEXT)",
            "INSERT INTO rf_test (id, a, b, body) VALUES (1, 10, 20, 'tiny')",
            &format!("INSERT INTO rf_test (id, a, b, body) VALUES (2, 30, 40, '{big}')"),
        ] {
            let tx = crate::compile_relational_statement_sql(sql, &[], &state)
                .unwrap_or_else(|e| panic!("compile '{sql}': {e}"));
            state = state
                .stage_transaction(
                    tx,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .unwrap_or_else(|e| panic!("apply '{sql}': {e}"));
        }
        let hawdb_sql::SqlStatement::Select(select) =
            hawdb_sql::prepare_postgres_sql("SELECT id, a, body FROM rf_test")
                .unwrap()
                .statement
        else {
            panic!("expected SELECT");
        };
        let field_plan = crate::field_plan::plan_relational_field_plan(&select, &state).unwrap();
        let task = RuntimeTaskContext::default();
        let runtime = RelationalRowRuntime::new(
            &state,
            None,
            None,
            field_plan,
            RelationalRowPageSnapshotReadLimits::default(),
            RelationalHydrationBudget::default(),
            &task,
        );

        let k1 = RelationalKey(vec![RelationalValue::BigInt(1)]);
        let k2 = RelationalKey(vec![RelationalValue::BigInt(2)]);
        let k_missing = RelationalKey(vec![RelationalValue::BigInt(99)]);

        // Ascending non-prefix [0, 1, 3] uses inline Bitmask and BorrowedMemory.
        let s1 = runtime
            .read_point_source("rf_test", &k1)
            .expect("read k1 source")
            .expect("k1 present");
        assert!(s1.is_borrowed_memory());
        match &s1 {
            RelationalRowSource::BorrowedMemory { fields, .. } => {
                assert!(matches!(fields, MemoryFieldSet::Bitmask(_)));
            }
            RelationalRowSource::Owned(_) => panic!("expected borrowed memory source"),
        }
        assert_eq!(s1.value(0).unwrap(), &RelationalValue::BigInt(1));
        assert_eq!(s1.value(1).unwrap(), &RelationalValue::BigInt(10));
        assert!(s1.value(2).is_err());
        assert_eq!(s1.value(3).unwrap(), &RelationalValue::Text("tiny".into()));
        let owned1 = runtime
            .read_point("rf_test", &k1)
            .expect("read k1 owned")
            .expect("k1 present");
        assert_eq!(
            s1.resident_bytes(),
            s1.clone().into_owned().resident_bytes()
        );
        assert_eq!(s1.value(3).unwrap(), owned1.value(3).unwrap());

        // Overflow row falls back to Owned with full hydrated value.
        let s2 = runtime
            .read_point_source("rf_test", &k2)
            .expect("read k2 source")
            .expect("k2 present");
        assert!(!s2.is_borrowed_memory());
        assert_eq!(s2.value(3).unwrap(), &RelationalValue::Text(big));

        // Missing key returns None without advancing rows_visited.
        let visited_before_missing = runtime.evidence().rows_visited;
        assert!(runtime
            .read_point_source("rf_test", &k_missing)
            .expect("read missing key")
            .is_none());
        assert_eq!(runtime.evidence().rows_visited, visited_before_missing);

        // Unsorted fields allocate one Arc<MappedMemoryFields> per (table, kind).
        let unsorted = [3usize, 1, 0];
        let a = runtime.memory_field_set("rf_test", MemoryFieldPlanKind::Scan, &unsorted);
        let b = runtime.memory_field_set("rf_test", MemoryFieldPlanKind::Scan, &unsorted);
        let c = runtime.memory_field_set("rf_test", MemoryFieldPlanKind::Output, &unsorted);
        match (&a, &b, &c) {
            (
                MemoryFieldSet::Mapped(arc_a),
                MemoryFieldSet::Mapped(arc_b),
                MemoryFieldSet::Mapped(arc_c),
            ) => {
                assert!(Arc::ptr_eq(arc_a, arc_b));
                assert!(!Arc::ptr_eq(arc_a, arc_c));
            }
            _ => panic!("expected mapped field sets for unsorted projection"),
        }

        // Row admission limit rejects the second visited row.
        let limited = RelationalRowRuntime::new(
            &state,
            None,
            None,
            crate::field_plan::plan_relational_field_plan(&select, &state).unwrap(),
            RelationalRowPageSnapshotReadLimits {
                demand: hawdb_storage::relational::RelationalRowPageDemandReadLimits {
                    max_rows: NonZeroUsize::new(1).unwrap(),
                    ..Default::default()
                },
                ..Default::default()
            },
            RelationalHydrationBudget::default(),
            &task,
        );
        assert!(limited.read_point_source("rf_test", &k1).unwrap().is_some());
        assert!(limited.read_point_source("rf_test", &k2).is_err());
    }

    #[test]
    fn read_output_point_source_for_projection_borrows_and_falls_back_on_overflow() {
        use hawdb_storage::relational::{RelationalMutationLimits, RelationalOverflowConfig};

        let big = "payload-".repeat(2048);
        let mut state = RelationalState::default();
        for sql in [
            "CREATE TABLE op_test (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, body TEXT)",
            "INSERT INTO op_test (id, a, b, body) VALUES (1, 10, 20, 'tiny')",
            &format!("INSERT INTO op_test (id, a, b, body) VALUES (2, 30, 40, '{big}')"),
        ] {
            let tx = crate::compile_relational_statement_sql(sql, &[], &state)
                .unwrap_or_else(|e| panic!("compile '{sql}': {e}"));
            state = state
                .stage_transaction(
                    tx,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .unwrap_or_else(|e| panic!("apply '{sql}': {e}"));
        }
        let hawdb_sql::SqlStatement::Select(select) =
            hawdb_sql::prepare_postgres_sql("SELECT id, body FROM op_test WHERE a > 0")
                .unwrap()
                .statement
        else {
            panic!("expected SELECT");
        };
        let field_plan = crate::field_plan::plan_relational_field_plan(&select, &state).unwrap();
        let task = RuntimeTaskContext::default();
        let runtime = RelationalRowRuntime::new(
            &state,
            None,
            None,
            field_plan,
            RelationalRowPageSnapshotReadLimits::default(),
            RelationalHydrationBudget::default(),
            &task,
        );

        let k1 = RelationalKey(vec![RelationalValue::BigInt(1)]);
        let k2 = RelationalKey(vec![RelationalValue::BigInt(2)]);
        let k_missing = RelationalKey(vec![RelationalValue::BigInt(99)]);

        let output_fields = runtime
            .fields
            .output_fields("op_test")
            .expect("output fields");
        // Output fields match `field_plan.output_fields` with inline Bitmask and BorrowedMemory.
        let s1 = runtime
            .read_output_point_source_for_projection("op_test", &k1)
            .expect("read k1 output source")
            .expect("k1 present");
        assert!(s1.is_borrowed_memory());
        match &s1 {
            RelationalRowSource::BorrowedMemory { fields, .. } => {
                assert!(matches!(fields, MemoryFieldSet::Bitmask(_)));
                assert_eq!(fields.len(), output_fields.len());
            }
            RelationalRowSource::Owned(_) => panic!("expected borrowed memory source"),
        }
        assert_eq!(s1.value(0).unwrap(), &RelationalValue::BigInt(1));
        assert!(s1.value(2).is_err());
        assert_eq!(s1.value(3).unwrap(), &RelationalValue::Text("tiny".into()));

        // Overflow row falls back to Owned with hydrated payload.
        let s2 = runtime
            .read_output_point_source_for_projection("op_test", &k2)
            .expect("read k2 output source")
            .expect("k2 present");
        assert!(!s2.is_borrowed_memory());
        assert_eq!(s2.value(3).unwrap(), &RelationalValue::Text(big));
        assert!(runtime
            .read_output_point_source_for_projection("op_test", &k_missing)
            .expect("missing")
            .is_none());
    }
}

enum CoveredSlotSink {
    Inline {
        fields: Vec<RelationalProjectedField>,
        filled: u64,
    },
    Heap {
        slots: Vec<Option<RelationalValue>>,
    },
}

impl CoveredSlotSink {
    fn new(scan_fields: &[usize]) -> Self {
        if scan_fields.len() <= u64::BITS as usize {
            let fields = scan_fields
                .iter()
                .copied()
                .map(|ordinal| RelationalProjectedField {
                    ordinal,
                    value: RelationalValue::Null,
                })
                .collect();
            Self::Inline { fields, filled: 0 }
        } else {
            Self::Heap {
                slots: vec![None; scan_fields.len()],
            }
        }
    }

    fn set(&mut self, slot: usize, value: RelationalValue) {
        match self {
            Self::Inline { fields, filled } => {
                fields[slot].value = value;
                *filled |= 1u64 << slot;
            }
            Self::Heap { slots } => {
                slots[slot] = Some(value);
            }
        }
    }

    fn set_if_empty(&mut self, slot: usize, value: impl FnOnce() -> RelationalValue) {
        match self {
            Self::Inline { fields, filled } => {
                let bit = 1u64 << slot;
                if (*filled & bit) == 0 {
                    fields[slot].value = value();
                    *filled |= bit;
                }
            }
            Self::Heap { slots } => {
                if slots[slot].is_none() {
                    slots[slot] = Some(value());
                }
            }
        }
    }

    fn finish(self, table: &str, scan_fields: &[usize]) -> Result<Vec<RelationalProjectedField>> {
        match self {
            Self::Inline { fields, filled } => {
                let required = if scan_fields.len() == u64::BITS as usize {
                    u64::MAX
                } else {
                    (1u64 << scan_fields.len()) - 1
                };
                if filled != required {
                    let missing = (!filled & required).trailing_zeros() as usize;
                    let ordinal = scan_fields[missing];
                    return Err(HawDBError::StorageIntegrity(format!(
                        "relational index coverage omitted required field {ordinal} on table {table}"
                    )));
                }
                Ok(fields)
            }
            Self::Heap { slots } => scan_fields
                .iter()
                .copied()
                .zip(slots)
                .map(|(ordinal, value)| {
                    value
                        .map(|value| RelationalProjectedField { ordinal, value })
                        .ok_or_else(|| {
                            HawDBError::StorageIntegrity(format!(
                                "relational index coverage omitted required field {ordinal} on table {table}"
                            ))
                        })
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod index_covered_slot_tests {
    use super::*;
    use hawdb_storage::relational::{RelationalMutationLimits, RelationalOverflowConfig};

    fn apply_sql(state: RelationalState, sql: &str) -> RelationalState {
        let tx = crate::compile_relational_statement_sql(sql, &[], &state)
            .unwrap_or_else(|e| panic!("compile '{sql}': {e}"));
        state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .unwrap_or_else(|e| panic!("apply '{sql}': {e}"))
    }

    fn plan(state: &RelationalState, sql: &str) -> RelationalFieldPlan {
        let hawdb_sql::SqlStatement::Select(select) =
            hawdb_sql::prepare_postgres_sql(sql).unwrap().statement
        else {
            panic!("expected SELECT");
        };
        crate::field_plan::plan_relational_field_plan(&select, state).unwrap()
    }

    fn first_index_entry(
        state: &RelationalState,
        table: &str,
        index: &str,
    ) -> (RelationalKey, RelationalKey) {
        let mut found = None;
        state
            .visit_index_prefix_entries(table, index, &RelationalKey(vec![]), |ik, pk| {
                found = Some((ik.clone(), pk.clone()));
                false
            })
            .expect("index exists");
        found.expect("index entry exists")
    }

    #[test]
    fn covered_slots_preserve_precedence_partial_projection_and_error_order() {
        let mut state = RelationalState::default();
        state = apply_sql(
            state,
            "CREATE TABLE cov (id BIGINT PRIMARY KEY, k1 TEXT, k2 TEXT, inc_req TEXT NOT NULL, inc_opt TEXT)",
        );
        state = apply_sql(
            state,
            "CREATE INDEX cov_idx ON cov (k1, k2) INCLUDE (inc_req, inc_opt)",
        );
        state = apply_sql(
            state,
            "CREATE INDEX cov_pk_idx ON cov (id, k1) INCLUDE (inc_req)",
        );
        state = apply_sql(
            state,
            "INSERT INTO cov (id, k1, k2, inc_req, inc_opt) VALUES (7, 'alpha', 'beta', 'required', NULL)",
        );
        let (cov_ik, cov_pk) = first_index_entry(&state, "cov", "cov_idx");
        let (pk_ik, _) = first_index_entry(&state, "cov", "cov_pk_idx");
        let inc_null_payload = cov_ik.0[3].clone();
        let inc_text_payload = cov_ik.0[2].clone();
        // Borrow a valid encoded BIGINT payload from an auxiliary table for the wrong-type test.
        let mut int_state = RelationalState::default();
        int_state = apply_sql(
            int_state,
            "CREATE TABLE aux_int (id BIGINT PRIMARY KEY, v BIGINT)",
        );
        int_state = apply_sql(
            int_state,
            "CREATE INDEX aux_idx ON aux_int (id) INCLUDE (v)",
        );
        int_state = apply_sql(int_state, "INSERT INTO aux_int (id, v) VALUES (1, 123)");
        let (aux_ik, _) = first_index_entry(&int_state, "aux_int", "aux_idx");
        let inc_bigint_payload = aux_ik.0[1].clone();

        let task = RuntimeTaskContext::default();

        // 1. Partial projection (id + inc_opt only; k1, k2, inc_req unprojected) + NULL INCLUDE value.
        let runtime_partial = RelationalRowRuntime::new(
            &state,
            None,
            None,
            plan(&state, "SELECT id, inc_opt FROM cov"),
            RelationalRowPageSnapshotReadLimits::default(),
            RelationalHydrationBudget::default(),
            &task,
        );
        let row = runtime_partial
            .read_index_covered(
                "cov",
                "cov_idx",
                &["k1".into(), "k2".into()],
                &cov_ik,
                &cov_pk,
            )
            .unwrap()
            .unwrap();
        assert_eq!(row.value(0).unwrap(), &RelationalValue::BigInt(7));
        assert_eq!(row.value(4).unwrap(), &RelationalValue::Null);
        assert!(row.value(1).is_err());

        // 2. Primary key backfill must NOT overwrite an existing index-column value.
        let runtime_pk = RelationalRowRuntime::new(
            &state,
            None,
            None,
            plan(&state, "SELECT id, k1, inc_req FROM cov"),
            RelationalRowPageSnapshotReadLimits::default(),
            RelationalHydrationBudget::default(),
            &task,
        );
        let row_pk = runtime_pk
            .read_index_covered(
                "cov",
                "cov_pk_idx",
                &["id".into(), "k1".into()],
                &pk_ik,
                &RelationalKey(vec![RelationalValue::BigInt(999)]),
            )
            .unwrap()
            .unwrap();
        assert_eq!(row_pk.value(0).unwrap(), &RelationalValue::BigInt(7));
        assert_eq!(
            row_pk.value(1).unwrap(),
            &RelationalValue::Text("alpha".into())
        );
        assert_eq!(
            row_pk.value(3).unwrap(),
            &RelationalValue::Text("required".into())
        );

        // 3. Unprojected INCLUDE columns are still validated in original order.
        let runtime_key_only = RelationalRowRuntime::new(
            &state,
            None,
            None,
            plan(&state, "SELECT id, k1 FROM cov"),
            RelationalRowPageSnapshotReadLimits::default(),
            RelationalHydrationBudget::default(),
            &task,
        );
        // Happy path pure-key projection over key+INCLUDE index.
        let key_only_row = runtime_key_only
            .read_index_covered(
                "cov",
                "cov_idx",
                &["k1".into(), "k2".into()],
                &cov_ik,
                &cov_pk,
            )
            .unwrap()
            .unwrap();
        assert_eq!(key_only_row.value(0).unwrap(), &RelationalValue::BigInt(7));
        assert_eq!(
            key_only_row.value(1).unwrap(),
            &RelationalValue::Text("alpha".into())
        );

        let err_non_payload = runtime_key_only
            .read_index_covered(
                "cov",
                "cov_idx",
                &["k1".into(), "k2".into()],
                &RelationalKey(vec![
                    RelationalValue::Text("a".into()),
                    RelationalValue::Text("b".into()),
                    RelationalValue::Text("raw".into()),
                    inc_null_payload.clone(),
                ]),
                &cov_pk,
            )
            .unwrap_err();
        assert!(err_non_payload
            .to_string()
            .contains("non-payload INCLUDE value"));

        let err_not_null = runtime_key_only
            .read_index_covered(
                "cov",
                "cov_idx",
                &["k1".into(), "k2".into()],
                &RelationalKey(vec![
                    RelationalValue::Text("a".into()),
                    RelationalValue::Text("b".into()),
                    inc_null_payload.clone(),
                    inc_null_payload.clone(),
                ]),
                &cov_pk,
            )
            .unwrap_err();
        assert!(err_not_null
            .to_string()
            .contains("NULL for NOT NULL INCLUDE column inc_req"));

        let err_type = runtime_key_only
            .read_index_covered(
                "cov",
                "cov_idx",
                &["k1".into(), "k2".into()],
                &RelationalKey(vec![
                    RelationalValue::Text("a".into()),
                    RelationalValue::Text("b".into()),
                    inc_bigint_payload,
                    inc_text_payload,
                ]),
                &cov_pk,
            )
            .unwrap_err();
        assert!(err_type
            .to_string()
            .contains("invalid INCLUDE value type for column inc_req"));

        // 4. Both Inline (<=64) and Heap (>64) sinks report the lowest missing ordinal identically.
        let mut inline_sink = CoveredSlotSink::new(&[0, 2, 5]);
        inline_sink.set(0, RelationalValue::BigInt(1));
        inline_sink.set_if_empty(0, || RelationalValue::BigInt(99));
        assert!(inline_sink
            .finish("cov", &[0, 2, 5])
            .unwrap_err()
            .to_string()
            .contains("omitted required field 2 on table cov"));

        let wide_ordinals: Vec<usize> = (0..66).collect();
        let mut heap_sink = CoveredSlotSink::new(&wide_ordinals);
        for slot in 0..66 {
            heap_sink.set(slot, RelationalValue::BigInt(slot as i64));
        }
        heap_sink.set_if_empty(3, || RelationalValue::BigInt(999));
        let finished = heap_sink.finish("cov", &wide_ordinals).unwrap();
        assert_eq!(finished.len(), 66);
        assert_eq!(finished[3].value, RelationalValue::BigInt(3));
        assert_eq!(finished[65].value, RelationalValue::BigInt(65));

        let mut heap_missing = CoveredSlotSink::new(&wide_ordinals);
        heap_missing.set(0, RelationalValue::BigInt(0));
        assert!(heap_missing
            .finish("cov", &wide_ordinals)
            .unwrap_err()
            .to_string()
            .contains("omitted required field 1 on table cov"));
    }
}
