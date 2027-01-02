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

//! Bounded demand reads over one immutable relational row-root generation.

mod cumulative;
use cumulative::CumulativeReadBudget;
pub use cumulative::{
    RelationalRowPageCumulativeReadRemaining, RelationalRowPageCumulativeReadReport,
};

use super::{
    validate_requested_fields, LendingProjectedRowCursor, ProjectedRowPageCursor,
    RelationalProjectedField, RelationalProjectedRow, RelationalProjectedRowRef,
    RelationalProjectedRowView, RelationalRowPageError, RelationalRowPagePublicationError,
    RelationalRowPageRootDescriptor, RelationalRowPageRootReader, RelationalRowPageView,
    ServingCache, VerifiedRowPage,
};
use crate::cache::{SegmentCache, StoreId};
use crate::relational::{
    ordered_key::encode_ordered_relational_key, RelationalHydrationBudget, RelationalKey,
    RelationalOverflowPublicationError, RelationalOverflowRootReader, RelationalValue,
    RelationalValueRef,
};
use hawdb_core::{RuntimeCancellationReason, RuntimeTaskContext};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::num::{NonZeroU32, NonZeroUsize};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Pages one demand operation may read. Format v2 pages are about 32 KiB
/// rather than 1 MiB slots, so the default keeps the byte and row budgets
/// binding: 512 pages of the default target cover the 16 MiB byte budget.
pub const DEFAULT_RELATIONAL_ROW_PAGE_READ_PAGES: usize = 512;
pub const DEFAULT_RELATIONAL_ROW_PAGE_READ_ROWS: usize = 4096;
pub const DEFAULT_RELATIONAL_ROW_PAGE_READ_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_RELATIONAL_ROW_PAGE_READ_PINS: usize = 1;
pub const DEFAULT_RELATIONAL_ROW_PAGE_READ_TREE_HEIGHT: u32 = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowPageDemandReadLimits {
    pub max_pages: NonZeroUsize,
    pub max_rows: NonZeroUsize,
    pub max_bytes: NonZeroUsize,
    pub max_pins: NonZeroUsize,
    pub max_tree_height: NonZeroU32,
}

#[derive(Debug, Clone, Copy)]
pub struct RelationalRowPageProjectedRange<'a> {
    pub table: &'a str,
    pub lower: Bound<&'a RelationalKey>,
    pub upper: Bound<&'a RelationalKey>,
    pub requested_fields: &'a [usize],
}

#[derive(Debug, Clone, Copy)]
pub struct RelationalRowPageProjectedFields<'a> {
    pub requested_fields: &'a [usize],
    pub hydration_fields: &'a [usize],
}

#[derive(Debug, Clone, Copy)]
pub struct RelationalRowPageProjectedRangeFields<'a> {
    pub range: RelationalRowPageProjectedRange<'a>,
    pub hydration_fields: &'a [usize],
}

pub(super) struct RelationalRowPageOverlayPoint<'a> {
    pub table: &'a str,
    pub primary_key: RelationalKey,
    pub value: RelationalRowPageProjectedOverlayValue,
    pub overflow_root: Option<&'a RelationalOverflowRootReader>,
}

pub(super) struct RelationalRowPageOverlayPointRef<'a> {
    pub table: &'a str,
    pub primary_key: &'a RelationalKey,
    pub value: RelationalRowPageProjectedOverlayValue,
    pub overflow_root: Option<&'a RelationalOverflowRootReader>,
}

struct OverlayPointInput<'a> {
    table: &'a str,
    primary_key: Cow<'a, RelationalKey>,
    value: RelationalRowPageProjectedOverlayValue,
    overflow_root: Option<&'a RelationalOverflowRootReader>,
}

pub(super) trait RelationalRowPageOverlayCursor {
    fn peek_key(&mut self) -> Result<Option<&RelationalKey>, RelationalRowPageDemandReadError>;

    fn next_row(
        &mut self,
    ) -> Result<
        Option<(RelationalKey, RelationalRowPageProjectedOverlayValue)>,
        RelationalRowPageDemandReadError,
    >;
}

impl<Cursor: RelationalRowPageOverlayCursor + ?Sized> RelationalRowPageOverlayCursor
    for &mut Cursor
{
    fn peek_key(&mut self) -> Result<Option<&RelationalKey>, RelationalRowPageDemandReadError> {
        (**self).peek_key()
    }

    fn next_row(
        &mut self,
    ) -> Result<
        Option<(RelationalKey, RelationalRowPageProjectedOverlayValue)>,
        RelationalRowPageDemandReadError,
    > {
        (**self).next_row()
    }
}

#[cfg(test)]
impl RelationalRowPageOverlayCursor
    for std::iter::Peekable<
        std::collections::btree_map::IntoIter<
            RelationalKey,
            RelationalRowPageProjectedOverlayValue,
        >,
    >
{
    fn peek_key(&mut self) -> Result<Option<&RelationalKey>, RelationalRowPageDemandReadError> {
        Ok(self.peek().map(|(key, _)| key))
    }

    fn next_row(
        &mut self,
    ) -> Result<
        Option<(RelationalKey, RelationalRowPageProjectedOverlayValue)>,
        RelationalRowPageDemandReadError,
    > {
        Ok(self.next())
    }
}

struct EmptyOverlayCursor;

impl RelationalRowPageOverlayCursor for EmptyOverlayCursor {
    fn peek_key(&mut self) -> Result<Option<&RelationalKey>, RelationalRowPageDemandReadError> {
        Ok(None)
    }

    fn next_row(
        &mut self,
    ) -> Result<
        Option<(RelationalKey, RelationalRowPageProjectedOverlayValue)>,
        RelationalRowPageDemandReadError,
    > {
        Ok(None)
    }
}

pub(super) struct RelationalRowPageOverlayRange<'a, Cursor> {
    pub cursor: Cursor,
    pub overflow_root: Option<&'a RelationalOverflowRootReader>,
}

// Keep ownership through the merge. Only inline base rows borrow a page;
// hydrated and overlay rows can move directly into a retaining callback.
pub(super) trait RangeVisitor {
    fn owns_base_rows(&self) -> bool;
    fn borrowed(
        &mut self,
        row: RelationalProjectedRowRef<'_>,
        budget: &mut RelationalHydrationBudget,
    ) -> bool;
    fn owned(
        &mut self,
        row: RelationalProjectedRow,
        budget: &mut RelationalHydrationBudget,
    ) -> bool;
}

pub(super) struct OwnedRows<F>(pub(super) F);

impl<F: FnMut(RelationalProjectedRow, &mut RelationalHydrationBudget) -> bool> RangeVisitor
    for OwnedRows<F>
{
    fn owns_base_rows(&self) -> bool {
        true
    }
    fn borrowed(
        &mut self,
        row: RelationalProjectedRowRef<'_>,
        budget: &mut RelationalHydrationBudget,
    ) -> bool {
        (self.0)(row.to_owned_row(), budget)
    }
    fn owned(
        &mut self,
        row: RelationalProjectedRow,
        budget: &mut RelationalHydrationBudget,
    ) -> bool {
        (self.0)(row, budget)
    }
}

pub(super) fn lending_rows(
    visit: impl FnMut(RelationalProjectedRowView<'_>, &mut RelationalHydrationBudget) -> bool,
) -> impl RangeVisitor {
    LendingRows(visit)
}

struct LendingRows<F>(F);

impl<F: FnMut(RelationalProjectedRowView<'_>, &mut RelationalHydrationBudget) -> bool> RangeVisitor
    for LendingRows<F>
{
    fn owns_base_rows(&self) -> bool {
        false
    }
    fn borrowed(
        &mut self,
        row: RelationalProjectedRowRef<'_>,
        budget: &mut RelationalHydrationBudget,
    ) -> bool {
        (self.0)(RelationalProjectedRowView::Borrowed(row), budget)
    }
    fn owned(
        &mut self,
        row: RelationalProjectedRow,
        budget: &mut RelationalHydrationBudget,
    ) -> bool {
        (self.0)(RelationalProjectedRowView::Owned(&row), budget)
    }
}

pub(super) struct RelationalRowPageOverlayRead<'a, Cursor> {
    pub range: RelationalRowPageProjectedRange<'a>,
    pub limits: RelationalRowPageDemandReadLimits,
    pub overlay: RelationalRowPageOverlayRange<'a, Cursor>,
}

/// Whether a read may use and fill the serving segment cache. Checkpoint and
/// recovery reads stay private; the caller states this explicitly because a
/// work context alone does not identify a background read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadCacheUse {
    Serving,
    Private,
}

pub(super) struct ProjectedPointReadRequest<'a> {
    pub(super) table: &'a str,
    pub(super) primary_key: &'a RelationalKey,
    pub(super) requested_fields: &'a [usize],
    pub(super) limits: RelationalRowPageDemandReadLimits,
    pub(super) hydration: &'a mut RelationalHydrationBudget,
    pub(super) task: &'a RuntimeTaskContext,
    pub(super) hydration_fields: Option<&'a [usize]>,
    pub(super) allocations: Option<&'a crate::background::CheckpointDecodeContext>,
    pub(super) cache_use: ReadCacheUse,
}

type ProjectedRowResolver<'a> = dyn FnMut(
        &mut RelationalProjectedRow,
        &mut RelationalHydrationBudget,
        &RuntimeTaskContext,
    ) -> Result<(), RelationalRowPageDemandReadError>
    + 'a;

#[derive(Debug)]
pub(super) enum RelationalRowPageProjectedOverlayValue {
    Present {
        fields: Box<[RelationalProjectedField]>,
        binds_overlay_overflow: bool,
    },
    Deleted,
}

impl Default for RelationalRowPageDemandReadLimits {
    fn default() -> Self {
        Self {
            max_pages: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_PAGE_READ_PAGES)
                .expect("default relational row read page limit is non-zero"),
            max_rows: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_PAGE_READ_ROWS)
                .expect("default relational row read row limit is non-zero"),
            max_bytes: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_PAGE_READ_BYTES)
                .expect("default relational row read byte limit is non-zero"),
            max_pins: NonZeroUsize::new(DEFAULT_RELATIONAL_ROW_PAGE_READ_PINS)
                .expect("default relational row read pin limit is non-zero"),
            max_tree_height: NonZeroU32::new(DEFAULT_RELATIONAL_ROW_PAGE_READ_TREE_HEIGHT)
                .expect("default relational row read tree-height limit is non-zero"),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RelationalRowPageDemandReadReport {
    pub generation: u64,
    pub source_commit_epoch: u64,
    pub descriptor_reads: usize,
    pub pages_read: usize,
    pub bytes_read: usize,
    pub file_pages_read: usize,
    pub file_bytes_read: usize,
    pub cache_hits: usize,
    pub cache_misses: usize,
    pub cache_admission_rejections: usize,
    pub rows_decoded: usize,
    pub rows_emitted: usize,
    pub borrowed_rows_emitted: usize,
    pub owned_rows_emitted: usize,
    pub hydrated_values: usize,
    pub compressed_hydration_bytes: usize,
    pub decompressed_hydration_bytes: usize,
    pub peak_pins: usize,
    pub stopped_early: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalRowPageDemandReadError {
    Admission(String),
    Corrupt(String),
    Durability(String),
    FileDescriptors(hawdb_core::error::FileDescriptorError),
    UnsupportedFormat(hawdb_core::error::StorageFormatError),
    MissingTable(String),
    Stopped(RuntimeCancellationReason),
}

impl fmt::Display for RelationalRowPageDemandReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Admission(message) => {
                write!(
                    formatter,
                    "relational row demand-read admission failed: {message}"
                )
            }
            Self::Corrupt(message) => {
                write!(formatter, "corrupt relational row demand reader: {message}")
            }
            Self::FileDescriptors(error) => fmt::Display::fmt(error, formatter),
            Self::UnsupportedFormat(error) => fmt::Display::fmt(error, formatter),
            Self::Durability(message) => {
                write!(
                    formatter,
                    "relational row demand-read durability failed: {message}"
                )
            }
            Self::MissingTable(table) => {
                write!(
                    formatter,
                    "relational row demand reader has no table {table}"
                )
            }
            Self::Stopped(reason) => {
                write!(formatter, "relational row demand read stopped: {reason}")
            }
        }
    }
}

impl std::error::Error for RelationalRowPageDemandReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::FileDescriptors(error) => Some(error),
            Self::UnsupportedFormat(error) => Some(error),
            Self::Stopped(reason) => Some(reason),
            _ => None,
        }
    }
}

pub struct RelationalRowPageDemandReader {
    root: Arc<RelationalRowPageRootReader>,
    overflow: Arc<RelationalOverflowRootReader>,
    cache: Arc<SegmentCache>,
    store_id: StoreId,
    poisoned: AtomicBool,
    pub(super) cumulative: CumulativeReadBudget,
}

impl fmt::Debug for RelationalRowPageDemandReader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RelationalRowPageDemandReader")
            .field("generation", &self.root.manifest().generation)
            .field(
                "source_commit_epoch",
                &self.root.manifest().source_commit_epoch,
            )
            .field("poisoned", &self.is_poisoned())
            .finish_non_exhaustive()
    }
}

impl RelationalRowPageDemandReader {
    /// Opens a demand reader pinned to one exact row/overflow root pair.
    ///
    /// The caller owns snapshot selection. This reader never follows an
    /// independent latest selector and therefore cannot cross generations
    /// during a point or range read.
    pub fn new(
        root: Arc<RelationalRowPageRootReader>,
        overflow: Arc<RelationalOverflowRootReader>,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
    ) -> Result<Self, RelationalRowPageDemandReadError> {
        root.validate_overflow_root(&overflow)
            .map_err(map_row_publication_error)?;
        Ok(Self {
            root,
            overflow,
            cache,
            store_id,
            poisoned: AtomicBool::new(false),
            cumulative: CumulativeReadBudget::default(),
        })
    }

    pub fn generation(&self) -> u64 {
        self.root.manifest().generation
    }

    pub fn source_commit_epoch(&self) -> u64 {
        self.root.manifest().source_commit_epoch
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    /// Reads one primary-key row and decodes only the requested field ordinals.
    ///
    /// Overflow values are hydrated only when their field ordinal is present
    /// in `requested_fields`.
    pub fn point_projected(
        &self,
        table: &str,
        primary_key: &RelationalKey,
        requested_fields: &[usize],
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        self.point_projected_with_hydration_mode(ProjectedPointReadRequest {
            table,
            primary_key,
            requested_fields,
            limits,
            hydration,
            task,
            hydration_fields: Some(requested_fields),
            allocations: None,
            cache_use: ReadCacheUse::Serving,
        })
    }

    /// Reads one projected row while hydrating only the listed field ordinals.
    ///
    /// Overflow references retained in the result are still validated against
    /// the generation-pinned overflow root.
    pub fn point_projected_fields(
        &self,
        table: &str,
        primary_key: &RelationalKey,
        fields: RelationalRowPageProjectedFields<'_>,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        let RelationalRowPageProjectedFields {
            requested_fields,
            hydration_fields,
        } = fields;
        self.point_projected_with_hydration_mode(ProjectedPointReadRequest {
            table,
            primary_key,
            requested_fields,
            limits,
            hydration,
            task,
            hydration_fields: Some(hydration_fields),
            allocations: None,
            cache_use: ReadCacheUse::Serving,
        })
    }

    /// Reads a deduplicated set of projected primary keys while sharing one
    /// demand-read budget and decoding every selected row page at most once.
    ///
    /// Returned rows are keyed by primary key. Missing keys are absent from the
    /// map. Callers that need duplicate input semantics retain that mapping
    /// outside this storage primitive.
    pub fn points_projected_fields(
        &self,
        table: &str,
        primary_keys: &[RelationalKey],
        fields: RelationalRowPageProjectedFields<'_>,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            BTreeMap<RelationalKey, RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        self.points_projected_fields_impl(
            table,
            primary_keys.iter(),
            fields,
            limits,
            hydration,
            task,
        )
    }

    pub(super) fn points_projected_fields_borrowed(
        &self,
        table: &str,
        primary_keys: &[&RelationalKey],
        fields: RelationalRowPageProjectedFields<'_>,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            BTreeMap<RelationalKey, RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        self.points_projected_fields_impl(
            table,
            primary_keys.iter().copied(),
            fields,
            limits,
            hydration,
            task,
        )
    }

    fn points_projected_fields_impl<'a>(
        &self,
        table: &str,
        primary_keys: impl ExactSizeIterator<Item = &'a RelationalKey>,
        fields: RelationalRowPageProjectedFields<'_>,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            BTreeMap<RelationalKey, RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        let RelationalRowPageProjectedFields {
            requested_fields,
            hydration_fields,
        } = fields;
        let mut context = DemandReadContext::new(self, limits, hydration, task)?;
        let table_root = context.table_root(table)?;
        context
            .validate_requested_fields(requested_fields, table_root.column_count.get() as usize)?;
        context.admit_descriptor_search(table_root.page_count)?;

        let mut encoded_keys: Vec<(Vec<u8>, &'a RelationalKey)> = Vec::with_capacity(
            primary_keys
                .len()
                .min(limits.max_rows.get().saturating_add(1)),
        );
        for primary_key in primary_keys {
            let encoded = encode_ordered_relational_key(primary_key)
                .map_err(|error| RelationalRowPageDemandReadError::Admission(error.to_string()))?;
            encoded_keys.push((encoded, primary_key));
        }
        encoded_keys.sort_by(|left, right| left.0.cmp(&right.0));
        encoded_keys.dedup_by(|left, right| left.0 == right.0);
        if encoded_keys.len() > limits.max_rows.get() {
            return Err(RelationalRowPageDemandReadError::Admission(format!(
                "relational row multi-point read needs {} keys, exceeding row limit {}",
                encoded_keys.len(),
                limits.max_rows
            )));
        }

        type PageGroup<'k> = (
            Arc<RelationalRowPageRootDescriptor>,
            Vec<(Vec<u8>, &'k RelationalKey)>,
        );
        let mut page_groups: Vec<PageGroup<'a>> = Vec::new();
        let mut last_group_ordinal: Option<u64> = None;
        let mut session = self
            .root
            .serving_descriptor_session(Some(self.serving_cache()));
        let mut last_page: Option<(u64, Arc<RelationalRowPageRootDescriptor>)> = None;
        for (encoded, primary_key) in encoded_keys {
            context.checkpoint()?;
            if let Some((last_ordinal, last_descriptor)) = &last_page {
                if encoded.as_slice() <= last_descriptor.upper_bound.as_slice() {
                    if encoded.as_slice() >= last_descriptor.lower_bound.as_slice() {
                        if last_group_ordinal == Some(*last_ordinal) {
                            page_groups
                                .last_mut()
                                .expect("last_group_ordinal implies a non-empty page_groups")
                                .1
                                .push((encoded, primary_key));
                        } else {
                            page_groups
                                .push((Arc::clone(last_descriptor), vec![(encoded, primary_key)]));
                            last_group_ordinal = Some(*last_ordinal);
                        }
                    }
                    continue;
                }
                if last_ordinal.saturating_add(1) >= table_root.page_count {
                    break;
                }
            }
            let start_ordinal = last_page
                .as_ref()
                .map_or(0, |(ordinal, _)| ordinal.saturating_add(1));
            let (descriptor, descriptor_reads) = self
                .root
                .find_table_page_descriptor_from_ordinal(
                    table,
                    &encoded,
                    start_ordinal,
                    &mut session,
                )
                .map_err(|error| context.map_row_publication_error(error))?;
            context.add_descriptor_reads(descriptor_reads)?;
            let Some((ordinal, descriptor)) = descriptor else {
                continue;
            };
            if encoded.as_slice() >= descriptor.lower_bound.as_slice()
                && encoded.as_slice() <= descriptor.upper_bound.as_slice()
            {
                page_groups.push((Arc::clone(&descriptor), vec![(encoded, primary_key)]));
                last_group_ordinal = Some(ordinal);
            }
            last_page = Some((ordinal, descriptor));
        }
        drop(session);

        let mut rows = BTreeMap::new();
        for (descriptor, keys) in page_groups {
            context.checkpoint()?;
            let page = context.read_page(&descriptor)?;
            let view = page.view();
            context.validate_column_count(table_root, &view)?;
            for (encoded, primary_key) in keys {
                context.checkpoint()?;
                let Some(ordinal) = view
                    .find_row_encoded(&encoded)
                    .map_err(|error| context.map_page_error(error))?
                else {
                    continue;
                };
                let mut row =
                    context.decode_row(|| view.decode_projected_row(ordinal, requested_fields))?;
                context.resolve_projected_row(&mut row, hydration_fields)?;
                context.record_emitted_row(true)?;
                rows.insert(primary_key.clone(), row);
            }
        }
        Ok((rows, context.finish()))
    }

    /// Reads one projected row while retaining overflow fields as references.
    pub fn point_projected_unhydrated(
        &self,
        table: &str,
        primary_key: &RelationalKey,
        requested_fields: &[usize],
        limits: RelationalRowPageDemandReadLimits,
        task: &RuntimeTaskContext,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        let mut hydration = RelationalHydrationBudget::default();
        self.point_projected_with_hydration_mode(ProjectedPointReadRequest {
            table,
            primary_key,
            requested_fields,
            limits,
            hydration: &mut hydration,
            task,
            hydration_fields: None,
            allocations: None,
            cache_use: ReadCacheUse::Serving,
        })
    }

    pub(super) fn serving_cache(&self) -> ServingCache {
        ServingCache {
            cache: Arc::clone(&self.cache),
            store_id: self.store_id,
        }
    }

    pub(super) fn point_projected_with_hydration_mode(
        &self,
        request: ProjectedPointReadRequest<'_>,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        let ProjectedPointReadRequest {
            table,
            primary_key,
            requested_fields,
            limits,
            hydration,
            task,
            hydration_fields,
            allocations,
            cache_use,
        } = request;
        let mut context = DemandReadContext::new(self, limits, hydration, task)?;
        context.allocations = allocations;
        context.cache_use = cache_use;
        let table_root = context.table_root(table)?;
        context
            .validate_requested_fields(requested_fields, table_root.column_count.get() as usize)?;
        context.admit_descriptor_search(table_root.page_count)?;
        let (admitted_key, ordinary_key) = match allocations {
            Some(context) => {
                use crate::relational::ordered_key::{
                    CheckpointKeyEncodeError, CheckpointKeyEncoding,
                };
                let map_error = |error| match error {
                    CheckpointKeyEncodeError::Key(
                        crate::relational::RelationalError::Corruption(message),
                    ) => RelationalRowPageDemandReadError::Admission(message),
                    CheckpointKeyEncodeError::Key(crate::relational::RelationalError::Stopped(
                        reason,
                    )) => RelationalRowPageDemandReadError::Stopped(reason),
                    CheckpointKeyEncodeError::Key(error) => {
                        RelationalRowPageDemandReadError::Admission(error.to_string())
                    }
                    CheckpointKeyEncodeError::Work(error) => checkpoint_key_work_error(error),
                };
                let encoding =
                    CheckpointKeyEncoding::new(primary_key, &[], context).map_err(map_error)?;
                (
                    Some(encoding.encode(context).map_err(map_error)?),
                    Vec::new(),
                )
            }
            None => (
                None,
                encode_ordered_relational_key(primary_key).map_err(|error| {
                    RelationalRowPageDemandReadError::Admission(error.to_string())
                })?,
            ),
        };
        let encoded_key: &[u8] = admitted_key.as_deref().unwrap_or(&ordinary_key);
        let (descriptor, descriptor_reads) = self
            .root
            .find_table_page_descriptor_accounted_encoded_with_work_context(
                table,
                encoded_key,
                allocations.map(|context| &context.work),
                match cache_use {
                    ReadCacheUse::Serving => Some(self.serving_cache()),
                    ReadCacheUse::Private => None,
                },
            )
            .map_err(|error| context.map_row_publication_error(error))?;
        context.add_descriptor_reads(descriptor_reads)?;
        let Some((_ordinal, descriptor)) = descriptor else {
            return Ok((None, context.finish()));
        };
        if encoded_key < descriptor.lower_bound.as_slice()
            || encoded_key > descriptor.upper_bound.as_slice()
        {
            return Ok((None, context.finish()));
        }
        let page = context.read_page(&descriptor)?;
        let view = page.view();
        context.validate_column_count(table_root, &view)?;
        let Some(ordinal) = view
            .find_row_encoded(encoded_key)
            .map_err(|error| context.map_page_error(error))?
        else {
            context.checkpoint()?;
            return Ok((None, context.finish()));
        };
        context.checkpoint()?;
        let mut row = context.decode_row(|| {
            view.decode_projected_row_with_allocations(ordinal, requested_fields, allocations)
        })?;
        if let Some(hydration_fields) = hydration_fields {
            context.resolve_projected_row(&mut row, hydration_fields)?;
        }
        context.record_emitted_row(true)?;
        Ok((Some(row), context.finish()))
    }

    #[cfg(test)]
    pub(super) fn point_projected_overlay(
        &self,
        point: RelationalRowPageOverlayPoint<'_>,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        hydration_fields: Option<&[usize]>,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        self.point_projected_overlay_with_allocations(
            point,
            limits,
            hydration,
            task,
            hydration_fields,
            None,
        )
    }

    pub(super) fn point_projected_overlay_borrowed(
        &self,
        point: RelationalRowPageOverlayPointRef<'_>,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        hydration_fields: Option<&[usize]>,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        let RelationalRowPageOverlayPointRef {
            table,
            primary_key,
            value,
            overflow_root,
        } = point;
        self.point_projected_overlay_inner(
            OverlayPointInput {
                table,
                primary_key: Cow::Borrowed(primary_key),
                value,
                overflow_root,
            },
            limits,
            hydration,
            task,
            hydration_fields,
            None,
        )
    }

    pub(super) fn point_projected_overlay_with_allocations(
        &self,
        point: RelationalRowPageOverlayPoint<'_>,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        hydration_fields: Option<&[usize]>,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        let RelationalRowPageOverlayPoint {
            table,
            primary_key,
            value,
            overflow_root,
        } = point;
        self.point_projected_overlay_inner(
            OverlayPointInput {
                table,
                primary_key: Cow::Owned(primary_key),
                value,
                overflow_root,
            },
            limits,
            hydration,
            task,
            hydration_fields,
            allocations,
        )
    }

    fn point_projected_overlay_inner(
        &self,
        point: OverlayPointInput<'_>,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        hydration_fields: Option<&[usize]>,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<
        (
            Option<RelationalProjectedRow>,
            RelationalRowPageDemandReadReport,
        ),
        RelationalRowPageDemandReadError,
    > {
        let OverlayPointInput {
            table,
            primary_key,
            value,
            overflow_root,
        } = point;
        let initial_budget = *hydration;
        let scratch = allocations.map(|context| crate::background::CheckpointDecodeContext {
            work: context.work.clone(),
            memory: Default::default(),
        });
        let mut context = DemandReadContext::new(self, limits, hydration, task)?;
        context.allocations = scratch.as_ref();
        context.table_root(table)?;
        let mut resolve = |_: &mut RelationalProjectedRow,
                           _: &mut RelationalHydrationBudget,
                           _: &RuntimeTaskContext| { Ok(()) };
        let output = match build_and_resolve_overlay_row(
            &mut context,
            primary_key,
            value,
            overflow_root,
            hydration_fields,
            &mut resolve,
        )? {
            None => None,
            Some(row) => {
                context.record_emitted_row(true)?;
                match allocations {
                    Some(alloc) => {
                        match RelationalProjectedRowView::Owned(&row)
                            .to_owned_row_with_allocations(alloc)
                        {
                            Ok(owned) => Some(owned),
                            Err(error) => {
                                *context.hydration = initial_budget;
                                return Err(RelationalRowPageDemandReadError::Admission(
                                    error.to_string(),
                                ));
                            }
                        }
                    }
                    // Ordinary callers already own the freshly assembled row
                    // and its resolved fields; move it instead of deep-cloning.
                    None => Some(row),
                }
            }
        };
        Ok((output, context.finish()))
    }

    /// Visits an ordered primary-key range without collecting its rows.
    ///
    /// Rows observed by `visit` are provisional until this method returns
    /// `Ok`; callers must discard their effects if a later page fails. The
    /// callback may return `false` to stop before loading the remaining pages.
    pub fn visit_projected_range(
        &self,
        range: RelationalRowPageProjectedRange<'_>,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        mut visit: impl FnMut(RelationalProjectedRow) -> bool,
    ) -> Result<RelationalRowPageDemandReadReport, RelationalRowPageDemandReadError> {
        let mut resolve = |_: &mut RelationalProjectedRow,
                           _: &mut RelationalHydrationBudget,
                           _: &RuntimeTaskContext| { Ok(()) };
        self.visit_projected_range_with_overlay(
            RelationalRowPageOverlayRead {
                range,
                limits,
                overlay: RelationalRowPageOverlayRange {
                    cursor: EmptyOverlayCursor,
                    overflow_root: None,
                },
            },
            hydration,
            task,
            Some(range.requested_fields),
            &mut resolve,
            OwnedRows(|row, _: &mut RelationalHydrationBudget| visit(row)),
        )
    }

    pub(super) fn visit_projected_range_with_overlay<Cursor: RelationalRowPageOverlayCursor>(
        &self,
        read: RelationalRowPageOverlayRead<'_, Cursor>,
        hydration: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        hydration_fields: Option<&[usize]>,
        resolve: &mut ProjectedRowResolver<'_>,
        mut visit: impl RangeVisitor,
    ) -> Result<RelationalRowPageDemandReadReport, RelationalRowPageDemandReadError> {
        let RelationalRowPageOverlayRead {
            range,
            limits,
            overlay,
        } = read;
        let RelationalRowPageProjectedRange {
            table,
            lower,
            upper,
            requested_fields,
        } = range;
        let range = EncodedRange::new(lower, upper)?;
        let mut context = DemandReadContext::new(self, limits, hydration, task)?;
        if range.empty {
            return Ok(context.finish());
        }
        let table_root = context.table_root(table)?;
        let column_count = table_root.column_count.get() as usize;
        context.validate_requested_fields(requested_fields, column_count)?;
        let overlay_overflow = overlay.overflow_root;
        let mut overlay = overlay.cursor;
        let has_overlay = overlay.peek_key()?.is_some();
        if table_root.page_count == 0 {
            context.report.stopped_early = !emit_remaining_overlay(
                &mut context,
                &mut overlay,
                overlay_overflow,
                hydration_fields,
                resolve,
                &mut visit,
            )?;
            return Ok(context.finish());
        }

        let mut descriptor_session = self
            .root
            .serving_descriptor_session(Some(self.serving_cache()));
        let (mut ordinal, mut first_descriptor) = match lower {
            Bound::Unbounded => (0, None),
            Bound::Included(primary_key) | Bound::Excluded(primary_key) => {
                context.admit_descriptor_search(table_root.page_count)?;
                let encoded_lower =
                    encode_ordered_relational_key(primary_key).map_err(|error| {
                        RelationalRowPageDemandReadError::Admission(error.to_string())
                    })?;
                let (descriptor, descriptor_reads) = self
                    .root
                    .find_table_page_descriptor_from_ordinal(
                        table,
                        &encoded_lower,
                        0,
                        &mut descriptor_session,
                    )
                    .map_err(|error| context.map_row_publication_error(error))?;
                context.add_descriptor_reads(descriptor_reads)?;
                let Some((ordinal, descriptor)) = descriptor else {
                    if !emit_remaining_overlay(
                        &mut context,
                        &mut overlay,
                        overlay_overflow,
                        hydration_fields,
                        resolve,
                        &mut visit,
                    )? {
                        context.report.stopped_early = true;
                    }
                    return Ok(context.finish());
                };
                (ordinal, Some(descriptor))
            }
        };
        if first_descriptor
            .as_ref()
            .is_some_and(|descriptor| range.page_is_before_lower(descriptor))
        {
            ordinal = ordinal.checked_add(1).ok_or_else(|| {
                RelationalRowPageDemandReadError::Corrupt(
                    "relational row range page ordinal overflow".to_string(),
                )
            })?;
            first_descriptor = None;
        }

        let mut apply_lower_bound = !matches!(lower, Bound::Unbounded);
        while ordinal < table_root.page_count {
            context.checkpoint()?;
            let descriptor = match first_descriptor.take() {
                Some(descriptor) => descriptor,
                None => {
                    let descriptor = self
                        .root
                        .read_table_page_descriptor_cached(table, ordinal, &mut descriptor_session)
                        .map_err(|error| context.map_row_publication_error(error))?;
                    context.add_descriptor_reads(1)?;
                    descriptor
                }
            };
            if range.page_is_past_upper(&descriptor) {
                break;
            }
            let page = context.read_page(&descriptor)?;
            let view = page.view();
            context.validate_column_count(table_root, &view)?;
            let row_start = if apply_lower_bound {
                apply_lower_bound = false;
                match lower {
                    Bound::Included(primary_key) => view
                        .lower_bound_row(primary_key, true)
                        .map_err(|error| context.map_page_error(error))?,
                    Bound::Excluded(primary_key) => view
                        .lower_bound_row(primary_key, false)
                        .map_err(|error| context.map_page_error(error))?,
                    Bound::Unbounded => 0,
                }
            } else {
                0
            };
            let mut cursor = ProjectedRowPageCursor::new(view, row_start, requested_fields)
                .map_err(|error| context.map_page_error(error))?;
            while let Some(encoded_key) = cursor
                .peek_encoded_primary_key()
                .map_err(|error| context.map_page_error(error))?
            {
                context.checkpoint()?;
                if range.key_is_past_upper(encoded_key) {
                    if !emit_remaining_overlay(
                        &mut context,
                        &mut overlay,
                        overlay_overflow,
                        hydration_fields,
                        resolve,
                        &mut visit,
                    )? {
                        context.report.stopped_early = true;
                    }
                    return Ok(context.finish());
                }
                if has_overlay {
                    let primary_key = cursor
                        .peek_primary_key()
                        .map_err(|error| context.map_page_error(error))?
                        .ok_or_else(|| {
                            RelationalRowPageDemandReadError::Corrupt(
                                "row cursor lost a peeked key".to_string(),
                            )
                        })?;
                    if !emit_overlay_before(
                        &mut context,
                        &mut overlay,
                        primary_key,
                        overlay_overflow,
                        hydration_fields,
                        resolve,
                        &mut visit,
                    )? {
                        context.report.stopped_early = true;
                        return Ok(context.finish());
                    }
                    if overlay
                        .peek_key()?
                        .is_some_and(|overlay_key| overlay_key == primary_key)
                    {
                        let (overlay_key, overlay_value) =
                            overlay.next_row()?.ok_or_else(|| {
                                RelationalRowPageDemandReadError::Corrupt(
                                    "overlay cursor lost a matching row".to_string(),
                                )
                            })?;
                        cursor.skip_row();
                        if !emit_overlay_row(
                            &mut context,
                            overlay_key,
                            overlay_value,
                            overlay_overflow,
                            hydration_fields,
                            resolve,
                            &mut visit,
                        )? {
                            context.report.stopped_early = true;
                            return Ok(context.finish());
                        }
                        continue;
                    }
                }
                let row = context.decode_row(|| {
                    cursor.next_row()?.ok_or_else(|| {
                        RelationalRowPageError::Corrupt(
                            "row cursor lost an admitted row".to_string(),
                        )
                    })
                })?;
                if !emit_base_row(&mut context, row, hydration_fields, &mut visit)? {
                    context.report.stopped_early = true;
                    return Ok(context.finish());
                }
            }
            ordinal = ordinal.checked_add(1).ok_or_else(|| {
                RelationalRowPageDemandReadError::Corrupt(
                    "relational row range page ordinal overflow".to_string(),
                )
            })?;
        }
        if !emit_remaining_overlay(
            &mut context,
            &mut overlay,
            overlay_overflow,
            hydration_fields,
            resolve,
            &mut visit,
        )? {
            context.report.stopped_early = true;
        }
        Ok(context.finish())
    }

    fn poison(&self) {
        self.poisoned.store(true, Ordering::Release);
    }
}

fn checkpoint_key_work_error(
    error: crate::background::CheckpointWorkError,
) -> RelationalRowPageDemandReadError {
    match error.stop_reason() {
        Some(reason) => RelationalRowPageDemandReadError::Stopped(reason),
        None => RelationalRowPageDemandReadError::Admission(error.to_string()),
    }
}

struct DemandReadContext<'a> {
    overflow_scratch: crate::relational::overflow::OverflowReadScratch,
    reader: &'a RelationalRowPageDemandReader,
    limits: RelationalRowPageDemandReadLimits,
    hydration: &'a mut RelationalHydrationBudget,
    hydration_start_compressed: usize,
    hydration_start_decompressed: usize,
    task: &'a RuntimeTaskContext,
    report: RelationalRowPageDemandReadReport,
    pending_rows_decoded: usize,
    pending_rows_emitted: usize,
    pending_owned_rows_emitted: usize,
    pending_borrowed_rows_emitted: usize,
    allocations: Option<&'a crate::background::CheckpointDecodeContext>,
    /// Whether page reads under `allocations` may use the serving cache.
    cache_use: ReadCacheUse,
}

impl<'a> DemandReadContext<'a> {
    fn new(
        reader: &'a RelationalRowPageDemandReader,
        limits: RelationalRowPageDemandReadLimits,
        hydration: &'a mut RelationalHydrationBudget,
        task: &'a RuntimeTaskContext,
    ) -> Result<Self, RelationalRowPageDemandReadError> {
        if reader.is_poisoned() {
            return Err(RelationalRowPageDemandReadError::Corrupt(
                "relational row demand reader is poisoned".to_string(),
            ));
        }
        task.checkpoint()
            .map_err(RelationalRowPageDemandReadError::Stopped)?;
        Ok(Self {
            reader,
            limits,
            overflow_scratch: Default::default(),
            hydration_start_compressed: hydration.compressed_bytes,
            hydration_start_decompressed: hydration.decompressed_bytes,
            hydration,
            task,
            allocations: None,
            cache_use: ReadCacheUse::Private,
            pending_rows_decoded: 0,
            pending_rows_emitted: 0,
            pending_owned_rows_emitted: 0,
            pending_borrowed_rows_emitted: 0,
            report: RelationalRowPageDemandReadReport {
                generation: reader.generation(),
                source_commit_epoch: reader.source_commit_epoch(),
                ..RelationalRowPageDemandReadReport::default()
            },
        })
    }

    fn table_root(
        &self,
        table: &str,
    ) -> Result<&'a super::RelationalRowPageTableRoot, RelationalRowPageDemandReadError> {
        self.reader
            .root
            .table_root(table)
            .map_err(|error| self.map_row_publication_error(error))
    }

    fn checkpoint(&self) -> Result<(), RelationalRowPageDemandReadError> {
        if self.reader.is_poisoned() {
            return Err(RelationalRowPageDemandReadError::Corrupt(
                "relational row demand reader is poisoned".to_string(),
            ));
        }
        self.task
            .checkpoint()
            .map_err(RelationalRowPageDemandReadError::Stopped)
    }

    fn validate_requested_fields(
        &self,
        requested_fields: &[usize],
        column_count: usize,
    ) -> Result<(), RelationalRowPageDemandReadError> {
        validate_requested_fields(
            requested_fields,
            column_count,
            self.reader.root.publication_config().page_limits,
        )
        .map_err(|error| self.map_page_error(error))
    }

    fn validate_column_count(
        &self,
        table: &super::RelationalRowPageTableRoot,
        page: &RelationalRowPageView<'_>,
    ) -> Result<(), RelationalRowPageDemandReadError> {
        validate_table_column_count(table, page)
    }

    fn admit_descriptor_search(
        &self,
        page_count: u64,
    ) -> Result<(), RelationalRowPageDemandReadError> {
        let height = descriptor_search_read_bound(page_count);
        if height > self.limits.max_tree_height.get() {
            return Err(RelationalRowPageDemandReadError::Admission(format!(
                "row-root descriptor search height {height} exceeds limit {}",
                self.limits.max_tree_height
            )));
        }
        Ok(())
    }

    fn add_descriptor_reads(
        &mut self,
        reads: usize,
    ) -> Result<(), RelationalRowPageDemandReadError> {
        self.report.descriptor_reads =
            self.report
                .descriptor_reads
                .checked_add(reads)
                .ok_or_else(|| {
                    RelationalRowPageDemandReadError::Admission(
                        "row-root descriptor read counter overflow".to_string(),
                    )
                })?;
        self.reader
            .cumulative
            .record(RelationalRowPageDemandReadReport {
                descriptor_reads: reads,
                ..Default::default()
            })?;
        Ok(())
    }

    fn read_page(
        &mut self,
        descriptor: &RelationalRowPageRootDescriptor,
    ) -> Result<VerifiedRowPage, RelationalRowPageDemandReadError> {
        self.checkpoint()?;
        if self.report.pages_read >= self.limits.max_pages.get() {
            return Err(RelationalRowPageDemandReadError::Admission(format!(
                "relational row demand read exceeds page limit {}",
                self.limits.max_pages
            )));
        }
        // v2 pages have exact lengths; charge what the read materializes.
        let page_bytes = descriptor.page_integrity.encoded_len as usize;
        let next_bytes = self
            .report
            .bytes_read
            .checked_add(page_bytes)
            .ok_or_else(|| {
                RelationalRowPageDemandReadError::Admission(
                    "relational row demand-read byte counter overflow".to_string(),
                )
            })?;
        if next_bytes > self.limits.max_bytes.get() {
            return Err(RelationalRowPageDemandReadError::Admission(format!(
                "relational row demand read needs {next_bytes} bytes, exceeding byte limit {}",
                self.limits.max_bytes
            )));
        }
        self.flush_pending_rows()?;
        self.reader.cumulative.admit_page(page_bytes)?;
        let read = match self.allocations {
            Some(context) if self.cache_use == ReadCacheUse::Serving => {
                self.reader.root.read_page_slot_admitted_serving(
                    descriptor,
                    &self.reader.cache,
                    self.reader.store_id,
                    &context.work,
                )
            }
            Some(context) => self.reader.root.read_page_slot_accounted_with_work_context(
                descriptor,
                &self.reader.cache,
                self.reader.store_id,
                Some(&context.work),
            ),
            None => self.reader.root.read_page_slot_accounted(
                descriptor,
                &self.reader.cache,
                self.reader.store_id,
            ),
        }
        .map_err(|error| self.map_row_publication_error(error))?;
        self.report.pages_read += 1;
        self.report.bytes_read = next_bytes;
        self.report.cache_hits += usize::from(read.cache_hit);
        self.report.cache_misses += usize::from(read.cache_miss);
        self.report.cache_admission_rejections += usize::from(read.cache_admission_rejected);
        self.report.peak_pins = self.report.peak_pins.max(1);
        if !read.cache_hit {
            self.report.file_pages_read += 1;
            self.report.file_bytes_read = self
                .report
                .file_bytes_read
                .checked_add(page_bytes)
                .ok_or_else(|| {
                    RelationalRowPageDemandReadError::Admission(
                        "relational row file-byte counter overflow".to_string(),
                    )
                })?;
        }
        self.reader
            .cumulative
            .record(RelationalRowPageDemandReadReport {
                file_pages_read: usize::from(!read.cache_hit),
                file_bytes_read: if read.cache_hit { 0 } else { page_bytes },
                cache_hits: usize::from(read.cache_hit),
                cache_misses: usize::from(read.cache_miss),
                cache_admission_rejections: usize::from(read.cache_admission_rejected),
                ..Default::default()
            })?;
        Ok(read.page)
    }

    fn admit_row(&self) -> Result<(), RelationalRowPageDemandReadError> {
        if self.report.rows_decoded >= self.limits.max_rows.get() {
            return Err(RelationalRowPageDemandReadError::Admission(format!(
                "relational row demand read exceeds row limit {}",
                self.limits.max_rows
            )));
        }
        self.reader.cumulative.admit_row()
    }

    fn decode_row<T>(
        &mut self,
        decode: impl FnOnce() -> Result<T, RelationalRowPageError>,
    ) -> Result<T, RelationalRowPageDemandReadError> {
        self.admit_row()?;
        let row = decode().map_err(|error| self.map_page_error(error))?;
        self.record_decoded_row()?;
        Ok(row)
    }

    // A successful decode (or selected owned overlay row) remains observable
    // even when hydration or resolution subsequently fails before emission:
    // buffered counts are flushed on page boundaries, `finish`, and `Drop`.
    fn record_decoded_row(&mut self) -> Result<(), RelationalRowPageDemandReadError> {
        self.report.rows_decoded += 1;
        self.pending_rows_decoded += 1;
        Ok(())
    }

    fn record_emitted_row(&mut self, owned: bool) -> Result<(), RelationalRowPageDemandReadError> {
        self.report.rows_emitted += 1;
        self.report.owned_rows_emitted += usize::from(owned);
        self.report.borrowed_rows_emitted += usize::from(!owned);
        self.pending_rows_emitted += 1;
        self.pending_owned_rows_emitted += usize::from(owned);
        self.pending_borrowed_rows_emitted += usize::from(!owned);
        Ok(())
    }

    fn flush_pending_rows(&mut self) -> Result<(), RelationalRowPageDemandReadError> {
        if self.pending_rows_decoded == 0 && self.pending_rows_emitted == 0 {
            return Ok(());
        }
        let delta = RelationalRowPageDemandReadReport {
            rows_decoded: std::mem::take(&mut self.pending_rows_decoded),
            rows_emitted: std::mem::take(&mut self.pending_rows_emitted),
            owned_rows_emitted: std::mem::take(&mut self.pending_owned_rows_emitted),
            borrowed_rows_emitted: std::mem::take(&mut self.pending_borrowed_rows_emitted),
            ..Default::default()
        };
        self.reader.cumulative.record(delta)
    }

    fn resolve_projected_row(
        &mut self,
        row: &mut RelationalProjectedRow,
        hydration_fields: &[usize],
    ) -> Result<(), RelationalRowPageDemandReadError> {
        let overflow = Arc::clone(&self.reader.overflow);
        self.resolve_projected_row_from(row, &overflow, hydration_fields)
    }

    fn resolve_projected_row_from(
        &mut self,
        row: &mut RelationalProjectedRow,
        overflow: &RelationalOverflowRootReader,
        hydration_fields: &[usize],
    ) -> Result<(), RelationalRowPageDemandReadError> {
        let hydration_count = row
            .fields
            .iter()
            .filter(|field| {
                hydration_fields.contains(&field.ordinal)
                    && matches!(field.value, RelationalValue::Overflow(_))
            })
            .count();
        let next_hydrated_values = self
            .report
            .hydrated_values
            .checked_add(hydration_count)
            .ok_or_else(|| {
                RelationalRowPageDemandReadError::Admission(
                    "relational row hydration counter overflow".to_string(),
                )
            })?;
        let mut staged_budget = *self.hydration;
        if hydration_count != 0 {
            if staged_budget.hydrated_rows >= staged_budget.max_rows {
                return Err(RelationalRowPageDemandReadError::Admission(format!(
                    "relational hydration exceeds max_rows {}",
                    staged_budget.max_rows
                )));
            }
            staged_budget.hydrated_rows += 1;
        }
        for field in &mut row.fields {
            let RelationalValue::Overflow(reference) = &field.value else {
                continue;
            };
            self.checkpoint()?;
            if !hydration_fields.contains(&field.ordinal) {
                overflow
                    .find_descriptor(reference)
                    .map_err(|error| self.map_overflow_error(error))?
                    .ok_or_else(|| {
                        self.map_overflow_error(RelationalOverflowPublicationError::MissingExtent(
                            reference.digest,
                        ))
                    })?;
                continue;
            }
            let hydrated = match match self.allocations {
                Some(context) => {
                    overflow.hydrate_with_allocations(reference, &mut staged_budget, context)
                }
                None => overflow.hydrate_for_read(
                    reference,
                    &mut staged_budget,
                    self.task,
                    &mut self.overflow_scratch,
                ),
            } {
                Ok(value) => value,
                Err(error) => {
                    self.checkpoint()?;
                    return Err(self.map_overflow_error(error));
                }
            };
            self.checkpoint()?;
            field.value = hydrated;
        }
        *self.hydration = staged_budget;
        self.report.hydrated_values = next_hydrated_values;
        Ok(())
    }

    fn finish(mut self) -> RelationalRowPageDemandReadReport {
        let _ = self.flush_pending_rows();
        self.report.compressed_hydration_bytes = self
            .hydration
            .compressed_bytes
            .saturating_sub(self.hydration_start_compressed);
        self.report.decompressed_hydration_bytes = self
            .hydration
            .decompressed_bytes
            .saturating_sub(self.hydration_start_decompressed);
        self.report
    }

    fn map_page_error(&self, error: RelationalRowPageError) -> RelationalRowPageDemandReadError {
        let mapped = match error {
            RelationalRowPageError::Admission(message) => {
                RelationalRowPageDemandReadError::Admission(message)
            }
            RelationalRowPageError::Stopped(reason) => {
                RelationalRowPageDemandReadError::Stopped(reason)
            }
            RelationalRowPageError::UnsupportedFormat(error) => {
                RelationalRowPageDemandReadError::UnsupportedFormat(error)
            }
            RelationalRowPageError::Corrupt(message) => {
                RelationalRowPageDemandReadError::Corrupt(message)
            }
        };
        self.poison_if_needed(&mapped);
        mapped
    }

    fn map_row_publication_error(
        &self,
        error: RelationalRowPagePublicationError,
    ) -> RelationalRowPageDemandReadError {
        let mapped = map_row_publication_error(error);
        self.poison_if_needed(&mapped);
        mapped
    }

    fn map_overflow_error(
        &self,
        error: RelationalOverflowPublicationError,
    ) -> RelationalRowPageDemandReadError {
        let mapped = match error {
            RelationalOverflowPublicationError::UnsupportedFormat(error) => {
                RelationalRowPageDemandReadError::UnsupportedFormat(error)
            }
            RelationalOverflowPublicationError::FileDescriptors(error) => {
                RelationalRowPageDemandReadError::FileDescriptors(error)
            }
            RelationalOverflowPublicationError::Admission(message) => {
                RelationalRowPageDemandReadError::Admission(message)
            }
            // Demand reads never publish. Preserve the diagnostic if a future
            // storage implementation nevertheless routes this variant here.
            RelationalOverflowPublicationError::PublishOutcomeUnknown(error) => {
                RelationalRowPageDemandReadError::Durability(error.to_string())
            }
            RelationalOverflowPublicationError::Corrupt(message) => {
                RelationalRowPageDemandReadError::Corrupt(message)
            }
            RelationalOverflowPublicationError::Durability(message) => {
                RelationalRowPageDemandReadError::Durability(message)
            }
            RelationalOverflowPublicationError::MissingExtent(digest) => {
                RelationalRowPageDemandReadError::Corrupt(format!(
                    "overflow root has no extent {digest}"
                ))
            }
            RelationalOverflowPublicationError::Stopped(reason) => {
                RelationalRowPageDemandReadError::Stopped(reason)
            }
            stale @ RelationalOverflowPublicationError::StaleGeneration { .. } => {
                RelationalRowPageDemandReadError::Corrupt(stale.to_string())
            }
        };
        self.poison_if_needed(&mapped);
        mapped
    }

    fn poison_if_needed(&self, error: &RelationalRowPageDemandReadError) {
        if matches!(
            error,
            RelationalRowPageDemandReadError::Corrupt(_)
                | RelationalRowPageDemandReadError::Durability(_)
        ) {
            self.reader.poison();
        }
    }
}

impl Drop for DemandReadContext<'_> {
    fn drop(&mut self) {
        let _ = self.flush_pending_rows();
    }
}

fn validate_table_column_count(
    table: &super::RelationalRowPageTableRoot,
    page: &RelationalRowPageView<'_>,
) -> Result<(), RelationalRowPageDemandReadError> {
    if page.column_count() != table.column_count.get() as usize {
        return Err(RelationalRowPageDemandReadError::Corrupt(format!(
            "table {} binds {} columns but page {} contains {}",
            table.table,
            table.column_count,
            page.page_id().get(),
            page.column_count()
        )));
    }
    Ok(())
}

fn emit_base_row(
    context: &mut DemandReadContext<'_>,
    row: RelationalProjectedRowRef<'_>,
    hydration_fields: Option<&[usize]>,
    visit: &mut impl RangeVisitor,
) -> Result<bool, RelationalRowPageDemandReadError> {
    let needs_hydration = hydration_fields.is_some_and(|hydration_fields| {
        row.fields().iter().any(|field| {
            hydration_fields.binary_search(&field.ordinal).is_ok()
                && matches!(field.value, RelationalValueRef::Overflow(_))
        })
    });
    let keep_going = if needs_hydration {
        let mut owned = row.to_owned_row();
        context.resolve_projected_row(
            &mut owned,
            hydration_fields.expect("hydration fields were checked"),
        )?;
        context.record_emitted_row(true)?;
        visit.owned(owned, context.hydration)
    } else {
        context.record_emitted_row(visit.owns_base_rows())?;
        visit.borrowed(row, context.hydration)
    };
    Ok(keep_going)
}

fn emit_overlay_before<Cursor: RelationalRowPageOverlayCursor>(
    context: &mut DemandReadContext<'_>,
    overlay: &mut Cursor,
    base_key: &RelationalKey,
    overflow_root: Option<&RelationalOverflowRootReader>,
    hydration_fields: Option<&[usize]>,
    resolve: &mut ProjectedRowResolver<'_>,
    visit: &mut impl RangeVisitor,
) -> Result<bool, RelationalRowPageDemandReadError> {
    while overlay
        .peek_key()?
        .is_some_and(|overlay_key| overlay_key < base_key)
    {
        let (key, value) = overlay.next_row()?.ok_or_else(|| {
            RelationalRowPageDemandReadError::Corrupt(
                "overlay cursor lost a peeked row".to_string(),
            )
        })?;
        if !emit_overlay_row(
            context,
            key,
            value,
            overflow_root,
            hydration_fields,
            resolve,
            visit,
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn emit_remaining_overlay<Cursor: RelationalRowPageOverlayCursor>(
    context: &mut DemandReadContext<'_>,
    overlay: &mut Cursor,
    overflow_root: Option<&RelationalOverflowRootReader>,
    hydration_fields: Option<&[usize]>,
    resolve: &mut ProjectedRowResolver<'_>,
    visit: &mut impl RangeVisitor,
) -> Result<bool, RelationalRowPageDemandReadError> {
    while let Some((key, value)) = overlay.next_row()? {
        if !emit_overlay_row(
            context,
            key,
            value,
            overflow_root,
            hydration_fields,
            resolve,
            visit,
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn build_and_resolve_overlay_row(
    context: &mut DemandReadContext<'_>,
    primary_key: Cow<'_, RelationalKey>,
    value: RelationalRowPageProjectedOverlayValue,
    overflow_root: Option<&RelationalOverflowRootReader>,
    hydration_fields: Option<&[usize]>,
    resolve: &mut ProjectedRowResolver<'_>,
) -> Result<Option<RelationalProjectedRow>, RelationalRowPageDemandReadError> {
    let RelationalRowPageProjectedOverlayValue::Present {
        fields,
        binds_overlay_overflow,
    } = value
    else {
        return Ok(None);
    };
    context.checkpoint()?;
    context.admit_row()?;
    let mut row = RelationalProjectedRow {
        primary_key: primary_key.into_owned(),
        fields: fields.into_vec(),
    };
    context.record_decoded_row()?;
    if let Some(hydration_fields) = hydration_fields {
        let has_overflow = row
            .fields
            .iter()
            .any(|field| matches!(field.value, RelationalValue::Overflow(_)));
        if binds_overlay_overflow && has_overflow {
            let overflow_root = overflow_root.ok_or_else(|| {
                RelationalRowPageDemandReadError::Corrupt(
                    "recovery overlay row has no bound overflow root".to_string(),
                )
            })?;
            context.resolve_projected_row_from(&mut row, overflow_root, hydration_fields)?;
        } else if !binds_overlay_overflow {
            resolve(&mut row, context.hydration, context.task)?;
        }
    }
    Ok(Some(row))
}

fn emit_overlay_row(
    context: &mut DemandReadContext<'_>,
    primary_key: RelationalKey,
    value: RelationalRowPageProjectedOverlayValue,
    overflow_root: Option<&RelationalOverflowRootReader>,
    hydration_fields: Option<&[usize]>,
    resolve: &mut ProjectedRowResolver<'_>,
    visit: &mut impl RangeVisitor,
) -> Result<bool, RelationalRowPageDemandReadError> {
    let Some(row) = build_and_resolve_overlay_row(
        context,
        Cow::Owned(primary_key),
        value,
        overflow_root,
        hydration_fields,
        resolve,
    )?
    else {
        return Ok(true);
    };
    context.record_emitted_row(true)?;
    Ok(visit.owned(row, context.hydration))
}

struct EncodedRange {
    lower: Option<(Vec<u8>, bool)>,
    upper: Option<(Vec<u8>, bool)>,
    empty: bool,
}

impl EncodedRange {
    fn new(
        lower: Bound<&RelationalKey>,
        upper: Bound<&RelationalKey>,
    ) -> Result<Self, RelationalRowPageDemandReadError> {
        let lower = encode_bound(lower)?;
        let upper = encode_bound(upper)?;
        let empty = match (&lower, &upper) {
            (Some((lower, lower_inclusive)), Some((upper, upper_inclusive))) => {
                lower > upper || (lower == upper && !(*lower_inclusive && *upper_inclusive))
            }
            _ => false,
        };
        Ok(Self {
            lower,
            upper,
            empty,
        })
    }

    fn page_is_before_lower(&self, descriptor: &RelationalRowPageRootDescriptor) -> bool {
        self.lower.as_ref().is_some_and(|(lower, inclusive)| {
            descriptor.upper_bound.as_slice() < lower.as_slice()
                || (!inclusive && descriptor.upper_bound.as_slice() == lower.as_slice())
        })
    }

    fn page_is_past_upper(&self, descriptor: &RelationalRowPageRootDescriptor) -> bool {
        self.upper.as_ref().is_some_and(|(upper, inclusive)| {
            descriptor.lower_bound.as_slice() > upper.as_slice()
                || (!inclusive && descriptor.lower_bound.as_slice() == upper.as_slice())
        })
    }

    fn key_is_past_upper(&self, encoded_key: &[u8]) -> bool {
        self.upper.as_ref().is_some_and(|(upper, inclusive)| {
            encoded_key > upper.as_slice() || (!inclusive && encoded_key == upper.as_slice())
        })
    }
}

fn encode_bound(
    bound: Bound<&RelationalKey>,
) -> Result<Option<(Vec<u8>, bool)>, RelationalRowPageDemandReadError> {
    match bound {
        Bound::Included(key) => encode_ordered_relational_key(key)
            .map(|encoded| Some((encoded, true)))
            .map_err(|error| RelationalRowPageDemandReadError::Admission(error.to_string())),
        Bound::Excluded(key) => encode_ordered_relational_key(key)
            .map(|encoded| Some((encoded, false)))
            .map_err(|error| RelationalRowPageDemandReadError::Admission(error.to_string())),
        Bound::Unbounded => Ok(None),
    }
}

fn descriptor_search_read_bound(page_count: u64) -> u32 {
    if page_count == 0 {
        0
    } else {
        (u64::BITS - page_count.leading_zeros()).saturating_add(1)
    }
}

fn map_row_publication_error(
    error: RelationalRowPagePublicationError,
) -> RelationalRowPageDemandReadError {
    match error {
        RelationalRowPagePublicationError::UnsupportedFormat(error) => {
            RelationalRowPageDemandReadError::UnsupportedFormat(error)
        }
        RelationalRowPagePublicationError::FileDescriptors(error) => {
            RelationalRowPageDemandReadError::FileDescriptors(error)
        }
        RelationalRowPagePublicationError::Admission(message) => {
            RelationalRowPageDemandReadError::Admission(message)
        }
        RelationalRowPagePublicationError::Stopped(reason) => {
            RelationalRowPageDemandReadError::Stopped(reason)
        }
        // Demand reads never publish; keep the unexpected diagnostic strict.
        RelationalRowPagePublicationError::PublishOutcomeUnknown(error) => {
            RelationalRowPageDemandReadError::Durability(error.to_string())
        }
        RelationalRowPagePublicationError::Corrupt(message) => {
            RelationalRowPageDemandReadError::Corrupt(message)
        }
        RelationalRowPagePublicationError::Durability(message) => {
            RelationalRowPageDemandReadError::Durability(message)
        }
        RelationalRowPagePublicationError::MissingTable(table) => {
            RelationalRowPageDemandReadError::MissingTable(table)
        }
        stale @ RelationalRowPagePublicationError::StaleGeneration { .. } => {
            RelationalRowPageDemandReadError::Corrupt(stale.to_string())
        }
    }
}

#[cfg(test)]
#[path = "demand/tests.rs"]
mod tests;
