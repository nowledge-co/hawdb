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

//! Resident relational row maps.
//!
//! [`RelationalRowPages`] keeps its logical row count and the exact sum of
//! [`relational_row_entry_bytes`] over its rows next to the pages. The fields
//! are private to this module so every row mutation goes through a method
//! that maintains both totals; per-commit checkpoint sizing then reads the
//! totals instead of walking every resident row (nowledge-co/hawdb#1519).

use super::{
    relational_row_entry_bytes, RelationalError, RelationalKey, RelationalPrimaryKeyRange,
    RelationalRow, RelationalRowDirectory, RelationalRowPage, RelationalValue,
    RELATIONAL_ROW_PAGE_MAX_ENTRIES, RELATIONAL_ROW_PAGE_TARGET_BYTES,
};
use super::{RelationalKeyCheckpointExt, RelationalOverflowRef};
use std::collections::BTreeMap;
use std::sync::Arc;

const LIVE_ROW_SUBPAGE_MAX_ENTRIES: usize = 16;

type LiveRowSubPage = crate::cow::CowSegment<Vec<(Arc<RelationalKey>, RelationalRow)>>;

#[derive(Debug, Clone)]
struct LiveRowEntry {
    page: LiveRowSubPage,
    bytes: usize,
}

// Share groups of page handles across snapshots, as for live secondary indexes.
// Buckets and their subpages are ordered and nonempty.
const LIVE_ROW_BUCKET_PAGES: usize = 32;
type LiveRowBucket = crate::cow::CowSegment<Vec<LiveRowEntry>>;
type LiveRowDirectory = crate::cow::CowSegment<LiveRowBuckets>;

#[derive(Debug, Clone)]
struct LiveRowBuckets {
    buckets: Vec<LiveRowBucket>,
}

#[derive(Clone, Copy)]
struct PageSlot {
    bucket: usize,
    page: usize,
}

impl std::ops::Index<PageSlot> for LiveRowBuckets {
    type Output = LiveRowEntry;
    fn index(&self, index: PageSlot) -> &Self::Output {
        &self.buckets[index.bucket][index.page]
    }
}

impl std::ops::IndexMut<PageSlot> for LiveRowBuckets {
    fn index_mut(&mut self, index: PageSlot) -> &mut Self::Output {
        &mut self.buckets[index.bucket][index.page]
    }
}

impl LiveRowBuckets {
    fn iter(&self) -> impl DoubleEndedIterator<Item = &LiveRowEntry> {
        self.buckets.iter().flat_map(|bucket| bucket.iter())
    }

    fn last(&self) -> Option<&LiveRowEntry> {
        self.buckets.last()?.last()
    }

    fn locate(&self, before: impl Fn(&LiveRowEntry) -> bool) -> PageSlot {
        // The final bucket and page are fallbacks even for keys beyond
        // the tail. Only compare actual separators, especially for small
        // tables where a single bucket or page needs no comparisons.
        let bucket = self.buckets[..self.buckets.len() - 1]
            .partition_point(|b| before(b.last().expect("nonempty bucket")));
        let pages = &self.buckets[bucket];
        let page = pages[..pages.len() - 1].partition_point(before);
        PageSlot { bucket, page }
    }

    fn range(
        &self,
        start: PageSlot,
        end: PageSlot,
    ) -> impl DoubleEndedIterator<Item = &LiveRowEntry> {
        self.buckets[start.bucket..=end.bucket]
            .iter()
            .enumerate()
            .flat_map(move |(offset, bucket)| {
                let lo = if offset == 0 { start.page } else { 0 };
                let hi = if start.bucket + offset == end.bucket {
                    end.page
                } else {
                    bucket.len()
                };
                bucket[lo..hi].iter()
            })
    }

    fn push(&mut self, entry: LiveRowEntry) {
        if let Some(last) = self.buckets.last_mut()
            && last.len() < LIVE_ROW_BUCKET_PAGES
        {
            last.push(entry);
        } else {
            self.buckets.push(vec![entry].into());
        }
    }

    fn insert_after(&mut self, index: PageSlot, entry: LiveRowEntry) {
        let bucket = &mut self.buckets[index.bucket];
        bucket.insert(index.page + 1, entry);
        if bucket.len() > LIVE_ROW_BUCKET_PAGES {
            let right = bucket.split_off(LIVE_ROW_BUCKET_PAGES / 2);
            self.buckets.insert(index.bucket + 1, right.into());
        }
    }

    fn remove(&mut self, index: PageSlot) {
        let bucket = &mut self.buckets[index.bucket];
        bucket.remove(index.page);
        if bucket.is_empty() {
            self.buckets.remove(index.bucket);
        }
    }
}

// Keep full references as keys so incompatible metadata for a shared
// digest still reaches the checkpoint corruption check.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct ReferenceKey(RelationalOverflowRef);

impl crate::cow::CowPageWeight for ReferenceKey {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// No heap allocation for inline-only tables. Snapshot clones share the
/// directory and pages; a mutation copies only the affected reference pages.
/// A metered recovery path must not allocate an uncharged secondary map.
#[derive(Debug, Clone, Default)]
enum OverflowSummary {
    #[default]
    Empty,
    Counts(Arc<crate::cow::CowSegmentedMap<ReferenceKey, u64>>),
    Unavailable,
}

impl OverflowSummary {
    fn add(&mut self, reference: RelationalOverflowRef, occurrences: u64) {
        if occurrences == 0 {
            return;
        }
        if matches!(self, Self::Empty) {
            *self = Self::Counts(Arc::default());
        }
        if let Self::Counts(counts) = self {
            let key = ReferenceKey(reference);
            let count = counts.get(&key).copied().unwrap_or_default();
            Arc::make_mut(counts).insert(key, count + occurrences);
        }
    }

    fn insert_row(&mut self, row: &RelationalRow) {
        for value in row.values() {
            if let RelationalValue::Overflow(reference) = value {
                self.add(*reference, 1);
            }
        }
    }

    fn remove_value(&mut self, value: &RelationalValue) {
        if let RelationalValue::Overflow(reference) = value
            && let Self::Counts(counts) = self
        {
            let key = ReferenceKey(*reference);
            match *counts
                .get(&key)
                .expect("resident overflow reference is counted")
            {
                1 => {
                    Arc::make_mut(counts).remove(&key);
                    if counts.is_empty() {
                        *self = Self::Empty;
                    }
                }
                count => {
                    Arc::make_mut(counts).insert(key, count - 1);
                }
            }
        }
    }

    fn remove_row(&mut self, row: &RelationalRow) {
        if matches!(self, Self::Counts(_)) {
            for value in row.values() {
                self.remove_value(value);
            }
        }
    }

    fn after_metered_insert(&self, row: &RelationalRow) -> Self {
        if !matches!(self, Self::Empty)
            || row
                .values()
                .iter()
                .any(|v| matches!(v, RelationalValue::Overflow(_)))
        {
            Self::Unavailable
        } else {
            Self::Empty
        }
    }
}

/// An ordered row map backed by immutable COW pages.
///
/// A relational snapshot shares every page. A mutation clones only the page
/// containing the affected primary key instead of cloning the entire table.
///
/// `len` and `entry_bytes` are maintained by every mutating method through
/// [`Self::account_entry`], so reading either is O(1). `entry_bytes` is the
/// exact (unsaturated) sum of [`relational_row_entry_bytes`] over the stored
/// key/row pairs; `u128` cannot overflow for any addressable row count.
#[derive(Debug, Clone, Default)]
pub(super) struct RelationalRowPages {
    pages: RelationalRowDirectory,
    /// Compact sorted CoW sub-pages used on ordinary (non-checkpoint-accounted)
    /// mutations so updating one row clones a small contiguous `Vec` instead of
    /// 20–25 `BTreeMap` nodes (#2163 Slice 9).
    /// Invariant: when `live_pages.is_some()`, `pages` is empty and
    /// `page_bytes` is `None` (per-sub-page byte totals live inline inside
    /// `LiveRowEntry` to avoid a separate `Arc<Vec<usize>>` clone per write).
    live_pages: Option<LiveRowDirectory>,
    len: usize,
    entry_bytes: u128,
    overflow: OverflowSummary,
    /// Per-page byte totals maintained lazily on the checkpoint `BTreeMap`
    /// `pages` commit paths (`insert`, `remove`, `from_map`,
    /// `append_value_to_all`, `remove_column_from_all`) so page split checks
    /// run in O(1) instead of rescanning up to 256 rows on every mutation
    /// (#2163). Always `None` when `live_pages.is_some()` or inside
    /// checkpoint-accounted methods so exact `CheckpointDecodeContext`
    /// reservations are unchanged.
    page_bytes: Option<Arc<Vec<usize>>>,
    /// Inline byte total of the last page for O(1) sorted appends inside
    /// `push_sorted_with_allocations` (zero heap allocation).
    last_page_bytes: Option<usize>,
}

/// Packs ordered rows directly into resident pages. Only the current page
/// needs to be mutable, even when a table spans many on-disk pages.
#[derive(Default)]
pub(super) struct SortedRowPageBuilder {
    pages: Vec<RelationalRowPage>,
    per_page_bytes: Vec<usize>,
    current: Vec<(Arc<RelationalKey>, RelationalRow)>,
    current_bytes: usize,
    len: usize,
    entry_bytes: u128,
    overflow: OverflowSummary,
}

impl SortedRowPageBuilder {
    pub(super) fn push(
        &mut self,
        key: RelationalKey,
        row: RelationalRow,
    ) -> Result<(), RelationalError> {
        // Check before splitting so duplicates across page boundaries fail too.
        if self
            .current
            .last()
            .is_some_and(|(last, _)| last.as_ref() >= &key)
        {
            return Err(RelationalError::Corruption(
                "resident rows have duplicate or unordered primary keys".into(),
            ));
        }
        let bytes = relational_row_entry_bytes(&key, &row);
        if !self.current.is_empty()
            && (self.current.len() >= RELATIONAL_ROW_PAGE_MAX_ENTRIES
                || self.current_bytes.saturating_add(bytes) > RELATIONAL_ROW_PAGE_TARGET_BYTES)
        {
            self.flush();
        }
        self.current_bytes = self.current_bytes.saturating_add(bytes);
        self.entry_bytes += bytes as u128;
        self.len += 1;
        self.overflow.insert_row(&row);
        self.current.push((Arc::new(key), row));
        Ok(())
    }

    fn flush(&mut self) {
        // Bulk-build one sorted BTreeMap instead of searching for the
        // insertion point of every successive key. Reuse the bounded buffer.
        let page: BTreeMap<_, _> = self.current.drain(..).collect();
        self.pages.push(page.into());
        self.per_page_bytes
            .push(std::mem::take(&mut self.current_bytes));
    }

    pub(super) fn finish(mut self) -> RelationalRowPages {
        if !self.current.is_empty() {
            self.flush();
        }
        RelationalRowPages {
            pages: self.pages.into(),
            live_pages: None,
            len: self.len,
            entry_bytes: self.entry_bytes,
            overflow: self.overflow,
            last_page_bytes: self.per_page_bytes.last().copied(),
            page_bytes: Some(Arc::new(self.per_page_bytes)),
        }
    }
}

impl RelationalRowPages {
    /// Records one row-entry change. `removed` is the entry the map held for
    /// the affected key before the change and `added` the entry it holds after
    /// it, each measured with the key actually stored in the map.
    fn account_entry(&mut self, removed: Option<usize>, added: Option<usize>) {
        match (removed, added) {
            (None, Some(_)) => self.len = self.len.saturating_add(1),
            (Some(_), None) => self.len = self.len.saturating_sub(1),
            _ => {}
        }
        if let Some(removed) = removed {
            self.entry_bytes = self
                .entry_bytes
                .checked_sub(removed as u128)
                .expect("resident row byte total covers every resident row");
        }
        if let Some(added) = added {
            self.entry_bytes += added as u128;
        }
    }

    /// Entry bytes removed and added by inserting `row` under `key` into
    /// `page`. `BTreeMap::insert` keeps the stored key when it replaces a
    /// value, so a replacement is measured with the stored key.
    fn insert_entry_bytes(
        page: &BTreeMap<Arc<RelationalKey>, RelationalRow>,
        key: &RelationalKey,
        row: &RelationalRow,
    ) -> (Option<usize>, usize) {
        match page.get_key_value(key) {
            Some((stored, previous)) => (
                Some(relational_row_entry_bytes(stored, previous)),
                relational_row_entry_bytes(stored, row),
            ),
            None => (None, relational_row_entry_bytes(key, row)),
        }
    }

    /// Classifies an insertion into `page`, returning `NoOp` when the existing
    /// row is bit-identical so callers skip CoW cloning of both the page and
    /// `page_bytes`.
    fn classify_insert(
        page: &BTreeMap<Arc<RelationalKey>, RelationalRow>,
        key: &RelationalKey,
        row: &RelationalRow,
    ) -> InsertPlan {
        match page.get_key_value(key) {
            Some((stored, previous)) => {
                if rows_bit_identical(previous, row) {
                    return InsertPlan::NoOp(previous.clone());
                }
                InsertPlan::Mutate {
                    removed: Some(relational_row_entry_bytes(stored, previous)),
                    added: relational_row_entry_bytes(stored, row),
                }
            }
            None => InsertPlan::Mutate {
                removed: None,
                added: relational_row_entry_bytes(key, row),
            },
        }
    }

    // Metered replay cannot allocate a second map outside its governor.
    // Pay for one rebuild on the first ordinary edit of this table. Keep
    // the extra map allocation out of read-only checkpoints and clones.
    fn restore_overflow_summary(&mut self) {
        if matches!(self.overflow, OverflowSummary::Unavailable) {
            let mut summary = OverflowSummary::Empty;
            for row in self.values() {
                summary.insert_row(row);
            }
            self.overflow = summary;
        }
    }

    pub(super) fn overflow_references(
        &self,
    ) -> Option<(usize, impl Iterator<Item = RelationalOverflowRef> + '_)> {
        let counts = match &self.overflow {
            OverflowSummary::Empty => None,
            OverflowSummary::Counts(counts) => Some(counts),
            OverflowSummary::Unavailable => return None,
        };
        Some((
            counts.map_or(0, |map| map.len()),
            counts
                .into_iter()
                .flat_map(|map| map.keys().map(|key| key.0)),
        ))
    }

    /// Exact sum of [`relational_row_entry_bytes`] over all resident rows.
    pub(super) fn entry_bytes(&self) -> u128 {
        self.entry_bytes
    }

    /// Full O(rows) recomputation of [`Self::entry_bytes`], used only to
    /// verify the maintained total.
    #[cfg(any(test, debug_assertions))]
    pub(super) fn recomputed_entry_bytes(&self) -> u128 {
        super::without_row_entry_byte_probe(|| {
            self.iter()
                .map(|(key, row)| relational_row_entry_bytes(key, row) as u128)
                .sum()
        })
    }

    /// Converts compact `live_pages` into checkpoint-layout `pages` so every
    /// checkpoint-accounted method keeps exact `CheckpointDecodeContext`
    /// ownership and page-boundary invariants.
    pub(super) fn materialize_checkpoint_pages(&mut self) {
        let Some(live) = self.live_pages.take() else {
            return;
        };
        let mut pages = Vec::new();
        let mut per_page_bytes = Vec::new();
        let mut page = BTreeMap::new();
        let mut page_bytes = 0usize;
        for entry in live.iter() {
            for (key, row) in entry.page.iter() {
                let entry_bytes = relational_row_entry_bytes(key, row);
                if !page.is_empty()
                    && (page.len() >= RELATIONAL_ROW_PAGE_MAX_ENTRIES
                        || page_bytes.saturating_add(entry_bytes)
                            > RELATIONAL_ROW_PAGE_TARGET_BYTES)
                {
                    pages.push(crate::cow::CowSegment::from(std::mem::take(&mut page)));
                    per_page_bytes.push(page_bytes);
                    page_bytes = 0;
                }
                page_bytes = page_bytes.saturating_add(entry_bytes);
                page.insert(Arc::clone(key), row.clone());
            }
        }
        if !page.is_empty() {
            pages.push(crate::cow::CowSegment::from(page));
            per_page_bytes.push(page_bytes);
        }
        self.last_page_bytes = per_page_bytes.last().copied();
        self.page_bytes = Some(Arc::new(per_page_bytes));
        self.pages = pages.into();
    }

    /// An empty map over a caller-allocated (checkpoint-owned) directory.
    pub(super) fn from_empty_directory(pages: RelationalRowDirectory) -> Self {
        assert!(
            pages.is_empty(),
            "an empty row map needs an empty directory"
        );
        Self {
            pages,
            live_pages: None,
            len: 0,
            entry_bytes: 0,
            overflow: OverflowSummary::Empty,
            page_bytes: None,
            last_page_bytes: Some(0),
        }
    }

    /// Adopts ordered, already paged rows whose totals the caller computed
    /// while building the pages (the metered checkpoint decoder). Debug builds
    /// verify both totals.
    pub(super) fn from_ordered_pages(
        pages: Vec<RelationalRowPage>,
        len: usize,
        entry_bytes: u128,
        has_overflow: bool,
    ) -> Self {
        let output = Self {
            pages: pages.into(),
            live_pages: None,
            len,
            entry_bytes,
            overflow: if has_overflow {
                OverflowSummary::Unavailable
            } else {
                OverflowSummary::Empty
            },
            page_bytes: None,
            last_page_bytes: None,
        };
        #[cfg(debug_assertions)]
        {
            debug_assert_eq!(output.iter().count(), len);
            debug_assert_eq!(output.recomputed_entry_bytes(), entry_bytes);
        }
        output
    }

    /// Appends one authenticated hydrated row in sorted order, moving keys
    /// into bounded pages without split-key clones or directory growth.
    pub(super) fn push_sorted_with_allocations(
        &mut self,
        key: RelationalKey,
        row: RelationalRow,
        context: &crate::background::CheckpointDecodeContext,
        directory_capacity: usize,
    ) -> Result<Option<RelationalRow>, RelationalError> {
        let overflow = self.overflow.after_metered_insert(&row);
        self.materialize_checkpoint_pages();
        let admission = RelationalError::from_admission;
        let entry_bytes = relational_row_entry_bytes(&key, &row);
        let prev_last_bytes = if let Some(page) = self.pages.last() {
            if page.is_empty() {
                0
            } else if let Some(bytes) = self.last_page_bytes {
                bytes
            } else {
                page_entry_bytes(page)
            }
        } else {
            0
        };
        let new_page = self.pages.last().is_none_or(|page| {
            page.len() >= RELATIONAL_ROW_PAGE_MAX_ENTRIES
                || (!page.is_empty()
                    && prev_last_bytes.saturating_add(entry_bytes)
                        > RELATIONAL_ROW_PAGE_TARGET_BYTES)
        });
        context
            .reserve(
                crate::cow::checkpoint_tree_node_bytes::<Arc<RelationalKey>, RelationalRow>()
                    .saturating_add(RELATIONAL_KEY_ARC_INNER_BYTES),
            )
            .map_err(admission)?;
        if self.pages.is_empty() {
            let pages = context
                .vector_capacity(directory_capacity)
                .map_err(admission)?;
            context
                .reserve(RelationalRowDirectory::checkpoint_ownership_bytes())
                .map_err(admission)?;
            self.pages = pages.into();
        }
        if new_page {
            context
                .reserve(RelationalRowPage::checkpoint_ownership_bytes())
                .map_err(admission)?;
            let unit = context.start_unit().map_err(RelationalError::from_work)?;
            self.pages
                .get_unique_mut()
                .expect("private sparse directory")
                .push(BTreeMap::new().into());
            unit.finish();
        }
        let unit = context.start_unit().map_err(RelationalError::from_work)?;
        let page = self
            .pages
            .get_unique_mut()
            .expect("private sparse directory")
            .last_mut()
            .expect("sparse row page")
            .get_unique_mut()
            .expect("private sparse row page");
        let (removed, added) = Self::insert_entry_bytes(page, &key, &row);
        self.overflow = overflow;
        let replaced = if let Some(existing) = page.get_mut(&key) {
            Some(std::mem::replace(existing, row))
        } else {
            page.insert(Arc::new(key), row)
        };
        self.account_entry(removed, Some(added));
        let base_bytes = if new_page { 0 } else { prev_last_bytes };
        self.last_page_bytes = Some(
            base_bytes
                .saturating_sub(removed.unwrap_or(0))
                .saturating_add(added),
        );
        self.page_bytes = None;
        unit.finish();
        Ok(replaced)
    }

    #[cfg(test)]
    pub(super) fn pages(&self) -> &RelationalRowDirectory {
        &self.pages
    }

    pub(super) fn prepare_checkpoint_copy_for_key(
        &mut self,
        key: &RelationalKey,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<(), RelationalError> {
        self.materialize_checkpoint_pages();
        let Some(index) = self.page_index(key) else {
            return Ok(());
        };
        let copy_directory = self.pages.is_shared();
        let copy_page = copy_directory || self.pages[index].is_shared();
        if !copy_page {
            return Ok(());
        }
        let admission = RelationalError::from_admission;
        // Inventories precede temporary buffers, so denied copies destroy data first.
        let directory_allocations = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let page_allocations = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let mut directory = if copy_directory {
            let mut pages = directory_allocations
                .vector_capacity(self.pages.len())
                .map_err(admission)?;
            directory_allocations
                .reserve(RelationalRowDirectory::checkpoint_ownership_bytes())
                .map_err(admission)?;
            for page in self.pages.iter() {
                let unit = work.start_unit().map_err(RelationalError::from_work)?;
                pages.push(page.clone());
                unit.finish();
            }
            Some(pages)
        } else {
            None
        };
        let entry_count = self.pages[index].len();
        let node_bytes = (entry_count / 4 + 2)
            .checked_mul(crate::cow::checkpoint_tree_node_bytes::<
                Arc<RelationalKey>,
                RelationalRow,
            >())
            .and_then(|bytes| {
                entry_count
                    .checked_mul(RELATIONAL_KEY_ARC_INNER_BYTES)
                    .and_then(|arc_bytes| bytes.checked_add(arc_bytes))
            })
            .ok_or_else(|| RelationalError::Admission("row page copy capacity overflow".into()))?;
        page_allocations.reserve(node_bytes).map_err(admission)?;
        page_allocations
            .reserve(RelationalRowPage::checkpoint_ownership_bytes())
            .map_err(admission)?;
        let mut rows = BTreeMap::new();
        for (key, row) in self.pages[index].iter() {
            let key = key.clone_with_allocations(&page_allocations)?;
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            rows.insert(Arc::new(key), row.clone());
            unit.finish();
        }
        work.checkpoint().map_err(RelationalError::from_work)?;
        let replacement = crate::cow::CowSegment::from_checkpoint_value(
            rows,
            page_allocations.memory.into_inner(),
        );
        if let Some(mut pages) = directory.take() {
            pages[index] = replacement;
            self.pages = crate::cow::CowSegment::from_checkpoint_value(
                pages,
                directory_allocations.memory.into_inner(),
            );
        } else {
            self.pages.get_unique_mut().expect("private row directory")[index] = replacement;
        }
        Ok(())
    }

    pub(super) fn insert_with_allocations(
        &mut self,
        key: RelationalKey,
        row: RelationalRow,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<Option<RelationalRow>, RelationalError> {
        let Some(context) = allocations else {
            return Ok(self.insert(key, row));
        };
        let overflow = self.overflow.after_metered_insert(&row);
        self.materialize_checkpoint_pages();
        let work = &context.work;
        let admission = RelationalError::from_admission;
        let directory_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let page_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let split_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let index = self.page_index(&key).unwrap_or(0);
        let previous_len = self.pages.get(index).map_or(0, |page| page.len());
        let capacity =
            self.pages.len().checked_add(1).ok_or_else(|| {
                RelationalError::Admission("row directory growth overflow".into())
            })?;
        let mut directory = directory_context
            .vector_capacity(capacity)
            .map_err(admission)?;
        directory_context
            .reserve(RelationalRowDirectory::checkpoint_ownership_bytes())
            .map_err(admission)?;
        for page in self.pages.iter() {
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            directory.push(page.clone());
            unit.finish();
        }
        let nodes = previous_len
            .checked_add(3)
            .ok_or_else(|| RelationalError::Admission("row page growth overflow".into()))?;
        let arc_entries = previous_len
            .checked_add(1)
            .ok_or_else(|| RelationalError::Admission("row page growth overflow".into()))?;
        let bytes = nodes
            .checked_mul(crate::cow::checkpoint_tree_node_bytes::<
                Arc<RelationalKey>,
                RelationalRow,
            >())
            .and_then(|bytes| {
                arc_entries
                    .checked_mul(RELATIONAL_KEY_ARC_INNER_BYTES)
                    .and_then(|arc_bytes| bytes.checked_add(arc_bytes))
            })
            .and_then(|bytes| {
                bytes.checked_add(2 * RelationalRowPage::checkpoint_ownership_bytes())
            })
            .ok_or_else(|| RelationalError::Admission("row page growth overflow".into()))?;
        page_context.reserve(bytes).map_err(admission)?;
        let mut rows = BTreeMap::new();
        let mut page_bytes = 0usize;
        if let Some(page) = self.pages.get(index) {
            for (key, row) in page.iter() {
                page_bytes = page_bytes.saturating_add(relational_row_entry_bytes(key, row));
                let key = key.clone_with_allocations(&page_context)?;
                let unit = work.start_unit().map_err(RelationalError::from_work)?;
                rows.insert(Arc::new(key), row.clone());
                unit.finish();
            }
        }
        let key = key.clone_with_allocations(&page_context)?;
        let (removed_bytes, added_bytes) = Self::insert_entry_bytes(&rows, &key, &row);
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let previous = if let Some(existing) = rows.get_mut(&key) {
            Some(std::mem::replace(existing, row))
        } else {
            rows.insert(Arc::new(key), row)
        };
        unit.finish();
        page_bytes = page_bytes
            .saturating_sub(removed_bytes.unwrap_or(0))
            .saturating_add(added_bytes);
        #[cfg(debug_assertions)]
        debug_assert_eq!(
            page_bytes,
            super::without_row_entry_byte_probe(|| page_entry_bytes(&rows))
        );
        let right = if rows.len() > 1
            && (rows.len() > RELATIONAL_ROW_PAGE_MAX_ENTRIES
                || page_bytes > RELATIONAL_ROW_PAGE_TARGET_BYTES)
        {
            let split_key = rows
                .keys()
                .nth(rows.len() / 2)
                .expect("nonempty split page")
                .clone_with_allocations(&split_context)?;
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            let right = rows.split_off(&split_key);
            unit.finish();
            Some(right)
        } else {
            None
        };
        work.checkpoint().map_err(RelationalError::from_work)?;
        let memory = page_context.memory.into_inner();
        let left = crate::cow::CowSegment::from_checkpoint_value(rows, memory.clone());
        if directory.is_empty() {
            directory.push(left);
        } else {
            directory[index] = left;
        }
        if let Some(right) = right {
            directory.insert(
                index + 1,
                crate::cow::CowSegment::from_checkpoint_value(right, memory),
            );
        }
        self.pages = crate::cow::CowSegment::from_checkpoint_value(
            directory,
            directory_context.memory.into_inner(),
        );
        self.page_bytes = None;
        self.last_page_bytes = None;
        self.overflow = overflow;
        self.account_entry(removed_bytes, Some(added_bytes));
        Ok(previous)
    }

    pub(super) fn from_map(rows: BTreeMap<RelationalKey, RelationalRow>) -> Self {
        let mut builder = SortedRowPageBuilder::default();
        for (key, row) in rows {
            builder
                .push(key, row)
                .expect("BTreeMap keys are strictly ordered");
        }
        builder.finish()
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn page_index(&self, key: &RelationalKey) -> Option<usize> {
        if let Some(live) = &self.live_pages {
            let index = live_page_index(live, key);
            return Some(
                live.buckets[..index.bucket]
                    .iter()
                    .map(|bucket| bucket.len())
                    .sum::<usize>()
                    + index.page,
            );
        }
        if self.pages.is_empty() {
            return None;
        }
        let index = self.pages.partition_point(|page| {
            page.last_key_value()
                .is_some_and(|(last_key, _)| last_key.as_ref() < key)
        });
        Some(index.min(self.pages.len() - 1))
    }

    pub(super) fn get(&self, key: &RelationalKey) -> Option<&RelationalRow> {
        if let Some(live) = &self.live_pages {
            let index = live_page_index(live, key);
            let subpage = &live[index].page;
            let slot = subpage_slot(subpage, key).ok()?;
            return Some(&subpage[slot].1);
        }
        self.page_index(key)
            .and_then(|index| self.pages[index].get(key))
    }

    pub(super) fn get_key_value_by_refs(&self, refs: &[&RelationalValue]) -> RowRefLookup<'_> {
        let Some(live) = &self.live_pages else {
            return RowRefLookup::NeedsOwnedKey;
        };
        let index = live_page_index_by_refs(live, refs);
        let subpage = &live[index].page;
        match subpage_slot_by_refs(subpage, refs) {
            Ok(slot) => {
                let (stored, row) = &subpage[slot];
                RowRefLookup::Found(stored.as_ref(), row)
            }
            Err(_) => RowRefLookup::Missing,
        }
    }

    pub(super) fn get_key_value(
        &self,
        key: &RelationalKey,
    ) -> Option<(&RelationalKey, &RelationalRow)> {
        if let Some(live) = &self.live_pages {
            let index = live_page_index(live, key);
            let subpage = &live[index].page;
            let slot = subpage_slot(subpage, key).ok()?;
            let (stored, row) = &subpage[slot];
            return Some((stored.as_ref(), row));
        }
        self.page_index(key)
            .and_then(|index| self.pages[index].get_key_value(key))
            .map(|(k, v)| (k.as_ref(), v))
    }

    pub(super) fn contains_key(&self, key: &RelationalKey) -> bool {
        self.get(key).is_some()
    }

    pub(super) fn iter(&self) -> impl DoubleEndedIterator<Item = (&RelationalKey, &RelationalRow)> {
        self.iter_shared_keys()
            .map(|(key, row)| (key.as_ref(), row))
    }

    /// Rebuilt postings can retain the same immutable primary key as the row.
    pub(super) fn iter_shared_keys(
        &self,
    ) -> impl DoubleEndedIterator<Item = (&Arc<RelationalKey>, &RelationalRow)> {
        match &self.live_pages {
            Some(live) => EitherDoubleEnded::Left(
                live.iter()
                    .flat_map(|entry| entry.page.iter().map(|(k, v)| (k, v))),
            ),
            None => EitherDoubleEnded::Right(self.pages.iter().flat_map(|page| page.iter())),
        }
    }

    pub(super) fn range(
        &self,
        range: Option<RelationalPrimaryKeyRange>,
    ) -> impl DoubleEndedIterator<Item = (&RelationalKey, &RelationalRow)> {
        use std::ops::Bound;
        let range = range.unwrap_or(RelationalPrimaryKeyRange {
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        });
        if let Some(live) = &self.live_pages {
            let start = match &range.lower {
                Bound::Included(key) | Bound::Excluded(key) => live_page_index(live, key),
                Bound::Unbounded => PageSlot { bucket: 0, page: 0 },
            };
            let end = if range.is_empty() {
                start
            } else {
                match &range.upper {
                    Bound::Included(key) | Bound::Excluded(key) => {
                        let mut end = live_page_index(live, key);
                        end.page += 1;
                        end
                    }
                    Bound::Unbounded => PageSlot {
                        bucket: live.buckets.len() - 1,
                        page: live.buckets.last().expect("nonempty directory").len(),
                    },
                }
            };
            let lower = range.lower;
            let upper = range.upper;
            return EitherDoubleEnded::Left(live.range(start, end).flat_map(move |entry| {
                let page = &entry.page;
                let lo = match &lower {
                    Bound::Unbounded => 0,
                    Bound::Included(key) => {
                        page.partition_point(|(stored, _)| stored.as_ref() < key)
                    }
                    Bound::Excluded(key) => {
                        page.partition_point(|(stored, _)| stored.as_ref() <= key)
                    }
                };
                let hi = match &upper {
                    Bound::Unbounded => page.len(),
                    Bound::Included(key) => {
                        page.partition_point(|(stored, _)| stored.as_ref() <= key)
                    }
                    Bound::Excluded(key) => {
                        page.partition_point(|(stored, _)| stored.as_ref() < key)
                    }
                };
                let slice = if lo < hi { &page[lo..hi] } else { &[] };
                slice.iter().map(|(k, v)| (k.as_ref(), v))
            }));
        }
        let start = match &range.lower {
            Bound::Included(key) | Bound::Excluded(key) => self.page_index(key).unwrap_or(0),
            Bound::Unbounded => 0,
        };
        let end = if range.is_empty() {
            start
        } else {
            match &range.upper {
                Bound::Included(key) | Bound::Excluded(key) => {
                    self.page_index(key).map_or(0, |index| index + 1)
                }
                Bound::Unbounded => self.pages.len(),
            }
            .max(start)
        };
        EitherDoubleEnded::Right(self.pages[start..end].iter().flat_map(move |page| {
            page.range::<RelationalKey, _>((range.lower.as_ref(), range.upper.as_ref()))
                .map(|(k, v)| (k.as_ref(), v))
        }))
    }

    pub(super) fn first_key_after(&self, after: Option<&RelationalKey>) -> Option<&RelationalKey> {
        if let Some(live) = &self.live_pages {
            let Some(after) = after else {
                return live
                    .iter()
                    .next()?
                    .page
                    .first()
                    .map(|(key, _)| key.as_ref());
            };
            let page_idx = live.locate(|entry| {
                entry
                    .page
                    .last()
                    .is_none_or(|(last, _)| last.as_ref() <= after)
            });
            let page = &live[page_idx].page;
            let slot = page.partition_point(|(key, _)| key.as_ref() <= after);
            return page.get(slot).map(|(key, _)| key.as_ref());
        }
        let Some(after) = after else {
            return self
                .pages
                .first()?
                .first_key_value()
                .map(|(key, _)| key.as_ref());
        };
        let page = self.pages.partition_point(|page| {
            page.last_key_value()
                .is_none_or(|(last, _)| last.as_ref() <= after)
        });
        self.pages
            .get(page)?
            .range::<RelationalKey, _>((
                std::ops::Bound::Excluded(after),
                std::ops::Bound::Unbounded,
            ))
            .next()
            .map(|(key, _)| key.as_ref())
    }

    pub(super) fn values(&self) -> impl DoubleEndedIterator<Item = &RelationalRow> {
        self.iter().map(|(_, row)| row)
    }

    pub(super) fn append_value_to_all_with_allocations(
        &mut self,
        value: &RelationalValue,
        allocations: &crate::background::CheckpointDecodeContext,
    ) -> Result<(), RelationalError> {
        self.materialize_checkpoint_pages();
        let work = &allocations.work;
        let directory_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let mut pages = directory_context
            .vector_capacity(self.pages.len())
            .map_err(RelationalError::from_admission)?;
        directory_context
            .reserve(RelationalRowDirectory::checkpoint_ownership_bytes())
            .map_err(RelationalError::from_admission)?;
        // Every row gains a value, so the total is rebuilt alongside the pages.
        let mut entry_bytes = 0u128;
        for source in self.pages.iter() {
            let page_context = crate::background::CheckpointDecodeContext {
                work: work.clone(),
                memory: Default::default(),
            };
            let bytes = (source.len() / 4 + 2)
                .checked_mul(crate::cow::checkpoint_tree_node_bytes::<
                    Arc<RelationalKey>,
                    RelationalRow,
                >())
                .and_then(|bytes| {
                    source
                        .len()
                        .checked_mul(RELATIONAL_KEY_ARC_INNER_BYTES)
                        .and_then(|arc_bytes| bytes.checked_add(arc_bytes))
                })
                .and_then(|bytes| {
                    bytes.checked_add(RelationalRowPage::checkpoint_ownership_bytes())
                })
                .ok_or_else(|| {
                    RelationalError::Admission("schema row page capacity overflow".into())
                })?;
            page_context
                .reserve(bytes)
                .map_err(RelationalError::from_admission)?;
            let mut rows = BTreeMap::new();
            for (key, row) in source.iter() {
                let key = key.clone_with_allocations(&page_context)?;
                let count = row.values().len().checked_add(1).ok_or_else(|| {
                    RelationalError::Admission("schema row value count overflow".into())
                })?;
                let row = RelationalRow::reconstruct_values_with_allocations(
                    count,
                    Some(allocations),
                    |ordinal| {
                        Ok(if ordinal + 1 == count {
                            value.as_ref()
                        } else {
                            row.values()[ordinal].as_ref()
                        })
                    },
                )?;
                entry_bytes += relational_row_entry_bytes(&key, &row) as u128;
                let unit = work.start_unit().map_err(RelationalError::from_work)?;
                rows.insert(Arc::new(key), row);
                unit.finish();
            }
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            pages.push(RelationalRowPage::from_checkpoint_value(
                rows,
                page_context.memory.into_inner(),
            ));
            unit.finish();
        }
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let replacement = RelationalRowDirectory::from_checkpoint_value(
            pages,
            directory_context.memory.into_inner(),
        );
        unit.finish();
        work.checkpoint().map_err(RelationalError::from_work)?;
        if matches!(value, RelationalValue::Overflow(_)) {
            self.overflow = OverflowSummary::Unavailable;
        }
        self.pages = replacement;
        self.entry_bytes = entry_bytes;
        self.page_bytes = None;
        self.last_page_bytes = None;
        Ok(())
    }

    pub(super) fn append_value_to_all(&mut self, value: &RelationalValue) {
        self.restore_overflow_summary();
        if let RelationalValue::Overflow(reference) = value {
            self.overflow.add(*reference, self.len as u64);
        }
        if let Some(live) = self.live_pages.as_mut() {
            let mut entry_bytes = 0u128;
            for entry in live.buckets.iter_mut().flat_map(|bucket| bucket.iter_mut()) {
                let mut this_page_bytes = 0usize;
                for (key, row) in entry.page.iter_mut() {
                    let mut values = row.values().to_vec();
                    values.push(value.clone());
                    *row = RelationalRow::new(values);
                    let bytes = relational_row_entry_bytes(key, row);
                    this_page_bytes = this_page_bytes.saturating_add(bytes);
                    entry_bytes += bytes as u128;
                }
                entry.bytes = this_page_bytes;
            }
            self.entry_bytes = entry_bytes;
            self.last_page_bytes = live.last().map(|entry| entry.bytes);
            self.page_bytes = None;
            return;
        }
        // Every row gains a value, so the total is rebuilt alongside the rows.
        let mut entry_bytes = 0u128;
        let mut per_page_bytes = Vec::with_capacity(self.pages.len());
        let pages = &mut *self.pages;
        for page in pages {
            let mut this_page_bytes = 0usize;
            for (key, row) in page.iter_mut() {
                let mut values = row.values().to_vec();
                values.push(value.clone());
                *row = RelationalRow::new(values);
                let bytes = relational_row_entry_bytes(key, row);
                this_page_bytes = this_page_bytes.saturating_add(bytes);
                entry_bytes += bytes as u128;
            }
            per_page_bytes.push(this_page_bytes);
        }
        self.entry_bytes = entry_bytes;
        self.last_page_bytes = per_page_bytes.last().copied();
        self.page_bytes = Some(Arc::new(per_page_bytes));
    }

    pub(super) fn remove_column_from_all_with_allocations(
        &mut self,
        column_index: usize,
        allocations: &crate::background::CheckpointDecodeContext,
    ) -> Result<(), RelationalError> {
        self.materialize_checkpoint_pages();
        let work = &allocations.work;
        let directory_context = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        };
        let mut pages = directory_context
            .vector_capacity(self.pages.len())
            .map_err(RelationalError::from_admission)?;
        directory_context
            .reserve(RelationalRowDirectory::checkpoint_ownership_bytes())
            .map_err(RelationalError::from_admission)?;
        let mut entry_bytes = 0u128;
        for source in self.pages.iter() {
            let page_context = crate::background::CheckpointDecodeContext {
                work: work.clone(),
                memory: Default::default(),
            };
            let bytes = (source.len() / 4 + 2)
                .checked_mul(crate::cow::checkpoint_tree_node_bytes::<
                    Arc<RelationalKey>,
                    RelationalRow,
                >())
                .and_then(|bytes| {
                    source
                        .len()
                        .checked_mul(RELATIONAL_KEY_ARC_INNER_BYTES)
                        .and_then(|arc_bytes| bytes.checked_add(arc_bytes))
                })
                .and_then(|bytes| {
                    bytes.checked_add(RelationalRowPage::checkpoint_ownership_bytes())
                })
                .ok_or_else(|| {
                    RelationalError::Admission("schema row page capacity overflow".into())
                })?;
            page_context
                .reserve(bytes)
                .map_err(RelationalError::from_admission)?;
            let mut rows = BTreeMap::new();
            for (key, row) in source.iter() {
                let key = key.clone_with_allocations(&page_context)?;
                let old_values = row.values();
                if column_index >= old_values.len() {
                    return Err(RelationalError::Corruption(format!(
                        "row has {} columns, cannot drop column at position {column_index}",
                        old_values.len()
                    )));
                }
                let count = old_values.len() - 1;
                let row = RelationalRow::reconstruct_values_with_allocations(
                    count,
                    Some(allocations),
                    |ordinal| {
                        let source_index = if ordinal < column_index {
                            ordinal
                        } else {
                            ordinal + 1
                        };
                        Ok(old_values[source_index].as_ref())
                    },
                )?;
                entry_bytes += relational_row_entry_bytes(&key, &row) as u128;
                let unit = work.start_unit().map_err(RelationalError::from_work)?;
                rows.insert(Arc::new(key), row);
                unit.finish();
            }
            let unit = work.start_unit().map_err(RelationalError::from_work)?;
            pages.push(RelationalRowPage::from_checkpoint_value(
                rows,
                page_context.memory.into_inner(),
            ));
            unit.finish();
        }
        let unit = work.start_unit().map_err(RelationalError::from_work)?;
        let replacement = RelationalRowDirectory::from_checkpoint_value(
            pages,
            directory_context.memory.into_inner(),
        );
        unit.finish();
        work.checkpoint().map_err(RelationalError::from_work)?;
        if matches!(self.overflow, OverflowSummary::Counts(_)) {
            self.overflow = OverflowSummary::Unavailable;
        }
        self.pages = replacement;
        self.entry_bytes = entry_bytes;
        self.page_bytes = None;
        self.last_page_bytes = None;
        Ok(())
    }

    pub(super) fn remove_column_from_all(
        &mut self,
        column_index: usize,
    ) -> Result<(), RelationalError> {
        self.restore_overflow_summary();
        if let Some(live) = self.live_pages.as_mut() {
            let mut entry_bytes = 0u128;
            for entry in live.buckets.iter_mut().flat_map(|bucket| bucket.iter_mut()) {
                let mut this_page_bytes = 0usize;
                for (key, row) in entry.page.iter_mut() {
                    let old_values = row.values();
                    if column_index >= old_values.len() {
                        return Err(RelationalError::Corruption(format!(
                            "row has {} columns, cannot drop column at position {column_index}",
                            old_values.len()
                        )));
                    }
                    self.overflow.remove_value(&old_values[column_index]);
                    let mut values = Vec::with_capacity(old_values.len() - 1);
                    values.extend_from_slice(&old_values[..column_index]);
                    values.extend_from_slice(&old_values[column_index + 1..]);
                    *row = RelationalRow::new(values);
                    let bytes = relational_row_entry_bytes(key, row);
                    this_page_bytes = this_page_bytes.saturating_add(bytes);
                    entry_bytes += bytes as u128;
                }
                entry.bytes = this_page_bytes;
            }
            self.entry_bytes = entry_bytes;
            self.last_page_bytes = live.last().map(|entry| entry.bytes);
            self.page_bytes = None;
            return Ok(());
        }
        let mut entry_bytes = 0u128;
        let mut per_page_bytes = Vec::with_capacity(self.pages.len());
        let pages = &mut *self.pages;
        for page in pages {
            let mut this_page_bytes = 0usize;
            for (key, row) in page.iter_mut() {
                let old_values = row.values();
                if column_index >= old_values.len() {
                    return Err(RelationalError::Corruption(format!(
                        "row has {} columns, cannot drop column at position {column_index}",
                        old_values.len()
                    )));
                }
                self.overflow.remove_value(&old_values[column_index]);
                let mut values = Vec::with_capacity(old_values.len() - 1);
                values.extend_from_slice(&old_values[..column_index]);
                values.extend_from_slice(&old_values[column_index + 1..]);
                *row = RelationalRow::new(values);
                let bytes = relational_row_entry_bytes(key, row);
                this_page_bytes = this_page_bytes.saturating_add(bytes);
                entry_bytes += bytes as u128;
            }
            per_page_bytes.push(this_page_bytes);
        }
        self.entry_bytes = entry_bytes;
        self.last_page_bytes = per_page_bytes.last().copied();
        self.page_bytes = Some(Arc::new(per_page_bytes));
        Ok(())
    }

    fn ensure_page_bytes(&mut self) -> &mut Vec<usize> {
        debug_assert!(self.live_pages.is_none());
        if self.page_bytes.is_none() {
            let computed = if self.pages.len() == 1 {
                vec![usize::try_from(self.entry_bytes).unwrap_or(usize::MAX)]
            } else {
                self.pages
                    .iter()
                    .map(|page| page_entry_bytes(page))
                    .collect()
            };
            self.page_bytes = Some(Arc::new(computed));
        }
        Arc::make_mut(self.page_bytes.as_mut().expect("initialized page_bytes"))
    }

    pub(super) fn insert(
        &mut self,
        key: RelationalKey,
        row: RelationalRow,
    ) -> Option<RelationalRow> {
        self.restore_overflow_summary();
        if self.live_pages.is_none() && self.pages.is_empty() {
            self.overflow.insert_row(&row);
            let added = relational_row_entry_bytes(&key, &row);
            self.live_pages = Some(
                LiveRowBuckets {
                    buckets: vec![vec![LiveRowEntry {
                        page: LiveRowSubPage::from(vec![(Arc::new(key), row)]),
                        bytes: added,
                    }]
                    .into()],
                }
                .into(),
            );
            self.len = 1;
            self.entry_bytes = added as u128;
            self.page_bytes = None;
            self.last_page_bytes = Some(added);
            return None;
        }
        if self.live_pages.is_some() {
            return self.insert_live(key, row);
        }
        let index = self
            .page_index(&key)
            .expect("non-empty relational row pages have a target page");
        let (removed, added) = match Self::classify_insert(&self.pages[index], &key, &row) {
            InsertPlan::NoOp(previous) => {
                // Bit-identical update: preserve the shared CoW page,
                // directory, and `page_bytes` Arc untouched (#2163).
                return Some(previous);
            }
            InsertPlan::Mutate { removed, added } => (removed, added),
        };
        let new_page_bytes = {
            let pb = self.ensure_page_bytes();
            pb[index]
                .saturating_sub(removed.unwrap_or(0))
                .saturating_add(added)
        };
        let pages = &mut *self.pages;
        self.overflow.insert_row(&row);
        let previous = if removed.is_some() {
            Some(std::mem::replace(
                pages[index].get_mut(&key).expect("classified existing key"),
                row,
            ))
        } else {
            pages[index].insert(Arc::new(key), row)
        };
        let split_right_bytes = split_relational_row_page(pages, index, new_page_bytes);
        let pb = Arc::make_mut(self.page_bytes.as_mut().expect("initialized page_bytes"));
        if let Some(right_bytes) = split_right_bytes {
            let left_bytes = new_page_bytes.saturating_sub(right_bytes);
            pb[index] = left_bytes;
            pb.insert(index + 1, right_bytes);
        } else {
            pb[index] = new_page_bytes;
        }
        self.last_page_bytes = pb.last().copied();
        #[cfg(debug_assertions)]
        super::without_row_entry_byte_probe(|| {
            debug_assert_eq!(pb.len(), self.pages.len());
            debug_assert_eq!(pb[index], page_entry_bytes(&self.pages[index]));
        });
        if let Some(old) = &previous {
            self.overflow.remove_row(old);
        }
        self.account_entry(removed, Some(added));
        previous
    }

    fn insert_live(&mut self, key: RelationalKey, row: RelationalRow) -> Option<RelationalRow> {
        let (index, slot, removed, added) = {
            let live = self.live_pages.as_ref().expect("live pages initialized");
            // A strictly increasing key needs neither a directory search nor
            // a slot search. Keep full tails shared with older snapshots.
            let tail = live.last().expect("non-empty live row pages");
            if tail
                .page
                .last()
                .is_some_and(|(last, _)| last.as_ref() < &key)
            {
                let added = relational_row_entry_bytes(&key, &row);
                let bytes = tail.bytes.saturating_add(added);
                let new_page = tail.page.len() >= LIVE_ROW_SUBPAGE_MAX_ENTRIES
                    || bytes > RELATIONAL_ROW_PAGE_TARGET_BYTES;
                self.overflow.insert_row(&row);
                let live = self.live_pages.as_mut().expect("live pages initialized");
                let entry = (Arc::new(key), row);
                if new_page {
                    live.push(LiveRowEntry {
                        page: vec![entry].into(),
                        bytes: added,
                    });
                    self.last_page_bytes = Some(added);
                } else {
                    let tail = live
                        .buckets
                        .last_mut()
                        .and_then(|bucket| bucket.last_mut())
                        .expect("non-empty live row pages");
                    tail.page.push(entry);
                    tail.bytes = bytes;
                    self.last_page_bytes = Some(bytes);
                }
                self.account_entry(None, Some(added));
                return None;
            }
            let index = live_page_index(live, &key);
            let subpage = &live[index].page;
            match subpage_slot(subpage, &key) {
                Ok(slot) => {
                    let (stored, previous) = &subpage[slot];
                    if rows_bit_identical(previous, &row) {
                        // Bit-identical update: preserve the shared CoW sub-page
                        // and directory untouched (#2163).
                        return Some(previous.clone());
                    }
                    (
                        index,
                        Ok(slot),
                        Some(relational_row_entry_bytes(stored, previous)),
                        relational_row_entry_bytes(stored, &row),
                    )
                }
                Err(slot) => (
                    index,
                    Err(slot),
                    None,
                    relational_row_entry_bytes(&key, &row),
                ),
            }
        };
        let live = &mut **self.live_pages.as_mut().expect("live pages initialized");
        let new_page_bytes = live[index]
            .bytes
            .saturating_sub(removed.unwrap_or(0))
            .saturating_add(added);
        self.overflow.insert_row(&row);
        let previous = match slot {
            Ok(slot) => {
                // Keep the existing Arc<RelationalKey> in place.
                Some(std::mem::replace(&mut live[index].page[slot].1, row))
            }
            Err(slot) => {
                live[index].page.insert(slot, (Arc::new(key), row));
                None
            }
        };
        finish_live_row_write(live, index, new_page_bytes);
        self.last_page_bytes = live.last().map(|entry| entry.bytes);
        debug_assert!(self.page_bytes.is_none());
        if let Some(old) = &previous {
            self.overflow.remove_row(old);
        }
        self.account_entry(removed, Some(added));
        previous
    }

    pub(super) fn replace_existing(
        &mut self,
        key: &RelationalKey,
        row: RelationalRow,
    ) -> Option<RelationalRow> {
        self.restore_overflow_summary();
        if self.live_pages.is_some() {
            let (index, slot, removed, added) = {
                let live = self.live_pages.as_ref().expect("live pages initialized");
                let index = live_page_index(live, key);
                let subpage = &live[index].page;
                let slot = subpage_slot(subpage, key).ok()?;
                let (stored, previous) = &subpage[slot];
                if rows_bit_identical(previous, &row) {
                    return Some(previous.clone());
                }
                (
                    index,
                    slot,
                    relational_row_entry_bytes(stored, previous),
                    relational_row_entry_bytes(stored, &row),
                )
            };
            let live = &mut **self.live_pages.as_mut().expect("live pages initialized");
            let new_page_bytes = live[index]
                .bytes
                .saturating_sub(removed)
                .saturating_add(added);
            self.overflow.insert_row(&row);
            self.overflow.remove_row(&live[index].page[slot].1);
            let previous = std::mem::replace(&mut live[index].page[slot].1, row);
            finish_live_row_write(live, index, new_page_bytes);
            self.last_page_bytes = live.last().map(|entry| entry.bytes);
            debug_assert!(self.page_bytes.is_none());
            self.account_entry(Some(removed), Some(added));
            return Some(previous);
        }
        if self.pages.is_empty() {
            return None;
        }
        let index = self.page_index(key)?;
        let (removed, added) = match Self::classify_insert(&self.pages[index], key, &row) {
            InsertPlan::NoOp(previous) => return Some(previous),
            InsertPlan::Mutate {
                removed: Some(removed),
                added,
            } => (removed, added),
            InsertPlan::Mutate { removed: None, .. } => return None,
        };
        let new_page_bytes = {
            let pb = self.ensure_page_bytes();
            pb[index].saturating_sub(removed).saturating_add(added)
        };
        let pages = &mut *self.pages;
        self.overflow.insert_row(&row);
        let previous = std::mem::replace(
            pages[index].get_mut(key).expect("classified existing key"),
            row,
        );
        let split_right_bytes = split_relational_row_page(pages, index, new_page_bytes);
        let pb = Arc::make_mut(self.page_bytes.as_mut().expect("initialized page_bytes"));
        if let Some(right_bytes) = split_right_bytes {
            let left_bytes = new_page_bytes.saturating_sub(right_bytes);
            pb[index] = left_bytes;
            pb.insert(index + 1, right_bytes);
        } else {
            pb[index] = new_page_bytes;
        }
        self.last_page_bytes = pb.last().copied();
        #[cfg(debug_assertions)]
        super::without_row_entry_byte_probe(|| {
            debug_assert_eq!(pb.len(), self.pages.len());
            debug_assert_eq!(pb[index], page_entry_bytes(&self.pages[index]));
        });
        self.overflow.remove_row(&previous);
        self.account_entry(Some(removed), Some(added));
        Some(previous)
    }

    pub(super) fn remove_with_allocations(
        &mut self,
        key: &RelationalKey,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<Option<RelationalRow>, RelationalError> {
        let Some(context) = allocations else {
            return Ok(self.remove(key));
        };
        if !self.contains_key(key) {
            return Ok(None);
        }
        self.prepare_checkpoint_copy_for_key(key, &context.work)?;
        // The copy itself preserves all references. Invalidate only once
        // removal is certain, without a metered COW clone of the count map.
        if matches!(self.overflow, OverflowSummary::Counts(_)) {
            self.overflow = OverflowSummary::Unavailable;
        }
        Ok(self.remove_inner(key))
    }

    pub(super) fn remove(&mut self, key: &RelationalKey) -> Option<RelationalRow> {
        self.restore_overflow_summary();
        self.remove_inner(key)
    }

    fn remove_inner(&mut self, key: &RelationalKey) -> Option<RelationalRow> {
        if self.live_pages.is_some() {
            let (index, slot) = {
                let live = self.live_pages.as_ref().expect("live pages initialized");
                let index = live_page_index(live, key);
                let slot = subpage_slot(&live[index].page, key).ok()?;
                (index, slot)
            };
            let removed_bytes;
            let removed;
            let becomes_empty;
            let last_bytes;
            {
                let live = &mut **self.live_pages.as_mut().expect("live pages initialized");
                let (stored, row) = live[index].page.remove(slot);
                removed_bytes = relational_row_entry_bytes(&stored, &row);
                removed = row;
                if live[index].page.is_empty() {
                    live.remove(index);
                } else {
                    live[index].bytes = live[index].bytes.saturating_sub(removed_bytes);
                }
                becomes_empty = live.buckets.is_empty();
                last_bytes = live.last().map(|entry| entry.bytes);
            }
            if becomes_empty {
                self.live_pages = None;
                self.page_bytes = None;
                self.last_page_bytes = Some(0);
            } else {
                self.last_page_bytes = last_bytes;
            }
            self.overflow.remove_row(&removed);
            self.account_entry(Some(removed_bytes), None);
            return Some(removed);
        }
        let index = self.page_index(key)?;
        if !self.pages[index].contains_key(key) {
            return None;
        }
        let pages = &mut *self.pages;
        let (stored, removed) = pages[index].remove_entry(key)?;
        let removed_bytes = relational_row_entry_bytes(&stored, &removed);
        let removed_page = pages[index].is_empty();
        if removed_page {
            pages.remove(index);
        }
        if let Some(ref mut pb_arc) = self.page_bytes {
            let pb = Arc::make_mut(pb_arc);
            if removed_page {
                pb.remove(index);
            } else {
                pb[index] = pb[index].saturating_sub(removed_bytes);
            }
            self.last_page_bytes = pb.last().copied();
        } else if removed_page || index + 1 == self.pages.len() {
            self.last_page_bytes = None;
        }
        self.overflow.remove_row(&removed);
        self.account_entry(Some(removed_bytes), None);
        Some(removed)
    }

    #[cfg(test)]
    pub(super) fn page_count(&self) -> usize {
        self.live_pages
            .as_ref()
            .map_or(self.pages.len(), |live| live.iter().count())
    }

    #[cfg(test)]
    pub(super) fn shared_page_count(&self, other: &Self) -> usize {
        match (&self.live_pages, &other.live_pages) {
            (Some(left_live), Some(right_live)) => left_live
                .iter()
                .filter(|left| {
                    right_live
                        .iter()
                        .any(|right| left.page.shares_storage_with(&right.page))
                })
                .count(),
            (None, None) => self
                .pages
                .iter()
                .filter(|left| {
                    other
                        .pages
                        .iter()
                        .any(|right| left.shares_storage_with(right))
                })
                .count(),
            (Some(_), None) | (None, Some(_)) => 0,
        }
    }
}

enum EitherDoubleEnded<A, B> {
    Left(A),
    Right(B),
}

impl<T, A: Iterator<Item = T>, B: Iterator<Item = T>> Iterator for EitherDoubleEnded<A, B> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Left(iter) => iter.next(),
            Self::Right(iter) => iter.next(),
        }
    }
}

impl<T, A: DoubleEndedIterator<Item = T>, B: DoubleEndedIterator<Item = T>> DoubleEndedIterator
    for EitherDoubleEnded<A, B>
{
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Left(iter) => iter.next_back(),
            Self::Right(iter) => iter.next_back(),
        }
    }
}

pub(super) enum RowRefLookup<'a> {
    Found(&'a RelationalKey, &'a RelationalRow),
    Missing,
    /// Checkpoint-materialized `BTreeMap` pages require an owned `RelationalKey`.
    NeedsOwnedKey,
}

fn cmp_key_to_refs(stored: &RelationalKey, refs: &[&RelationalValue]) -> std::cmp::Ordering {
    stored
        .0
        .iter()
        .zip(refs.iter())
        .map(|(left, right)| left.cmp(*right))
        .find(|order| *order != std::cmp::Ordering::Equal)
        .unwrap_or_else(|| stored.0.len().cmp(&refs.len()))
}

fn live_page_index_by_refs(live: &LiveRowDirectory, refs: &[&RelationalValue]) -> PageSlot {
    live.locate(|entry| {
        entry
            .page
            .last()
            .is_some_and(|(last_key, _)| cmp_key_to_refs(last_key.as_ref(), refs).is_lt())
    })
}

fn subpage_slot_by_refs(
    page: &[(Arc<RelationalKey>, RelationalRow)],
    refs: &[&RelationalValue],
) -> Result<usize, usize> {
    page.binary_search_by(|(stored, _)| cmp_key_to_refs(stored.as_ref(), refs))
}

fn live_page_index(live: &LiveRowDirectory, key: &RelationalKey) -> PageSlot {
    live.locate(|entry| {
        entry
            .page
            .last()
            .is_some_and(|(last_key, _)| last_key.as_ref() < key)
    })
}

fn subpage_slot(
    page: &[(Arc<RelationalKey>, RelationalRow)],
    key: &RelationalKey,
) -> Result<usize, usize> {
    page.binary_search_by(|(stored, _)| stored.as_ref().cmp(key))
}

fn live_page_entry_bytes(page: &[(Arc<RelationalKey>, RelationalRow)]) -> usize {
    page.iter()
        .map(|(key, row)| relational_row_entry_bytes(key, row))
        .sum::<usize>()
}

fn finish_live_row_write(pages: &mut LiveRowBuckets, index: PageSlot, page_bytes: usize) {
    let entry = &mut pages[index];
    let page = &mut entry.page;
    entry.bytes = page_bytes;
    let right = if page.len() > 1
        && (page.len() > LIVE_ROW_SUBPAGE_MAX_ENTRIES
            || page_bytes > RELATIONAL_ROW_PAGE_TARGET_BYTES)
    {
        let mid = page.len() / 2;
        let right = page.split_off(mid);
        let bytes = live_page_entry_bytes(&right);
        entry.bytes = page_bytes.saturating_sub(bytes);
        Some(LiveRowEntry {
            page: right.into(),
            bytes,
        })
    } else {
        None
    };
    #[cfg(debug_assertions)]
    super::without_row_entry_byte_probe(|| {
        debug_assert_eq!(entry.bytes, live_page_entry_bytes(page));
    });
    // Inserting the right page may split the bucket and relocate the left
    // page. Finish its byte accounting before invalidating the slot.
    if let Some(right) = right {
        pages.insert_after(index, right);
    }
}

const RELATIONAL_KEY_ARC_INNER_BYTES: usize =
    2 * std::mem::size_of::<usize>() + std::mem::size_of::<RelationalKey>();

enum InsertPlan {
    NoOp(RelationalRow),
    Mutate {
        removed: Option<usize>,
        added: usize,
    },
}

pub(super) fn values_bit_identical(left: &RelationalValue, right: &RelationalValue) -> bool {
    match (left, right) {
        (RelationalValue::Null, RelationalValue::Null) => true,
        (RelationalValue::Boolean(x), RelationalValue::Boolean(y)) => x == y,
        (RelationalValue::BigInt(x), RelationalValue::BigInt(y)) => x == y,
        (RelationalValue::DoublePrecision(x), RelationalValue::DoublePrecision(y)) => {
            x.to_bits() == y.to_bits()
        }
        (RelationalValue::Decimal(x), RelationalValue::Decimal(y)) => {
            x.coefficient() == y.coefficient() && x.scale() == y.scale()
        }
        (RelationalValue::Text(x), RelationalValue::Text(y)) => x == y,
        (RelationalValue::Bytea(x), RelationalValue::Bytea(y)) => x == y,
        (RelationalValue::Vector(x), RelationalValue::Vector(y)) => x.encoded() == y.encoded(),
        (RelationalValue::Uuid(x), RelationalValue::Uuid(y)) => x == y,
        (RelationalValue::Timestamp(x), RelationalValue::Timestamp(y)) => x == y,
        (RelationalValue::TimestampTz(x), RelationalValue::TimestampTz(y)) => x == y,
        (RelationalValue::Overflow(x), RelationalValue::Overflow(y)) => x == y,
        (
            RelationalValue::Null
            | RelationalValue::Boolean(_)
            | RelationalValue::BigInt(_)
            | RelationalValue::DoublePrecision(_)
            | RelationalValue::Decimal(_)
            | RelationalValue::Text(_)
            | RelationalValue::Bytea(_)
            | RelationalValue::Vector(_)
            | RelationalValue::Uuid(_)
            | RelationalValue::Timestamp(_)
            | RelationalValue::TimestampTz(_)
            | RelationalValue::Overflow(_),
            _,
        ) => false,
    }
}

fn rows_bit_identical(left: &RelationalRow, right: &RelationalRow) -> bool {
    let lv = left.values();
    let rv = right.values();
    lv.len() == rv.len()
        && lv
            .iter()
            .zip(rv.iter())
            .all(|(a, b)| values_bit_identical(a, b))
}

fn page_entry_bytes(page: &BTreeMap<Arc<RelationalKey>, RelationalRow>) -> usize {
    page.iter()
        .map(|(key, row)| relational_row_entry_bytes(key, row))
        .sum::<usize>()
}

/// Splits `pages[index]` when it exceeds either page bound using the
/// incrementally tracked `page_bytes`. Returns `Some(right_bytes)` when a split
/// occurred so the caller updates the per-page byte cache without rescanning
/// the page on the common non-split path.
fn split_relational_row_page(
    pages: &mut Vec<RelationalRowPage>,
    index: usize,
    page_bytes: usize,
) -> Option<usize> {
    let page = &mut *pages[index];
    if page.len() <= 1
        || (page.len() <= RELATIONAL_ROW_PAGE_MAX_ENTRIES
            && page_bytes <= RELATIONAL_ROW_PAGE_TARGET_BYTES)
    {
        return None;
    }
    let split_key = page
        .keys()
        .nth(page.len() / 2)
        .cloned()
        .expect("oversized relational row page is non-empty");
    let right = page.split_off(&split_key);
    let right_bytes = page_entry_bytes(&right);
    pages.insert(index + 1, right.into());
    Some(right_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relational::row_entry_byte_probe;

    fn key(id: i64) -> RelationalKey {
        RelationalKey(vec![RelationalValue::BigInt(id)])
    }

    fn row(id: i64, text: &str) -> RelationalRow {
        RelationalRow::new(vec![
            RelationalValue::BigInt(id),
            RelationalValue::Text(text.to_string()),
        ])
    }

    #[test]
    fn lookup_skips_terminal_separators_and_keeps_strict_successors() {
        let mut pages = RelationalRowPages::default();
        pages.insert(key(0), row(0, "first"));
        let live = pages.live_pages.as_ref().unwrap();
        let only = live.locate(|_| panic!("single page needs no separators"));
        assert_eq!((only.bucket, only.page), (0, 0));

        let boundary = (LIVE_ROW_BUCKET_PAGES * LIVE_ROW_SUBPAGE_MAX_ENTRIES) as i64;
        for id in 1..=boundary {
            pages.insert(key(id), row(id, "next"));
        }
        for id in [0, boundary - 2, boundary - 1, boundary] {
            assert!(pages.get(&key(id)).is_some());
            assert_eq!(
                pages.first_key_after(Some(&key(id))).cloned(),
                (id < boundary).then(|| key(id + 1))
            );
        }
        assert!(pages.get(&key(boundary + 1)).is_none());
    }

    #[test]
    fn ordered_append_preserves_full_tails_and_mixed_insert_order() {
        let mut pages = RelationalRowPages::default();
        let len = LIVE_ROW_SUBPAGE_MAX_ENTRIES as i64;
        for id in 0..len {
            pages.insert(key(2 * id), row(2 * id, "before"));
        }
        let snapshot = pages.clone();
        for id in len..4 * len {
            pages.insert(key(2 * id), row(2 * id, "after"));
        }
        assert_eq!(pages.page_count(), 4);
        assert_eq!(pages.shared_page_count(&snapshot), 1);
        assert!(snapshot.get(&key(2 * len)).is_none());
        assert_eq!(
            pages.insert(key(0), row(0, "changed")),
            Some(row(0, "before"))
        );
        assert_eq!(snapshot.get(&key(0)), Some(&row(0, "before")));
        pages.insert(key(1), row(1, "middle"));
        assert_eq!(pages.remove(&key(2)), Some(row(2, "before")));
        let wide = "x".repeat(RELATIONAL_ROW_PAGE_TARGET_BYTES);
        let prior = pages.clone();
        pages.insert(key(8 * len), row(8 * len, &wide));
        pages.insert(key(8 * len + 1), row(8 * len + 1, "last"));
        assert_eq!(pages.shared_page_count(&prior), prior.page_count());
        assert_eq!(pages.page_count(), prior.page_count() + 2);
        let live = pages.live_pages.as_ref().unwrap();
        assert_eq!(pages.last_page_bytes, live.last().map(|entry| entry.bytes));
        for entry in live.iter() {
            assert_eq!(entry.bytes, live_page_entry_bytes(&entry.page));
        }
        assert_eq!(pages.entry_bytes(), pages.recomputed_entry_bytes());
        let expected = pages
            .iter()
            .map(|(k, r)| (k.clone(), r.clone()))
            .collect::<Vec<_>>();
        assert!(expected.windows(2).all(|pair| pair[0].0 < pair[1].0));
        pages.materialize_checkpoint_pages();
        assert!(pages.iter().eq(expected.iter().map(|(k, r)| (k, r))));
    }

    #[test]
    fn insert_and_update_do_not_rescan_full_row_pages() {
        let mut pages = RelationalRowPages::default();
        for id in 0..1_024i64 {
            pages.insert(key(id), row(id, "payload"));
        }
        assert!(pages.page_count() >= 4);
        let snapshot = pages.clone();

        // Updating every row must perform O(1) entry-byte sizings per row
        // (2 for old+new on insert_entry_bytes) rather than rescanning up to
        // 256 rows per update (~260,000+ visits).
        let before = row_entry_byte_probe::visits();
        for id in 0..1_024i64 {
            pages.insert(key(id), row(id, "updated-payload"));
        }
        let visits = row_entry_byte_probe::visits() - before;
        assert!(
            visits <= 1_024 * 4,
            "expected O(1) entry-byte accounting per update, got {visits} visits for 1024 updates"
        );
        assert_eq!(pages.entry_bytes(), pages.recomputed_entry_bytes());
        assert_eq!(snapshot.entry_bytes(), snapshot.recomputed_entry_bytes());

        // Verify inline per-sub-page byte totals match exact recomputation on
        // both mutated pages and the CoW snapshot, with `page_bytes` unused.
        for (target, label) in [(&pages, "mutated"), (&snapshot, "snapshot")] {
            let live = target.live_pages.as_ref().expect("live pages");
            assert!(target.page_bytes.is_none(), "{label}");
            for (idx, entry) in live.iter().enumerate() {
                assert_eq!(
                    entry.bytes,
                    live_page_entry_bytes(&entry.page),
                    "{label} page {idx}"
                );
            }
        }
        // Remove rows across page boundaries and verify inline totals stay exact.
        for id in (0..1_024i64).step_by(3) {
            assert!(pages.remove(&key(id)).is_some());
        }
        let live = pages.live_pages.as_ref().expect("live pages");
        assert!(pages.page_bytes.is_none());
        for (idx, entry) in live.iter().enumerate() {
            assert_eq!(
                entry.bytes,
                live_page_entry_bytes(&entry.page),
                "after remove page {idx}"
            );
        }
        assert_eq!(pages.entry_bytes(), pages.recomputed_entry_bytes());
    }

    #[test]
    fn noop_update_preserves_shared_snapshot_page_and_page_bytes_arc() {
        let mut pages = RelationalRowPages::default();
        for id in 0..512i64 {
            pages.insert(
                key(id),
                RelationalRow::new(vec![
                    RelationalValue::BigInt(id),
                    RelationalValue::DoublePrecision(0.0),
                    RelationalValue::Text("stable".to_string()),
                ]),
            );
        }
        let snapshot = pages.clone();
        let total_pages = pages.page_count();
        assert_eq!(pages.shared_page_count(&snapshot), total_pages);
        assert!(pages.page_bytes.is_none());

        // Bit-identical single-row updates must leave every page and live directory shared.
        let prev = pages.insert(
            key(42),
            RelationalRow::new(vec![
                RelationalValue::BigInt(42),
                RelationalValue::DoublePrecision(0.0),
                RelationalValue::Text("stable".to_string()),
            ]),
        );
        assert!(prev.is_some());
        assert_eq!(pages.shared_page_count(&snapshot), total_pages);
        assert!(pages.page_bytes.is_none());
        assert!(pages
            .live_pages
            .as_ref()
            .unwrap()
            .shares_storage_with(snapshot.live_pages.as_ref().unwrap()));

        // Sign-bit difference (-0.0 vs +0.0) must NOT be treated as a no-op.
        pages.insert(
            key(42),
            RelationalRow::new(vec![
                RelationalValue::BigInt(42),
                RelationalValue::DoublePrecision(-0.0),
                RelationalValue::Text("stable".to_string()),
            ]),
        );
        assert_eq!(pages.shared_page_count(&snapshot), total_pages - 1);
        let updated = pages.get(&key(42)).unwrap();
        match &updated.values()[1] {
            RelationalValue::DoublePrecision(v) => {
                assert_eq!(v.to_bits(), (-0.0f64).to_bits());
            }
            other => panic!("unexpected value {other:?}"),
        }
        assert_eq!(pages.entry_bytes(), pages.recomputed_entry_bytes());
        assert_eq!(snapshot.entry_bytes(), snapshot.recomputed_entry_bytes());

        // Decimal scale difference (1.0 vs 1.00) must NOT be treated as a no-op
        // even though normalized Decimal PartialEq treats them as equal.
        let d_1_0 = hawdb_core::Decimal::new(10, 1).unwrap();
        let d_1_00 = hawdb_core::Decimal::new(100, 2).unwrap();
        assert_eq!(d_1_0, d_1_00);
        pages.insert(
            key(7),
            RelationalRow::new(vec![
                RelationalValue::BigInt(7),
                RelationalValue::Decimal(d_1_0),
                RelationalValue::Text("dec".to_string()),
            ]),
        );
        let dec_snap = pages.clone();
        let dec_pages = pages.page_count();
        pages.insert(
            key(7),
            RelationalRow::new(vec![
                RelationalValue::BigInt(7),
                RelationalValue::Decimal(d_1_00),
                RelationalValue::Text("dec".to_string()),
            ]),
        );
        assert_eq!(pages.shared_page_count(&dec_snap), dec_pages - 1);
        match &pages.get(&key(7)).unwrap().values()[1] {
            RelationalValue::Decimal(v) => {
                assert_eq!(v.coefficient(), 100);
                assert_eq!(v.scale(), 2);
            }
            other => panic!("unexpected value {other:?}"),
        }
        assert_eq!(pages.entry_bytes(), pages.recomputed_entry_bytes());
        assert_eq!(dec_snap.entry_bytes(), dec_snap.recomputed_entry_bytes());
    }

    #[test]
    fn shared_page_cow_clone_and_update_reuse_arc_keys() {
        assert_eq!(
            std::mem::size_of::<Arc<RelationalKey>>(),
            std::mem::size_of::<Arc<()>>()
        );
        let mut pages = RelationalRowPages::default();
        for id in 0..64i64 {
            pages.insert(key(id), row(id, "initial"));
        }
        let snapshot = pages.clone();
        // Updating one row detaches only its sub-page while sharing every
        // untouched sub-page and every Arc<RelationalKey> (including the updated key).
        let before_pages = pages.page_count();
        pages.insert(key(17), row(17, "updated"));
        assert_eq!(pages.shared_page_count(&snapshot), before_pages - 1);
        let live_dir = pages.live_pages.as_ref().unwrap();
        let snap_dir = snapshot.live_pages.as_ref().unwrap();
        for (live_sub, snap_sub) in live_dir.iter().zip(snap_dir.iter()) {
            for ((lk, _), (sk, _)) in live_sub.page.iter().zip(snap_sub.page.iter()) {
                assert!(Arc::ptr_eq(lk, sk));
            }
        }
        assert_eq!(pages.entry_bytes(), pages.recomputed_entry_bytes());
        assert_eq!(snapshot.entry_bytes(), snapshot.recomputed_entry_bytes());
    }

    #[test]
    fn replace_existing_preserves_key_and_accounts_bytes_across_live_and_paged_layouts() {
        // 1. Empty pages return None without mutating state.
        let mut empty = RelationalRowPages::default();
        assert!(empty.replace_existing(&key(1), row(1, "x")).is_none());
        assert_eq!(empty.len(), 0);
        assert_eq!(empty.entry_bytes(), 0);

        // 2. Live pages: missing returns None; bit-identical is no-op; updates
        //    grow/shrink accurately while keeping the existing Arc<RelationalKey>.
        let mut live = RelationalRowPages::default();
        for id in 0..64i64 {
            live.insert(key(id), row(id, "init"));
        }
        assert!(live.replace_existing(&key(999), row(999, "miss")).is_none());
        let snap = live.clone();
        assert_eq!(
            live.replace_existing(&key(17), row(17, "init")).unwrap(),
            row(17, "init")
        );
        assert_eq!(live.shared_page_count(&snap), live.page_count());

        let prev = live
            .replace_existing(&key(17), row(17, &"long".repeat(32)))
            .unwrap();
        assert_eq!(prev, row(17, "init"));
        assert_eq!(live.get(&key(17)), Some(&row(17, &"long".repeat(32))));
        assert_eq!(live.entry_bytes(), live.recomputed_entry_bytes());
        let live_dir = live.live_pages.as_ref().unwrap();
        let snap_dir = snap.live_pages.as_ref().unwrap();
        for (live_sub, snap_sub) in live_dir.iter().zip(snap_dir.iter()) {
            for ((lk, _), (sk, _)) in live_sub.page.iter().zip(snap_sub.page.iter()) {
                assert!(Arc::ptr_eq(lk, sk));
            }
        }
        live.replace_existing(&key(17), row(17, "s")).unwrap();
        assert_eq!(live.get(&key(17)), Some(&row(17, "s")));
        assert_eq!(live.entry_bytes(), live.recomputed_entry_bytes());

        // 3. Materialized pages: same contract after forcing `pages` layout.
        let mut paged = live;
        paged.materialize_checkpoint_pages();
        assert!(paged.live_pages.is_none());
        assert!(paged
            .replace_existing(&key(999), row(999, "miss"))
            .is_none());
        let paged_snap = paged.clone();
        assert_eq!(
            paged.replace_existing(&key(17), row(17, "s")).unwrap(),
            row(17, "s")
        );
        assert_eq!(paged.shared_page_count(&paged_snap), paged.page_count());
        let prev = paged
            .replace_existing(&key(17), row(17, &"paged".repeat(24)))
            .unwrap();
        assert_eq!(prev, row(17, "s"));
        assert_eq!(paged.get(&key(17)), Some(&row(17, &"paged".repeat(24))));
        assert_eq!(paged.entry_bytes(), paged.recomputed_entry_bytes());
        paged.replace_existing(&key(17), row(17, "z")).unwrap();
        assert_eq!(paged.get(&key(17)), Some(&row(17, "z")));
        assert_eq!(paged.entry_bytes(), paged.recomputed_entry_bytes());
    }

    #[test]
    fn update_detaches_only_one_live_bucket_and_one_subpage() {
        let mut pages = RelationalRowPages::default();
        let span = (LIVE_ROW_BUCKET_PAGES * LIVE_ROW_SUBPAGE_MAX_ENTRIES) as i64;
        for id in 0..4 * span {
            pages.insert(key(id), row(id, "old"));
        }
        let snapshot = pages.clone();
        assert_eq!(
            pages.replace_existing(&key(span), row(span, "new")),
            Some(row(span, "old"))
        );
        assert_eq!(
            pages.shared_page_count(&snapshot),
            snapshot.page_count() - 1
        );
        let before = &snapshot.live_pages.as_ref().unwrap().buckets;
        let after = &pages.live_pages.as_ref().unwrap().buckets;
        assert_eq!((before.len(), after.len()), (4, 4));
        for (i, (a, b)) in before.iter().zip(after).enumerate() {
            assert_eq!(a.shares_storage_with(b), i != 1);
        }
        assert_eq!(pages.get(&key(span)), Some(&row(span, "new")));
        assert_eq!(snapshot.get(&key(span)), Some(&row(span, "old")));
        for id in span..2 * span {
            assert!(pages.remove(&key(id)).is_some());
        }
        assert_eq!(pages.live_pages.as_ref().unwrap().buckets.len(), 3);
        assert_eq!(
            pages.first_key_after(Some(&key(span - 1))),
            Some(&key(2 * span))
        );
        assert_eq!(pages.entry_bytes(), pages.recomputed_entry_bytes());
        assert_eq!(snapshot.len(), 4 * span as usize);
    }

    #[test]
    fn live_pages_range_remove_empty_and_materialize_checkpoint_parity() {
        use std::ops::Bound;
        let mut pages = RelationalRowPages::default();
        let mut model = BTreeMap::new();
        for i in (0..1200i64).rev() {
            let k = key(i * 2);
            let r = row(i * 2, &format!("v{i}"));
            pages.insert(k.clone(), r.clone());
            model.insert(k, r);
        }
        assert!(pages.live_pages.as_ref().unwrap().buckets.len() > 1);
        // Verify range forward & reverse parity across sub-page boundaries.
        for (lo, hi) in [
            (Bound::Excluded(key(85)), Bound::Included(key(2240))),
            (Bound::Included(key(2200)), Bound::Included(key(180))),
            (Bound::Unbounded, Bound::Unbounded),
            (Bound::Included(key(10)), Bound::Included(key(180))),
            (Bound::Excluded(key(10)), Bound::Excluded(key(180))),
            (Bound::Included(key(11)), Bound::Excluded(key(12))),
            (Bound::Included(key(200)), Bound::Included(key(100))), // empty
        ] {
            let expected: Vec<_> = match (&lo, &hi) {
                (Bound::Included(a), Bound::Included(b)) if a > b => Vec::new(),
                _ => model.range((lo.clone(), hi.clone())).collect(),
            };
            let got: Vec<_> = pages
                .range(Some(RelationalPrimaryKeyRange {
                    lower: lo.clone(),
                    upper: hi.clone(),
                }))
                .collect();
            assert_eq!(got, expected);
            let got_rev: Vec<_> = pages
                .range(Some(RelationalPrimaryKeyRange {
                    lower: lo,
                    upper: hi,
                }))
                .rev()
                .collect();
            let expected_rev: Vec<_> = expected.into_iter().rev().collect();
            assert_eq!(got_rev, expected_rev);
        }
        assert_eq!(pages.first_key_after(None), model.keys().next());
        for probe in [-1i64, 0, 15, 16, 398, 400, 1011, 2398, 2400] {
            let pk = key(probe);
            assert_eq!(
                pages.first_key_after(Some(&pk)),
                model
                    .range((Bound::Excluded(&pk), Bound::Unbounded))
                    .next()
                    .map(|(k, _)| k)
            );
        }

        // Materializing into checkpoint pages preserves exact rows & entry_bytes.
        let mut materialized = pages.clone();
        materialized.materialize_checkpoint_pages();
        assert!(materialized.live_pages.is_none());
        assert_eq!(
            materialized.iter().collect::<Vec<_>>(),
            pages.iter().collect::<Vec<_>>()
        );
        assert_eq!(materialized.entry_bytes(), pages.entry_bytes());
        assert_eq!(
            materialized.entry_bytes(),
            materialized.recomputed_entry_bytes()
        );
        // Mixed shared_page_count returns 0 cleanly (no panic).
        assert_eq!(materialized.shared_page_count(&pages), 0);

        // Removing every row shrinks live_pages cleanly back to 0.
        let peak_pages = pages.page_count();
        for i in 0..1200i64 {
            assert!(pages.remove(&key(i * 2)).is_some());
            if i == 100 {
                assert!(pages.page_count() < peak_pages);
            }
        }
        assert_eq!(pages.len(), 0);
        assert_eq!(pages.page_count(), 0);
        assert!(pages.live_pages.is_none());
        assert_eq!(pages.entry_bytes(), 0);
        assert_eq!(pages.first_key_after(None), None);
    }
}
