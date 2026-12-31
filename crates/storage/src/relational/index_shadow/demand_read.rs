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

use super::super::{RelationalIndexRangeScan, RelationalIndexScanDirection};
use super::{
    encode_relational_key, IndexPageId, RelationalIndexRootDescriptor, RelationalIndexShadowError,
    RelationalIndexShadowReader,
};
use crate::index_page::{
    IndexLeafEntryView, IndexLeafPostingView, IndexLeafView, IndexPageViewBody, InlineRowIdIter,
    VerifiedIndexPage,
};
use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroUsize};
use std::ops::Range;

#[cfg(test)]
use super::IndexLeafPosting;

#[cfg(test)]
mod posting_count_tests;

pub const DEFAULT_RELATIONAL_INDEX_READ_PAGES: usize = 256;
pub const DEFAULT_RELATIONAL_INDEX_READ_ROWS: usize = 4096;
pub const DEFAULT_RELATIONAL_INDEX_READ_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_RELATIONAL_INDEX_READ_TREE_HEIGHT: u32 = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalIndexReadLimits {
    /// Maximum logical index pages traversed, including cache hits.
    pub max_pages: NonZeroUsize,
    /// Maximum index rows visited.
    pub max_rows: NonZeroUsize,
    /// Maximum logical index bytes traversed, including cache hits.
    pub max_bytes: NonZeroUsize,
    /// Maximum bytes fetched from index files. A zero budget permits cache hits only.
    pub max_file_bytes: usize,
    pub max_tree_height: NonZeroU32,
}

impl Default for RelationalIndexReadLimits {
    fn default() -> Self {
        Self {
            max_pages: NonZeroUsize::new(DEFAULT_RELATIONAL_INDEX_READ_PAGES)
                .expect("default relational index page limit is non-zero"),
            max_rows: NonZeroUsize::new(DEFAULT_RELATIONAL_INDEX_READ_ROWS)
                .expect("default relational index row limit is non-zero"),
            max_bytes: NonZeroUsize::new(DEFAULT_RELATIONAL_INDEX_READ_BYTES)
                .expect("default relational index byte limit is non-zero"),
            max_file_bytes: DEFAULT_RELATIONAL_INDEX_READ_BYTES,
            max_tree_height: NonZeroU32::new(DEFAULT_RELATIONAL_INDEX_READ_TREE_HEIGHT)
                .expect("default relational index tree-height limit is non-zero"),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RelationalIndexReadReport {
    pub pages_read: usize,
    pub bytes_read: usize,
    /// Selected page slots fetched, excluding whole-object handle validation.
    pub file_pages_read: usize,
    /// All payload bytes fetched, including cold immutable handle validation.
    pub file_bytes_read: usize,
    pub cache_hits: usize,
    pub cache_misses: usize,
    pub cache_admission_rejections: usize,
    pub leaf_entries_visited: usize,
    pub matched_index_keys: usize,
    pub rows_visited: usize,
    pub stopped_early: bool,
}

/// Per-operation admission shared by nested reads; reports remain per-read.
pub(crate) trait IndexReadObserver {
    fn check_charge(&self, charge: IndexReadCharge) -> Result<(), IndexReadPreflightError>;
    fn set_budget_refusal(&self, refused: bool);
    fn charge(&self, charge: IndexReadCharge) -> Result<(), RelationalIndexShadowError>;
    fn file_budget(&self, requested: usize) -> Result<usize, RelationalIndexShadowError>;
}

/// Budget boundary scope that refused an authoritative index read charge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexReadBudgetScope {
    Statement,
    Transaction,
}

impl IndexReadBudgetScope {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Statement => "statement",
            Self::Transaction => "transaction",
        }
    }
}

/// Specific accounting dimension exhausted during an authoritative index read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexReadBudgetDimension {
    Pages,
    Rows,
    LogicalBytes,
    FileBytes,
}

impl IndexReadBudgetDimension {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Pages => "pages",
            Self::Rows => "rows",
            Self::LogicalBytes => "logical_bytes",
            Self::FileBytes => "file_bytes",
        }
    }
}

/// Structured context for an authoritative index read budget refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexReadBudgetExhausted {
    pub scope: IndexReadBudgetScope,
    pub dimension: IndexReadBudgetDimension,
    pub requested: usize,
    pub used: usize,
    pub limit: usize,
}

/// Only owner-budget preflight can certify refusal before an operation begins.
/// Closed owners, cancellation and accounting failures retain their own cause.
pub(crate) enum IndexReadPreflightError {
    Budget(IndexReadBudgetExhausted),
    Failed(RelationalIndexShadowError),
}

impl IndexReadPreflightError {
    pub(crate) fn into_error(self) -> RelationalIndexShadowError {
        match self {
            Self::Budget(exhausted) => RelationalIndexShadowError::Admission(format!(
                "authoritative relational index {} {} budget exhausted (requested={}, used={}, limit={})",
                exhausted.scope.as_str(),
                exhausted.dimension.as_str(),
                exhausted.requested,
                exhausted.used,
                exhausted.limit,
            )),
            Self::Failed(error) => error,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum IndexReadCharge {
    Page(usize),
    FileBytes(usize),
    LiveBytes(usize),
    Row,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct IndexReadAdmission<'a> {
    observer: Option<&'a dyn IndexReadObserver>,
    charge_rows: bool,
}

impl<'a> IndexReadAdmission<'a> {
    pub(crate) fn new(observer: &'a dyn IndexReadObserver) -> Self {
        Self {
            observer: Some(observer),
            charge_rows: true,
        }
    }

    pub(crate) fn without_rows(self) -> Self {
        Self {
            charge_rows: false,
            ..self
        }
    }

    pub(crate) fn charge(self, charge: IndexReadCharge) -> Result<(), RelationalIndexShadowError> {
        if matches!(charge, IndexReadCharge::Row) && !self.charge_rows {
            return Ok(());
        }
        self.set_budget_refusal(false);
        self.observer
            .map_or(Ok(()), |observer| observer.charge(charge))
    }

    pub(crate) fn check_charge(
        self,
        charge: IndexReadCharge,
    ) -> Result<(), IndexReadPreflightError> {
        if matches!(charge, IndexReadCharge::Row) && !self.charge_rows {
            return Ok(());
        }
        self.observer
            .map_or(Ok(()), |observer| observer.check_charge(charge))
    }

    pub(crate) fn set_budget_refusal(self, refused: bool) {
        if let Some(observer) = self.observer {
            observer.set_budget_refusal(refused);
        }
    }

    /// Check true owners before native positive envelopes can mask their cause.
    pub(crate) fn preflight_charge(
        self,
        charge: IndexReadCharge,
    ) -> Result<(), RelationalIndexShadowError> {
        self.set_budget_refusal(false);
        self.check_charge(charge).map_err(|error| {
            self.set_budget_refusal(matches!(error, IndexReadPreflightError::Budget(_)));
            error.into_error()
        })
    }

    /// Check true owner ledgers right before emitting a local traversal limit
    /// error (even when `charge_rows` is suppressed for merge de-duplication)
    /// so callers receive the owning scope (`statement` vs `transaction`) and
    /// exact dimension/usage counts.
    pub(crate) fn preflight_owner_budget(
        self,
        charge: IndexReadCharge,
    ) -> Result<(), RelationalIndexShadowError> {
        let Some(observer) = self.observer else {
            return Ok(());
        };
        observer.set_budget_refusal(false);
        observer.check_charge(charge).map_err(|error| {
            observer.set_budget_refusal(matches!(error, IndexReadPreflightError::Budget(_)));
            error.into_error()
        })
    }

    pub(crate) fn file_budget(self, requested: usize) -> Result<usize, RelationalIndexShadowError> {
        self.observer
            .map_or(Ok(requested), |observer| observer.file_budget(requested))
    }
}

impl RelationalIndexShadowReader {
    /// Returns the declared posting count for one complete logical index key.
    /// Covering indexes may have several physical keys with that prefix. The
    /// traversal reads matching leaves without visiting posting-chain pages or
    /// canonical rows. Inline locator bytes are decoded as part of the leaf page.
    /// Cold or evicted mounted handles additionally validate the whole immutable
    /// object; these physical bytes are admitted and included in the report.
    ///
    /// Page, logical-byte, file-byte and tree-height limits still apply, even
    /// for cache hits. The count may exceed the row-visit limit because no rows
    /// are visited. Partial keys are rejected. A count does not verify undecoded
    /// posting-chain structure; known reader poison is rejected.
    /// Callers must share these reads with their statement accounting and
    /// cancellation rather than treating each estimate as a new read budget.
    pub fn count_exact_postings(
        &self,
        table: &str,
        index: &str,
        key: &super::RelationalKey,
        limits: RelationalIndexReadLimits,
    ) -> Result<(u64, RelationalIndexReadReport), RelationalIndexShadowError> {
        self.count_exact_postings_admitted(table, index, key, limits, IndexReadAdmission::default())
    }

    pub(crate) fn count_exact_postings_admitted(
        &self,
        table: &str,
        index: &str,
        key: &super::RelationalKey,
        limits: RelationalIndexReadLimits,
        read_admission: IndexReadAdmission<'_>,
    ) -> Result<(u64, RelationalIndexReadReport), RelationalIndexShadowError> {
        self.check_not_poisoned()?;
        let descriptor = self.root_descriptor(table, index)?;
        let width = descriptor.statistics.leading_prefixes.len();
        if width == 0 || key.0.len() != width {
            return Err(RelationalIndexShadowError::Admission(format!(
                "index posting count requires {width} complete key components, received {}",
                key.0.len()
            )));
        }
        let encoded = self.encode_lookup_key(key)?;
        let mut context = ReadContext::new_admitted(self, limits, read_admission);
        let root = context.read_root(descriptor)?;
        let mut rows = 0_u64;
        context.visit_prefix_subtree(
            root.child,
            root.height,
            None,
            &encoded,
            &mut |context, entry| {
                rows = rows
                    .checked_add(entry.posting.row_count())
                    .ok_or_else(|| context.corrupt("index posting count overflow"))?;
                // Ordinary indexes have one physical key per complete logical key.
                Ok(if entry.key.len() == encoded.len() {
                    VisitOutcome::PastPrefix
                } else {
                    VisitOutcome::Continue
                })
            },
        )?;
        Ok((rows, context.report))
    }

    /// Visits the postings for one complete encoded index key.
    ///
    /// Values observed by `visit` are provisional until this method returns
    /// `Ok`; callers must discard them when traversal fails. Returning
    /// `false` stops further logical posting-chain traversal. Cold mounted handle
    /// validation may already have fetched those bytes under the file budget.
    pub fn visit_exact_postings(
        &self,
        table: &str,
        index: &str,
        key: &super::RelationalKey,
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&super::RelationalKey) -> bool,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        self.visit_exact_postings_admitted(
            table,
            index,
            key,
            limits,
            visit,
            IndexReadAdmission::default(),
        )
    }

    pub(crate) fn visit_exact_postings_admitted(
        &self,
        table: &str,
        index: &str,
        key: &super::RelationalKey,
        limits: RelationalIndexReadLimits,
        mut visit: impl FnMut(&super::RelationalKey) -> bool,
        read_admission: IndexReadAdmission<'_>,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        let descriptor = self.root_descriptor(table, index)?.clone();
        let encoded = self.encode_lookup_key(key)?;
        let mut context = ReadContext::new_admitted(self, limits, read_admission);
        let outcome = context.visit_exact_posting(&descriptor, &encoded, &mut visit)?;
        context.report.stopped_early = outcome == VisitOutcome::Stopped;
        Ok(context.report)
    }

    /// Visits postings whose complete index key has the supplied leading
    /// relational-key prefix. Traversal decodes root-to-leaf paths and selected
    /// posting pages, leaving unrelated subtrees undecoded. Cold mounted handles
    /// additionally validate the whole immutable object under the file budget;
    /// the report includes those physical bytes.
    ///
    /// Values observed by `visit` are provisional until this method returns
    /// `Ok`; callers must discard them on error.
    pub fn visit_prefix_postings(
        &self,
        table: &str,
        index: &str,
        prefix: &super::RelationalKey,
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&super::RelationalKey) -> bool,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        self.visit_prefix_postings_admitted(
            table,
            index,
            prefix,
            limits,
            visit,
            IndexReadAdmission::default(),
        )
    }

    pub(crate) fn visit_prefix_postings_admitted(
        &self,
        table: &str,
        index: &str,
        prefix: &super::RelationalKey,
        limits: RelationalIndexReadLimits,
        mut visit: impl FnMut(&super::RelationalKey) -> bool,
        read_admission: IndexReadAdmission<'_>,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        self.visit_prefix_entries_admitted(
            table,
            index,
            prefix,
            limits,
            |_, primary_key| visit(primary_key),
            read_admission,
        )
    }

    /// Visits ordered `(index_key, primary_key)` entries whose complete index
    /// key has the supplied leading relational-key prefix.
    ///
    /// Values observed by `visit` are provisional until this method returns
    /// `Ok`; callers must discard them on error.
    pub fn visit_prefix_entries(
        &self,
        table: &str,
        index: &str,
        prefix: &super::RelationalKey,
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&super::RelationalKey, &super::RelationalKey) -> bool,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        self.visit_prefix_entries_admitted(
            table,
            index,
            prefix,
            limits,
            visit,
            IndexReadAdmission::default(),
        )
    }

    pub(crate) fn visit_prefix_entries_admitted(
        &self,
        table: &str,
        index: &str,
        prefix: &super::RelationalKey,
        limits: RelationalIndexReadLimits,
        mut visit: impl FnMut(&super::RelationalKey, &super::RelationalKey) -> bool,
        read_admission: IndexReadAdmission<'_>,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        let descriptor = self.root_descriptor(table, index)?.clone();
        let encoded = self.encode_lookup_key(prefix)?;
        let mut context = ReadContext::new_admitted(self, limits, read_admission);
        let root = context.read_root(&descriptor)?;
        let outcome =
            context.visit_prefix_postings(root.child, root.height, None, &encoded, &mut visit)?;
        context.report.stopped_early = outcome == VisitOutcome::Stopped;
        Ok(context.report)
    }

    /// Visits entries for a deduplicated set of equally wide index-key
    /// prefixes under one immutable root read, cache scope, and read budget.
    ///
    /// Values observed by `visit` are provisional until this method returns
    /// `Ok`; callers must discard them on error. The first callback argument
    /// identifies the requested prefix that selected the entry.
    pub fn visit_prefix_entries_many(
        &self,
        table: &str,
        index: &str,
        prefixes: &[super::RelationalKey],
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&super::RelationalKey, &super::RelationalKey, &super::RelationalKey) -> bool,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        self.visit_prefix_entries_many_admitted(
            table,
            index,
            prefixes,
            limits,
            visit,
            IndexReadAdmission::default(),
        )
    }

    pub(crate) fn visit_prefix_entries_many_admitted(
        &self,
        table: &str,
        index: &str,
        prefixes: &[super::RelationalKey],
        limits: RelationalIndexReadLimits,
        mut visit: impl FnMut(
            &super::RelationalKey,
            &super::RelationalKey,
            &super::RelationalKey,
        ) -> bool,
        read_admission: IndexReadAdmission<'_>,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        let mut encoded_prefixes = BTreeMap::new();
        let mut prefix_width = None;
        for prefix in prefixes {
            if let Some(width) = prefix_width {
                if width != prefix.0.len() {
                    return Err(RelationalIndexShadowError::Admission(
                        "batch index prefixes must have one common key width".to_string(),
                    ));
                }
            } else {
                prefix_width = Some(prefix.0.len());
            }
            encoded_prefixes
                .entry(self.encode_lookup_key(prefix)?)
                .or_insert(prefix);
        }
        if encoded_prefixes.is_empty() {
            return Ok(RelationalIndexReadReport::default());
        }

        let descriptor = self.root_descriptor(table, index)?.clone();
        let mut context = ReadContext::new_admitted(self, limits, read_admission);
        let root = context.read_root(&descriptor)?;
        for (encoded_prefix, prefix) in encoded_prefixes {
            let outcome = context.visit_prefix_postings(
                root.child,
                root.height,
                None,
                &encoded_prefix,
                &mut |index_key, primary_key| visit(prefix, index_key, primary_key),
            )?;
            if outcome == VisitOutcome::Stopped {
                context.report.stopped_early = true;
                break;
            }
        }
        Ok(context.report)
    }

    /// Visits an ordered exclusive range within one leading index-key prefix.
    pub fn visit_range_entries(
        &self,
        table: &str,
        index: &str,
        scan: &RelationalIndexRangeScan,
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&super::RelationalKey, &super::RelationalKey) -> bool,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        self.visit_range_entries_admitted(
            table,
            index,
            scan,
            limits,
            visit,
            IndexReadAdmission::default(),
        )
    }

    pub(crate) fn visit_range_entries_admitted(
        &self,
        table: &str,
        index: &str,
        scan: &RelationalIndexRangeScan,
        limits: RelationalIndexReadLimits,
        mut visit: impl FnMut(&super::RelationalKey, &super::RelationalKey) -> bool,
        read_admission: IndexReadAdmission<'_>,
    ) -> Result<RelationalIndexReadReport, RelationalIndexShadowError> {
        let descriptor = self.root_descriptor(table, index)?.clone();
        let bounds = scan.encoded_bounds(|key| self.encode_lookup_key(key))?;
        let mut context = ReadContext::new_admitted(self, limits, read_admission);
        let root = context.read_root(&descriptor)?;
        let outcome = if bounds.empty {
            VisitOutcome::Continue
        } else {
            context.visit_range_subtree(
                root.child,
                root.height,
                None,
                &bounds,
                scan.direction,
                &mut visit,
            )?
        };
        context.report.stopped_early = outcome == VisitOutcome::Stopped;
        Ok(context.report)
    }

    fn root_descriptor(
        &self,
        table: &str,
        index: &str,
    ) -> Result<&RelationalIndexRootDescriptor, RelationalIndexShadowError> {
        self.manifest()
            .root(table, index)
            .ok_or_else(|| RelationalIndexShadowError::MissingIndex {
                table: table.to_string(),
                index: index.to_string(),
            })
    }

    fn encode_lookup_key(
        &self,
        key: &super::RelationalKey,
    ) -> Result<Vec<u8>, RelationalIndexShadowError> {
        let encoded = encode_relational_key(key).map_err(|error| match error {
            RelationalIndexShadowError::Corrupt(message) => RelationalIndexShadowError::Admission(
                format!("relational index lookup key is not encodable: {message}"),
            ),
            error => error,
        })?;
        if encoded.len() > self.config.page_limits.max_key_bytes.get() {
            return Err(RelationalIndexShadowError::Admission(format!(
                "relational index lookup key contains {} encoded bytes, exceeding limit {}",
                encoded.len(),
                self.config.page_limits.max_key_bytes
            )));
        }
        Ok(encoded)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VisitOutcome {
    Continue,
    PastPrefix,
    Stopped,
}

enum BufferedPosting {
    Inline { count: usize, data: Range<usize> },
    Page { first: IndexPageId, total_rows: u64 },
}

/// Reusable contiguous byte slab backing buffered leaf entries so leaf scans
/// allocate `O(1)` buffers while still dropping the `SegmentCache` page pin
/// before invoking caller callbacks.
#[derive(Default)]
struct BufferedLeafEntries {
    bytes: Vec<u8>,
    entries: Vec<(Range<usize>, BufferedPosting)>,
}

impl BufferedLeafEntries {
    const fn new() -> Self {
        Self {
            bytes: Vec::new(),
            entries: Vec::new(),
        }
    }

    fn clear(&mut self) {
        self.bytes.clear();
        self.entries.clear();
    }

    fn push_entry(&mut self, entry: IndexLeafEntryView<'_>) {
        let key_start = self.bytes.len();
        self.bytes.extend_from_slice(entry.key);
        let key_range = key_start..self.bytes.len();
        let posting = match entry.posting {
            IndexLeafPostingView::Inline { count, data } => {
                let data_start = self.bytes.len();
                self.bytes.extend_from_slice(data);
                BufferedPosting::Inline {
                    count,
                    data: data_start..self.bytes.len(),
                }
            }
            IndexLeafPostingView::Page { first, total_rows } => {
                BufferedPosting::Page { first, total_rows }
            }
        };
        self.entries.push((key_range, posting));
    }
}

/// Reusable contiguous slab backing row locators copied out of one overflow
/// posting page before dropping its `SegmentCache` pin.
#[derive(Default)]
struct PostingRowsSlab {
    bytes: Vec<u8>,
    offsets: Vec<Range<usize>>,
    previous_last: Vec<u8>,
    has_previous_last: bool,
}

impl PostingRowsSlab {
    const fn new() -> Self {
        Self {
            bytes: Vec::new(),
            offsets: Vec::new(),
            previous_last: Vec::new(),
            has_previous_last: false,
        }
    }

    fn clear_page(&mut self) {
        self.bytes.clear();
        self.offsets.clear();
    }

    fn reset_chain(&mut self) {
        self.clear_page();
        self.previous_last.clear();
        self.has_previous_last = false;
    }

    fn push_row(&mut self, row_id: &[u8]) {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(row_id);
        self.offsets.push(start..self.bytes.len());
    }
}

/// Contiguous buffer for selected interior child upper bounds so descending an
/// interior page performs at most 2 allocations instead of `1 + fanout`.
struct BufferedChildren {
    bytes: Vec<u8>,
    entries: Vec<(IndexPageId, Range<usize>)>,
}

impl BufferedChildren {
    fn with_capacity(child_count: usize) -> Self {
        Self {
            bytes: Vec::new(),
            entries: Vec::with_capacity(child_count),
        }
    }

    fn push(&mut self, child: IndexPageId, upper_bound: &[u8]) {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(upper_bound);
        self.entries.push((child, start..self.bytes.len()));
    }
}

struct ReadContext<'a> {
    reader: &'a RelationalIndexShadowReader,
    read_admission: IndexReadAdmission<'a>,
    limits: RelationalIndexReadLimits,
    report: RelationalIndexReadReport,
    leaf_slab: BufferedLeafEntries,
    posting_slab: PostingRowsSlab,
    upper_bound_buf: Vec<u8>,
    exact_inline_buf: Vec<u8>,
}

impl<'a> ReadContext<'a> {
    #[cfg(test)]
    const fn new(
        reader: &'a RelationalIndexShadowReader,
        limits: RelationalIndexReadLimits,
    ) -> Self {
        Self::new_admitted(
            reader,
            limits,
            IndexReadAdmission {
                observer: None,
                charge_rows: false,
            },
        )
    }

    const fn new_admitted(
        reader: &'a RelationalIndexShadowReader,
        limits: RelationalIndexReadLimits,
        read_admission: IndexReadAdmission<'a>,
    ) -> Self {
        Self {
            reader,
            read_admission,
            limits,
            report: RelationalIndexReadReport {
                pages_read: 0,
                bytes_read: 0,
                file_pages_read: 0,
                file_bytes_read: 0,
                cache_hits: 0,
                cache_misses: 0,
                cache_admission_rejections: 0,
                leaf_entries_visited: 0,
                matched_index_keys: 0,
                rows_visited: 0,
                stopped_early: false,
            },
            leaf_slab: BufferedLeafEntries::new(),
            posting_slab: PostingRowsSlab::new(),
            upper_bound_buf: Vec::new(),
            exact_inline_buf: Vec::new(),
        }
    }

    #[cfg(test)]
    fn find_exact_posting(
        &mut self,
        descriptor: &RelationalIndexRootDescriptor,
        encoded: &[u8],
    ) -> Result<Option<IndexLeafPosting>, RelationalIndexShadowError> {
        let root = self.read_root(descriptor)?;
        let Some(leaf_page) = self.find_leaf(root.child, root.height, encoded)? else {
            return Ok(None);
        };
        let IndexPageViewBody::Leaf(leaf) = leaf_page.view().body() else {
            return Err(self.corrupt("index traversal ended on a non-leaf page"));
        };
        let (position, comparisons) = leaf.binary_search_key(encoded);
        self.report.leaf_entries_visited = self
            .report
            .leaf_entries_visited
            .checked_add(comparisons)
            .ok_or_else(|| self.admission("leaf-entry counter overflow"))?;
        Ok(position.ok().map(|position| {
            self.report.matched_index_keys = 1;
            leaf.entry_at(position).posting.to_owned_posting()
        }))
    }

    fn visit_exact_posting(
        &mut self,
        descriptor: &RelationalIndexRootDescriptor,
        encoded: &[u8],
        visit: &mut impl FnMut(&super::RelationalKey) -> bool,
    ) -> Result<VisitOutcome, RelationalIndexShadowError> {
        let root = self.read_root(descriptor)?;
        let Some(leaf_page) = self.find_leaf(root.child, root.height, encoded)? else {
            return Ok(VisitOutcome::Continue);
        };
        let IndexPageViewBody::Leaf(leaf) = leaf_page.view().body() else {
            return Err(self.corrupt("index traversal ended on a non-leaf page"));
        };
        let (position, comparisons) = leaf.binary_search_key(encoded);
        self.report.leaf_entries_visited = self
            .report
            .leaf_entries_visited
            .checked_add(comparisons)
            .ok_or_else(|| self.admission("leaf-entry counter overflow"))?;
        let Ok(position) = position else {
            return Ok(VisitOutcome::Continue);
        };
        self.report.matched_index_keys = 1;
        // Extract only the matched entry into the reusable buffer and drop the
        // SegmentCache pin before invoking the caller's row callback or reading
        // posting pages, so shared row/index cache capacity is never reduced.
        let posting = match leaf.entry_at(position).posting {
            IndexLeafPostingView::Inline { count, data } => {
                self.exact_inline_buf.clear();
                self.exact_inline_buf.extend_from_slice(data);
                BufferedPosting::Inline {
                    count,
                    data: 0..self.exact_inline_buf.len(),
                }
            }
            IndexLeafPostingView::Page { first, total_rows } => {
                BufferedPosting::Page { first, total_rows }
            }
        };
        drop(leaf_page);
        let buf = std::mem::take(&mut self.exact_inline_buf);
        let outcome = self.visit_buffered_posting(&buf, &posting, visit);
        self.exact_inline_buf = buf;
        outcome
    }

    fn read_root(
        &mut self,
        descriptor: &RelationalIndexRootDescriptor,
    ) -> Result<crate::index_page::IndexRootPage, RelationalIndexShadowError> {
        if descriptor.height > self.limits.max_tree_height.get() {
            return Err(self.admission(format!(
                "index tree height {} exceeds read limit {}",
                descriptor.height, self.limits.max_tree_height
            )));
        }
        let page = self.read_page(descriptor.root_page_id)?;
        let Some(root) = page.root() else {
            return Err(self.corrupt("manifest root descriptor references a non-root page"));
        };
        if root.identity != descriptor.identity
            || root.schema_digest != descriptor.schema_digest
            || root.height != descriptor.height
        {
            return Err(self.corrupt("root page disagrees with its manifest descriptor"));
        }
        Ok(root.clone())
    }

    fn find_leaf(
        &mut self,
        mut page_id: IndexPageId,
        mut height: u32,
        key: &[u8],
    ) -> Result<Option<VerifiedIndexPage>, RelationalIndexShadowError> {
        let mut has_expected = false;
        while height > 1 {
            let page = self.read_page(page_id)?;
            if has_expected {
                self.validate_page_upper_bound(&page, &self.upper_bound_buf)?;
            }
            let IndexPageViewBody::Interior(interior) = page.view().body() else {
                return Err(self.corrupt("index traversal expected an interior page"));
            };
            let position = interior.partition_point(|upper_bound| upper_bound < key);
            if position >= interior.len() {
                return Ok(None);
            }
            let (upper_bound, child) = interior.entry_at(position);
            page_id = child;
            self.upper_bound_buf.clear();
            self.upper_bound_buf.extend_from_slice(upper_bound);
            has_expected = true;
            height -= 1;
        }
        let page = self.read_page(page_id)?;
        if has_expected {
            self.validate_page_upper_bound(&page, &self.upper_bound_buf)?;
        }
        Ok(Some(page))
    }

    fn visit_prefix_subtree(
        &mut self,
        page_id: IndexPageId,
        height: u32,
        expected_upper_bound: Option<&[u8]>,
        prefix: &[u8],
        visit: &mut impl FnMut(
            &mut Self,
            IndexLeafEntryView<'_>,
        ) -> Result<VisitOutcome, RelationalIndexShadowError>,
    ) -> Result<VisitOutcome, RelationalIndexShadowError> {
        let page = self.read_page(page_id)?;
        if let Some(expected) = expected_upper_bound {
            self.validate_page_upper_bound(&page, expected)?;
        }
        if height == 1 {
            let IndexPageViewBody::Leaf(leaf) = page.view().body() else {
                return Err(self.corrupt("index traversal expected a leaf page"));
            };
            return self.visit_leaf_prefix(leaf, prefix, visit);
        }
        let children = {
            let IndexPageViewBody::Interior(interior) = page.view().body() else {
                return Err(self.corrupt("index traversal expected an interior page"));
            };
            let start = interior.partition_point(|upper_bound| upper_bound < prefix);
            let mut selected =
                BufferedChildren::with_capacity(interior.len().saturating_sub(start));
            for ordinal in start..interior.len() {
                let (upper_bound, child) = interior.entry_at(ordinal);
                selected.push(child, upper_bound);
            }
            selected
        };
        // Release the interior page pin before descending so cache capacity
        // needs at most one active pin during tree descent.
        drop(page);
        for (child, upper_bound) in children.entries {
            match self.visit_prefix_subtree(
                child,
                height - 1,
                Some(&children.bytes[upper_bound]),
                prefix,
                visit,
            )? {
                VisitOutcome::Continue => {}
                outcome => return Ok(outcome),
            }
        }
        Ok(VisitOutcome::Continue)
    }

    fn visit_prefix_postings(
        &mut self,
        page_id: IndexPageId,
        height: u32,
        expected_upper_bound: Option<&[u8]>,
        prefix: &[u8],
        visit: &mut dyn FnMut(&super::RelationalKey, &super::RelationalKey) -> bool,
    ) -> Result<VisitOutcome, RelationalIndexShadowError> {
        let page = self.read_page(page_id)?;
        if let Some(expected) = expected_upper_bound {
            self.validate_page_upper_bound(&page, expected)?;
        }
        if height == 1 {
            self.leaf_slab.clear();
            let saw_past_prefix = {
                let IndexPageViewBody::Leaf(leaf) = page.view().body() else {
                    return Err(self.corrupt("index traversal expected a leaf page"));
                };
                let start = leaf.partition_point(|key| key < prefix);
                let mut past = false;
                for ordinal in start..leaf.len() {
                    let entry = leaf.entry_at(ordinal);
                    if !entry.key.starts_with(prefix) {
                        past = true;
                        break;
                    }
                    self.leaf_slab.push_entry(entry);
                }
                past
            };
            // Release the leaf page pin before invoking callbacks or reading
            // posting chains so shared SegmentCache capacity remains unpinned.
            drop(page);
            let mut slab = std::mem::take(&mut self.leaf_slab);
            let outcome = self.visit_buffered_leaf_entries(&slab, visit);
            slab.clear();
            self.leaf_slab = slab;
            if outcome? == VisitOutcome::Stopped {
                return Ok(VisitOutcome::Stopped);
            }
            if saw_past_prefix {
                self.report.leaf_entries_visited = self
                    .report
                    .leaf_entries_visited
                    .checked_add(1)
                    .ok_or_else(|| self.admission("leaf-entry counter overflow"))?;
                return Ok(VisitOutcome::PastPrefix);
            }
            return Ok(VisitOutcome::Continue);
        }
        let children = {
            let IndexPageViewBody::Interior(interior) = page.view().body() else {
                return Err(self.corrupt("index traversal expected an interior page"));
            };
            let start = interior.partition_point(|upper_bound| upper_bound < prefix);
            let mut selected =
                BufferedChildren::with_capacity(interior.len().saturating_sub(start));
            for ordinal in start..interior.len() {
                let (upper_bound, child) = interior.entry_at(ordinal);
                selected.push(child, upper_bound);
            }
            selected
        };
        drop(page);
        for (child, upper_bound) in children.entries {
            match self.visit_prefix_postings(
                child,
                height - 1,
                Some(&children.bytes[upper_bound]),
                prefix,
                visit,
            )? {
                VisitOutcome::Continue => {}
                outcome => return Ok(outcome),
            }
        }
        Ok(VisitOutcome::Continue)
    }

    fn visit_range_subtree(
        &mut self,
        page_id: IndexPageId,
        height: u32,
        expected_upper_bound: Option<&[u8]>,
        bounds: &super::super::EncodedRelationalIndexRange,
        direction: RelationalIndexScanDirection,
        visit: &mut dyn FnMut(&super::RelationalKey, &super::RelationalKey) -> bool,
    ) -> Result<VisitOutcome, RelationalIndexShadowError> {
        let page = self.read_page(page_id)?;
        if let Some(expected) = expected_upper_bound {
            self.validate_page_upper_bound(&page, expected)?;
        }
        if height == 1 {
            self.leaf_slab.clear();
            let past = {
                let IndexPageViewBody::Leaf(leaf) = page.view().body() else {
                    return Err(self.corrupt("index traversal expected a leaf page"));
                };
                let start = leaf.partition_point(|key| bounds.before(key));
                let end = leaf.partition_point(|key| !bounds.after(key));
                let count = end.saturating_sub(start);
                for offset in 0..count {
                    let ordinal = match direction {
                        RelationalIndexScanDirection::Forward => start + offset,
                        RelationalIndexScanDirection::Backward => end - 1 - offset,
                    };
                    self.leaf_slab.push_entry(leaf.entry_at(ordinal));
                }
                match direction {
                    RelationalIndexScanDirection::Forward => end < leaf.len(),
                    RelationalIndexScanDirection::Backward => start > 0,
                }
            };
            // Release the leaf page pin before invoking callbacks or reading
            // posting chains so shared SegmentCache capacity remains unpinned.
            drop(page);
            let mut slab = std::mem::take(&mut self.leaf_slab);
            let outcome = self.visit_buffered_leaf_entries(&slab, visit);
            slab.clear();
            self.leaf_slab = slab;
            if outcome? == VisitOutcome::Stopped {
                return Ok(VisitOutcome::Stopped);
            }
            return Ok(if past {
                VisitOutcome::PastPrefix
            } else {
                VisitOutcome::Continue
            });
        }
        let children = {
            let IndexPageViewBody::Interior(interior) = page.view().body() else {
                return Err(self.corrupt("index traversal expected an interior page"));
            };
            let start = interior.partition_point(|upper_bound| bounds.before(upper_bound));
            let end = bounds.upper.as_ref().map_or(interior.len(), |upper| {
                interior
                    .partition_point(|upper_bound| upper_bound < upper.as_slice())
                    .saturating_add(1)
                    .min(interior.len())
            });
            let count = end.saturating_sub(start);
            let mut selected = BufferedChildren::with_capacity(count);
            for offset in 0..count {
                let ordinal = match direction {
                    RelationalIndexScanDirection::Forward => start + offset,
                    RelationalIndexScanDirection::Backward => end - 1 - offset,
                };
                let (upper_bound, child) = interior.entry_at(ordinal);
                selected.push(child, upper_bound);
            }
            selected
        };
        drop(page);
        for (child, upper_bound) in children.entries {
            match self.visit_range_subtree(
                child,
                height - 1,
                Some(&children.bytes[upper_bound]),
                bounds,
                direction,
                visit,
            )? {
                VisitOutcome::Continue => {}
                outcome => return Ok(outcome),
            }
        }
        Ok(VisitOutcome::Continue)
    }

    fn validate_page_upper_bound(
        &self,
        page: &VerifiedIndexPage,
        expected: &[u8],
    ) -> Result<(), RelationalIndexShadowError> {
        if page.last_upper_bound() != Some(expected) {
            return Err(self.corrupt("parent separator disagrees with child page upper bound"));
        }
        Ok(())
    }

    fn visit_leaf_prefix(
        &mut self,
        leaf: IndexLeafView<'_>,
        prefix: &[u8],
        visit: &mut impl FnMut(
            &mut Self,
            IndexLeafEntryView<'_>,
        ) -> Result<VisitOutcome, RelationalIndexShadowError>,
    ) -> Result<VisitOutcome, RelationalIndexShadowError> {
        let start = leaf.partition_point(|key| key < prefix);
        for ordinal in start..leaf.len() {
            let entry = leaf.entry_at(ordinal);
            self.report.leaf_entries_visited = self
                .report
                .leaf_entries_visited
                .checked_add(1)
                .ok_or_else(|| self.admission("leaf-entry counter overflow"))?;
            if !entry.key.starts_with(prefix) {
                return Ok(VisitOutcome::PastPrefix);
            }
            self.report.matched_index_keys = self
                .report
                .matched_index_keys
                .checked_add(1)
                .ok_or_else(|| self.admission("matched-key counter overflow"))?;
            match visit(self, entry)? {
                VisitOutcome::Continue => {}
                outcome => return Ok(outcome),
            }
        }
        Ok(VisitOutcome::Continue)
    }

    fn visit_buffered_leaf_entries(
        &mut self,
        slab: &BufferedLeafEntries,
        visit: &mut dyn FnMut(&super::RelationalKey, &super::RelationalKey) -> bool,
    ) -> Result<VisitOutcome, RelationalIndexShadowError> {
        for (key_range, posting) in &slab.entries {
            self.report.leaf_entries_visited = self
                .report
                .leaf_entries_visited
                .checked_add(1)
                .ok_or_else(|| self.admission("leaf-entry counter overflow"))?;
            self.report.matched_index_keys = self
                .report
                .matched_index_keys
                .checked_add(1)
                .ok_or_else(|| self.admission("matched-key counter overflow"))?;
            let index_key = decode_relational_key(&slab.bytes[key_range.clone()])
                .inspect_err(|_| self.reader.poison())?;
            if self.visit_buffered_posting(&slab.bytes, posting, &mut |primary_key| {
                visit(&index_key, primary_key)
            })? == VisitOutcome::Stopped
            {
                return Ok(VisitOutcome::Stopped);
            }
        }
        Ok(VisitOutcome::Continue)
    }

    fn visit_buffered_posting(
        &mut self,
        bytes: &[u8],
        posting: &BufferedPosting,
        visit: &mut impl FnMut(&super::RelationalKey) -> bool,
    ) -> Result<VisitOutcome, RelationalIndexShadowError> {
        match posting {
            BufferedPosting::Inline { count, data } => {
                for row_id in InlineRowIdIter::new(*count, &bytes[data.clone()]) {
                    if !self.visit_row(row_id, visit)? {
                        return Ok(VisitOutcome::Stopped);
                    }
                }
            }
            BufferedPosting::Page { first, total_rows } => {
                return self.visit_posting_chain(*first, *total_rows, visit);
            }
        }
        Ok(VisitOutcome::Continue)
    }

    fn visit_posting_chain(
        &mut self,
        first: IndexPageId,
        total_rows: u64,
        visit: &mut impl FnMut(&super::RelationalKey) -> bool,
    ) -> Result<VisitOutcome, RelationalIndexShadowError> {
        let mut next = Some(first);
        let mut remaining = total_rows;
        let mut slab = std::mem::take(&mut self.posting_slab);
        slab.reset_chain();
        let outcome = (|| -> Result<VisitOutcome, RelationalIndexShadowError> {
            while let Some(page_id) = next {
                slab.clear_page();
                let following = {
                    let page = self.read_page(page_id)?;
                    let IndexPageViewBody::Posting(posting) = page.view().body() else {
                        return Err(self.corrupt("posting reference points to a non-posting page"));
                    };
                    let following = posting.next();
                    let row_count = u64::try_from(posting.len())
                        .map_err(|_| self.corrupt("posting row count does not fit u64"))?;
                    if row_count > remaining {
                        return Err(self.corrupt("posting chain exceeds its declared cardinality"));
                    }
                    if posting.len() > 0
                        && slab.has_previous_last
                        && slab.previous_last.as_slice() >= posting.row_id_at(0)
                    {
                        return Err(
                            self.corrupt("posting chain row locators are not strictly ordered")
                        );
                    }
                    for ordinal in 0..posting.len() {
                        slab.push_row(posting.row_id_at(ordinal));
                    }
                    following
                };
                // `page` (and its SegmentCache pin) is dropped before invoking
                // `visit` so caller row-page reads share full SegmentCache capacity.
                let row_count = u64::try_from(slab.offsets.len())
                    .map_err(|_| self.corrupt("posting row count does not fit u64"))?;
                for range in &slab.offsets {
                    if !self.visit_row(&slab.bytes[range.clone()], visit)? {
                        return Ok(VisitOutcome::Stopped);
                    }
                }
                if following.is_some()
                    && let Some(last) = slab.offsets.last()
                {
                    slab.previous_last.clear();
                    slab.previous_last
                        .extend_from_slice(&slab.bytes[last.clone()]);
                    slab.has_previous_last = true;
                }
                remaining -= row_count;
                if remaining == 0 && following.is_some() {
                    return Err(
                        self.corrupt("posting chain continues past its declared cardinality")
                    );
                }
                if remaining > 0 && following.is_none() {
                    return Err(self.corrupt("posting chain ends before its declared cardinality"));
                }
                next = following;
            }
            if remaining != 0 {
                return Err(self.corrupt("posting chain has an incomplete declared cardinality"));
            }
            Ok(VisitOutcome::Continue)
        })();
        slab.reset_chain();
        self.posting_slab = slab;
        outcome
    }

    fn visit_row(
        &mut self,
        encoded: &[u8],
        visit: &mut impl FnMut(&super::RelationalKey) -> bool,
    ) -> Result<bool, RelationalIndexShadowError> {
        if self.report.rows_visited >= self.limits.max_rows.get() {
            self.read_admission
                .preflight_owner_budget(IndexReadCharge::Row)?;
            return Err(self.admission(format!(
                "index lookup exceeds row limit {}",
                self.limits.max_rows
            )));
        }
        let key = decode_relational_key(encoded).inspect_err(|_| {
            self.reader.poison();
        })?;
        self.report.rows_visited += 1;
        Ok(visit(&key))
    }

    fn read_page(
        &mut self,
        page_id: IndexPageId,
    ) -> Result<VerifiedIndexPage, RelationalIndexShadowError> {
        let page_bytes = usize::try_from(self.reader.manifest().page_bytes)
            .map_err(|_| self.corrupt("manifest page size overflows usize"))?;
        self.read_admission
            .preflight_charge(IndexReadCharge::Page(page_bytes))?;
        if self.report.pages_read >= self.limits.max_pages.get() {
            return Err(self.admission(format!(
                "index lookup exceeds page limit {}",
                self.limits.max_pages
            )));
        }
        let next_bytes = self
            .report
            .bytes_read
            .checked_add(page_bytes)
            .ok_or_else(|| self.admission("index lookup byte counter overflow"))?;
        if next_bytes > self.limits.max_bytes.get() {
            return Err(self.admission(format!(
                "index lookup needs {next_bytes} bytes, exceeding byte limit {}",
                self.limits.max_bytes
            )));
        }
        let remaining_file_bytes = self
            .limits
            .max_file_bytes
            .checked_sub(self.report.file_bytes_read)
            .ok_or_else(|| self.admission("index file byte counter exceeds its limit"))?;
        self.read_admission
            .charge(IndexReadCharge::Page(page_bytes))?;
        let remaining_file_bytes = self.read_admission.file_budget(remaining_file_bytes)?;
        let read = self.reader.read_page_view_accounted(
            page_id,
            remaining_file_bytes,
            self.read_admission,
        )?;
        self.report.pages_read += 1;
        self.report.bytes_read = next_bytes;
        self.report.cache_hits += usize::from(read.cache_hit);
        self.report.cache_misses += usize::from(read.cache_miss);
        self.report.cache_admission_rejections += usize::from(read.cache_admission_rejected);
        if !read.cache_hit {
            self.report.file_pages_read += 1;
            self.report.file_bytes_read = self
                .report
                .file_bytes_read
                .checked_add(read.file_bytes_read)
                .ok_or_else(|| self.admission("index file byte counter overflow"))?;
        }
        Ok(read.page)
    }

    fn corrupt(&self, message: impl Into<String>) -> RelationalIndexShadowError {
        self.reader.poison();
        RelationalIndexShadowError::Corrupt(message.into())
    }

    fn admission(&self, message: impl Into<String>) -> RelationalIndexShadowError {
        RelationalIndexShadowError::Admission(message.into())
    }
}

pub(super) fn decode_relational_key(
    encoded: &[u8],
) -> Result<super::RelationalKey, RelationalIndexShadowError> {
    // Row locators use exactly the ordered primary-key grammar. Keep demand
    // reads on the shared decoder so new scalar tags cannot diverge here.
    crate::relational::ordered_key::decode_ordered_relational_key(encoded).map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_row_locator_round_trips_all_inline_value_kinds() {
        let key = super::super::RelationalKey(vec![
            super::super::RelationalValue::Null,
            super::super::RelationalValue::Boolean(true),
            super::super::RelationalValue::BigInt(i64::MIN),
            super::super::RelationalValue::Decimal("9007199254740993.0100".parse().unwrap()),
            super::super::RelationalValue::Uuid(hawdb_core::Uuid::from_u128(7)),
            super::super::RelationalValue::DoublePrecision(-0.0),
            super::super::RelationalValue::DoublePrecision(f64::NAN),
            super::super::RelationalValue::Text("a\0b".to_string()),
            super::super::RelationalValue::Bytea(vec![0, 1, 255]),
        ]);
        let encoded = super::super::encode_relational_key(&key).unwrap();
        assert_eq!(decode_relational_key(&encoded).unwrap(), key);
    }

    #[test]
    fn malformed_row_locator_fails_closed() {
        assert!(matches!(
            decode_relational_key(&[4, b'a', 0, 1]),
            Err(RelationalIndexShadowError::Corrupt(_))
        ));
        assert!(matches!(
            decode_relational_key(&[99]),
            Err(RelationalIndexShadowError::Corrupt(_))
        ));
    }

    #[test]
    fn demand_reads_release_segment_cache_pins_before_row_callbacks() {
        use crate::cache::{
            ManifestGeneration, RepresentationKind, SegmentCache, SegmentCacheKey, StoreId,
        };
        use crate::relational::{
            RelationalColumnSchema, RelationalIndexRangeScan, RelationalIndexReadLimits,
            RelationalIndexScanDirection, RelationalIndexSchema, RelationalIndexShadowConfig,
            RelationalIndexShadowWriter, RelationalInsertMode, RelationalKey, RelationalRow,
            RelationalScalarType, RelationalState, RelationalTableSchema, RelationalTransaction,
            RelationalValue, RelationalWrite,
        };
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "hawdb-index-unpinned-callbacks-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let schema = RelationalTableSchema {
            materialized_view: None,
            name: "items".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "bucket".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "code".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: vec![
                RelationalIndexSchema {
                    name: "items_bucket_code_idx".to_string(),
                    columns: vec!["bucket".to_string(), "code".to_string()],
                    included_columns: Vec::new(),
                    unique: false,
                    predicate: None,
                },
                RelationalIndexSchema {
                    name: "items_bucket_idx".to_string(),
                    columns: vec!["bucket".to_string()],
                    included_columns: Vec::new(),
                    unique: false,
                    predicate: None,
                },
            ],
        };
        // Seed 64 duplicate rows for bucket=0 (forces a posting-page chain when
        // max_inline_postings is small) plus distinct composite keys.
        let mut rows = Vec::new();
        for id in 0..80_i64 {
            let bucket = if id < 64 { 0 } else { id - 63 };
            rows.push(RelationalRow::new(vec![
                RelationalValue::BigInt(id),
                RelationalValue::BigInt(bucket),
                RelationalValue::Text(format!("code-{id:04}")),
            ]));
        }
        let state = RelationalState::default()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(schema),
                        RelationalWrite::Insert {
                            table: "items".to_string(),
                            rows,
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
                crate::relational::RelationalMutationLimits::default(),
                crate::relational::RelationalOverflowConfig::default(),
            )
            .unwrap();

        let mut config = RelationalIndexShadowConfig::default();
        config.page_limits.max_inline_postings = NonZeroUsize::new(8).unwrap();
        let page_bytes = config.page_limits.max_page_bytes.get();
        RelationalIndexShadowWriter::new(config)
            .publish(&dir, &state, 1, 7, None)
            .unwrap();

        // Exact 1-page SegmentCache: any retained index-page pin during a row
        // callback would reject row-page admissions with PinnedCapacity.
        let cache = Arc::new(SegmentCache::new(page_bytes as u64));
        let reader = RelationalIndexShadowReader::open_latest_with_cache(
            &dir,
            config,
            Arc::clone(&cache),
            StoreId(11),
        )
        .unwrap();
        let limits = RelationalIndexReadLimits::default();

        let mut row_probe_seq = 0u64;
        let mut assert_unpinned_and_admit_row = || {
            assert_eq!(
                cache.snapshot().pinned_bytes,
                0,
                "index page must be unpinned before invoking row callbacks"
            );
            row_probe_seq += 1;
            let row_payload = vec![0xabu8; 2048];
            let key = SegmentCacheKey {
                store_id: StoreId(11),
                manifest_generation: ManifestGeneration(1),
                segment_id: 10_000 + row_probe_seq,
                content_digest: crate::cache::content_digest(&row_payload),
                representation: RepresentationKind::RelationalRowPageSlot,
            };
            let lease = cache
                .insert(key, row_payload)
                .expect("shared single-page cache must admit row page during callback");
            drop(lease);
        };

        // 1. Exact lookup with inline posting.
        let inline_key = RelationalKey(vec![
            RelationalValue::BigInt(1),
            RelationalValue::Text("code-0064".to_string()),
        ]);
        let r1 = reader
            .visit_exact_postings(
                "items",
                "items_bucket_code_idx",
                &inline_key,
                limits,
                |_| {
                    assert_unpinned_and_admit_row();
                    true
                },
            )
            .unwrap();
        assert_eq!(r1.rows_visited, 1);
        assert_eq!(r1.cache_admission_rejections, 0);

        // 2. Exact lookup with posting-page chain (64 rows > max_inline_postings=8).
        let chain_key = RelationalKey(vec![RelationalValue::BigInt(0)]);
        let r2 = reader
            .visit_exact_postings("items", "items_bucket_idx", &chain_key, limits, |_| {
                assert_unpinned_and_admit_row();
                true
            })
            .unwrap();
        assert_eq!(r2.rows_visited, 64);
        assert_eq!(r2.cache_admission_rejections, 0);

        // 3. Prefix scan.
        let prefix = RelationalKey(vec![RelationalValue::BigInt(1)]);
        let r3 = reader
            .visit_prefix_entries("items", "items_bucket_code_idx", &prefix, limits, |_, _| {
                assert_unpinned_and_admit_row();
                true
            })
            .unwrap();
        assert_eq!(r3.rows_visited, 1);
        assert_eq!(r3.cache_admission_rejections, 0);

        // 4. Range scan (forward and backward).
        for direction in [
            RelationalIndexScanDirection::Forward,
            RelationalIndexScanDirection::Backward,
        ] {
            let scan = RelationalIndexRangeScan {
                prefix: RelationalKey(vec![RelationalValue::BigInt(0)]),
                bounds: None,
                exclusive_bound: None,
                direction,
            };
            let r4 = reader
                .visit_range_entries("items", "items_bucket_code_idx", &scan, limits, |_, _| {
                    assert_unpinned_and_admit_row();
                    true
                })
                .unwrap();
            assert_eq!(r4.rows_visited, 64);
            assert_eq!(r4.cache_admission_rejections, 0);
        }

        assert_eq!(cache.snapshot().pinned_bytes, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn slab_buffering_preserves_results_and_cuts_allocations() {
        use crate::cache::{SegmentCache, StoreId};
        use crate::relational::{
            RelationalColumnSchema, RelationalIndexRangeScan, RelationalIndexReadLimits,
            RelationalIndexScanDirection, RelationalIndexSchema, RelationalIndexShadowConfig,
            RelationalIndexShadowWriter, RelationalInsertMode, RelationalKey, RelationalRow,
            RelationalScalarType, RelationalState, RelationalTableSchema, RelationalTransaction,
            RelationalValue, RelationalWrite,
        };
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "hawdb-index-slab-alloc-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let schema = RelationalTableSchema {
            materialized_view: None,
            name: "items".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "bucket".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "code".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: vec![
                RelationalIndexSchema {
                    name: "items_bucket_code_idx".to_string(),
                    columns: vec!["bucket".to_string(), "code".to_string()],
                    included_columns: Vec::new(),
                    unique: false,
                    predicate: None,
                },
                RelationalIndexSchema {
                    name: "items_bucket_idx".to_string(),
                    columns: vec!["bucket".to_string()],
                    included_columns: Vec::new(),
                    unique: false,
                    predicate: None,
                },
            ],
        };
        let mut rows = Vec::new();
        for id in 0..240_i64 {
            let bucket = if id < 160 { 0 } else { id % 8 + 1 };
            rows.push(RelationalRow::new(vec![
                RelationalValue::BigInt(id),
                RelationalValue::BigInt(bucket),
                RelationalValue::Text(format!("code-{id:04}-{}", "x".repeat(48))),
            ]));
        }
        let state = RelationalState::default()
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(schema),
                        RelationalWrite::Insert {
                            table: "items".to_string(),
                            rows,
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
                crate::relational::RelationalMutationLimits::default(),
                crate::relational::RelationalOverflowConfig::default(),
            )
            .unwrap();
        let mut config = RelationalIndexShadowConfig::default();
        config.page_limits.max_inline_postings = NonZeroUsize::new(8).unwrap();
        RelationalIndexShadowWriter::new(config)
            .publish(&dir, &state, 1, 7, None)
            .unwrap();
        let cache = Arc::new(SegmentCache::new(16 * 1024 * 1024));
        let reader = RelationalIndexShadowReader::open_latest_with_cache(
            &dir,
            config,
            Arc::clone(&cache),
            StoreId(19),
        )
        .unwrap();
        let limits = RelationalIndexReadLimits::default();

        // Warm cache once before measuring allocations.
        let prefix = RelationalKey(vec![RelationalValue::BigInt(0)]);
        let mut warm = 0usize;
        reader
            .visit_prefix_entries("items", "items_bucket_code_idx", &prefix, limits, |_, _| {
                warm += 1;
                true
            })
            .unwrap();
        assert_eq!(warm, 160);

        let obs_prefix = crate::test_allocator::AllocationObservation::start_all();
        let mut prefix_ids = Vec::with_capacity(160);
        reader
            .visit_prefix_entries(
                "items",
                "items_bucket_code_idx",
                &prefix,
                limits,
                |_, pk| {
                    let RelationalValue::BigInt(id) = pk.0[0] else {
                        panic!("expected BigInt pk");
                    };
                    prefix_ids.push(id);
                    true
                },
            )
            .unwrap();
        let stats_prefix = obs_prefix.finish_stats();
        assert_eq!(prefix_ids.len(), 160);

        let obs_range = crate::test_allocator::AllocationObservation::start_all();
        let mut range_ids = Vec::with_capacity(160);
        reader
            .visit_range_entries(
                "items",
                "items_bucket_code_idx",
                &RelationalIndexRangeScan {
                    prefix: prefix.clone(),
                    bounds: None,
                    exclusive_bound: None,
                    direction: RelationalIndexScanDirection::Backward,
                },
                limits,
                |_, pk| {
                    let RelationalValue::BigInt(id) = pk.0[0] else {
                        panic!("expected BigInt pk");
                    };
                    range_ids.push(id);
                    true
                },
            )
            .unwrap();
        let stats_range = obs_range.finish_stats();
        let mut rev = prefix_ids.clone();
        rev.reverse();
        assert_eq!(range_ids, rev);

        let obs_chain = crate::test_allocator::AllocationObservation::start_all();
        let mut chain_ids = Vec::with_capacity(160);
        reader
            .visit_exact_postings("items", "items_bucket_idx", &prefix, limits, |pk| {
                let RelationalValue::BigInt(id) = pk.0[0] else {
                    panic!("expected BigInt pk");
                };
                chain_ids.push(id);
                true
            })
            .unwrap();
        let stats_chain = obs_chain.finish_stats();
        assert_eq!(chain_ids.len(), 160);

        let prefixes: Vec<RelationalKey> = (1..=8)
            .map(|b| RelationalKey(vec![RelationalValue::BigInt(b)]))
            .collect();
        let obs_batch = crate::test_allocator::AllocationObservation::start_all();
        let mut batch_count = 0usize;
        reader
            .visit_prefix_entries_many(
                "items",
                "items_bucket_code_idx",
                &prefixes,
                limits,
                |_, _, _| {
                    batch_count += 1;
                    true
                },
            )
            .unwrap();
        let stats_batch = obs_batch.finish_stats();
        assert_eq!(batch_count, 80);

        eprintln!(
            "SLAB_STATS prefix={}/{}B range={}/{}B chain={}/{}B batch={}/{}B",
            stats_prefix.allocations,
            stats_prefix.allocated_bytes,
            stats_range.allocations,
            stats_range.allocated_bytes,
            stats_chain.allocations,
            stats_chain.allocated_bytes,
            stats_batch.allocations,
            stats_batch.allocated_bytes,
        );
        // Baseline before slab buffering: prefix=1455, range=1451, chain=350, batch=774.
        assert!(
            stats_prefix.allocations <= 1050,
            "prefix allocs regressed: {}",
            stats_prefix.allocations
        );
        assert!(
            stats_range.allocations <= 1050,
            "range allocs regressed: {}",
            stats_range.allocations
        );
        assert!(
            stats_chain.allocations <= 250,
            "chain allocs regressed: {}",
            stats_chain.allocations
        );
        assert!(
            stats_batch.allocations <= 560,
            "batch allocs regressed: {}",
            stats_batch.allocations
        );
        assert_eq!(cache.snapshot().pinned_bytes, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
