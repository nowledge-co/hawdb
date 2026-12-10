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

//! Immutable, bounded live overlays over a generation-pinned row root and
//! optional disk-backed WAL recovery delta.
//!
//! Publication is deliberately separate from SQL selection. A caller stages a
//! complete next-epoch view before its WAL append and installs the returned
//! `Arc` only after that WAL batch is durable.

use super::delta::RelationalRowDeltaRunRangeCursor;
use super::demand::RelationalRowPageProjectedOverlayValue;
use super::{
    RelationalRowDeltaError, RelationalRowDeltaReader, RelationalRowPageRecoveredValue,
    RelationalRowPageRootReader,
};
use crate::cow::{CowPageWeight, CowSegmentedMap, CowSegmentedRange};
use crate::relational::{
    estimated_row_change_encoding_bytes, RelationalKey, RelationalRowChange,
    RelationalRowChangeCapture, RelationalRowChangeCaptureLimits, RelationalValue,
};
use crate::store::RelationalRow;
use hawdb_integrity::Sha256Digest;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    ops::Bound,
    sync::Arc,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalRowPageReadViewIdentity {
    pub base_generation: u64,
    pub delta_generation: Option<u64>,
    pub base_commit_epoch: u64,
    pub visible_commit_epoch: u64,
    pub root_set_digest: Sha256Digest,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalRowPageLiveError {
    Admission(String),
    /// The commit fits in an empty overlay but not in the remaining headroom.
    /// A drain empties the overlay, so the same commit can be admitted after
    /// one. Nothing was applied.
    Headroom(RelationalLiveOverlayShortfall),
    Corrupt(String),
    RequiresCheckpoint {
        tables: Vec<String>,
    },
    Invalidated(String),
    /// [`Self::Admission`] for a commit that exceeds the overlay limits even
    /// when the overlay is empty. Displays exactly like `Admission` (#2057).
    AdmissionLimit(Box<RelationalLiveOverlayLimitRefusal>),
    /// [`Self::Invalidated`] for a commit whose capture alone exceeds the
    /// capture limits. Displays exactly like `Invalidated` (#2057).
    InvalidatedLimit(Box<RelationalLiveOverlayLimitRefusal>),
}

impl RelationalRowPageLiveError {
    /// The typed limit when the overlay limits refused the commit (#2057).
    pub fn live_overlay_limit(&self) -> Option<hawdb_core::error::LiveOverlayLimitError> {
        match self {
            Self::Headroom(shortfall) => Some(shortfall.limit()),
            Self::AdmissionLimit(refusal) | Self::InvalidatedLimit(refusal) => {
                Some(refusal.limit.clone())
            }
            Self::Admission(_)
            | Self::Corrupt(_)
            | Self::RequiresCheckpoint { .. }
            | Self::Invalidated(_) => None,
        }
    }

    pub(crate) fn invalidated(
        reason: String,
        limit: Option<Box<hawdb_core::error::LiveOverlayLimitError>>,
    ) -> Self {
        match limit {
            Some(limit) => Self::InvalidatedLimit(Box::new(RelationalLiveOverlayLimitRefusal {
                limit: *limit,
                message: reason,
            })),
            None => Self::Invalidated(reason),
        }
    }
}

/// A commit the live overlay limits refused, with the diagnostic it has
/// always reported (#2057). Displays as `message`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalLiveOverlayLimitRefusal {
    pub limit: hawdb_core::error::LiveOverlayLimitError,
    pub message: String,
}

impl fmt::Display for RelationalLiveOverlayLimitRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

/// Which bounded relational live overlay a commit is admitted into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalLiveOverlayKind {
    /// Row overlay: entries and resident bytes.
    Row,
    /// Authoritative index overlay: entries and encoded bytes.
    Index,
}

impl From<RelationalLiveOverlayKind> for hawdb_core::error::LiveOverlayKind {
    fn from(kind: RelationalLiveOverlayKind) -> Self {
        match kind {
            RelationalLiveOverlayKind::Row => Self::Row,
            RelationalLiveOverlayKind::Index => Self::Index,
        }
    }
}

impl fmt::Display for RelationalLiveOverlayKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Row => "row",
            Self::Index => "index",
        })
    }
}

/// A staged commit that its live overlay can hold only after a drain.
///
/// `commit_*` is what the commit adds, `retained_*` what the serving overlay
/// already holds, and `max_*` the admission envelope. The commit alone fits
/// the envelope; the sum does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalLiveOverlayShortfall {
    pub overlay: RelationalLiveOverlayKind,
    pub commit_entries: usize,
    pub commit_bytes: usize,
    pub retained_entries: usize,
    pub retained_bytes: usize,
    pub max_entries: usize,
    pub max_bytes: usize,
}

impl RelationalLiveOverlayShortfall {
    /// The retained-overlay limit this shortfall reports (#2057).
    pub fn limit(&self) -> hawdb_core::error::LiveOverlayLimitError {
        hawdb_core::error::LiveOverlayLimitError::retained(
            self.overlay.into(),
            self.commit_entries,
            self.commit_bytes,
            self.retained_entries,
            self.retained_bytes,
            self.max_entries,
            self.max_bytes,
        )
    }

    /// Classifies an admission that does not fit: `Ok(Some)` when an empty
    /// overlay would hold the commit, `Err` when no drain can make room.
    pub fn classify(
        overlay: RelationalLiveOverlayKind,
        commit: (usize, usize),
        retained: (usize, usize),
        limits: (usize, usize),
    ) -> Result<Option<Self>, RelationalLiveOverlayLimitRefusal> {
        let unit = match overlay {
            RelationalLiveOverlayKind::Row => "resident",
            RelationalLiveOverlayKind::Index => "encoded",
        };
        if commit.0 > limits.0 || commit.1 > limits.1 {
            return Err(RelationalLiveOverlayLimitRefusal {
                limit: hawdb_core::error::LiveOverlayLimitError::single_commit(
                    overlay.into(),
                    Some(commit.0),
                    Some(commit.1),
                    limits.0,
                    limits.1,
                ),
                message: format!(
                    "a single commit adds {} entries/{} {unit} bytes to the live {overlay} overlay, \
                     exceeding its limits {}/{} even when empty; split it into smaller commits",
                    commit.0, commit.1, limits.0, limits.1
                ),
            });
        }
        let fits = |(retained, commit, limit): (usize, usize, usize)| {
            retained
                .checked_add(commit)
                .is_some_and(|total| total <= limit)
        };
        if fits((retained.0, commit.0, limits.0)) && fits((retained.1, commit.1, limits.1)) {
            return Ok(None);
        }
        Ok(Some(Self {
            overlay,
            commit_entries: commit.0,
            commit_bytes: commit.1,
            retained_entries: retained.0,
            retained_bytes: retained.1,
            max_entries: limits.0,
            max_bytes: limits.1,
        }))
    }
}

impl fmt::Display for RelationalLiveOverlayShortfall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let unit = match self.overlay {
            RelationalLiveOverlayKind::Row => "resident",
            RelationalLiveOverlayKind::Index => "encoded",
        };
        write!(
            formatter,
            "live {} overlay would retain {} entries/{} {unit} bytes, exceeding limits {}/{} \
             (the commit adds {} entries/{} bytes; a checkpoint must drain the overlay first)",
            self.overlay,
            self.retained_entries.saturating_add(self.commit_entries),
            self.retained_bytes.saturating_add(self.commit_bytes),
            self.max_entries,
            self.max_bytes,
            self.commit_entries,
            self.commit_bytes,
        )
    }
}

impl fmt::Display for RelationalRowPageLiveError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Admission(message) => {
                write!(
                    formatter,
                    "relational row live-view admission failed: {message}"
                )
            }
            Self::AdmissionLimit(refusal) => {
                write!(
                    formatter,
                    "relational row live-view admission failed: {refusal}"
                )
            }
            Self::Headroom(shortfall) => {
                write!(
                    formatter,
                    "relational row live-view admission failed: {shortfall}"
                )
            }
            Self::Corrupt(message) => {
                write!(formatter, "corrupt relational row live view: {message}")
            }
            Self::RequiresCheckpoint { tables } => write!(
                formatter,
                "relational row live view requires a schema checkpoint for tables {}",
                tables.join(",")
            ),
            Self::Invalidated(message) => {
                write!(formatter, "relational row live view invalidated: {message}")
            }
            Self::InvalidatedLimit(refusal) => {
                write!(formatter, "relational row live view invalidated: {refusal}")
            }
        }
    }
}

impl std::error::Error for RelationalRowPageLiveError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationalRowPageCheckpointError {
    /// The capture's bounded envelope refused it. Typed for embedders as
    /// [`hawdb_core::HawDBError::CheckpointCaptureLimitExceeded`], never a
    /// storage failure (#2065).
    Admission(Box<hawdb_core::error::CheckpointCaptureLimitError>),
    Corrupt(String),
    Durability(String),
    FileDescriptors(hawdb_core::error::FileDescriptorError),
    /// The checkpoint's runtime memory reservation refused the capture's
    /// working memory before it grew (#2065). Converted like every other
    /// checkpoint memory refusal; the automatic owner defers and retries.
    Memory(crate::background::CheckpointWorkError),
}

impl fmt::Display for RelationalRowPageCheckpointError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Admission(limit) => fmt::Display::fmt(limit, formatter),
            Self::Corrupt(message) => {
                write!(
                    formatter,
                    "corrupt relational row checkpoint view: {message}"
                )
            }
            Self::FileDescriptors(error) => fmt::Display::fmt(error, formatter),
            Self::Durability(message) => write!(
                formatter,
                "relational row checkpoint durability failed: {message}"
            ),
            Self::Memory(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl RelationalRowPageCheckpointError {
    /// An admission refusal other than a capture limit: an accounting
    /// overflow or a bounded recovery-delta read.
    pub fn admission(message: impl Into<String>) -> Self {
        Self::Admission(Box::new(
            hawdb_core::error::CheckpointCaptureLimitError::other(message),
        ))
    }

    fn capture_limit(
        limit: hawdb_core::error::CheckpointCaptureLimit,
        requested: usize,
        maximum: usize,
        message: String,
    ) -> Self {
        Self::Admission(Box::new(
            hawdb_core::error::CheckpointCaptureLimitError::exceeded(
                limit, requested, maximum, message,
            ),
        ))
    }
}

impl std::error::Error for RelationalRowPageCheckpointError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::FileDescriptors(error) => Some(error),
            Self::Admission(limit) => Some(limit.as_ref()),
            Self::Memory(error) => Some(error),
            _ => None,
        }
    }
}

impl CowPageWeight for RelationalKey {
    fn cow_page_bytes(&self) -> usize {
        self.0
            .iter()
            .fold(
                self.0
                    .len()
                    .saturating_mul(std::mem::size_of::<RelationalValue>()),
                |bytes, value| bytes.saturating_add(value.estimated_payload_bytes()),
            )
            .saturating_add(std::mem::size_of::<Self>())
    }
}

#[derive(Debug, Clone)]
struct RelationalRowPageLiveEntry {
    commit_epoch: u64,
    row: Option<crate::relational::RelationalRow>,
}

impl RelationalRowPageLiveEntry {
    fn recovered_value(&self) -> RelationalRowPageRecoveredValue {
        self.row
            .clone()
            .map_or(RelationalRowPageRecoveredValue::Deleted, |row| {
                RelationalRowPageRecoveredValue::Present(row)
            })
    }
}

impl CowPageWeight for RelationalRowPageLiveEntry {
    fn cow_page_bytes(&self) -> usize {
        let row_bytes = self.row.as_ref().map_or(0, |row| {
            row.values().iter().fold(
                row.values()
                    .len()
                    .saturating_mul(std::mem::size_of::<RelationalValue>()),
                |bytes, value| bytes.saturating_add(value.estimated_payload_bytes()),
            )
        });
        std::mem::size_of::<Self>().saturating_add(row_bytes)
    }
}

#[derive(Debug, Clone)]
struct RelationalRowPageLiveOverlay {
    /// Per-table persistent COW ordered maps storing the latest uncheckpointed
    /// row/tombstone per primary key (#2204). Cloning shares immutable COW
    /// segments; point lookup is `O(log T + log N)` and range scans read one
    /// ordered live source regardless of commit count.
    tables: BTreeMap<String, CowSegmentedMap<RelationalKey, RelationalRowPageLiveEntry>>,
    earliest_commit_epoch: Option<u64>,
    latest_commit_epoch: Option<u64>,
    batch_count: usize,
    entry_count: usize,
    encoded_bytes: usize,
    resident_bytes: usize,
}

impl RelationalRowPageLiveOverlay {
    fn empty() -> Self {
        Self {
            tables: BTreeMap::new(),
            earliest_commit_epoch: None,
            latest_commit_epoch: None,
            batch_count: 0,
            entry_count: 0,
            encoded_bytes: 0,
            resident_bytes: 0,
        }
    }

    /// Appends one commit's capture. `reserved` is the base-relative debt
    /// outside this overlay that the next checkpoint captures with it, the
    /// pinned recovery delta's `(entries, resident bytes)`. Admission charges
    /// it, so the delta and the overlay always fit one capture envelope
    /// together (#2065).
    fn append(
        &self,
        commit_epoch: u64,
        capture: RelationalRowChangeCapture,
        limits: RelationalRowChangeCaptureLimits,
        reserved: (usize, usize),
    ) -> Result<Self, RelationalRowPageLiveError> {
        let (changes, declared_bytes) = match capture {
            RelationalRowChangeCapture::Captured {
                changes,
                encoded_bytes,
            } => (changes, encoded_bytes),
            RelationalRowChangeCapture::RequiresCheckpoint { tables, .. } => {
                return Err(RelationalRowPageLiveError::RequiresCheckpoint { tables });
            }
            RelationalRowChangeCapture::Invalidated { reason, limit } => {
                return Err(RelationalRowPageLiveError::invalidated(reason, limit));
            }
        };
        let capture_resident_bytes = validate_capture(&changes, declared_bytes)?;
        // A commit without row changes adds no checkpoint debt.
        if changes.is_empty() {
            return Ok(self.clone());
        }
        // Reject a single oversized commit up front even if it overwrites keys
        // already resident in the overlay.
        if changes.len() > limits.max_entries.get()
            || capture_resident_bytes > limits.max_bytes.get()
        {
            let retained = self
                .entry_count
                .checked_add(reserved.0)
                .zip(self.resident_bytes.checked_add(reserved.1))
                .ok_or_else(|| {
                    RelationalRowPageLiveError::Admission(
                        "live row recovery-delta accounting overflow".to_string(),
                    )
                })?;
            return Err(
                match RelationalLiveOverlayShortfall::classify(
                    RelationalLiveOverlayKind::Row,
                    (changes.len(), capture_resident_bytes),
                    retained,
                    (limits.max_entries.get(), limits.max_bytes.get()),
                ) {
                    Ok(Some(shortfall)) => RelationalRowPageLiveError::Headroom(shortfall),
                    Ok(None) => RelationalRowPageLiveError::Admission(format!(
                        "live row overlay single commit of {} entries/{capture_resident_bytes} resident bytes exceeds limits {}/{}",
                        changes.len(),
                        limits.max_entries,
                        limits.max_bytes
                    )),
                    Err(refusal) => RelationalRowPageLiveError::AdmissionLimit(Box::new(refusal)),
                },
            );
        }
        // `changes` is validated strictly ordered (unique `(table, primary_key)`).
        // Subtract replaced entries so repeated updates to hot keys do not drift
        // `entry_count` / `resident_bytes` and cause false headroom refusals.
        let mut replaced_entries = 0usize;
        let mut replaced_resident_bytes = 0usize;
        for change in &changes {
            if let Some(existing) = self
                .tables
                .get(&change.table)
                .and_then(|table_map| table_map.get(&change.primary_key))
            {
                replaced_entries += 1;
                let existing_bytes = estimated_parts_resident_bytes(
                    &change.table,
                    &change.primary_key,
                    existing.row.as_ref(),
                )
                .ok_or_else(|| {
                    RelationalRowPageLiveError::Admission(
                        "live row replaced byte accounting overflow".to_string(),
                    )
                })?;
                replaced_resident_bytes = replaced_resident_bytes
                    .checked_add(existing_bytes)
                    .ok_or_else(|| {
                        RelationalRowPageLiveError::Admission(
                            "live row replaced byte accounting overflow".to_string(),
                        )
                    })?;
            }
        }
        let entry_count = self
            .entry_count
            .checked_add(changes.len())
            .ok_or_else(|| {
                RelationalRowPageLiveError::Admission(
                    "live row entry accounting overflow".to_string(),
                )
            })?
            .saturating_sub(replaced_entries);
        let encoded_bytes = self
            .encoded_bytes
            .checked_add(declared_bytes)
            .ok_or_else(|| {
                RelationalRowPageLiveError::Admission(
                    "live row byte accounting overflow".to_string(),
                )
            })?;
        let batch_overhead = std::mem::size_of::<RelationalRowPageLiveEntry>()
            .saturating_add(4 * std::mem::size_of::<usize>());
        let net_batch_overhead_reduction = if replaced_entries == changes.len() {
            batch_overhead
        } else {
            0
        };
        let resident_bytes = self
            .resident_bytes
            .checked_add(capture_resident_bytes)
            .ok_or_else(|| {
                RelationalRowPageLiveError::Admission(
                    "live row resident byte accounting overflow".to_string(),
                )
            })?
            .saturating_sub(replaced_resident_bytes)
            .saturating_sub(net_batch_overhead_reduction);
        let retained = self
            .entry_count
            .checked_add(reserved.0)
            .zip(self.resident_bytes.checked_add(reserved.1))
            .ok_or_else(|| {
                RelationalRowPageLiveError::Admission(
                    "live row recovery-delta accounting overflow".to_string(),
                )
            })?;
        let (debt_entries, debt_bytes) = entry_count
            .checked_add(reserved.0)
            .zip(resident_bytes.checked_add(reserved.1))
            .ok_or_else(|| {
                RelationalRowPageLiveError::Admission(
                    "live row checkpoint debt accounting overflow".to_string(),
                )
            })?;
        if debt_entries > limits.max_entries.get() || debt_bytes > limits.max_bytes.get() {
            return Err(
                match RelationalLiveOverlayShortfall::classify(
                    RelationalLiveOverlayKind::Row,
                    (changes.len(), capture_resident_bytes),
                    retained,
                    (limits.max_entries.get(), limits.max_bytes.get()),
                ) {
                    Ok(Some(shortfall)) => RelationalRowPageLiveError::Headroom(shortfall),
                    Ok(None) => RelationalRowPageLiveError::Admission(format!(
                        "live row overlay would retain {debt_entries} entries/{debt_bytes} resident bytes, exceeding limits {}/{}",
                        limits.max_entries, limits.max_bytes
                    )),
                    Err(refusal) => RelationalRowPageLiveError::AdmissionLimit(Box::new(refusal)),
                },
            );
        }
        let batch_count = self.batch_count.checked_add(1).ok_or_else(|| {
            RelationalRowPageLiveError::Admission("live row batch accounting overflow".to_string())
        })?;
        let mut tables = self.tables.clone();
        for change in changes {
            let table_map = tables.entry(change.table).or_default();
            table_map.insert(
                change.primary_key,
                RelationalRowPageLiveEntry {
                    commit_epoch,
                    row: change.row,
                },
            );
        }
        Ok(Self {
            tables,
            earliest_commit_epoch: Some(self.earliest_commit_epoch.unwrap_or(commit_epoch)),
            latest_commit_epoch: Some(commit_epoch),
            batch_count,
            entry_count,
            encoded_bytes,
            resident_bytes,
        })
    }

    fn overlay_value(
        &self,
        table: &str,
        primary_key: &RelationalKey,
    ) -> Option<RelationalRowPageRecoveredValue> {
        self.tables
            .get(table)?
            .get(primary_key)
            .map(RelationalRowPageLiveEntry::recovered_value)
    }

    fn overlay_value_accounted(
        &self,
        table: &str,
        primary_key: &RelationalKey,
    ) -> (Option<RelationalRowPageRecoveredValue>, usize) {
        let examined = usize::from(self.batch_count > 0);
        (self.overlay_value(table, primary_key), examined)
    }

    fn range_cursor<'a>(
        &'a self,
        table: &str,
        lower: Bound<&RelationalKey>,
        upper: Bound<&RelationalKey>,
    ) -> Option<RelationalRowPageLiveRangeCursor<'a>> {
        let mut iter = self.tables.get(table)?.range_bounds(lower, upper);
        let peeked = iter.next()?;
        Some(RelationalRowPageLiveRangeCursor {
            peeked: Some(peeked),
            iter,
        })
    }

    fn may_contain_prefix_at_or_after(
        &self,
        table: &str,
        prefix: &RelationalKey,
        lower: &RelationalKey,
    ) -> bool {
        self.tables
            .get(table)
            .and_then(|table_map| {
                table_map
                    .range_bounds(Bound::Included(lower), Bound::Unbounded)
                    .next()
            })
            .is_some_and(|(key, _)| key.0.starts_with(prefix.0.as_slice()))
    }
}

pub(super) struct RelationalRowPageOverlayRangeEntry {
    pub key: RelationalKey,
    pub value: RelationalRowPageOverlayRangeValue,
    pub epoch: u64,
}

pub(super) enum RelationalRowPageOverlayRangeValue {
    Projected(RelationalRowPageProjectedOverlayValue),
    Recovered(RelationalRowPageRecoveredValue),
}

struct RelationalRowPageLiveRangeCursor<'a> {
    peeked: Option<(&'a RelationalKey, &'a RelationalRowPageLiveEntry)>,
    iter: CowSegmentedRange<'a, RelationalKey, RelationalRowPageLiveEntry>,
}

impl RelationalRowPageLiveRangeCursor<'_> {
    fn next(&mut self) -> Option<RelationalRowPageOverlayRangeEntry> {
        let (key, entry) = self.peeked.take().or_else(|| self.iter.next())?;
        Some(RelationalRowPageOverlayRangeEntry {
            key: key.clone(),
            value: RelationalRowPageOverlayRangeValue::Recovered(entry.recovered_value()),
            epoch: entry.commit_epoch,
        })
    }
}

enum RelationalRowPageOverlayRangeSource<'a> {
    Recovery(Box<RelationalRowDeltaRunRangeCursor<'a>>),
    Live(Box<RelationalRowPageLiveRangeCursor<'a>>),
}

pub(super) struct RelationalRowPageOverlayRangeSources<'a> {
    sources: Vec<RelationalRowPageOverlayRangeSource<'a>>,
    recovery: super::RelationalRowDeltaReadReport,
    live_entries_visited: usize,
}

impl RelationalRowPageOverlayRangeSources<'_> {
    pub(super) fn len(&self) -> usize {
        self.sources.len()
    }

    pub(super) fn next(
        &mut self,
        source: usize,
    ) -> Result<Option<RelationalRowPageOverlayRangeEntry>, RelationalRowDeltaError> {
        match self.sources.get_mut(source).ok_or_else(|| {
            RelationalRowDeltaError::Corrupt(format!(
                "overlay merge source {source} is out of range"
            ))
        })? {
            RelationalRowPageOverlayRangeSource::Recovery(cursor) => {
                let next =
                    cursor
                        .next()?
                        .map(|(key, value, epoch)| RelationalRowPageOverlayRangeEntry {
                            key,
                            value: RelationalRowPageOverlayRangeValue::Projected(value),
                            epoch,
                        });
                if next.is_some() {
                    self.recovery.entries_visited = self
                        .recovery
                        .entries_visited
                        .checked_add(1)
                        .ok_or_else(|| {
                            RelationalRowDeltaError::Admission(
                                "row delta range entry counter overflow".to_string(),
                            )
                        })?;
                }
                Ok(next)
            }
            RelationalRowPageOverlayRangeSource::Live(cursor) => {
                let next = cursor.next();
                if next.is_some() {
                    self.live_entries_visited =
                        self.live_entries_visited.checked_add(1).ok_or_else(|| {
                            RelationalRowDeltaError::Admission(
                                "live row range entry counter overflow".to_string(),
                            )
                        })?;
                }
                Ok(next)
            }
        }
    }

    pub(super) fn recovery_report(
        &self,
    ) -> Result<super::RelationalRowDeltaReadReport, RelationalRowDeltaError> {
        let mut report = self.recovery.clone();
        if let Some(snapshot) = self.sources.iter().find_map(|source| match source {
            RelationalRowPageOverlayRangeSource::Recovery(cursor) => {
                Some(cursor.file_pool_snapshot())
            }
            RelationalRowPageOverlayRangeSource::Live(_) => None,
        }) {
            snapshot?.apply_to(&mut report);
        }
        report.stopped_early = self.sources.iter().any(|source| {
            matches!(
                source,
                RelationalRowPageOverlayRangeSource::Recovery(cursor) if !cursor.is_exhausted()
            )
        });
        Ok(report)
    }

    pub(super) const fn live_entries_visited(&self) -> usize {
        self.live_entries_visited
    }
}

/// One immutable row view pinned to an exact base generation and visible epoch.
///
/// Live batches retain their payload through `Arc` ownership. Advancing a view
/// installs one new persistent-chain head; pinned readers keep their prior
/// identity and payload without copying earlier batches or a database-sized
/// row set.
#[derive(Debug, Clone)]
pub struct RelationalRowPageReadView {
    identity: RelationalRowPageReadViewIdentity,
    base: Arc<RelationalRowPageRootReader>,
    recovery_delta: Option<Arc<RelationalRowDeltaReader>>,
    /// Live-overlay resident bytes of the changes sealed into
    /// `recovery_delta`, when this process recorded them. The next checkpoint
    /// captures those keys together with the live overlay. `None` means the
    /// delta was opened without its builder and its debt is unknown.
    recovery_delta_resident_bytes: Option<usize>,
    live: RelationalRowPageLiveOverlay,
}

impl RelationalRowPageReadView {
    pub fn from_base(base: Arc<RelationalRowPageRootReader>) -> Self {
        let manifest = base.manifest();
        Self {
            identity: RelationalRowPageReadViewIdentity {
                base_generation: manifest.generation,
                delta_generation: None,
                base_commit_epoch: manifest.source_commit_epoch,
                visible_commit_epoch: manifest.source_commit_epoch,
                root_set_digest: manifest.root_set_digest,
            },
            base,
            recovery_delta: None,
            recovery_delta_resident_bytes: Some(0),
            live: RelationalRowPageLiveOverlay::empty(),
        }
    }

    pub fn from_recovery_delta(
        base: Arc<RelationalRowPageRootReader>,
        recovery_delta: Arc<RelationalRowDeltaReader>,
    ) -> Result<Self, RelationalRowDeltaError> {
        let base_manifest = base.manifest();
        let delta_manifest = recovery_delta.manifest();
        if delta_manifest.base.generation != base_manifest.generation
            || delta_manifest.base.source_commit_epoch != base_manifest.source_commit_epoch
            || delta_manifest.base.root_set_digest != base_manifest.root_set_digest
        {
            return Err(RelationalRowDeltaError::Corrupt(
                "row read view cannot combine mismatched base and delta generations".to_string(),
            ));
        }
        Ok(Self {
            identity: RelationalRowPageReadViewIdentity {
                base_generation: base_manifest.generation,
                delta_generation: Some(delta_manifest.delta_generation),
                base_commit_epoch: base_manifest.source_commit_epoch,
                visible_commit_epoch: delta_manifest.visible_commit_epoch,
                root_set_digest: base_manifest.root_set_digest,
            },
            base,
            recovery_delta: Some(recovery_delta),
            recovery_delta_resident_bytes: None,
            live: RelationalRowPageLiveOverlay::empty(),
        })
    }

    pub const fn identity(&self) -> RelationalRowPageReadViewIdentity {
        self.identity
    }

    pub fn base(&self) -> &RelationalRowPageRootReader {
        &self.base
    }

    pub fn pinned_base(&self) -> Arc<RelationalRowPageRootReader> {
        Arc::clone(&self.base)
    }

    pub fn recovery_delta(&self) -> Option<&RelationalRowDeltaReader> {
        self.recovery_delta.as_deref()
    }

    /// Records the live-overlay resident bytes of the changes its delta
    /// builder sealed into this view's recovery delta.
    #[must_use]
    pub fn with_recovery_delta_resident_bytes(mut self, bytes: usize) -> Self {
        if self.recovery_delta.is_some() {
            self.recovery_delta_resident_bytes = Some(bytes);
        }
        self
    }

    /// Entries in the recovery delta. Repeated versions of one key are
    /// counted once per version, so this bounds the distinct keys from above.
    pub fn recovery_delta_entries(&self) -> u64 {
        self.recovery_delta
            .as_ref()
            .map_or(0, |delta| delta.manifest().total_entries())
    }

    /// Live-overlay resident bytes of the changes in the recovery delta, or
    /// `None` when the delta was opened without the builder that recorded
    /// them. Zero without a recovery delta.
    pub const fn recovery_delta_resident_bytes(&self) -> Option<usize> {
        self.recovery_delta_resident_bytes
    }

    pub(super) fn validate_serving_fence(&self) -> Result<(), RelationalRowDeltaError> {
        let base = self.base.manifest();
        if self.identity.base_generation != base.generation
            || self.identity.base_commit_epoch != base.source_commit_epoch
            || self.identity.root_set_digest != base.root_set_digest
            || self.identity.visible_commit_epoch < self.identity.base_commit_epoch
        {
            return Err(RelationalRowDeltaError::Corrupt(
                "relational row read-view identity differs from its pinned base".to_string(),
            ));
        }
        if self.identity.delta_generation
            != self
                .recovery_delta
                .as_ref()
                .map(|delta| delta.manifest().delta_generation)
        {
            return Err(RelationalRowDeltaError::Corrupt(
                "relational row read-view delta identity differs from its pinned recovery delta"
                    .to_string(),
            ));
        }
        let live_floor = self
            .recovery_delta
            .as_ref()
            .map_or(self.identity.base_commit_epoch, |delta| {
                delta.manifest().visible_commit_epoch
            });
        if live_floor > self.identity.visible_commit_epoch {
            return Err(RelationalRowDeltaError::Corrupt(
                "relational row recovery epoch exceeds the read-view epoch".to_string(),
            ));
        }
        if let (Some(earliest), Some(latest)) = (
            self.live.earliest_commit_epoch,
            self.live.latest_commit_epoch,
        ) && (earliest <= live_floor
            || latest > self.identity.visible_commit_epoch
            || earliest > latest)
        {
            return Err(RelationalRowDeltaError::Corrupt(format!(
                "live row overlay epoch range [{earliest}, {latest}] is outside the ordered serving range ({live_floor}, {}]",
                self.identity.visible_commit_epoch
            )));
        }
        Ok(())
    }

    pub fn advance(
        &self,
        next_commit_epoch: u64,
        capture: Option<RelationalRowChangeCapture>,
        limits: RelationalRowChangeCaptureLimits,
    ) -> Result<Self, RelationalRowPageLiveError> {
        let expected = self
            .identity
            .visible_commit_epoch
            .checked_add(1)
            .ok_or_else(|| {
                RelationalRowPageLiveError::Corrupt(
                    "relational row read-view epoch overflow".to_string(),
                )
            })?;
        if next_commit_epoch != expected {
            return Err(RelationalRowPageLiveError::Corrupt(format!(
                "relational row read view expected commit epoch {expected}, got {next_commit_epoch}"
            )));
        }
        if let Some(capture) = capture.as_ref() {
            validate_capture_against_base(&self.base, capture)?;
        }
        let reserved = self.recovery_delta_debt();
        let live = capture.map_or_else(
            || Ok(self.live.clone()),
            |capture| {
                self.live
                    .append(next_commit_epoch, capture, limits, reserved)
            },
        )?;
        let mut identity = self.identity;
        identity.visible_commit_epoch = next_commit_epoch;
        Ok(Self {
            identity,
            base: Arc::clone(&self.base),
            recovery_delta: self.recovery_delta.as_ref().map(Arc::clone),
            recovery_delta_resident_bytes: self.recovery_delta_resident_bytes,
            live,
        })
    }

    /// The `(entries, resident bytes)` the recovery delta adds to the next
    /// checkpoint capture beside the live overlay. Each recorded version
    /// counts as an entry, an upper bound on its distinct keys.
    ///
    /// Only a delta opened without its builder lacks recorded bytes; that
    /// happens on read-only opens, which admit no commits, so only its
    /// entries are charged here. Checkpoint debt reporting still charges
    /// such a delta the whole byte envelope.
    fn recovery_delta_debt(&self) -> (usize, usize) {
        (
            usize::try_from(self.recovery_delta_entries()).unwrap_or(usize::MAX),
            self.recovery_delta_resident_bytes.unwrap_or(0),
        )
    }

    pub fn live_batch_count(&self) -> usize {
        self.live.batch_count
    }

    pub const fn live_entry_count(&self) -> usize {
        self.live.entry_count
    }

    pub const fn live_encoded_bytes(&self) -> usize {
        self.live.encoded_bytes
    }

    pub const fn live_resident_bytes(&self) -> usize {
        self.live.resident_bytes
    }

    pub(super) fn live_may_contain_prefix_at_or_after(
        &self,
        table: &str,
        prefix: &RelationalKey,
        lower: &RelationalKey,
    ) -> bool {
        self.live
            .may_contain_prefix_at_or_after(table, prefix, lower)
    }

    pub fn overlay_value(
        &self,
        table: &str,
        primary_key: &RelationalKey,
    ) -> Result<Option<RelationalRowPageRecoveredValue>, RelationalRowDeltaError> {
        if let Some(value) = self.live.overlay_value(table, primary_key) {
            return Ok(Some(value));
        }
        self.recovery_delta.as_ref().map_or(Ok(None), |delta| {
            delta
                .lookup(table, primary_key)
                .map(|(value, _report)| value)
        })
    }

    pub(super) fn overlay_value_accounted(
        &self,
        table: &str,
        primary_key: &RelationalKey,
    ) -> Result<
        (
            Option<RelationalRowPageRecoveredValue>,
            super::RelationalRowDeltaReadReport,
            usize,
            bool,
        ),
        RelationalRowDeltaError,
    > {
        self.overlay_value_accounted_with_allocations(table, primary_key, None)
    }

    pub(super) fn overlay_value_accounted_with_allocations(
        &self,
        table: &str,
        primary_key: &RelationalKey,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<
        (
            Option<RelationalRowPageRecoveredValue>,
            super::RelationalRowDeltaReadReport,
            usize,
            bool,
        ),
        RelationalRowDeltaError,
    > {
        let (live, batches_examined) = self.live.overlay_value_accounted(table, primary_key);
        if live.is_some() {
            return Ok((
                live,
                super::RelationalRowDeltaReadReport::default(),
                batches_examined,
                true,
            ));
        }
        self.recovery_delta.as_ref().map_or_else(
            || {
                Ok((
                    None,
                    super::RelationalRowDeltaReadReport::default(),
                    batches_examined,
                    false,
                ))
            },
            |delta| {
                delta
                    .lookup_with_allocations(table, primary_key, allocations)
                    .map(|(value, report)| (value, report, batches_examined, false))
            },
        )
    }

    pub(super) fn overlay_range_sources(
        &self,
        table: &str,
        lower: Bound<&RelationalKey>,
        upper: Bound<&RelationalKey>,
        requested_fields: &[usize],
        binds_recovery_overflow: bool,
        max_sources: usize,
    ) -> Result<RelationalRowPageOverlayRangeSources<'_>, RelationalRowDeltaError> {
        let mut live = Vec::new();
        if let Some(cursor) = self.live.range_cursor(table, lower, upper) {
            if max_sources == 0 {
                return Err(RelationalRowDeltaError::Admission(format!(
                    "row snapshot range needs more than {max_sources} live merge sources"
                )));
            }
            live.push(cursor);
        }
        let remaining_sources = max_sources.saturating_sub(live.len());
        let (recovery, recovery_report) = self.recovery_delta.as_ref().map_or_else(
            || Ok((Vec::new(), super::RelationalRowDeltaReadReport::default())),
            |delta| {
                delta.range_sources(
                    table,
                    lower,
                    upper,
                    requested_fields,
                    binds_recovery_overflow,
                    remaining_sources,
                )
            },
        )?;
        let mut sources = Vec::with_capacity(recovery.len().saturating_add(live.len()));
        sources.extend(
            recovery
                .into_iter()
                .map(Box::new)
                .map(RelationalRowPageOverlayRangeSource::Recovery),
        );
        sources.extend(
            live.into_iter()
                .map(Box::new)
                .map(RelationalRowPageOverlayRangeSource::Live),
        );
        Ok(RelationalRowPageOverlayRangeSources {
            sources,
            recovery: recovery_report,
            live_entries_visited: 0,
        })
    }

    pub fn latest_live_commit_epoch(&self) -> Option<u64> {
        self.live.latest_commit_epoch
    }

    /// Coalesces the keys changed since the pinned base into one bounded,
    /// strictly ordered capture whose row values come from the caller's
    /// current canonical state.
    ///
    /// Recovery runs and live batches may contain repeated versions of one
    /// key. Only the final key is retained, and `current_row` is invoked once
    /// per distinct key after the complete key set has been admitted. The
    /// transient ordered set plus the returned capture share one conservative
    /// byte envelope so checkpoint planning cannot build an unbounded merge
    /// structure before dirty-page admission.
    pub fn checkpoint_capture(
        &self,
        current_row: impl FnMut(
            &str,
            &RelationalKey,
        ) -> Result<
            Option<crate::relational::RelationalRow>,
            RelationalRowPageCheckpointError,
        >,
        limits: RelationalRowChangeCaptureLimits,
    ) -> Result<RelationalRowChangeCapture, RelationalRowPageCheckpointError> {
        self.checkpoint_capture_with_memory(
            current_row,
            limits,
            &crate::background::CheckpointWorkContext::default(),
        )
        .map(|(capture, _memory)| capture)
    }

    /// [`Self::checkpoint_capture`], charging the transient key set and the
    /// returned capture to `work`'s runtime memory reservation before each
    /// grows (#2065). The returned charge holds that memory and must outlive
    /// the capture; a refusal is [`RelationalRowPageCheckpointError::Memory`]
    /// and leaves nothing uncharged allocated.
    pub fn checkpoint_capture_with_memory(
        &self,
        mut current_row: impl FnMut(
            &str,
            &RelationalKey,
        ) -> Result<
            Option<crate::relational::RelationalRow>,
            RelationalRowPageCheckpointError,
        >,
        limits: RelationalRowChangeCaptureLimits,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<
        (
            RelationalRowChangeCapture,
            crate::background::CheckpointMemoryCharge,
        ),
        RelationalRowPageCheckpointError,
    > {
        let mut keys = CheckpointChangeKeys::new(limits, work);
        if let Some(delta) = self.recovery_delta.as_deref() {
            let mut collection_error = None;
            let report = delta
                .visit_entries(
                    |table, primary_key, _, _| match keys.insert(table, primary_key) {
                        Ok(()) => true,
                        Err(error) => {
                            collection_error = Some(error);
                            false
                        }
                    },
                )
                .map_err(map_delta_checkpoint_error)?;
            if let Some(error) = collection_error {
                return Err(error);
            }
            if report.stopped_early {
                return Err(RelationalRowPageCheckpointError::Corrupt(
                    "recovery-delta traversal stopped without an admission error".to_string(),
                ));
            }
        }

        let live_floor = self
            .recovery_delta
            .as_ref()
            .map_or(self.identity.base_commit_epoch, |delta| {
                delta.manifest().visible_commit_epoch
            });
        for (table, table_map) in &self.live.tables {
            for (primary_key, entry) in table_map.iter() {
                if entry.commit_epoch <= live_floor
                    || entry.commit_epoch > self.identity.visible_commit_epoch
                {
                    return Err(RelationalRowPageCheckpointError::Corrupt(format!(
                        "live entry epoch {} is outside the ordered range ({live_floor}, {}]",
                        entry.commit_epoch, self.identity.visible_commit_epoch
                    )));
                }
                keys.insert(table, primary_key)?;
            }
        }

        keys.into_capture(&mut current_row)
    }

    /// Resolves one changed key from the complete recovery/live overlay.
    /// Checkpoint planning uses this when canonical state intentionally owns
    /// only schemas and counts.
    pub fn checkpoint_overlay_row(
        &self,
        table: &str,
        primary_key: &RelationalKey,
    ) -> Result<Option<crate::relational::RelationalRow>, RelationalRowPageCheckpointError> {
        self.overlay_value(table, primary_key)
            .map_err(map_delta_checkpoint_error)?
            .map_or_else(
                || {
                    Err(RelationalRowPageCheckpointError::Corrupt(format!(
                        "checkpoint change key {table}/{primary_key:?} is missing from its overlay"
                    )))
                },
                |value| match value {
                    RelationalRowPageRecoveredValue::Present(row) => Ok(Some(row)),
                    RelationalRowPageRecoveredValue::Deleted => Ok(None),
                },
            )
    }
}

struct CheckpointChangeKeys {
    tables: BTreeMap<String, BTreeSet<RelationalKey>>,
    entry_count: usize,
    resident_bytes: usize,
    limits: RelationalRowChangeCaptureLimits,
    /// Charges the conservative peak before the set or the capture grows.
    memory: crate::background::CheckpointMemoryCharge,
}

impl CheckpointChangeKeys {
    fn new(
        limits: RelationalRowChangeCaptureLimits,
        work: &crate::background::CheckpointWorkContext,
    ) -> Self {
        Self {
            tables: BTreeMap::new(),
            entry_count: 0,
            resident_bytes: 0,
            limits,
            memory: crate::background::CheckpointMemoryCharge::new(work, limits.max_bytes.get())
                .with_source(crate::background::CheckpointChargeSource::RowCapture),
        }
    }

    fn insert(
        &mut self,
        table: &str,
        primary_key: &RelationalKey,
    ) -> Result<(), RelationalRowPageCheckpointError> {
        if self
            .tables
            .get(table)
            .is_some_and(|keys| keys.contains(primary_key))
        {
            return Ok(());
        }
        let next_entries = self.entry_count.checked_add(1).ok_or_else(|| {
            RelationalRowPageCheckpointError::admission(
                "checkpoint change entry accounting overflow",
            )
        })?;
        if next_entries > self.limits.max_entries.get() {
            return Err(RelationalRowPageCheckpointError::capture_limit(
                hawdb_core::error::CheckpointCaptureLimit::Entries,
                next_entries,
                self.limits.max_entries.get(),
                format!(
                    "checkpoint change set contains {next_entries} distinct keys, exceeding limit {}",
                    self.limits.max_entries
                ),
            ));
        }
        let table_bytes = if self.tables.contains_key(table) {
            0
        } else {
            std::mem::size_of::<String>()
                .checked_add(4 * std::mem::size_of::<usize>())
                .and_then(|bytes| bytes.checked_add(table.len()))
                .ok_or_else(|| {
                    RelationalRowPageCheckpointError::admission(
                        "checkpoint table allocation accounting overflow",
                    )
                })?
        };
        let key_bytes = relational_key_resident_bytes(primary_key).ok_or_else(|| {
            RelationalRowPageCheckpointError::admission("checkpoint change key accounting overflow")
        })?;
        let next_resident_bytes = self
            .resident_bytes
            .checked_add(table_bytes)
            .and_then(|bytes| bytes.checked_add(key_bytes))
            .ok_or_else(|| {
                RelationalRowPageCheckpointError::admission(
                    "checkpoint change resident-byte accounting overflow",
                )
            })?;
        if next_resident_bytes > self.limits.max_bytes.get() {
            return Err(RelationalRowPageCheckpointError::capture_limit(
                hawdb_core::error::CheckpointCaptureLimit::Bytes,
                next_resident_bytes,
                self.limits.max_bytes.get(),
                format!(
                    "checkpoint change key set retains {next_resident_bytes} bytes, exceeding limit {}",
                    self.limits.max_bytes
                ),
            ));
        }
        self.memory
            .charge_to(next_resident_bytes)
            .map_err(RelationalRowPageCheckpointError::Memory)?;
        self.tables
            .entry(table.to_string())
            .or_default()
            .insert(primary_key.clone());
        self.entry_count = next_entries;
        self.resident_bytes = next_resident_bytes;
        Ok(())
    }

    fn into_capture(
        mut self,
        current_row: &mut impl FnMut(
            &str,
            &RelationalKey,
        ) -> Result<
            Option<crate::relational::RelationalRow>,
            RelationalRowPageCheckpointError,
        >,
    ) -> Result<
        (
            RelationalRowChangeCapture,
            crate::background::CheckpointMemoryCharge,
        ),
        RelationalRowPageCheckpointError,
    > {
        let capture_vector_bytes = self
            .entry_count
            .checked_mul(std::mem::size_of::<RelationalRowChange>())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Vec<RelationalRowChange>>()))
            .ok_or_else(|| {
                RelationalRowPageCheckpointError::admission(
                    "checkpoint capture allocation accounting overflow",
                )
            })?;
        let initial_peak = self
            .resident_bytes
            .checked_add(capture_vector_bytes)
            .ok_or_else(|| {
                RelationalRowPageCheckpointError::admission(
                    "checkpoint capture peak-byte accounting overflow",
                )
            })?;
        if initial_peak > self.limits.max_bytes.get() {
            return Err(RelationalRowPageCheckpointError::capture_limit(
                hawdb_core::error::CheckpointCaptureLimit::Bytes,
                initial_peak,
                self.limits.max_bytes.get(),
                format!(
                    "checkpoint capture requires {initial_peak} bytes before row resolution, exceeding limit {}",
                    self.limits.max_bytes
                ),
            ));
        }
        self.memory
            .charge_to(initial_peak)
            .map_err(RelationalRowPageCheckpointError::Memory)?;
        let mut changes = Vec::with_capacity(self.entry_count);
        let mut encoded_bytes = 0usize;
        let mut capture_resident_bytes = capture_vector_bytes;
        for (table, primary_keys) in self.tables {
            for primary_key in primary_keys {
                let change = RelationalRowChange {
                    row: current_row(&table, &primary_key)?,
                    table: table.clone(),
                    primary_key,
                };
                let change_bytes =
                    estimated_row_change_encoding_bytes(&change).ok_or_else(|| {
                        RelationalRowPageCheckpointError::admission(
                            "checkpoint change encoding-byte accounting overflow",
                        )
                    })?;
                encoded_bytes = encoded_bytes.checked_add(change_bytes).ok_or_else(|| {
                    RelationalRowPageCheckpointError::admission(
                        "checkpoint capture encoding-byte accounting overflow",
                    )
                })?;
                let resident_bytes = checkpoint_capture_change_bytes(&change).ok_or_else(|| {
                    RelationalRowPageCheckpointError::admission(
                        "checkpoint change resident-byte accounting overflow",
                    )
                })?;
                capture_resident_bytes = capture_resident_bytes
                    .checked_add(resident_bytes)
                    .ok_or_else(|| {
                        RelationalRowPageCheckpointError::admission(
                            "checkpoint capture resident-byte accounting overflow",
                        )
                    })?;
                let conservative_peak = self
                    .resident_bytes
                    .checked_add(capture_resident_bytes)
                    .ok_or_else(|| {
                        RelationalRowPageCheckpointError::admission(
                            "checkpoint capture peak-byte accounting overflow",
                        )
                    })?;
                if encoded_bytes > self.limits.max_bytes.get()
                    || conservative_peak > self.limits.max_bytes.get()
                {
                    return Err(RelationalRowPageCheckpointError::capture_limit(
                        hawdb_core::error::CheckpointCaptureLimit::Bytes,
                        encoded_bytes.max(conservative_peak),
                        self.limits.max_bytes.get(),
                        format!(
                            "checkpoint capture uses {encoded_bytes} encoded bytes/{conservative_peak} conservative peak bytes, exceeding limit {}",
                            self.limits.max_bytes
                        ),
                    ));
                }
                // A row materialized for this capture (decoded from the
                // recovery delta) is charged once resolved, before the
                // capture retains it.
                self.memory
                    .charge_to(conservative_peak)
                    .map_err(RelationalRowPageCheckpointError::Memory)?;
                changes.push(change);
            }
        }
        Ok((
            RelationalRowChangeCapture::Captured {
                changes,
                encoded_bytes,
            },
            self.memory,
        ))
    }
}

/// Heap bytes one resolved change adds to a checkpoint capture beyond its slot
/// in the preallocated change vector.
///
/// The primary key is moved out of the admitted key set, whose charge already
/// covers its allocation, so it is not charged again. A row whose values are
/// shared with the pinned view or canonical state (a live-overlay batch or a
/// resident row) adds no allocation; only a row materialized for this capture,
/// such as one decoded from the recovery delta, is charged. The table name is
/// cloned per change.
fn checkpoint_capture_change_bytes(change: &RelationalRowChange) -> Option<usize> {
    let row_bytes = match change.row.as_ref() {
        Some(row) if !row.shares_values() => row.values().iter().try_fold(
            row.values()
                .len()
                .checked_mul(std::mem::size_of::<RelationalValue>())?,
            |bytes, value| bytes.checked_add(value.estimated_payload_bytes()),
        )?,
        _ => 0,
    };
    change.table.len().checked_add(row_bytes)
}

fn relational_key_resident_bytes(primary_key: &RelationalKey) -> Option<usize> {
    primary_key.0.iter().try_fold(
        std::mem::size_of::<RelationalKey>()
            .checked_add(4 * std::mem::size_of::<usize>())?
            .checked_add(
                primary_key
                    .0
                    .len()
                    .checked_mul(std::mem::size_of::<RelationalValue>())?,
            )?,
        |bytes, value| bytes.checked_add(value.estimated_payload_bytes()),
    )
}

/// Resident bytes one change retains in a live overlay batch.
pub(super) fn estimated_change_resident_bytes(change: &RelationalRowChange) -> Option<usize> {
    estimated_parts_resident_bytes(&change.table, &change.primary_key, change.row.as_ref())
}

fn estimated_parts_resident_bytes(
    table: &str,
    primary_key: &RelationalKey,
    row: Option<&RelationalRow>,
) -> Option<usize> {
    let key_bytes = primary_key.0.iter().try_fold(
        primary_key
            .0
            .len()
            .checked_mul(std::mem::size_of::<RelationalValue>())?,
        |bytes, value| bytes.checked_add(value.estimated_payload_bytes()),
    )?;
    let row_bytes = row.map_or(Some(0), |row| {
        row.values().iter().try_fold(
            row.values()
                .len()
                .checked_mul(std::mem::size_of::<RelationalValue>())?,
            |bytes, value| bytes.checked_add(value.estimated_payload_bytes()),
        )
    })?;
    std::mem::size_of::<RelationalRowChange>()
        .checked_add(table.len())?
        .checked_add(key_bytes)?
        .checked_add(row_bytes)
}

fn map_delta_checkpoint_error(error: RelationalRowDeltaError) -> RelationalRowPageCheckpointError {
    match error {
        RelationalRowDeltaError::FileDescriptors(error) => {
            RelationalRowPageCheckpointError::FileDescriptors(error)
        }
        RelationalRowDeltaError::Admission(message) => {
            RelationalRowPageCheckpointError::admission(message)
        }
        RelationalRowDeltaError::Durability(message) => {
            RelationalRowPageCheckpointError::Durability(message)
        }
        error => match hawdb_core::error::file_descriptor_error(&error) {
            Some(error) => RelationalRowPageCheckpointError::FileDescriptors(error),
            None => RelationalRowPageCheckpointError::Corrupt(error.to_string()),
        },
    }
}

fn validate_capture_against_base(
    base: &RelationalRowPageRootReader,
    capture: &RelationalRowChangeCapture,
) -> Result<(), RelationalRowPageLiveError> {
    let RelationalRowChangeCapture::Captured { changes, .. } = capture else {
        return Ok(());
    };
    let tables = &base.manifest().tables;
    for change in changes {
        if tables
            .binary_search_by(|table| table.table.cmp(&change.table))
            .is_err()
        {
            return Err(RelationalRowPageLiveError::Corrupt(format!(
                "live row change references table {} outside the pinned row root",
                change.table
            )));
        }
    }
    Ok(())
}

fn validate_capture(
    changes: &[RelationalRowChange],
    declared_bytes: usize,
) -> Result<usize, RelationalRowPageLiveError> {
    let mut actual_bytes = 0usize;
    let mut resident_bytes = if changes.is_empty() {
        0
    } else {
        std::mem::size_of::<RelationalRowPageLiveEntry>()
            .checked_add(4 * std::mem::size_of::<usize>())
            .ok_or_else(|| {
                RelationalRowPageLiveError::Admission(
                    "live row batch allocation accounting overflow".to_string(),
                )
            })?
    };
    let mut previous: Option<(&str, &RelationalKey)> = None;
    for change in changes {
        if change.table.is_empty() {
            return Err(RelationalRowPageLiveError::Corrupt(
                "live row change has an empty table name".to_string(),
            ));
        }
        let current = (change.table.as_str(), &change.primary_key);
        if previous.is_some_and(|previous| previous >= current) {
            return Err(RelationalRowPageLiveError::Corrupt(
                "live row changes are not strictly ordered by table and primary key".to_string(),
            ));
        }
        let bytes = estimated_row_change_encoding_bytes(change).ok_or_else(|| {
            RelationalRowPageLiveError::Admission(
                "live row change byte accounting overflow".to_string(),
            )
        })?;
        actual_bytes = actual_bytes.checked_add(bytes).ok_or_else(|| {
            RelationalRowPageLiveError::Admission(
                "live row capture byte accounting overflow".to_string(),
            )
        })?;
        let change_resident_bytes = estimated_change_resident_bytes(change).ok_or_else(|| {
            RelationalRowPageLiveError::Admission(
                "live row resident byte accounting overflow".to_string(),
            )
        })?;
        resident_bytes = resident_bytes
            .checked_add(change_resident_bytes)
            .ok_or_else(|| {
                RelationalRowPageLiveError::Admission(
                    "live row resident byte accounting overflow".to_string(),
                )
            })?;
        previous = Some(current);
    }
    if actual_bytes != declared_bytes {
        return Err(RelationalRowPageLiveError::Corrupt(format!(
            "live row capture declares {declared_bytes} bytes but requires {actual_bytes}"
        )));
    }
    Ok(resident_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relational::{RelationalRow, RelationalValue};
    use std::num::NonZeroUsize;

    #[test]
    fn capture_validation_rejects_undercharged_and_unordered_changes() {
        let changes = vec![change(2, Some("two")), change(1, Some("one"))];
        assert!(matches!(
            validate_capture(&changes, 0),
            Err(RelationalRowPageLiveError::Corrupt(reason))
                if reason.contains("strictly ordered")
        ));

        let changes = vec![change(1, Some("one"))];
        assert!(matches!(
            validate_capture(&changes, 0),
            Err(RelationalRowPageLiveError::Corrupt(reason))
                if reason.contains("declares")
        ));
        let encoded_bytes = estimated_row_change_encoding_bytes(&changes[0]).unwrap();
        let resident_bytes = validate_capture(&changes, encoded_bytes).unwrap();
        assert!(resident_bytes > encoded_bytes);
        let limits = RelationalRowChangeCaptureLimits {
            max_entries: NonZeroUsize::new(1).unwrap(),
            max_bytes: NonZeroUsize::new(encoded_bytes).unwrap(),
        };
        // A commit the empty overlay cannot hold is never deferred to a drain.
        let error = RelationalRowPageLiveOverlay::empty()
            .append(2, capture(changes), limits, (0, 0))
            .unwrap_err();
        let RelationalRowPageLiveError::AdmissionLimit(refusal) = &error else {
            panic!("expected a typed never-fits refusal: {error:?}");
        };
        assert!(refusal.message.contains(&format!(
            "a single commit adds 1 entries/{resident_bytes} resident bytes"
        )));
        assert!(refusal
            .message
            .contains(&format!("limits 1/{encoded_bytes} even when empty")));
        // Typed for embedders, and displayed exactly as the untyped refusal.
        let limit = hawdb_core::error::LiveOverlayLimitError::single_commit(
            hawdb_core::error::LiveOverlayKind::Row,
            Some(1),
            Some(resident_bytes),
            1,
            encoded_bytes,
        );
        assert_eq!(refusal.limit, limit);
        assert_eq!(error.live_overlay_limit(), Some(limit));
        assert_eq!(
            error.to_string(),
            RelationalRowPageLiveError::Admission(refusal.message.clone()).to_string()
        );
    }

    #[test]
    fn overlay_admission_is_cumulative_and_atomic() {
        let limits = RelationalRowChangeCaptureLimits {
            max_entries: NonZeroUsize::new(1).unwrap(),
            max_bytes: NonZeroUsize::new(4096).unwrap(),
        };
        let first = capture(vec![change(1, Some("one"))]);
        let overlay = RelationalRowPageLiveOverlay::empty()
            .append(2, first, limits, (0, 0))
            .unwrap();
        let second = capture(vec![change(2, Some("two"))]);
        let RelationalRowChangeCapture::Captured {
            changes,
            encoded_bytes,
        } = &second
        else {
            unreachable!()
        };
        let second_bytes = validate_capture(changes, *encoded_bytes).unwrap();
        let error = overlay.append(3, second, limits, (0, 0)).unwrap_err();
        // It fits the empty overlay, so only the remaining headroom rejects
        // it: a drain can make room for the same commit (#1479).
        assert_eq!(
            error,
            RelationalRowPageLiveError::Headroom(RelationalLiveOverlayShortfall {
                overlay: RelationalLiveOverlayKind::Row,
                commit_entries: 1,
                commit_bytes: second_bytes,
                retained_entries: 1,
                retained_bytes: overlay.resident_bytes,
                max_entries: 1,
                max_bytes: 4096,
            })
        );
        assert!(error
            .to_string()
            .contains("live row overlay would retain 2 entries"));
        // Typed for embedders: retained, so a drain makes room (#2057).
        assert_eq!(
            error.live_overlay_limit(),
            Some(hawdb_core::error::LiveOverlayLimitError::retained(
                hawdb_core::error::LiveOverlayKind::Row,
                1,
                second_bytes,
                1,
                overlay.resident_bytes,
                1,
                4096,
            ))
        );
        assert_eq!(overlay.entry_count, 1);
        assert_eq!(overlay.batch_count, 1);
        assert_eq!(
            overlay.overlay_value("documents", &key(1)),
            Some(RelationalRowPageRecoveredValue::Present(row(1, "one")))
        );
    }

    #[test]
    fn overwriting_existing_key_does_not_inflate_entry_count_or_resident_bytes() {
        let limits = RelationalRowChangeCaptureLimits {
            max_entries: NonZeroUsize::new(1).unwrap(),
            max_bytes: NonZeroUsize::new(4096).unwrap(),
        };
        let mut overlay = RelationalRowPageLiveOverlay::empty()
            .append(2, capture(vec![change(1, Some("one"))]), limits, (0, 0))
            .unwrap();
        let initial_bytes = overlay.resident_bytes;
        for epoch in 3..200 {
            overlay = overlay
                .append(epoch, capture(vec![change(1, Some("two"))]), limits, (0, 0))
                .unwrap();
            assert_eq!(overlay.entry_count, 1);
        }
        assert_eq!(
            overlay.overlay_value("documents", &key(1)),
            Some(RelationalRowPageRecoveredValue::Present(row(1, "two")))
        );
        // Repeatedly overwriting the same key with an equal-length value keeps
        // resident bytes completely constant (no drift).
        assert_eq!(overlay.resident_bytes, initial_bytes);
    }

    #[test]
    fn checkpoint_key_capture_coalesces_and_orders_distinct_keys() {
        let limits = RelationalRowChangeCaptureLimits {
            max_entries: NonZeroUsize::new(4).unwrap(),
            max_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
        };
        let mut keys = CheckpointChangeKeys::new(limits, &Default::default());
        keys.insert("documents", &key(2)).unwrap();
        keys.insert("documents", &key(1)).unwrap();
        keys.insert("documents", &key(2)).unwrap();

        let mut resolutions = 0;
        let capture = keys
            .into_capture(&mut |_, primary_key| {
                resolutions += 1;
                Ok((primary_key == &key(1)).then(|| row(1, "current")))
            })
            .unwrap()
            .0;
        let RelationalRowChangeCapture::Captured {
            changes,
            encoded_bytes,
        } = capture
        else {
            panic!("checkpoint key capture must remain materialized");
        };
        assert_eq!(resolutions, 2);
        assert!(encoded_bytes > 0);
        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0].primary_key, key(1));
        assert_eq!(changes[0].row, Some(row(1, "current")));
        assert_eq!(changes[1].primary_key, key(2));
        assert_eq!(changes[1].row, None);
    }

    /// The key set and the capture are charged to the checkpoint's memory
    /// reservation before they grow (#2065): a reservation smaller than the
    /// capture refuses it, typed as a retryable memory denial, before any
    /// row is resolved, and the charge holds the memory until it is dropped.
    #[test]
    fn checkpoint_capture_charges_its_memory_before_growing() {
        use crate::background::checkpoint_charge_tests::BudgetController;
        use std::sync::atomic::Ordering;
        let limits = RelationalRowChangeCaptureLimits::default();
        let rows = (0..2_000).map(order_line).collect::<Vec<_>>();
        let fill = |keys: &mut CheckpointChangeKeys| {
            for change in &rows {
                keys.insert(&change.table, &change.primary_key)?;
            }
            Ok::<_, RelationalRowPageCheckpointError>(())
        };
        // Measure the capture with an unbounded ledger.
        let ample = BudgetController::new(u64::MAX);
        let mut keys = CheckpointChangeKeys::new(limits, &ample.work());
        fill(&mut keys).unwrap();
        let key_set = keys.resident_bytes;
        let mut next = rows.iter();
        let (capture, charge) = keys
            .into_capture(&mut |_, _| Ok(next.next().unwrap().row.clone()))
            .unwrap();
        assert!(
            matches!(&capture, RelationalRowChangeCapture::Captured { changes, .. } if changes.len() == 2_000)
        );
        let charged = charge.charged_bytes();
        assert!(charged > key_set, "{charged} {key_set}");
        assert!(ample.live.load(Ordering::SeqCst) >= charged as u64);
        drop(capture);
        drop(charge);
        assert_eq!(ample.live.load(Ordering::SeqCst), 0);

        // A reservation that holds the key set but not the change vector
        // refuses before row resolution and leaves nothing charged.
        let tight = BudgetController::new(key_set as u64 + 1);
        let mut keys = CheckpointChangeKeys::new(limits, &tight.work());
        fill(&mut keys).unwrap();
        let mut resolved = 0;
        let error = keys
            .into_capture(&mut |_, _| {
                resolved += 1;
                Ok(None)
            })
            .unwrap_err();
        assert!(
            matches!(
                error,
                RelationalRowPageCheckpointError::Memory(
                    crate::background::CheckpointWorkError::Memory(
                        hawdb_core::RuntimeMemoryError::AdmissionDenied {
                            retryable: true,
                            ..
                        }
                    )
                )
            ),
            "{error:?}"
        );
        assert_eq!(resolved, 0);
        assert_eq!(tight.live.load(Ordering::SeqCst), 0);
        // A reservation smaller than the key set refuses while it grows.
        let tiny = BudgetController::new(4 * 1024);
        let mut keys = CheckpointChangeKeys::new(limits, &tiny.work());
        assert!(matches!(
            fill(&mut keys),
            Err(RelationalRowPageCheckpointError::Memory(_))
        ));
        assert!(keys.resident_bytes <= 4 * 1024);
        drop(keys);
        assert_eq!(tiny.live.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn checkpoint_key_capture_rejects_unbounded_transient_state() {
        let mut entry_limited = CheckpointChangeKeys::new(
            RelationalRowChangeCaptureLimits {
                max_entries: NonZeroUsize::new(1).unwrap(),
                max_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
            },
            &Default::default(),
        );
        entry_limited.insert("documents", &key(1)).unwrap();
        assert!(matches!(
            entry_limited.insert("documents", &key(2)),
            Err(RelationalRowPageCheckpointError::Admission(reason))
                if reason.message.contains("distinct keys")
                    && reason.limit == hawdb_core::error::CheckpointCaptureLimit::Entries
                    && (reason.requested, reason.maximum) == (Some(2), Some(1))
        ));

        let mut byte_limited = CheckpointChangeKeys::new(
            RelationalRowChangeCaptureLimits {
                max_entries: NonZeroUsize::new(1).unwrap(),
                max_bytes: NonZeroUsize::new(1).unwrap(),
            },
            &Default::default(),
        );
        assert!(matches!(
            byte_limited.insert("documents", &key(1)),
            Err(RelationalRowPageCheckpointError::Admission(reason))
                if (reason.message.contains("resident-byte") || reason.message.contains("retains"))
                    && reason.limit == hawdb_core::error::CheckpointCaptureLimit::Bytes
        ));
    }

    fn order_line(line: i64) -> RelationalRowChange {
        let (order, number) = (line / 10, line % 10);
        let key = RelationalKey(vec![
            RelationalValue::BigInt(1),
            RelationalValue::BigInt(order / 3_000 + 1),
            RelationalValue::BigInt(order % 3_000),
            RelationalValue::BigInt(number),
        ]);
        let row = RelationalRow::new(vec![
            RelationalValue::BigInt(order % 3_000),
            RelationalValue::BigInt(order / 3_000 + 1),
            RelationalValue::BigInt(1),
            RelationalValue::BigInt(number),
            RelationalValue::BigInt(line * 7_919 % 100_000),
            RelationalValue::BigInt(1),
            RelationalValue::Text("2026-11-01 00:00:00".to_string()),
            RelationalValue::BigInt(5),
            RelationalValue::DoublePrecision(12.5),
            RelationalValue::Text("x".repeat(24)),
        ]);
        RelationalRowChange {
            table: "order_line".to_string(),
            primary_key: key,
            row: Some(row),
        }
    }

    /// Pins what one TPC-C ORDER_LINE row (about 120 encoded bytes) costs in
    /// the live overlay and in the next checkpoint's capture (#1464).
    #[test]
    fn order_line_live_overlay_and_checkpoint_capture_charges_are_pinned() {
        let value = std::mem::size_of::<RelationalValue>();
        let change = order_line(0);
        // The overlay retains the decoded row (ten values, 107 payload bytes)
        // and its four-value primary key (32 payload bytes) in memory. The
        // inline overflow reference makes every value 56 bytes wide, so the
        // honest resident charge is about 1 KB per row.
        assert_eq!(value, 56);
        let overlay = std::mem::size_of::<RelationalRowChange>() + 10 + 14 * value + 32 + 107;
        assert_eq!(estimated_change_resident_bytes(&change), Some(overlay));
        assert_eq!(overlay, 997);
        assert_eq!(
            validate_capture(
                std::slice::from_ref(&change),
                estimated_row_change_encoding_bytes(&change).unwrap()
            )
            .unwrap(),
            overlay + std::mem::size_of::<RelationalRowPageLiveEntry>() + 32
        );

        // A capture shares a row resolved from the live overlay or resident
        // state and moves the primary key out of its key set: the change adds
        // only its table name. A row decoded for the capture is charged.
        let key_set = relational_key_resident_bytes(&change.primary_key).unwrap();
        assert_eq!(
            key_set,
            std::mem::size_of::<RelationalKey>() + 32 + 4 * value + 32
        );
        let retained = change.row.clone();
        assert_eq!(checkpoint_capture_change_bytes(&change), Some(10));
        drop(retained);
        assert_eq!(
            checkpoint_capture_change_bytes(&change),
            Some(10 + 10 * value + 107)
        );

        // A live overlay filled to its default byte envelope with these rows
        // is captured in full within the same envelope.
        let limits = RelationalRowChangeCaptureLimits::default();
        let lines = limits.max_bytes.get() / overlay;
        let overlay_rows = (0..lines as i64).map(order_line).collect::<Vec<_>>();
        let mut keys = CheckpointChangeKeys::new(limits, &Default::default());
        for change in &overlay_rows {
            keys.insert(&change.table, &change.primary_key).unwrap();
        }
        let per_line = key_set + std::mem::size_of::<RelationalRowChange>() + 10;
        assert!(lines * per_line < limits.max_bytes.get() / 2, "{per_line}");
        let mut next = overlay_rows.iter();
        let RelationalRowChangeCapture::Captured { changes, .. } = keys
            .into_capture(&mut |_, primary_key| {
                let change = next.next().unwrap();
                assert_eq!(&change.primary_key, primary_key);
                Ok(change.row.clone())
            })
            .unwrap()
            .0
        else {
            panic!("checkpoint capture must remain materialized");
        };
        assert_eq!(changes.len(), lines);
    }

    fn capture(changes: Vec<RelationalRowChange>) -> RelationalRowChangeCapture {
        let encoded_bytes = changes
            .iter()
            .map(|change| estimated_row_change_encoding_bytes(change).unwrap())
            .sum();
        RelationalRowChangeCapture::Captured {
            changes,
            encoded_bytes,
        }
    }

    fn change(id: i64, body: Option<&str>) -> RelationalRowChange {
        RelationalRowChange {
            table: "documents".to_string(),
            primary_key: key(id),
            row: body.map(|body| row(id, body)),
        }
    }

    fn key(id: i64) -> RelationalKey {
        RelationalKey(vec![RelationalValue::BigInt(id)])
    }

    fn row(id: i64, body: &str) -> RelationalRow {
        RelationalRow::new(vec![
            RelationalValue::BigInt(id),
            RelationalValue::Text(body.to_string()),
        ])
    }
}
